"""Store the evidence channel of every row of the loaded photos' sets, then validate and index it.

The column ``protein_go_annotation.evidence_channel`` is declared by its migration
with no data: writing it there kept the public store down past a hop's cap (about
26,000 rows a second over 113 million rows). This operation fills it while the
instance runs, with the one definition of a stored channel
(``_evidence_channel_store``), and a donor policy's channels keep being computed as
they are read for a set until its rows all carry theirs.

SET BY SET, IN COMMITTED BATCHES. Every photo whose set is not marked complete
(``cut_photo.evidence_channels_stored_at``), in cut order, or the one set the
payload names. A set's rows are walked by primary key from its cursor
(``cut_photo.evidence_channels_stored_through``) to its largest key, a batch of
``ids_per_batch`` keys at a time: each batch writes the channel of its rows still
without one and moves the cursor in the same committed transaction, so a job
stopped anywhere resumes at the batch after the last one it committed, and a batch
run twice writes nothing the second time. The electronic keys of the stretch a job
covers are classified once, into a temporary table its batches read. When the
cursor passes the set's largest key the set is marked complete; rows a load adds
later take their channel in that load.

BOUNDED. ``batches_per_job`` stops a job after that many batches, so the general
queue it shares with the loads is free between jobs; unset, a job runs to the end.

LAST, THE CHECK AND THE INDEX. When no set is left, the check the migration added
NOT VALID (``ck_pga_evidence_channel``) is validated and
``ix_pga_set_evidence_channel`` is built CONCURRENTLY, each on a connection of its
own outside any transaction, so the table stays readable and writable. An index
left INVALID by an interrupted build, or of another definition, is dropped
concurrently and built again. A job with nothing left to do validates nothing
twice and builds nothing twice. While a long statement runs the job reports every
minute, with the build's phase and blocks from ``pg_stat_progress_create_index``.

CANCELLED, IT STOPS BETWEEN TWO UNITS OF WORK. ``POST /jobs/{id}/cancel`` marks the
job's row CANCELLED, and the job reads that row as a coordinator's children read
their coordinator's (``_parent_guard``): after every batch it commits, and before
it validates the check and before it builds the index. Once the row reads
CANCELLED the job starts nothing more: its cursor stays at the last batch it
committed, where the next job resumes, nothing is validated or built after the
cancellation, and its result says ``cancelled``.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import Counter
from typing import Annotated, Any

from pydantic import Field
from sqlalchemy import select, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.operations._donor_admission import raise_work_mem
from protea.core.operations._evidence_channel_store import (
    classify_electronic_keys,
    drop_electronic_keys,
    mark_channels_stored,
    set_id_range,
    store_channel_range,
)
from protea.core.operations._parent_guard import job_cancelled
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto

__all__ = [
    "INDEX_NAME",
    "StoreEvidenceChannelsOperation",
    "StoreEvidenceChannelsPayload",
]

PositiveInt = Annotated[int, Field(gt=0)]

#: The index a donor policy's channels read, and the check the migration added NOT VALID.
INDEX_NAME = "ix_pga_set_evidence_channel"
CHECK_NAME = "ck_pga_evidence_channel"
_INDEX_COLUMNS = ["annotation_set_id", "evidence_channel"]

#: Whether the check is validated: None when the table has no such check.
_CHECK_STATE = text(
    "SELECT convalidated FROM pg_constraint "
    "WHERE conname = :name AND conrelid = 'protein_go_annotation'::regclass"
)
#: The index by its name on the table: valid, unique, partial or on expressions, and its columns.
_INDEX_STATE = text(
    "SELECT i.indisvalid, i.indisunique, i.indpred IS NOT NULL OR i.indexprs IS NOT NULL, "
    "ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, position) "
    "JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
    "ORDER BY k.position) "
    "FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid "
    "WHERE c.relname = :name AND i.indrelid = 'protein_go_annotation'::regclass"
)
_VALIDATE = f"ALTER TABLE protein_go_annotation VALIDATE CONSTRAINT {CHECK_NAME}"
_DROP_INDEX = f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX_NAME}"
_BUILD_INDEX = (
    f"CREATE INDEX CONCURRENTLY {INDEX_NAME} ON protein_go_annotation ({', '.join(_INDEX_COLUMNS)})"
)
#: How far a concurrent build has gone, read from another connection.
_BUILD_PROGRESS = text(
    "SELECT phase, blocks_done, blocks_total, tuples_done, tuples_total "
    "FROM pg_stat_progress_create_index WHERE pid = :pid"
)

#: Seconds between two reports while one long statement runs.
HEARTBEAT_SECONDS = 60.0


class StoreEvidenceChannelsPayload(ProteaPayload, frozen=True):
    """Which set, how many primary keys a batch spans, and how many batches a job runs."""

    #: One photo's annotation set; every set not yet complete when unset.
    annotation_set_id: str | None = None
    #: Primary keys a batch spans; each batch is one committed transaction.
    ids_per_batch: PositiveInt = 50_000
    #: Batches a job runs before it stops; unset runs every set to its end.
    batches_per_job: PositiveInt | None = None


def _photos_to_fill(conn: Connection, annotation_set_id: str | None) -> list[Any]:
    """The photos whose sets are not complete, in cut order; the one the payload names, if any."""
    query = (
        select(
            CutPhoto.id,
            CutPhoto.cut_release,
            CutPhoto.annotation_set_id,
            CutPhoto.channel_table_sha256,
            CutPhoto.evidence_channels_stored_through,
        )
        .where(CutPhoto.evidence_channels_stored_at.is_(None))
        .order_by(CutPhoto.cut_release)
    )
    if annotation_set_id is not None:
        named = uuid.UUID(annotation_set_id)
        if (
            conn.execute(select(CutPhoto.id).where(CutPhoto.annotation_set_id == named)).first()
            is None
        ):
            raise ValueError(
                f"annotation set {annotation_set_id} was loaded by no cut photo: its rows "
                "have no channel to store"
            )
        query = query.where(CutPhoto.annotation_set_id == named)
    return list(conn.execute(query).all())


def _sets_left(conn: Connection) -> int:
    return len(_photos_to_fill(conn, None))


class _Budget:
    """The batches a job may still run: without a bound when None, none once it is cancelled."""

    def __init__(self, batches: int | None, job_id: uuid.UUID | None = None) -> None:
        self.left = batches
        self.job_id = job_id
        #: True once the job's row read CANCELLED; the row is not read again after that.
        self.cancelled = False

    @property
    def spent(self) -> bool:
        return self.cancelled or (self.left is not None and self.left <= 0)

    def last_id(self, first: int, last: int, ids_per_batch: int) -> int:
        """The last key a job may reach from ``first`` within its budget."""
        if self.left is None:
            return last
        return min(last, first + self.left * ids_per_batch - 1)

    def spend(self) -> None:
        if self.left is not None:
            self.left -= 1

    def read_cancellation(self, conn: Connection) -> bool:
        """Read the job's row in a transaction of its own; True once a person cancelled the job."""
        if self.job_id is not None and not self.cancelled:
            with conn.begin():
                self.cancelled = job_cancelled(conn, self.job_id)
        return self.cancelled


def _fill_set(
    conn: Connection,
    photo: Any,
    ids_per_batch: int,
    budget: _Budget,
    emit: EmitFn,
    counts: Counter[str],
) -> bool:
    """Walk one set's rows from its cursor in committed batches; True once it is complete.

    After every batch it commits it reads the job's row: a cancelled job starts no other.
    """
    with conn.begin():
        span = set_id_range(conn, photo.annotation_set_id)
        if span is None or (photo.evidence_channels_stored_through or 0) >= span[1]:
            mark_channels_stored(conn, photo.id, span[1] if span else 0, complete=True)
            return True
    first = max(span[0], (photo.evidence_channels_stored_through or 0) + 1)
    last = span[1]
    reach = budget.last_id(first, last, ids_per_batch)
    where = {"cut": photo.cut_release, "annotation_set_id": str(photo.annotation_set_id)}
    emit(
        "store_evidence_channels.set_started", None, {**where, "first": first, "last": last}, "info"
    )
    with conn.begin():
        raise_work_mem(conn)
        keys = classify_electronic_keys(conn, photo, first, reach)
    try:
        low = first
        while low <= reach:
            high = min(low + ids_per_batch - 1, reach)
            with conn.begin():
                raise_work_mem(conn)
                written = store_channel_range(conn, keys, photo, low, high)
                mark_channels_stored(conn, photo.id, high, complete=high == last)
            budget.spend()
            counts["batches"] += 1
            counts["rows_given_a_channel"] += written
            progress = {"through": high, "last": last, "rows_given_a_channel": written}
            fields = {**where, **progress, "_progress_current": high - first + 1}
            emit(
                "store_evidence_channels.progress",
                None,
                {**fields, "_progress_total": last - first + 1},
                "info",
            )
            low = high + 1
            if budget.read_cancellation(conn):
                break
    finally:
        with conn.begin():
            drop_electronic_keys(conn, keys)
    return low > last


def _while_it_runs(
    engine: Engine, statement: str, emit: EmitFn, what: str, progress: bool = False
) -> None:
    """Run ``statement`` outside a transaction, reporting every minute until it ends.

    On a connection of its own in autocommit, in a thread, so the job keeps
    talking to the stale-job reaper while a scan of the whole table runs; an error
    in the statement is raised here.
    """
    failure: list[BaseException] = []
    pid: list[int] = []

    def run() -> None:
        try:
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                pid.append(int(conn.execute(text("SELECT pg_backend_pid()")).scalar_one()))
                conn.execute(text(statement))
        except Exception as exc:  # raised again in the job's thread, below
            failure.append(exc)

    worker = threading.Thread(target=run, name=f"store-evidence-channels-{what}", daemon=True)
    started = time.monotonic()
    worker.start()
    while worker.is_alive():
        worker.join(HEARTBEAT_SECONDS)
        if worker.is_alive():
            fields: dict[str, Any] = {
                "statement": what,
                "seconds": round(time.monotonic() - started),
            }
            if progress and pid:
                fields |= _build_progress(engine, pid[0])
            emit("store_evidence_channels.waiting", None, fields, "info")
    if failure:
        raise failure[0]


def _build_progress(engine: Engine, pid: int) -> dict[str, Any]:
    with engine.connect() as conn:
        row = conn.execute(_BUILD_PROGRESS, {"pid": pid}).first()
    if row is None:
        return {}
    return {
        "phase": row.phase,
        "blocks_done": row.blocks_done,
        "blocks_total": row.blocks_total,
        "tuples_done": row.tuples_done,
        "tuples_total": row.tuples_total,
    }


def _index_state(conn: Connection) -> str:
    """``absent``, ``valid``, or why the index by that name must be built again."""
    row = conn.execute(_INDEX_STATE, {"name": INDEX_NAME}).first()
    if row is None:
        return "absent"
    valid, unique, partial, columns = row
    if not valid:
        return "invalid"
    if unique or partial or list(columns) != _INDEX_COLUMNS:
        return "another definition"
    return "valid"


def _validate_and_index(engine: Engine, emit: EmitFn, budget: _Budget) -> dict[str, Any]:
    """Validate the check and build the index, each once; what was done.

    The job's row is read again before the build: a job cancelled while its check
    was validated leaves the index as it found it.
    """
    with engine.connect() as conn:
        validated = conn.execute(_CHECK_STATE, {"name": CHECK_NAME}).scalar_one_or_none()
        state = _index_state(conn)
    done: dict[str, Any] = {"check": "valid" if validated else "absent"}
    if validated is False:
        _while_it_runs(engine, _VALIDATE, emit, "validate the check")
        emit("store_evidence_channels.check_validated", None, {"check": CHECK_NAME}, "info")
        done["check"] = "validated"
    done["index"] = state
    if state != "valid":
        with engine.connect() as conn:
            if budget.read_cancellation(conn):
                return done
    if state in ("invalid", "another definition"):
        _while_it_runs(engine, _DROP_INDEX, emit, "drop the index")
        emit(
            "store_evidence_channels.index_dropped",
            None,
            {"index": INDEX_NAME, "why": state},
            "warning",
        )
    if state != "valid":
        _while_it_runs(engine, _BUILD_INDEX, emit, "build the index", progress=True)
        with engine.connect() as conn:
            built = _index_state(conn)
        if built != "valid":
            raise RuntimeError(f"{INDEX_NAME} is {built} after its concurrent build")
        emit(
            "store_evidence_channels.index_built", None, {"index": INDEX_NAME, "was": state}, "info"
        )
        done["index"] = "built"
    return done


class StoreEvidenceChannelsOperation:
    """Fill ``protein_go_annotation.evidence_channel`` set by set, then validate and index it."""

    name = "store_evidence_channels"
    description = (
        "Store the evidence channel of every row of the loaded photos' annotation sets, in "
        "committed batches by primary key, then validate the channel check and build its "
        "index concurrently."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        named = payload.get("annotation_set_id")
        batches = payload.get("batches_per_job")
        scope = f"set {str(named)[:8]}" if named else "every set"
        return f"{scope}, {batches} batches" if batches else scope

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = StoreEvidenceChannelsPayload.model_validate(contract_payload(payload))
        # The worker's transaction ends here: the batches commit on a connection of
        # their own, and a concurrent build waits for no open transaction of this job.
        session.commit()
        engine = session.get_bind()
        budget = _Budget(p.batches_per_job, job_id_from_payload(payload))
        counts: Counter[str] = Counter()
        with engine.connect() as conn:
            with conn.begin():
                photos = _photos_to_fill(conn, p.annotation_set_id)
            for photo in photos:
                if budget.spent:
                    break
                if _fill_set(conn, photo, p.ids_per_batch, budget, emit, counts):
                    counts["sets_completed"] += 1
                    emit(
                        "store_evidence_channels.set_complete",
                        None,
                        {
                            "cut": photo.cut_release,
                            "annotation_set_id": str(photo.annotation_set_id),
                        },
                        "info",
                    )
            with conn.begin():
                left = _sets_left(conn)
            last_stage = left == 0 and not budget.read_cancellation(conn)
        result: dict[str, Any] = {**counts, "sets_left": left}
        if last_stage:
            result |= _validate_and_index(engine, emit, budget)
        if budget.cancelled:
            result["cancelled"] = True
        emit("store_evidence_channels.done", None, result, "info")
        return OperationResult(result=result)
