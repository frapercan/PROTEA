"""The ``store_evidence_channels`` operation: the channels of the photos loaded before the column.

The migration adds ``protein_go_annotation.evidence_channel`` with no data, its check
NOT VALID and no index. On Postgres, from that state (two photos whose rows carry
no channel), the operation is held to its contract:

- it walks each set in batches by primary key, committing each, and the channels it
  stores are the ones ``evidence_channel_of`` gives every row with the member's
  review state at the cut;
- a job bounded by ``batches_per_job`` stops with its cursor recorded, and the next
  one resumes there; so does a job stopped by an error, after its last committed
  batch; a second run over complete sets writes nothing;
- a set is marked complete when its cursor passes its last row, and while it is
  not, the readers compute its channels and admit the same rows;
- once no set is left, the check is validated and the index built concurrently,
  each once; an index left INVALID, or of another definition, is built again;
- a job a person cancels (``POST /jobs/{id}/cancel``) stops after the batch in
  flight commits, its cursor there and its status CANCELLED, validates nothing and
  builds nothing after the cancellation, and the next job resumes at its cursor.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from protea_contracts.payloads import DonorPolicy
from pydantic import ValidationError
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import Engine

from protea.api.routers.jobs import cancel_job
from protea.core import queues
from protea.core.contracts.registry import OperationRegistry
from protea.core.operation_catalog import CATALOG
from protea.core.operations import store_evidence_channels as backfill
from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._batch_op_reference import (
    _PoolRequest,
    _ReferenceMixin,
)
from protea.core.operations.store_evidence_channels import (
    INDEX_NAME,
    StoreEvidenceChannelsOperation,
    StoreEvidenceChannelsPayload,
    _Budget,
)
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.session import build_session_factory
from protea.workers.base_worker import BaseWorker, WorkerConfig
from tests.test_donor_set_and_channels_on_postgres import (
    EDGE_MEMBERS,
    RECIPE,
    _photo,
    _photo_with_every_key,
)

# The payload and the budget ---------------------------------------------------------


def test_the_payload_defaults_to_every_set_without_a_bound() -> None:
    p = StoreEvidenceChannelsPayload.model_validate({})
    assert (p.annotation_set_id, p.ids_per_batch, p.batches_per_job) == (None, 50_000, None)
    with pytest.raises(ValidationError):
        StoreEvidenceChannelsPayload.model_validate({"batches_per_job": 0})


def test_a_budget_reaches_as_far_as_its_batches() -> None:
    assert _Budget(None).last_id(10, 1_000, 7) == 1_000
    bounded = _Budget(2)
    assert bounded.last_id(10, 1_000, 7) == 23
    bounded.spend()
    bounded.spend()
    assert bounded.spent and bounded.last_id(10, 1_000, 7) == 9


def test_it_says_what_a_job_covers() -> None:
    op = StoreEvidenceChannelsOperation()
    assert op.summarize_payload({}) == "every set"
    assert op.summarize_payload({"annotation_set_id": "12345678-x", "batches_per_job": 3}) == (
        "set 12345678, 3 batches"
    )


# On Postgres ------------------------------------------------------------------------


class _Events:
    def __init__(self) -> None:
        self.seen: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, event: str, _message: Any, fields: dict[str, Any], _level: Any) -> None:
        self.seen.append((event, dict(fields or {})))

    def named(self, suffix: str) -> list[dict[str, Any]]:
        return [f for e, f in self.seen if e == f"store_evidence_channels.{suffix}"]


#: As the migration leaves the store: no channel, no marker, the check NOT VALID, no index.
_AS_MIGRATED = (
    "UPDATE protein_go_annotation SET evidence_channel = NULL",
    "UPDATE cut_photo SET evidence_channels_stored_through = NULL, "
    "evidence_channels_stored_at = NULL",
    f"DROP INDEX IF EXISTS {INDEX_NAME}",
    "ALTER TABLE protein_go_annotation DROP CONSTRAINT ck_pga_evidence_channel",
    "ALTER TABLE protein_go_annotation ADD CONSTRAINT ck_pga_evidence_channel "
    "CHECK (evidence_channel IN ('curated', 'no_data', 'orthology_electronic', "
    "'phylogenetic', 'reviewed_field_electronic', 'signature_electronic', 'truth')) NOT VALID",
)

#: Every row of every photo's set: its stored channel, and the function's with the member.
_STORED_AND_COMPUTED = text(
    "SELECT a.id, a.evidence_channel, CASE WHEN m.accession IS NOT NULL THEN "
    "evidence_channel_of(p.channel_table_sha256, a.evidence_code, a.db_reference, "
    "a.with_from, m.superset) END "
    "FROM protein_go_annotation a JOIN cut_photo p ON p.annotation_set_id = a.annotation_set_id "
    "LEFT JOIN cut_photo_member m ON m.photo_id = p.id AND m.accession = a.protein_accession "
    "ORDER BY a.id"
)


class _Store:
    """Two photos, committed and then put as the migration leaves them.

    In cut order: 194, a member of every kind of key on both review states, which a
    job fills first, then 211.
    """

    def __init__(self, url: str) -> None:
        self.url = url
        self.factory = build_session_factory(url)
        with self.factory() as session:
            first, self.config = _photo_with_every_key(session, cut=194)
            second, _config = _photo(session, cut=211, members_and_rows=EDGE_MEMBERS)
            self.sets = (first.annotation_set_id, second.annotation_set_id)
            session.commit()
        self.engine: Engine = create_engine(url, future=True)
        with self.engine.begin() as conn:
            for statement in _AS_MIGRATED:
                conn.execute(text(statement))

    def run(self, **payload: Any) -> tuple[dict[str, Any], _Events]:
        events = _Events()
        with self.factory() as session:
            result = StoreEvidenceChannelsOperation().execute(session, payload, emit=events)
        return result.result, events

    def queue(self, **payload: Any) -> uuid.UUID:
        """A job of the operation, QUEUED with ``payload`` as ``POST /jobs`` leaves it."""
        job_id = uuid.uuid4()
        with self.factory() as session:
            session.add(
                Job(
                    id=job_id,
                    operation=StoreEvidenceChannelsOperation.name,
                    queue_name=queues.JOBS,
                    payload=payload,
                )
            )
            session.commit()
        return job_id

    def work(self, job_id: uuid.UUID) -> None:
        """Run the job as a worker of its queue does: claimed, executed, closed."""
        (spec,) = [spec for build, spec in CATALOG if build is StoreEvidenceChannelsOperation]
        registry = OperationRegistry()
        registry.register(StoreEvidenceChannelsOperation(), spec)
        BaseWorker(self.factory, registry, WorkerConfig(worker_name="test")).handle_job(job_id)

    def job(self, job_id: uuid.UUID) -> tuple[JobStatus, list[tuple[str, dict[str, Any]]]]:
        """The job's status, and its events in the order they were written."""
        with self.factory() as session:
            job = session.get(Job, job_id)
            assert job is not None
            events = session.execute(
                select(JobEvent.event, JobEvent.fields)
                .where(JobEvent.job_id == job_id)
                .order_by(JobEvent.id)
            ).all()
            return job.status, [(event, dict(fields or {})) for event, fields in events]

    def rows(self) -> list[tuple[Any, ...]]:
        with self.engine.connect() as conn:
            return [tuple(row) for row in conn.execute(_STORED_AND_COMPUTED)]

    def markers(self) -> dict[uuid.UUID, tuple[Any, Any]]:
        with self.engine.connect() as conn:
            found = conn.execute(
                text(
                    "SELECT annotation_set_id, evidence_channels_stored_through, "
                    "evidence_channels_stored_at IS NOT NULL FROM cut_photo"
                )
            )
            return {row[0]: (row[1], row[2]) for row in found}

    def span(self, annotation_set_id: uuid.UUID) -> tuple[int, int]:
        with self.engine.connect() as conn:
            low, high = conn.execute(
                text(
                    "SELECT min(id), max(id) FROM protein_go_annotation "
                    "WHERE annotation_set_id = :set"
                ),
                {"set": annotation_set_id},
            ).one()
        return int(low), int(high)

    def check_validated(self) -> bool | None:
        with self.engine.connect() as conn:
            return conn.execute(backfill._CHECK_STATE, {"name": backfill.CHECK_NAME}).scalar()

    def index(self) -> str:
        with self.engine.connect() as conn:
            return backfill._index_state(conn)

    def admitted(self, policy: DonorPolicy) -> tuple[Any, ...]:
        """What the readers admit from the first set: pool, aspects, donations."""
        with self.factory() as session:
            request = _PoolRequest(self.config, self.sets[0], policy)
            pool = [r[0] for r in _ReferenceMixin()._reference_pool_query(session, request).all()]
            accessions, go_maps = PredictGOTermsBatchOperation._collect_aspect_annotations(
                session, ["P", "F", "C"], self.sets[0], policy
            )
            loader = PredictGOTermsBatchOperation()._fetch_annotation_chunk(
                session, self.sets[0], sorted(pool), None, policy
            )
            return pool, accessions, go_maps, sorted(loader, key=str)


@pytest.fixture()
def store(postgres_url: str) -> Iterator[_Store]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    engine.dispose()
    built = _Store(postgres_url)
    yield built
    built.engine.dispose()
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    engine.dispose()


def _batches_for(store: _Store, ids_per_batch: int) -> int:
    total = 0
    for annotation_set in store.sets:
        low, high = store.span(annotation_set)
        total += -(-(high - low + 1) // ids_per_batch)
    return total


def test_it_fills_every_set_in_batches_then_validates_and_indexes(store: _Store) -> None:
    assert store.check_validated() is False and store.index() == "absent"
    assert all(stored is None for _id, stored, _computed in store.rows())

    result, events = store.run(ids_per_batch=7)

    rows = store.rows()
    assert rows and all(stored == computed for _id, stored, computed in rows)
    assert result["rows_given_a_channel"] == sum(1 for _id, stored, _c in rows if stored)
    assert result["batches"] == len(events.named("progress")) == _batches_for(store, 7)
    assert result["sets_completed"] == 2 and result["sets_left"] == 0
    for annotation_set in store.sets:
        assert store.markers()[annotation_set] == (store.span(annotation_set)[1], True)
    assert (result["check"], result["index"]) == ("validated", "built")
    assert store.check_validated() is True and store.index() == "valid"
    assert len(events.named("set_complete")) == 2
    assert len(events.named("check_validated")) == len(events.named("index_built")) == 1


#: The donor policies the readers are compared under, on a set filled to the half.
_POLICIES: tuple[dict[str, Any], ...] = (
    {"evidence_channels": ["truth"]},
    {"evidence_channels": RECIPE},
    {"evidence_channels": [*RECIPE, "signature_electronic"]},
)


def test_a_bounded_job_stops_and_the_next_resumes_where_it_stopped(store: _Store) -> None:
    """The readers admit the same rows from the set filled to the half and from it whole."""
    result, _events = store.run(ids_per_batch=5, batches_per_job=2)

    low, high = store.span(store.sets[0])
    assert result["batches"] == 2 and result["sets_left"] == 2
    assert store.markers()[store.sets[0]] == (low + 9, False), "the cursor at its last batch"
    assert "check" not in result, "nothing is validated while a set is left"
    stored = [row for row in store.rows() if row[1] is not None]
    assert stored and all(row[0] <= low + 9 for row in stored) and high > low + 9
    half = [store.admitted(DonorPolicy(**policy)) for policy in _POLICIES]
    assert all(admitted[0] for admitted in half), "the comparison is empty"

    result, _events = store.run(ids_per_batch=5)

    assert result["sets_left"] == 0 and result["index"] == "built"
    assert all(s == c for _id, s, c in store.rows())
    whole = [store.admitted(DonorPolicy(**policy)) for policy in _POLICIES]
    assert whole == half


def test_a_job_stopped_by_an_error_resumes_after_its_last_committed_batch(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = {"n": 0}
    real = backfill.store_channel_range

    def failing(*args: Any, **kwargs: Any) -> int:
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("the worker went away")
        return real(*args, **kwargs)

    monkeypatch.setattr(backfill, "store_channel_range", failing)
    with pytest.raises(RuntimeError, match="went away"):
        store.run(ids_per_batch=4)
    low, _high = store.span(store.sets[0])
    assert store.markers()[store.sets[0]] == (low + 7, False), "two batches committed"
    monkeypatch.setattr(backfill, "store_channel_range", real)

    result, _events = store.run(ids_per_batch=4)

    assert result["sets_left"] == 0
    assert all(s == c for _id, s, c in store.rows())


def test_a_second_run_writes_nothing_and_builds_nothing_again(store: _Store) -> None:
    store.run(ids_per_batch=6)
    rows = store.rows()

    result, events = store.run(ids_per_batch=6)

    assert store.rows() == rows
    assert result.get("batches", 0) == 0 and result.get("rows_given_a_channel", 0) == 0
    assert (result["check"], result["index"]) == ("valid", "valid")
    assert not events.named("check_validated") and not events.named("index_built")


@pytest.mark.parametrize(
    ("left_behind", "why"),
    [
        # A concurrent build that failed (duplicates under UNIQUE) leaves its index INVALID.
        (
            f"CREATE UNIQUE INDEX CONCURRENTLY {INDEX_NAME} ON protein_go_annotation "
            "(annotation_set_id)",
            "invalid",
        ),
        (
            f"CREATE INDEX {INDEX_NAME} ON protein_go_annotation (evidence_channel)",
            "another definition",
        ),
    ],
    ids=["invalid", "another definition"],
)
def test_an_index_that_is_not_the_one_is_dropped_and_built_again(
    store: _Store, left_behind: str, why: str
) -> None:
    store.run(ids_per_batch=50)
    with store.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f"DROP INDEX {INDEX_NAME}"))
        try:
            conn.execute(text(left_behind))
        except Exception:  # the failed concurrent build, which leaves its index behind
            pass
    assert store.index() == why

    result, events = store.run(ids_per_batch=50)

    assert result["index"] == "built" and store.index() == "valid"
    assert [f["why"] for f in events.named("index_dropped")] == [why]


def test_a_set_no_photo_loaded_is_refused(store: _Store) -> None:
    with pytest.raises(ValueError, match="loaded by no cut photo"):
        store.run(annotation_set_id=str(uuid.uuid4()))


def test_one_named_set_is_filled_alone_and_the_index_waits_for_the_others(
    store: _Store,
) -> None:
    result, _events = store.run(annotation_set_id=str(store.sets[1]), ids_per_batch=10)

    assert result["sets_completed"] == 1 and result["sets_left"] == 1
    assert store.markers()[store.sets[1]][1] is True and store.markers()[store.sets[0]][1] is False
    assert store.index() == "absent" and store.check_validated() is False


# A person's cancellation ------------------------------------------------------------


def _cancel_in_batch(
    store: _Store, job_id: uuid.UUID, batch: int, monkeypatch: pytest.MonkeyPatch
) -> list[int]:
    """Cancel the job, as ``POST /jobs/{id}/cancel`` does, while batch ``batch`` is in flight.

    Returns the batches the job starts, numbered from 1, filled as it runs.
    """
    started: list[int] = []
    real = backfill.store_channel_range

    def in_flight(*args: Any, **kwargs: Any) -> int:
        started.append(len(started) + 1)
        if len(started) == batch:
            cancel_job(job_id, store.factory)
        return real(*args, **kwargs)

    monkeypatch.setattr(backfill, "store_channel_range", in_flight)
    return started


def test_a_job_cancelled_between_batches_stops_at_its_last_committed_batch(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cancellation lands while the second batch is in flight, and a worker runs the job.

    That batch commits and no other starts; the job stays CANCELLED, with nothing
    validated or built, and the next job resumes at the cursor.
    """
    job_id = store.queue(ids_per_batch=4)
    started = _cancel_in_batch(store, job_id, 2, monkeypatch)

    store.work(job_id)

    low, high = store.span(store.sets[0])
    assert started == [1, 2], "no batch starts after the cancellation"
    assert store.markers()[store.sets[0]] == (low + 7, False), "the cursor at the batch in flight"
    assert store.markers()[store.sets[1]] == (None, False)
    stored = [row for row in store.rows() if row[1] is not None]
    assert stored and all(row[0] <= low + 7 and row[1] == row[2] for row in stored)
    assert high > low + 7
    assert store.check_validated() is False and store.index() == "absent"
    status, events = store.job(job_id)
    assert status == JobStatus.CANCELLED
    (done,) = [fields for event, fields in events if event == "store_evidence_channels.done"]
    assert done["cancelled"] is True and done["batches"] == 2 and done["sets_left"] == 2
    assert "check" not in done and "index" not in done
    assert "job.succeeded" not in [event for event, _fields in events]
    monkeypatch.undo()

    result, _events = store.run(ids_per_batch=4)

    assert result["sets_left"] == 0 and result["index"] == "built"
    assert all(s == c for _id, s, c in store.rows())


def test_a_job_cancelled_in_its_last_batch_validates_nothing_and_builds_nothing(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = store.queue()
    _cancel_in_batch(store, job_id, _batches_for(store, 6), monkeypatch)

    result, _events = store.run(_job_id=str(job_id), ids_per_batch=6)

    assert result["cancelled"] is True and result["sets_left"] == 0
    assert all(s == c for _id, s, c in store.rows()), "the last batch committed"
    assert "check" not in result and "index" not in result
    assert store.check_validated() is False and store.index() == "absent"


def test_a_job_cancelled_while_its_check_is_validated_builds_no_index(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_id = store.queue()
    real = backfill._while_it_runs

    def cancelled_while_validating(engine: Engine, statement: str, *args: Any, **k: Any) -> None:
        if statement == backfill._VALIDATE:
            cancel_job(job_id, store.factory)
        real(engine, statement, *args, **k)

    monkeypatch.setattr(backfill, "_while_it_runs", cancelled_while_validating)

    result, events = store.run(_job_id=str(job_id), ids_per_batch=50)

    assert (result["check"], result["index"], result["cancelled"]) == ("validated", "absent", True)
    assert store.check_validated() is True and store.index() == "absent"
    assert not events.named("index_built")
