"""Run a method from its pinned bundle through the runtime image, and hand its predictions over.

ADR-D70, decision 7: ``run_lab_method`` (ADR-D53) generalised to ``run_method``. A method
fitted natively is applied by the runtime image of the revision the platform runs,
``protea-method-runtime:<revision>``, whose ``predict`` verb reads the method's bundle
(:mod:`protea.core.method_runtime`). This operation makes that run a platform job:

* **the payload** names a method (``method_id``) and what it is asked about: a window
  (``evaluation_set_id``), whose declared targets are the queries (without a declared
  set, the proteins its truth scores, as a native writer reads them), or a query set
  (``query_set_id``), whose entries are;
* **the method's identity is its spec** (:func:`check_arm`): its row must be of runtime
  ``container`` with one pin of role ``bundle``, and on a window everything it declares
  (its instance cut, its training windows, its dated pins, the bundle's weights row
  among them) must end by the window's t0, which is how the evaluator certifies a
  method. The name-derived ``ingested-method`` configuration of
  ``register_ingested_method`` stays for external references only;
* **the image** is the runtime image of this worker's revision: the node must hold it
  under its tag, and its id and digest are read there and recorded. Its ``describe``
  document for the method gives the **resources**: the device (a method on the
  processor gets no card and does not ask the card's guards), the memory ceiling, and
  on the card the free memory the run waits for;
* **the bundle** is the method's ``bundle`` pin: its weights row (kind
  ``method_bundle``) names the compartment, and the bundle is synced from the store into
  ``operation.method_bundle_root/<bundle sha256>`` on the node when it is absent (into a
  hidden folder beside it, verified, then renamed, so a folder under its root's name is
  always whole), verified against its record when present, and mounted read only;
* **the queries** are written by the platform: one FASTA record per protein, sorted by
  accession, with its sequence at the window's opening cut (a query set's entries'
  own sequences). A target without a sequence at the cut is a query with an empty
  sequence, which a method that reads residues gives no row and one that reads
  accessions (term frequency, own annotations) does, as their native operations do;
* **the record** the image writes beside its TSV must state the method's code, the
  instance release, the query file's sha256, the TSV's sha256, the bundle's root and
  the method id, each equal to what the platform gave or measured. A run that leaves
  no record, or one that disagrees, is not evidence of what ran and reaches no
  ingestion;
* **the outputs** are stored under ``methods/<family>/<code>/<method_id>/runs/<query
  sha256>/``: the query file, and the TSV, the record and the container's log under
  names that carry their own sha256 (the log on failure too);
* **the ingestion** is an ``ingest_method_predictions`` child on
  ``protea.methods.write``: the set names the method (``prediction_set.method_id``), and
  its receipt, the producer's record, names the image digest, the bundle root and the
  method id, so an image-run set says which image ran which bundle for which method.

THE OLD NAME. ``run_lab_method`` is an alias of this operation in the registry
(:data:`ALIASES`), so a job stored under it still resolves on every page and in every
guard. Its payload, ADR-D53's laboratory contract (``--cut``, an image pinned by id, a
bundle path), is refused with the payload this operation reads named: a laboratory
image that follows the interface is run as a method of its own.

WHY A JOB AND NOT AN OPERATION MESSAGE. A run can take hours. ``OperationConsumer``
executes on the AMQP thread and acknowledges at the end, so a message that runs for
hours starves the connection's heartbeat and the redelivery runs the container again. A
job runs through ``QueueConsumer``, which keeps the connection and the job's lease
alive, and the operation emits an event every ten minutes while the container runs and
while its output is stored, so the reaper's stall rule never reads a long step as death.

WHY THE CARD IS CHECKED, NOT LOCKED. The node has one card, which the embedding and
residue passes use too. A method on the card asks the job table first
(``_card_guard``): while another operation holds the card it raises
``RetryLaterError`` and comes back later; then it reads the card's free memory, which
also sees a process the job table does not know. The passes ask the same guard, and
count every ``run_method`` job as holding the card.

It trains nothing, and mounts nothing a payload names: the bundle's folder is derived
from its sha256 inside the node's ``operation.method_bundle_root``, and no run starts on
a node that sets no root. The scratch folder is the node's
``operation.method_scratch_dir``. The contract is :doc:`/architecture/method-interface`.
Events: ``run_method.syncing`` and ``run_method.storing`` every ten minutes while those
last, ``run_method.bundle``, ``run_method.queries``, ``run_method.running``,
``run_method.container_log``, ``run_method.stored`` and ``run_method.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``method_id``
     - The method to run: of runtime ``container``, with one ``bundle`` pin.
   * - ``evaluation_set_id`` or ``query_set_id``
     - Exactly one: the window whose targets are the queries, or the query set whose
       entries are.
   * - ``timeout_hours``
     - Wall-clock limit of the container (default 12, at most 72).

.. rubric:: Result fields

The run's facts (``job_id``, ``node``, ``image``, ``image_id``, ``image_digest``,
``bundle_sha256``, ``bundle_fetched``, ``resources``, ``queries``,
``queries_without_sequence``, ``queries_uri``, ``provenance_key``,
``container_log_key``, ``seconds``), and ``predictions_uri``, ``predictions_sha256``,
``method_id`` and ``ingest_job_id``.
"""

from __future__ import annotations

import dataclasses
import tempfile
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import queues
from protea.core._evaluation_leakage import frame_of, refuse_uncertifiable_method
from protea.core.contracts.operation import (
    EmitFn,
    OperationResult,
    ProteaPayload,
    RetryLaterError,
)
from protea.core.file_stage import file_sha256
from protea.core.host import compute_host
from protea.core.method_runtime.bundle import LINES_FILE
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_write import artifact_store, window_targets
from protea.core.operations import _card_guard
from protea.core.operations import _method_node as node
from protea.core.operations._method_node import (
    HEARTBEAT_SECONDS,
    QUERY_FILE,
    ContainerRun,
    ImageOnNode,
    Resources,
    RunOutputs,
    beating,
    scratch_root,
)
from protea.core.operations.predict_go_terms._photo_sequences import photo_sequences
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.job import Job, JobEvent
from protea.infrastructure.orm.models.method.method import Method, MethodPin
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence

#: The job queue the node with the card consumes for method runs.
NODE_QUEUE = queues.METHODS
#: Where the server ingests a method's predictions (a job queue).
INGEST_QUEUE = queues.METHODS_WRITE
#: The old names this operation answers to, for the jobs stored under them.
ALIASES: Mapping[str, str] = {"run_lab_method": "run_method"}
#: Seconds before a job that found the card busy is tried again.
CARD_BUSY_RETRY_SECONDS = 600
#: The role of the pin that names a method's bundle, and the kind of its weights row.
BUNDLE_ROLE = "bundle"
BUNDLE_KIND = "method_bundle"

#: The fields of ADR-D53's laboratory payload, which this operation refuses by name.
LAB_FIELDS: frozenset[str] = frozenset(
    {"method_name", "image", "image_id", "bundle_path", "bundle_mount", "cut"}
)


def _uuid(value: Any) -> str:
    return str(uuid.UUID(str(value)))


class RunMethodPayload(ProteaPayload, frozen=True):
    """The method, and what it is asked about: a window or a query set."""

    method_id: str
    evaluation_set_id: str | None = None
    query_set_id: str | None = None
    timeout_hours: float = Field(default=12.0, gt=0, le=72)

    @field_validator("method_id", "evaluation_set_id", "query_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str | None:
        return None if v is None else _uuid(v)

    @model_validator(mode="after")
    def one_population(self) -> RunMethodPayload:
        if (self.evaluation_set_id is None) == (self.query_set_id is None):
            raise ValueError(
                "name what the method is asked about once: a window (evaluation_set_id) or a "
                "query set (query_set_id)"
            )
        return self


def refuse_lab_payload(payload: Mapping[str, Any]) -> None:
    """Refuse ADR-D53's laboratory payload, which a job stored as run_lab_method carries."""
    found = sorted(LAB_FIELDS & set(payload))
    if found and "method_id" not in payload:
        raise ValueError(
            f"this job carries run_lab_method's laboratory payload ({', '.join(found)}): the "
            "lab contract (--cut, an image pinned by id, a bundle path) is retired (ADR-D70). "
            "run_method runs a method from its pinned bundle through the runtime image; its "
            "payload names method_id and a window (evaluation_set_id) or a query set "
            "(query_set_id)"
        )


@dataclass(frozen=True)
class Arm:
    """What a run reads and where its set goes: the method, its photo, its queries' source."""

    method: Method
    pin: MethodPin
    photo: CutPhoto
    window: EvaluationSet | None
    query_set: QuerySet | None
    annotation_set_id: uuid.UUID
    ontology_snapshot_id: uuid.UUID


def bundle_pin(method: Method) -> MethodPin:
    """The method's one ``bundle`` pin, refused when it has none or several."""
    pins = [pin for pin in method.pins if pin.role == BUNDLE_ROLE]
    if len(pins) != 1:
        raise BundleRefused(
            f"method {method.short_name} has {len(pins)} pins of role {BUNDLE_ROLE!r}; an "
            "image-run method pins exactly one bundle (build_method_bundle writes it)"
        )
    return pins[0]


def check_arm(session: Session, method: Method, window: EvaluationSet | None) -> MethodPin:
    """Refuse a run the evaluator could not score, from the method's own spec; its bundle pin.

    The method must run in the image (runtime ``container``) from one bundle, and on a
    window everything the method declares must end by the window's t0, read as the
    evaluator reads it (``refuse_uncertifiable_method``): its instance cut, its
    training windows, and every dated reference of its pins.
    """
    if method.runtime != "container":
        raise ValueError(
            f"method {method.short_name} runs {method.runtime}; run_method runs a method of "
            "runtime container from its pinned bundle"
        )
    pin = bundle_pin(method)
    if window is not None:
        refuse_uncertifiable_method(session, method.id, frame_of(session, window))
    return pin


def _photo_at(session: Session, method: Method) -> CutPhoto:
    """The full photo of the method's instance cut, for a run on a query set."""
    photos = (
        session.execute(
            select(CutPhoto).where(
                CutPhoto.cut_release == method.instance_release,
                CutPhoto.ontology_snapshot_id == method.ontology_snapshot_id,
                CutPhoto.kind == "full",
            )
        )
        .scalars()
        .all()
    )
    if len(photos) != 1:
        raise ValueError(
            f"{len(photos)} full photos are loaded at cut {method.instance_release} on the "
            f"method's snapshot; a query set's predictions are read against the one photo of "
            "the method's instance"
        )
    return photos[0]


def resolve_arm(session: Session, p: RunMethodPayload) -> Arm:
    """The method, its photo and the population, checked before anything is spent."""
    method = session.get(Method, uuid.UUID(p.method_id))
    if method is None:
        raise ValueError(f"method {p.method_id} not found")
    window = None
    if p.evaluation_set_id is not None:
        window = session.get(EvaluationSet, uuid.UUID(p.evaluation_set_id))
        if window is None:
            raise ValueError(f"evaluation set {p.evaluation_set_id} not found")
    pin = check_arm(session, method, window)
    if window is not None:
        photo = session.execute(
            select(CutPhoto).where(
                CutPhoto.annotation_set_id == window.old_annotation_set_id,
                CutPhoto.kind == "full",
            )
        ).scalar_one_or_none()
        if photo is None:
            raise ValueError(f"window {window.id} does not open on a loaded full photo")
        return Arm(
            method, pin, photo, window, None, photo.annotation_set_id, window.pivot_snapshot_id
        )
    query_set = session.get(QuerySet, uuid.UUID(str(p.query_set_id)))
    if query_set is None:
        raise ValueError(f"query set {p.query_set_id} not found")
    photo = _photo_at(session, method)
    return Arm(
        method, pin, photo, None, query_set, photo.annotation_set_id, method.ontology_snapshot_id
    )


@dataclass(frozen=True)
class Queries:
    """The query file's records, and how the set names the proteins asked about."""

    records: list[tuple[str, str]]
    population: dict[str, Any]

    @property
    def without_sequence(self) -> int:
        return sum(1 for _, sequence in self.records if not sequence)


def queries_of(session: Session, arm: Arm) -> Queries:
    """The proteins asked about with their sequences, and the population's spelling."""
    if arm.window is not None:
        targets, declared = window_targets(session, arm.window)
        sequences = photo_sequences(session, arm.photo.id, targets)
        records = [(a, sequences[a][1] if a in sequences else "") for a in sorted(targets)]
        if declared is not None:
            population: dict[str, Any] = {"query_set_id": str(declared.query_set_id)}
        else:
            population = {"query_accessions": sorted(targets)}
        return Queries(records, population)
    assert arm.query_set is not None
    rows = session.execute(
        select(QuerySetEntry.accession, Sequence.sequence)
        .join(Sequence, Sequence.id == QuerySetEntry.sequence_id)
        .where(QuerySetEntry.query_set_id == arm.query_set.id)
        .order_by(QuerySetEntry.accession)
    ).all()
    if not rows:
        raise ValueError(f"query set {arm.query_set.id} has no entries")
    return Queries(
        [(str(a), str(s or "")) for a, s in rows], {"query_set_id": str(arm.query_set.id)}
    )


def write_queries(path: Path, records: list[tuple[str, str]]) -> str:
    """The query FASTA (one line per sequence, none for an empty one); returns its sha256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="ascii", newline="\n") as handle:
        for accession, sequence in records:
            handle.write(f">{accession}\n" + (f"{sequence}\n" if sequence else ""))
    return file_sha256(path)


def bundle_weights(session: Session, pin: MethodPin) -> ModelWeights:
    """The weights row the bundle pin names, refused unless it registers that bundle."""
    rows = [ref.partition(":")[2] for ref in pin.refs or () if ref.startswith("model_weights:")]
    if len(rows) != 1:
        raise BundleRefused(f"the bundle pin {pin.sha256[:12]} names {len(rows)} weights rows")
    weights = session.get(ModelWeights, uuid.UUID(rows[0]))
    if weights is None or weights.kind != BUNDLE_KIND or weights.sha256 != pin.sha256:
        raise BundleRefused(
            f"the bundle pin {pin.sha256[:12]} names weights {rows[0]}, which is not a "
            f"{BUNDLE_KIND} row with that root"
        )
    if not weights.uri.endswith(f"/{LINES_FILE}"):
        raise BundleRefused(f"the bundle's weights row keys {weights.uri}, not a compartment's")
    return weights


def runs_prefix(method: Method, query_sha256: str) -> str:
    """Where a run's files are stored: ``methods/<family>/<code>/<method_id>/runs/<query sha>``."""
    return f"methods/{method.family}/{method.code}/{method.id}/runs/{query_sha256}"


def stated(record: Mapping[str, Any]) -> dict[str, Any]:
    """The facts the image's record must state, read from the contract's layout."""
    query = record.get("query_file")
    written = record.get("predictions")
    return {
        "name": record.get("name"),
        "cut": record.get("cut"),
        "query file sha256": query[1] if isinstance(query, list) and len(query) == 2 else None,
        "predictions sha256": written.get("sha256") if isinstance(written, dict) else None,
        "bundle sha256": record.get("bundle_sha256"),
        "method id": record.get("method_id"),
    }


def check_provenance(measured: Mapping[str, Any], out: RunOutputs) -> None:
    """The image's record must state what it ran on and wrote, and agree with the platform."""
    facts = stated(out.provenance)
    missing = [fact for fact, value in facts.items() if value is None]
    if missing:
        raise ValueError(
            f"the method's record does not state its {', '.join(missing)}, and the record is "
            "the evidence of what ran"
        )
    wrong = [f"{fact} {facts[fact]!r}, the platform has {want!r}"
             for fact, want in measured.items() if facts[fact] != want]  # fmt: skip
    if wrong:
        raise ValueError(f"the method's record disagrees with the platform: {'; '.join(wrong)}")


def ingest_payload(
    arm: Arm, out: RunOutputs, queries: Queries, image: ImageOnNode, run: dict[str, Any]
) -> dict[str, Any]:
    """The child job's payload: the stored TSV, the method, the population and the receipt."""
    payload: dict[str, Any] = {
        "predictions_uri": out.predictions_key,
        "predictions_sha256": out.predictions_sha256,
        "method_id": str(arm.method.id),
        "annotation_set_id": str(arm.annotation_set_id),
        "ontology_snapshot_id": str(arm.ontology_snapshot_id),
        # The receipt: the image's record of the run, which names the bundle's root and
        # the method, with the digest of the image that wrote it.
        "method": {**out.provenance, "image_digest": image.digest},
        "method_run": run,
        **queries.population,
    }
    if arm.window is not None:
        payload["evaluation_set_id"] = str(arm.window.id)
    return payload


def enqueue_ingest(
    session: Session, payload: dict[str, Any], parent: uuid.UUID | None, method: str
) -> uuid.UUID:
    """Create the ingestion job as a child of the run; the worker publishes it after the commit."""
    child = Job(
        id=uuid.uuid4(),
        operation="ingest_method_predictions",
        queue_name=INGEST_QUEUE,
        payload=payload,
        parent_job_id=parent,
        description=f"ingest {method} from run_method",
    )
    session.add(child)
    session.flush()
    fields = {"operation": "ingest_method_predictions", "queue": INGEST_QUEUE}
    fields |= {"trigger": "run_method", "parent_job_id": str(parent) if parent else None}
    session.add(JobEvent(job_id=child.id, event="job.created", fields=fields))
    return child.id


def wait_for_the_card(session: Session, job_id: str | None, resources: Resources) -> None:
    """On the card, wait while another operation holds it or it lacks the memory declared."""
    if not resources.on_card:
        return
    holder = _card_guard.card_busy(session, uuid.UUID(job_id) if job_id else None)
    if holder is not None:
        raise RetryLaterError(f"the card is busy: {holder}", delay_seconds=CARD_BUSY_RETRY_SECONDS)
    free, wanted = node.free_card_mib(), resources.min_free_card_mib or 0
    if free < wanted:
        raise RetryLaterError(
            f"the card has {free} MiB free and the method declares {wanted}",
            delay_seconds=CARD_BUSY_RETRY_SECONDS,
        )


@dataclass(frozen=True)
class Prepared:
    """Everything a run needs before its container starts."""

    arm: Arm
    image: ImageOnNode
    run: ContainerRun
    queries: Queries
    fetched: bool


class RunMethodOperation:
    """Run a method from its pinned bundle through the runtime image and enqueue its ingestion."""

    name = "run_method"
    description = (
        "Run a method from its pinned bundle through the runtime image of this revision "
        "(ADR-D70): the bundle synced by its sha256 and verified, the queries of a window or a "
        "query set written by the platform, the resources the image declares, no network; store "
        "its predictions and their record, and enqueue their ingestion under the method."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        pl = payload or {}
        if "method_id" not in pl:
            return f"{pl.get('method_name', '?')} at cut {pl.get('cut', '?')} (lab contract)"
        where = pl.get("evaluation_set_id") or pl.get("query_set_id") or "?"
        return f"method {str(pl['method_id'])[:8]} on {str(where)[:8]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        job_id = payload.get("_job_id")
        given = contract_payload(payload)
        refuse_lab_payload(given)
        p = RunMethodPayload.model_validate(given)
        arm = resolve_arm(session, p)
        image = node.image_on_node(node.runtime_image())
        document = node.image_describe(image.image_id, arm.method.code)
        resources = node.resources_of(document, arm.method.code)
        name = f"protea-method-{job_id or uuid.uuid4().hex[:12]}"
        node.clear_previous_attempt(name)
        wait_for_the_card(session, job_id, resources)
        store = artifact_store()
        root = node.checked_root(node.bundle_root())
        weights = bundle_weights(session, arm.pin)
        with beating(emit, "run_method.syncing", HEARTBEAT_SECONDS):
            folder, fetched = node.synced_bundle(store, weights, root)
        emit(
            "run_method.bundle",
            arm.pin.sha256[:12],
            {"bundle_sha256": arm.pin.sha256, "folder": str(folder), "fetched": fetched},
            "info",
        )
        run = ContainerRun(image.image_id, folder, str(arm.method.id), resources, p.timeout_hours)
        prepared = Prepared(arm, image, run, queries_of(session, arm), fetched)
        started = time.monotonic()
        out, prefix, query_sha = self._run(store, prepared, name, emit)
        check_provenance(
            {
                "name": arm.method.code,
                "cut": arm.method.instance_release,
                "query file sha256": query_sha,
                "predictions sha256": out.predictions_sha256,
                "bundle sha256": arm.pin.sha256,
                "method id": str(arm.method.id),
            },
            out,
        )
        facts = self._facts(prepared, out, prefix, job_id, round(time.monotonic() - started))
        parent = uuid.UUID(job_id) if job_id else None
        child = enqueue_ingest(
            session,
            ingest_payload(arm, out, prepared.queries, image, facts),
            parent,
            arm.method.short_name,
        )
        result = {**facts, "predictions_uri": out.predictions_key, "ingest_job_id": str(child)}
        result |= {"predictions_sha256": out.predictions_sha256, "method_id": str(arm.method.id)}
        emit("run_method.done", f"ingestion enqueued as {child}", result, "info")
        return OperationResult(result=result, publish_after_commit=[(INGEST_QUEUE, child)])

    @staticmethod
    def _run(
        store: Any, prepared: Prepared, name: str, emit: EmitFn
    ) -> tuple[RunOutputs, str, str]:
        """Write the queries, run the container and store what it wrote, in a scratch folder."""
        with tempfile.TemporaryDirectory(prefix="protea-method-", dir=scratch_root()) as scratch:
            work = Path(scratch)
            (work / "out").mkdir()
            query_sha = write_queries(work / "in" / QUERY_FILE, prepared.queries.records)
            prefix = runs_prefix(prepared.arm.method, query_sha)
            store.put(f"{prefix}/{QUERY_FILE}", work / "in" / QUERY_FILE)
            fields = {
                "queries": len(prepared.queries.records),
                "without_sequence": prepared.queries.without_sequence,
                "query_sha256": query_sha,
                "scratch": scratch,
            }
            emit("run_method.queries", f"{fields['queries']} queries", fields, "info")
            try:
                node.run_container(prepared.run, work, name, emit)
            finally:
                log_key = node.keep_log(store, prefix, work / node.LOG_FILE, emit)
            with beating(emit, "run_method.storing", HEARTBEAT_SECONDS):
                out = node.store_outputs(store, prefix, work)
            emit("run_method.stored", None, {"predictions_uri": out.predictions_key}, "info")
            return dataclasses.replace(out, container_log_key=log_key), prefix, query_sha

    @staticmethod
    def _facts(
        prepared: Prepared, out: RunOutputs, prefix: str, job_id: str | None, seconds: int
    ) -> dict[str, Any]:
        """How the platform ran the image: what the set's receipt keeps beside its facts."""
        return {
            "job_id": job_id,
            "node": compute_host(),
            "image": prepared.image.tag,
            "image_id": prepared.image.image_id,
            "image_digest": prepared.image.digest,
            "bundle_sha256": prepared.arm.pin.sha256,
            "bundle_fetched": prepared.fetched,
            "resources": dataclasses.asdict(prepared.run.resources),
            "queries": len(prepared.queries.records),
            "queries_without_sequence": prepared.queries.without_sequence,
            "queries_uri": f"{prefix}/{QUERY_FILE}",
            "provenance_key": out.provenance_key,
            "container_log_key": out.container_log_key,
            "seconds": seconds,
        }


__all__ = [
    "ALIASES",
    "BUNDLE_ROLE",
    "HEARTBEAT_SECONDS",
    "INGEST_QUEUE",
    "NODE_QUEUE",
    "RunMethodOperation",
    "RunMethodPayload",
    "beating",
    "check_arm",
    "scratch_root",
]
