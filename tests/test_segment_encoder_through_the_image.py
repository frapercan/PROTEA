"""Rung 12b end to end on Postgres: the segment encoder's nearest donor through the image.

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227),
every member sequence gets a vector of an embedding configuration named as the segment
encoder's are (``jepa-segments/<sha256>``), once for each encoder declared at cut 211: the
one pretrained on the full UniRef50 sample and the one the route carries into its bundles.
The native arm runs as the ladder's stage S9b runs it: ``predict_go_terms``'s batch over the
window's targets (aspect by aspect, depth 30, the target's own accession out, every member
donating through the five recipe channels) and its write stage, then
``score_prediction_set`` at depth 1 with ``embedding_only``. Its image-run method is made
the way the ladder's driver makes one: ``export_bundle_inputs`` (naming the window, since
the arm's set names none), ``build_method_bundle``, ``run_method`` on the window and the
child ingestion; ``check_method_parity`` then holds the image-run set equal to the native
scored set on the window's targets.

The export runs as the platform runs it: a job on ``protea.training``, run by its queue's
worker, that checks the set and hands the reading to its stage on
``protea.predictions.batch``; the stage, run as that queue's consumer runs a message,
closes the job, whose result the ladder reads from its ``job.succeeded`` event.
"""

from __future__ import annotations

import hashlib
import json
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

import numpy as np
import pytest
from protea_contracts import PredictGOTermsPayload
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import disk_cache, method_write, queues
from protea.core.method_parity import compare_sets, side_of
from protea.core.method_runtime import segment_encoder
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.verbs import describe_document
from protea.core.operation_catalog import build_operation_registry
from protea.core.operations import _method_node as node
from protea.core.operations import build_method_bundle, export_bundle_inputs
from protea.core.operations import export_segment_encoder_inputs as stage
from protea.core.operations import ingest_method_predictions as ingest
from protea.core.operations import run_method as rm
from protea.core.operations.predict_go_terms import _batch_op_reference as reference
from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._receipt import run_receipt
from protea.core.operations.predict_go_terms._store import StorePredictionsOperation
from protea.core.operations.score_prediction_set import ScorePredictionSetOperation
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.scoring_config import ScoringConfig
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.queue import _failure_aggregation as aggregation
from protea.services._scoring_models import PRESET_CONFIGS
from protea.workers import base_worker
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import SEQUENCES, World, make_world

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
DIGEST = "sha256:" + "e" * 64
IMAGE_ID = "f" * 64
#: The encoders declared at cut 211, by what they are: each configuration's model name (the
#: weights' sha256, its first twelve characters declared) and its image-run code.
ENCODERS: dict[str, tuple[str, str]] = {
    "pretrained on the full sample": (
        "jepa-segments/6ef9e94010ae" + "1" * 52,
        "jepa-segments-6ef9e94010ae-211-every-member-recipe-container",
    ),
    "carried into the bundles": (
        "jepa-segments/e35a0d966b26" + "1" * 52,
        "jepa-segments-e35a0d966b26-211-every-member-recipe-container",
    ),
}
MODEL_NAME, CODE = ENCODERS["pretrained on the full sample"]
STAGE = export_bundle_inputs.SEGMENT_ENCODER_STAGE
TARGETS = ["T1", "T2", "T3"]
Published = list[tuple[str, dict[str, Any]]]
RECIPE_CHANNELS = [
    "truth",
    "curated",
    "phylogenetic",
    "orthology_electronic",
    "reviewed_field_electronic",
]


def _quiet(*_: Any, **__: Any) -> None:
    return None


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


def _local_predict(run: node.ContainerRun, work: Path, name: str) -> list[str]:
    """The image's predict verb, run by its entry point on the node's paths."""
    return [
        sys.executable, "-m", "protea.core.method_runtime", "predict",
        "--bundle", str(run.bundle),
        "--query_file", str(work / "in" / node.QUERY_FILE),
        "--output", str(work / "out" / node.PREDICTIONS_FILE),
        "--method_id", run.method_id,
    ]  # fmt: skip


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    built = make_world(pg, tmp_path)
    store = built.store
    monkeypatch.setattr(_TRUTH_STORE, lambda: store)
    for module in (export_bundle_inputs, stage, build_method_bundle, rm):
        monkeypatch.setattr(module, "artifact_store", lambda: store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    (tmp_path / "scratch").mkdir()
    (tmp_path / "bundles").mkdir()
    for module in (export_bundle_inputs, stage, build_method_bundle, rm, node):
        monkeypatch.setattr(module, "scratch_root", lambda: str(tmp_path / "scratch"))
    monkeypatch.setattr(node, "bundle_root", lambda: str(tmp_path / "bundles"))
    monkeypatch.setattr(node, "runtime_image", lambda: "protea-method-runtime:test")
    monkeypatch.setattr(node, "image_on_node", lambda tag: node.ImageOnNode(tag, IMAGE_ID, DIGEST))
    monkeypatch.setattr(node, "image_describe", lambda image, code: describe_document(code, None))
    monkeypatch.setattr(node, "clear_previous_attempt", lambda name: None)
    monkeypatch.setattr(node, "container_command", _local_predict)

    def fetched(path: str | None, uri: str | None) -> str:
        local = tmp_path / "ingested" / hashlib.sha256(str(uri).encode()).hexdigest()
        local.parent.mkdir(exist_ok=True)
        local.write_bytes(store.get(str(uri)))
        return str(local)

    monkeypatch.setattr(ingest, "resolve_encoder_artifact", fetched)
    return built


@pytest.fixture()
def published(monkeypatch: pytest.MonkeyPatch) -> Published:
    """What a worker publishes once its job's state is committed, kept here for the test."""
    sent: Published = []
    monkeypatch.setattr(
        base_worker, "publish_operation", lambda _url, queue, message: sent.append((queue, message))
    )
    return sent


def _vectors(pg: Session, model_name: str) -> EmbeddingConfig:
    """The encoder's configuration and a vector for every member sequence of the cut."""
    config = EmbeddingConfig(model_name=model_name, layer_indices=[])
    pg.add(config)
    pg.flush()
    rng = np.random.default_rng(5)
    ids = dict(pg.execute(select(Sequence.sequence_hash, Sequence.id)).all())
    for residues in sorted(set(SEQUENCES.values())):
        vector = rng.normal(size=segment_encoder.WIDTH).astype(np.float16).astype(float)
        md5 = hashlib.md5(residues.encode()).hexdigest()
        pg.add(
            SequenceEmbedding(
                sequence_id=ids[md5],
                embedding_config_id=config.id,
                embedding=list(vector),
                embedding_dim=segment_encoder.WIDTH,
            )
        )
    pg.commit()
    return config


def _native(pg: Session, world: World, tmp_path: Path, model_name: str = MODEL_NAME) -> uuid.UUID:
    """The native arm: the batch over the window's targets, its write, and its depth-1 reading."""
    config = _vectors(pg, model_name)
    fields: dict[str, Any] = {
        "embedding_config_id": str(config.id),
        "annotation_set_id": str(world.photo.annotation_set_id),
        "ontology_snapshot_id": str(world.photo.ontology_snapshot_id),
        "limit_per_entry": 30,
        "exclude_self_neighbour": True,
        "self_exclusion": "accession",
        "aspect_separated_knn": True,
        "donor_policy": {"evidence_channels": RECIPE_CHANNELS},
        "search_backend": "numpy",
        "metric": "cosine",
        "compute_alignments": False,
        "compute_taxonomy": False,
    }
    job_id = make_job(pg, "predict_go_terms")
    candidates = PredictionSet(
        embedding_config_id=config.id,
        annotation_set_id=world.photo.annotation_set_id,
        ontology_snapshot_id=world.photo.ontology_snapshot_id,
        limit_per_entry=30,
        meta=run_receipt(PredictGOTermsPayload(**fields, query_accessions=TARGETS), job_id),
    )
    pg.add(candidates)
    pg.flush()
    batch = {
        **fields,
        "prediction_set_id": str(candidates.id),
        "parent_job_id": str(job_id),
        "query_accessions": TARGETS,
    }
    with (
        patch.object(reference, "_REF_CACHE", {}),
        patch.object(disk_cache, "_DISK_CACHE_DIR", tmp_path / "pool"),
    ):
        result = PredictGOTermsBatchOperation().execute(pg, batch, emit=_quiet)
    for _queue, message in result.publish_operations:
        payload = json.loads(json.dumps(message["payload"], default=float))
        StorePredictionsOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    preset = next(p for p in PRESET_CONFIGS if p["name"] == "embedding_only")
    scoring = ScoringConfig(**{k: v for k, v in preset.items() if k != "description"})
    pg.add(scoring)
    pg.flush()
    scored = ScorePredictionSetOperation().execute(
        pg,
        {
            "prediction_set_id": str(candidates.id),
            "scoring_config_id": str(scoring.id),
            "max_k_position": 1,
            "_job_id": str(make_job(pg, "score_prediction_set")),
        },
        emit=_quiet,
    )
    pg.commit()
    return uuid.UUID(scored.result["prediction_set_id"])


def _posted(pg: Session, world: World, native: uuid.UUID, published: Published) -> uuid.UUID:
    """The export posted as the ladder posts it, run by the worker of its queue: it checks the
    set and waits for its stage on the batch's queue, one stage counted."""
    payload = {"prediction_set_id": str(native), "evaluation_set_id": str(world.window.id)}
    job = Job(
        operation="export_bundle_inputs",
        queue_name=queues.TRAINING,
        status=JobStatus.QUEUED,
        payload=payload,
    )
    pg.add(job)
    pg.commit()
    factory = sessionmaker(bind=pg.get_bind(), future=True)
    config = base_worker.WorkerConfig(worker_name="test")
    worker = base_worker.BaseWorker(factory, build_operation_registry(), config, amqp_url="amqp:")
    worker.handle_job(job.id)
    pg.expire_all()
    assert (job.status, job.progress_current, job.progress_total) == (JobStatus.RUNNING, 0, 1)
    ((queue, message),) = published
    assert (queue, message["operation"]) == (queues.PREDICTIONS_BATCH, STAGE)
    assert message["job_id"] == message["payload"]["parent_job_id"] == str(job.id)
    return job.id


def _staged(pg: Session, published: Published) -> None:
    """The stage run as the batch queue's consumer runs a message: the message as it crosses
    the broker, executed on a session of its own, then committed."""
    ((_queue, message),) = published
    crossed = json.loads(json.dumps(message))
    with sessionmaker(bind=pg.get_bind(), future=True)() as session:
        stage.ExportSegmentEncoderInputsOperation().execute(
            session, crossed["payload"], emit=_quiet
        )
        session.commit()
    pg.expire_all()


def _job_result(pg: Session, job_id: uuid.UUID) -> dict[str, Any]:
    """The job's result as the ladder reads it: its ``job.succeeded`` event's ``result``."""
    events = pg.execute(
        select(JobEvent.event, JobEvent.fields)
        .where(JobEvent.job_id == job_id)
        .order_by(JobEvent.id)
    ).all()
    (closing,) = [fields for event, fields in events if event == "job.succeeded"]
    assert closing["via"] == "last_batch_stored"
    return dict(closing["result"])


def _exported(pg: Session, world: World, native: uuid.UUID, published: Published) -> dict[str, Any]:
    """The export's result: posted, staged, and read from its closed job."""
    job_id = _posted(pg, world, native, published)
    _staged(pg, published)
    assert pg.get(Job, job_id).status == JobStatus.SUCCEEDED
    return _job_result(pg, job_id)


def _image(
    pg: Session, world: World, native: uuid.UUID, published: Published
) -> tuple[uuid.UUID, dict[str, Any]]:
    """Export (naming the window), build, run on the window and ingest; the method and the run."""
    exported = _exported(pg, world, native, published)
    built = build_method_bundle.BuildMethodBundleOperation().execute(
        pg, exported["payload"], emit=_quiet
    )
    pg.commit()
    method_id = uuid.UUID(built.result["method_id"])
    job_id = make_job(pg, "run_method")
    payload = {"method_id": str(method_id), "evaluation_set_id": str(world.window.id)}
    run = rm.RunMethodOperation().execute(pg, {**payload, "_job_id": str(job_id)}, emit=_quiet)
    pg.commit()
    child = pg.get(Job, uuid.UUID(run.result["ingest_job_id"]))
    ingested = ingest.IngestMethodPredictionsOperation().execute(pg, child.payload, emit=_quiet)
    pg.commit()
    return method_id, {**run.result, "set": uuid.UUID(ingested.result["prediction_set_id"])}


def test_the_stage_the_export_publishes_runs_on_the_batch_queue() -> None:
    """The export, a job on the training queue, publishes its stage to the batch's queue, whose
    worker reads the reference of a nearest-neighbour search whole."""
    specs = build_operation_registry().specs()
    assert stage.ExportSegmentEncoderInputsOperation.name == STAGE
    assert (specs[STAGE].kind, specs[STAGE].queue) == ("message_stage", queues.PREDICTIONS_BATCH)
    export = specs["export_bundle_inputs"]
    assert (export.kind, export.queue) == ("job", queues.TRAINING)
    assert export.publishes_to == (queues.PREDICTIONS_BATCH,)


@pytest.mark.integration
@pytest.mark.parametrize("encoder", sorted(ENCODERS))
def test_the_nearest_donor_through_the_image_equals_the_native_arm(
    pg: Session, world: World, tmp_path: Path, published: Published, encoder: str
) -> None:
    model_name, code = ENCODERS[encoder]
    native = _native(pg, world, tmp_path, model_name)
    assert pg.get(PredictionSet, native).method_id is None, "the native arm names no method"
    method_id, run = _image(pg, world, native, published)
    method = pg.get(Method, method_id)
    assert (method.code, method.runtime, method.family) == (code, "container", "world-model")
    report = compare_sets(pg, native, run["set"], proteins=TARGETS)
    assert report.equal, report.document()
    assert report.lines["native"] > 0 and report.sha256["native"] == report.sha256["image"]
    assert side_of(pg, native).method_code == code.removesuffix("-container")


@pytest.mark.integration
def test_the_export_of_an_arm_is_refused_outside_a_job(
    pg: Session, world: World, tmp_path: Path
) -> None:
    """Its stage closes the job that asked for it, so a call that names no job gets nothing."""
    native = _native(pg, world, tmp_path)
    with pytest.raises(BundleRefused, match="run the export as a job"):
        export_bundle_inputs.ExportBundleInputsOperation().execute(
            pg,
            {"prediction_set_id": str(native), "evaluation_set_id": str(world.window.id)},
            emit=_quiet,
        )


@pytest.mark.integration
def test_a_stage_that_fails_fails_its_export(
    pg: Session, world: World, tmp_path: Path, published: Published
) -> None:
    """A set changed between the job's check and the stage's read is refused by the stage, and
    the batch queue's consumer fails the job with it: one stage counted, one failed."""
    native = pg.get(PredictionSet, _native(pg, world, tmp_path))
    job_id = _posted(pg, world, native.id, published)
    native.meta = {
        **native.meta,
        "scoring": {**native.meta["scoring"], "formula": "evidence_weighted"},
    }
    pg.commit()
    with pytest.raises(BundleRefused, match="this revision reads a nearest-neighbour arm") as e:
        _staged(pg, published)
    factory = sessionmaker(bind=pg.get_bind(), future=True)
    aggregation.maybe_aggregate_parent_failure(
        job_id, e.value, session_factory=factory, make_raw_emit=lambda _job: _quiet
    )
    pg.expire_all()
    failed = pg.get(Job, job_id)
    assert (failed.status, failed.error_code) == (JobStatus.FAILED, "BundleRefused")


@pytest.mark.integration
def test_a_set_whose_reading_the_image_does_not_take_is_refused(
    pg: Session, world: World, tmp_path: Path
) -> None:
    native = pg.get(PredictionSet, _native(pg, world, tmp_path))
    native.meta = {
        **native.meta,
        "scoring": {**native.meta["scoring"], "formula": "evidence_weighted"},
    }
    pg.commit()
    with pytest.raises(ValueError, match="this revision reads a nearest-neighbour arm at depth 1"):
        export_bundle_inputs.ExportBundleInputsOperation().execute(
            pg,
            {"prediction_set_id": str(native.id), "evaluation_set_id": str(world.window.id)},
            emit=_quiet,
        )
