"""run_method end to end on Postgres: rungs 0, 1, 2a and 2b through the image equal their native sets.

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227 of
LAFA's frame, its homology table and self scores), each rung runs natively first; then
its image-run method is made the way the ladder's driver makes it:

1. ``export_bundle_inputs`` writes the native set's bundle inputs;
2. ``build_method_bundle`` packages them into a compartment and writes the method;
3. ``run_method`` runs the method on the window: the bundle is synced into the node's
   root by its sha256, the queries are written by the platform, and the image's
   ``predict`` verb runs as ``python -m protea.core.method_runtime predict`` on the
   node's paths (the image itself is not built here);
4. the child ``ingest_method_predictions`` writes the image-run set;
5. ``check_method_parity`` holds it equal to the native set, row by row in the
   contract's spelling, with the same window, corpus, snapshot and population, and the
   receipt naming the image digest, the bundle root and the method.

Besides: two runs write the same bytes; a run on a subset of the targets equals the
native set restricted to it; a job stored under the old name resolves; and a method of
the wrong runtime is refused before anything runs.
"""

from __future__ import annotations

import hashlib
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.api.routers.jobs import _operation_metadata
from protea.core import method_write
from protea.core.method_parity import compare_sets, side_of
from protea.core.method_runtime.verbs import describe_document
from protea.core.operation_catalog import build_operation_registry
from protea.core.operations import _method_node as node
from protea.core.operations import build_method_bundle, export_bundle_inputs
from protea.core.operations import ingest_method_predictions as ingest
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_method as rm
from protea.core.operations import run_own_annotations as own
from protea.core.operations import run_term_frequency as frequency
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import World, add_self_scores, make_world, md5

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
DIGEST = "sha256:" + "e" * 64
IMAGE_ID = "f" * 64

#: One native arm per rung, as the ladder's toy windows read them: the operation and its
#: payload but the window, and the code of its image-run method.
ARMS: dict[str, tuple[Any, dict[str, Any], str]] = {
    "rung-0": (
        frequency.RunTermFrequencyOperation,
        {"population": "reviewed_experimental", "variant": "lafa_direct"},
        "term-frequency-lafa-direct-container",
    ),
    "rung-1": (
        own.RunOwnAnnotationsOperation,
        {"evidence_channels": list(own.RECIPE_OWN_CHANNELS)},
        "own-annotations-recipe-channels-lafa-container",
    ),
    "rung-2a": (
        homology.RunHomologyTransferOperation,
        {"rule": "top_hit_identity", "identity": "local"},
        "homology-top-hit-container",
    ),
    "rung-2b": (
        homology.RunHomologyTransferOperation,
        {"rule": "bitscore_identity_vote", "identity": "global", "denominator": "any_aspect"},
        "homology-bits-identity-container",
    ),
}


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
    add_self_scores(pg, built)
    pg.commit()
    store = built.store
    monkeypatch.setattr(_TRUTH_STORE, lambda: store)
    for module in (frequency, own, homology, export_bundle_inputs, build_method_bundle, rm):
        monkeypatch.setattr(module, "artifact_store", lambda: store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    (tmp_path / "scratch").mkdir()
    (tmp_path / "bundles").mkdir()
    for module in (export_bundle_inputs, build_method_bundle, rm, node):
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


def _quiet(*_: Any, **__: Any) -> None:
    return None


def _native(pg: Session, world: World, arm: str) -> uuid.UUID:
    operation, payload, _ = ARMS[arm]
    payload = {**payload, "evaluation_set_id": str(world.window.id)}
    payload["_job_id"] = str(make_job(pg, operation.name))
    result = operation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return uuid.UUID(result["prediction_set_id"])


def _image_method(pg: Session, native: uuid.UUID) -> uuid.UUID:
    """Export the native set's inputs, build the bundle, and return the method that pins it."""
    exported = export_bundle_inputs.ExportBundleInputsOperation().execute(
        pg, {"prediction_set_id": str(native)}, emit=_quiet
    )
    pg.commit()
    built = build_method_bundle.BuildMethodBundleOperation().execute(
        pg, exported.result["payload"], emit=_quiet
    )
    pg.commit()
    return uuid.UUID(built.result["method_id"])


def _run_and_ingest(pg: Session, method_id: uuid.UUID, **where: str) -> tuple[dict, uuid.UUID]:
    """run_method on the window or a query set, then its child ingestion; the run, the set."""
    job_id = make_job(pg, "run_method")
    payload = {"method_id": str(method_id), **where, "_job_id": str(job_id)}
    result = rm.RunMethodOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    child = pg.get(Job, uuid.UUID(result.result["ingest_job_id"]))
    assert (child.operation, child.parent_job_id) == ("ingest_method_predictions", job_id)
    assert result.publish_after_commit == [(rm.INGEST_QUEUE, child.id)]
    ingested = ingest.IngestMethodPredictionsOperation().execute(pg, child.payload, emit=_quiet)
    pg.commit()
    return result.result, uuid.UUID(ingested.result["prediction_set_id"])


@pytest.mark.integration
@pytest.mark.parametrize("arm", sorted(ARMS))
def test_a_rung_through_the_image_equals_its_native_set(
    pg: Session, world: World, arm: str
) -> None:
    native = _native(pg, world, arm)
    method_id = _image_method(pg, native)
    method = pg.get(Method, method_id)
    assert (method.code, method.runtime) == (ARMS[arm][2], "container")
    run, image_set = _run_and_ingest(pg, method_id, evaluation_set_id=str(world.window.id))
    report = compare_sets(pg, native, image_set)
    assert report.equal, report.document()
    assert report.lines["native"] > 0 and report.sha256["native"] == report.sha256["image"]
    pset = pg.get(PredictionSet, image_set)
    assert (pset.method_id, pset.embedding_config_id) == (method_id, None)
    meta, receipt = pset.meta, pset.meta["producer"]
    assert (receipt["image_digest"], receipt["bundle_sha256"]) == (DIGEST, method.pins[0].sha256)
    assert receipt["method_id"] == str(method_id) and receipt["name"] == method.code
    assert (meta["evaluation_set_id"], meta["method"]) == (str(world.window.id), method.short_name)
    assert meta["source"]["method_run"]["image_id"] == IMAGE_ID and run["bundle_fetched"] is True
    assert pset.limit_per_entry == pg.get(PredictionSet, native).limit_per_entry


@pytest.mark.integration
@pytest.mark.parametrize("arm", ["rung-1", "rung-2b"])
def test_two_runs_write_the_same_bytes_from_one_synced_bundle(
    pg: Session, world: World, arm: str
) -> None:
    method_id = _image_method(pg, _native(pg, world, arm))
    window = str(world.window.id)
    first, first_set = _run_and_ingest(pg, method_id, evaluation_set_id=window)
    second, second_set = _run_and_ingest(pg, method_id, evaluation_set_id=window)
    assert first["predictions_sha256"] == second["predictions_sha256"]
    assert first["predictions_uri"] == second["predictions_uri"]
    assert (first["bundle_fetched"], second["bundle_fetched"]) == (True, False)
    assert side_of(pg, first_set).rows == side_of(pg, second_set).rows


def _subset(pg: Session, accessions: list[str]) -> uuid.UUID:
    """A query set of some of the window's targets, with their sequences at the cut."""
    row = QuerySet(name="a subset of the targets", source_kind="fasta_upload")
    pg.add(row)
    pg.flush()
    ids = dict(
        pg.execute(
            select(Sequence.sequence_hash, Sequence.id).where(
                Sequence.sequence_hash.in_([md5(a) for a in accessions])
            )
        ).all()
    )
    pg.add_all(
        QuerySetEntry(query_set_id=row.id, accession=a, sequence_id=ids[md5(a)]) for a in accessions
    )
    pg.commit()
    return row.id


@pytest.mark.integration
@pytest.mark.parametrize("arm", sorted(ARMS))
def test_a_subset_of_the_targets_equals_the_native_set_restricted_to_it(
    pg: Session, world: World, arm: str
) -> None:
    native = _native(pg, world, arm)
    method_id = _image_method(pg, native)
    _, full = _run_and_ingest(pg, method_id, evaluation_set_id=str(world.window.id))
    subset = ["T1", "T2"]
    _, part = _run_and_ingest(pg, method_id, query_set_id=str(_subset(pg, subset)))
    report = compare_sets(pg, native, part, proteins=subset)
    assert report.equal and report.restricted_to == 2, report.document()
    restricted = {r for r in side_of(pg, full).rows if r[0] in subset}
    assert set(side_of(pg, part).rows) == restricted


@pytest.mark.integration
def test_a_job_stored_under_the_old_name_resolves(pg: Session) -> None:
    job = Job(
        operation="run_lab_method",
        queue_name="protea.methods",
        status="SUCCEEDED",
        payload={
            "method_name": "lab-reader-cut211",
            "cut": 211,
            "image": "localhost/lab:dev",
            "image_id": "d" * 64,
        },
    )
    pg.add(job)
    pg.commit()
    stored = pg.get(Job, job.id)
    registry = build_operation_registry()
    operation = registry.get(stored.operation)
    assert operation.name == "run_method"
    assert registry.spec(stored.operation).queue == rm.NODE_QUEUE
    description, summary = _operation_metadata(registry, stored.operation, stored.payload)
    assert description == rm.RunMethodOperation.description
    assert summary == "lab-reader-cut211 at cut 211 (lab contract)"
    with pytest.raises(ValueError, match="laboratory payload"):
        operation.execute(pg, {**stored.payload, "_job_id": str(stored.id)}, emit=_quiet)


@pytest.mark.integration
def test_a_native_method_is_not_run_through_the_image(pg: Session, world: World) -> None:
    native = pg.get(PredictionSet, _native(pg, world, "rung-0"))
    payload = {"method_id": str(native.method_id), "evaluation_set_id": str(world.window.id)}
    with pytest.raises(ValueError, match="runs native"):
        rm.RunMethodOperation().execute(pg, payload, emit=_quiet)


@pytest.mark.integration
def test_an_export_answers_the_proteins_the_native_set_was_asked_about(
    pg: Session, world: World
) -> None:
    native = _native(pg, world, "rung-2a")
    pset = pg.get(PredictionSet, native)
    pset.meta = {**pset.meta, "query_population": {"sha256": "0" * 64, "count": 1}}
    pg.commit()
    with pytest.raises(ValueError, match="would answer other proteins"):
        export_bundle_inputs.ExportBundleInputsOperation().execute(
            pg, {"prediction_set_id": str(native)}, emit=_quiet
        )
