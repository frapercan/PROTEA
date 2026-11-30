"""run_method end to end on Postgres: rungs 0, 1, 2a and 2b through the image equal their native sets.

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227,
its homology table and self scores), each rung runs natively first; then its image-run
method is made the way the ladder's driver makes it:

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
native set restricted to it; a set whose method row stores the code its operation wrote
before the rename serves its current image-run code, and the parity report says so; a job
stored under the old name resolves; and a method of the wrong runtime is refused before
anything runs.
"""

from __future__ import annotations

import hashlib
import sys
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, replace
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
from protea.core.operations import declare_photo_member_set as members
from protea.core.operations import ingest_method_predictions as ingest
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_method as rm
from protea.core.operations import run_own_annotations as own
from protea.core.operations import run_term_frequency as frequency
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job, JobEvent
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import World, add_self_scores, make_world, md5

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
DIGEST = "sha256:" + "e" * 64
IMAGE_ID = "f" * 64

#: The five recipe channels the ladder's homology arms admit.
RECIPE_CHANNELS = [
    "truth",
    "curated",
    "phylogenetic",
    "orthology_electronic",
    "reviewed_field_electronic",
]


@dataclass(frozen=True)
class Arm:
    """A native arm as the ladder's toy windows read it, and its image-run method's code.

    ``donor_rule`` is the flag rule of the arm's donor set, declared on the photo before
    the arm runs; its id goes into the arm's donor policy.
    """

    operation: Any
    payload: dict[str, Any]
    image_code: str
    donor_rule: dict[str, list[str]] | None = None


#: One native arm per rung, and the second arm of rung 2a, which shares its native code.
ARMS: dict[str, Arm] = {
    "rung-0": Arm(
        frequency.RunTermFrequencyOperation,
        {"population": "reviewed_experimental", "variant": "direct"},
        "term-frequency-direct-reviewed-experimental-container",
    ),
    "rung-1": Arm(
        own.RunOwnAnnotationsOperation,
        {"evidence_channels": list(own.RECIPE_OWN_CHANNELS)},
        "own-annotations-recipe-channels-own-graph-container",
    ),
    "rung-2a": Arm(
        homology.RunHomologyTransferOperation,
        {"rule": "top_hit_identity", "identity": "local"},
        "top-hit-211-reviewed-experimental-truth-container",
        {"all_of": ["truth", "superset"]},
    ),
    "rung-2a-experimental": Arm(
        homology.RunHomologyTransferOperation,
        {"rule": "top_hit_identity", "identity": "local"},
        "top-hit-211-experimental-truth-container",
        {"any_of": ["truth"]},
    ),
    "rung-2b": Arm(
        homology.RunHomologyTransferOperation,
        {
            "rule": "bitscore_identity_vote",
            "identity": "global",
            "denominator": "any_aspect",
            "donor_policy": {"evidence_channels": RECIPE_CHANNELS},
        },
        "bits-identity-211-every-member-recipe-container",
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
    monkeypatch.setattr(members, "publish", lambda key, blob: str(store.put(key, blob)))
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


def _donor_set(pg: Session, world: World, rule: dict[str, list[str]]) -> str:
    """A donor set declared on the photo by its flag rule, its job's result recorded as the
    worker records it (the job.succeeded event), where the export reads the rule."""
    job = make_job(pg, "declare_photo_member_set")
    name = "donors-" + "-".join(f"{k}-{'-'.join(v)}" for k, v in sorted(rule.items()))
    payload = {"cut_photo_id": str(world.photo.id), "output_name": name, **rule}
    result = members.DeclarePhotoMemberSetOperation().execute(
        pg, {**payload, "_job_id": str(job)}, emit=_quiet
    )
    pg.add(JobEvent(job_id=job, event="job.succeeded", fields={"result": result.result}))
    pg.commit()
    return str(result.result["query_set_id"])


def _native(pg: Session, world: World, arm: str) -> uuid.UUID:
    chosen = ARMS[arm]
    payload = {**chosen.payload, "evaluation_set_id": str(world.window.id)}
    if chosen.donor_rule is not None:
        donor_set = _donor_set(pg, world, chosen.donor_rule)
        payload["donor_policy"] = {"donor_set_id": donor_set, "evidence_channels": ["truth"]}
    payload["_job_id"] = str(make_job(pg, chosen.operation.name))
    result = chosen.operation().execute(pg, payload, emit=_quiet).result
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
    assert (method.code, method.runtime) == (ARMS[arm].image_code, "container")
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
def test_two_arms_of_one_native_code_are_two_methods_at_one_cut(pg: Session, world: World) -> None:
    """The two rung-2a arms share the native method and differ in their donors: through the
    image each is a method of its own, with its code, its bundle and its parity (ADR-D58)."""
    natives = {arm: _native(pg, world, arm) for arm in ("rung-2a", "rung-2a-experimental")}
    native_methods = {pg.get(PredictionSet, n).method_id for n in natives.values()}
    assert len(native_methods) == 1, "one native method, two sets told apart by their donors"
    methods = {arm: pg.get(Method, _image_method(pg, n)) for arm, n in natives.items()}
    assert {m.short_name for m in methods.values()} == {
        "top-hit-211-reviewed-experimental-truth-container-211",
        "top-hit-211-experimental-truth-container-211",
    }
    assert len({m.pins[0].sha256 for m in methods.values()}) == 2, "two bundles"
    for arm, method in methods.items():
        _, image_set = _run_and_ingest(pg, method.id, evaluation_set_id=str(world.window.id))
        report = compare_sets(pg, natives[arm], image_set)
        assert report.equal, report.document()


@pytest.mark.integration
def test_donors_no_declared_code_names_are_refused_at_export(pg: Session, world: World) -> None:
    """A top-hit set over every channel of every member names donors no image code names."""
    payload = {"rule": "top_hit_identity", "identity": "local"}
    payload |= {"evaluation_set_id": str(world.window.id)}
    result = homology.RunHomologyTransferOperation().execute(
        pg, {**payload, "_job_id": str(make_job(pg, "run_homology_transfer"))}, emit=_quiet
    )
    pg.commit()
    with pytest.raises(ValueError, match="none of them names the donors"):
        export_bundle_inputs.ExportBundleInputsOperation().execute(
            pg, {"prediction_set_id": result.result["prediction_set_id"]}, emit=_quiet
        )


#: The code each arm's native method row stores when its operation wrote it before its
#: code was renamed by its content (protea.core.earlier_names).
EARLIER_CODES = {
    "rung-0": "term-frequency-lafa-direct",
    "rung-1": "own-annotations-recipe-channels-lafa",
}


def _stored_under_its_earlier_code(pg: Session, native: uuid.UUID, earlier: str) -> str:
    """Give a native set the method row its operation wrote before the rename: the same spec
    under the earlier code, a term frequency variant under its earlier name. The set's
    current code is returned."""
    pset = pg.get(PredictionSet, native)
    spec = pset.method.spec()
    recipe = dict(spec.recipe)
    if recipe.get("variant") == "direct":
        recipe["variant"] = "lafa_direct"
    stored = Method.from_spec(replace(spec, code=earlier, recipe=recipe))
    pg.add(stored)
    pg.flush()
    current = pset.method.code
    pset.method_id = stored.id
    pset.meta = {**pset.meta, "method": stored.short_name}
    pg.commit()
    pg.expire_all()
    return current


@pytest.mark.integration
@pytest.mark.parametrize("arm", sorted(EARLIER_CODES))
def test_a_set_stored_under_an_earlier_code_serves_its_current_image_run_code(
    pg: Session, world: World, arm: str
) -> None:
    """S4's term frequency sets on DEV are stored as term-frequency-lafa-direct, for one. The
    export reads such a set's code under its current name, as every reader does: it serves
    the current method's image-run code, with the recipe as the native operation writes it
    today; the image-run set equals the native set, and the parity report states the
    spelling it resolved."""
    native = _native(pg, world, arm)
    current = _stored_under_its_earlier_code(pg, native, EARLIER_CODES[arm])
    assert pg.get(PredictionSet, native).method.code == EARLIER_CODES[arm]
    side = side_of(pg, native)
    assert (side.method_code, side.earlier_code) == (current, EARLIER_CODES[arm])
    method_id = _image_method(pg, native)
    method = pg.get(Method, method_id)
    assert method.code == ARMS[arm].image_code
    assert method.recipe.get("variant") in (None, "direct")
    _, image_set = _run_and_ingest(pg, method_id, evaluation_set_id=str(world.window.id))
    report = compare_sets(pg, native, image_set)
    assert report.equal, report.document()
    assert report.document()["earlier_codes"] == {
        "native": {"earlier": EARLIER_CODES[arm], "current": current}
    }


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
