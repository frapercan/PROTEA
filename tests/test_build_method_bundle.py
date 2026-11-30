"""build_method_bundle on Postgres: a rung-0 fit packaged into one compartment, and the guard.

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227),
rung 0 runs natively first (``run_term_frequency``), and its count table, the set's
evidence artifact, is what the image-run method's bundle holds:

- the bundle lands in its compartment and nowhere else, ``SHA256SUMS`` hashes to its
  root, its weights row and the method that pins it say what it is and what it reached;
- built again, it gives the same root and finds its compartment, storing nothing;
- two methods keep two compartments, each with its own files only;
- the leakage guard refuses a reference after the window's t0, one it cannot date, and
  a registered weights file fitted too late, before anything is stored;
- a window an input names becomes the method's training window;
- another recipe for the same code at the same cut is refused before anything is
  stored, and so is an input whose bytes are not its sha256.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core.leakage_guard import LeakageRefusal
from protea.core.method_runtime.bundle import verify_bundle
from protea.core.method_runtime.contract import BundleRefused
from protea.core.operations import build_method_bundle as op
from protea.core.operations import run_term_frequency as native
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method
from protea.services import model_weights_service as weights_service
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import World, make_world

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
CODE = "term-frequency-direct-reviewed-experimental-container"
TABLE = "term-frequency.parquet"


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    built = make_world(pg, tmp_path)
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(native, "artifact_store", lambda: built.store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    monkeypatch.setattr(op, "artifact_store", lambda: built.store)
    (tmp_path / "scratch").mkdir()
    monkeypatch.setattr(op, "scratch_root", lambda: str(tmp_path / "scratch"))
    return built


def _native(pg: Session, world: World, variant: str = "lafa_direct") -> PredictionSet:
    """Rung 0 run natively on the window: the fit whose count table the bundle packages."""
    payload = {
        "evaluation_set_id": str(world.window.id),
        "population": "reviewed_experimental",
        "variant": variant,
        "_job_id": str(make_job(pg, "run_term_frequency")),
    }
    result = native.RunTermFrequencyOperation().execute(pg, payload, emit=lambda *a, **k: None)
    pg.commit()
    return pg.get(PredictionSet, uuid.UUID(result.result["prediction_set_id"]))


def _payload(
    world: World, pset: PredictionSet, refs: list[str] | None = None, code: str = CODE, **kw: Any
) -> dict[str, Any]:
    evidence = pset.meta["evidence_artifact"]
    photo = [f"cut_photo:{world.photo.id}"]
    return {
        "method_code": code,
        "evaluation_set_id": str(world.window.id),
        "recipe": kw.pop("recipe", dict(pset.method.recipe)),
        "inputs": [
            {
                "path": TABLE,
                "uri": kw.pop("uri", evidence["uri"]),
                "sha256": kw.pop("sha256", evidence["sha256"]),
                "refs": photo if refs is None else refs,
            }
        ],
    }


def _build(pg: Session, payload: dict[str, Any]) -> dict[str, Any]:
    events: list[str] = []
    result = op.BuildMethodBundleOperation().execute(
        pg, payload, emit=lambda event, *a, **k: events.append(event)
    )
    pg.commit()
    assert events[-1] == "build_method_bundle.done"
    return result.result


def _stored(world: World, prefix: str = "methods") -> set[str]:
    root = world.store.root / prefix
    return {p.relative_to(world.store.root).as_posix() for p in root.rglob("*") if p.is_file()}


def _bundles(pg: Session) -> int:
    count = (
        select(func.count()).select_from(ModelWeights).where(ModelWeights.kind == "method_bundle")
    )
    return int(pg.execute(count).scalar_one())


@pytest.mark.integration
def test_a_rung_zero_fit_is_packaged_into_one_compartment(
    pg: Session, world: World, tmp_path: Path
) -> None:
    pset = _native(pg, world)
    result = _build(pg, _payload(world, pset))
    root = result["bundle_sha256"]
    prefix = f"methods/explainable-units/{CODE}/bundle/{root}"
    assert result["compartment"] == prefix and result["compartment_found"] is False
    assert _stored(world) == {
        f"{prefix}/{name}" for name in (TABLE, "inputs.json", "MANIFEST.json", "SHA256SUMS")
    }
    blob = world.store.get(f"{prefix}/{TABLE}")
    assert hashlib.sha256(blob).hexdigest() == pset.meta["evidence_artifact"]["sha256"]
    assert hashlib.sha256(world.store.get(f"{prefix}/SHA256SUMS")).hexdigest() == root
    # The compartment, copied out of the store, verifies as a bundle on its own.
    copy = tmp_path / "copy"
    for key in _stored(world):
        (copy / key.removeprefix(prefix + "/")).parent.mkdir(parents=True, exist_ok=True)
        (copy / key.removeprefix(prefix + "/")).write_bytes(world.store.get(key))
    assert verify_bundle(copy).record["bundle_sha256"] == root
    weights = pg.get(ModelWeights, uuid.UUID(result["model_weights_id"]))
    assert (weights.kind, weights.uri, weights.sha256) == (
        "method_bundle",
        f"{prefix}/SHA256SUMS",
        root,
    )
    assert weights.trained_on_annotation_set_id == world.photo.annotation_set_id
    assert weights.name == f"{CODE}-211" and weights.meta["compartment"] == prefix
    assert [f["path"] for f in weights.meta["files"]] == ["inputs.json", TABLE]
    method = pg.get(Method, uuid.UUID(result["method_id"]))
    assert (method.code, method.short_name, method.runtime) == (CODE, f"{CODE}-211", "container")
    assert (method.instance_release, method.family) == (211, "explainable-units")
    assert method.recipe == pset.method.recipe and method.explains is False
    assert [(p.role, p.sha256, p.refs) for p in method.pins] == [
        ("bundle", root, [f"model_weights:{weights.id}"])
    ]
    assert method.training_windows == [] and result["training_windows"] == []


@pytest.mark.integration
def test_a_rebuild_gives_the_same_root_and_finds_its_compartment(pg: Session, world: World) -> None:
    payload = _payload(world, _native(pg, world))
    first = _build(pg, payload)
    stored = {key: world.store.get(key) for key in _stored(world)}
    again = _build(pg, payload)
    assert again["compartment_found"] is True
    assert {k: again[k] for k in ("bundle_sha256", "model_weights_id", "method_id")} == {
        k: first[k] for k in ("bundle_sha256", "model_weights_id", "method_id")
    }
    assert {key: world.store.get(key) for key in _stored(world)} == stored
    assert _bundles(pg) == 1


@pytest.mark.integration
def test_two_methods_keep_two_compartments(pg: Session, world: World) -> None:
    direct = _build(pg, _payload(world, _native(pg, world)))
    other = "term-frequency-propagated-reviewed-experimental-container"
    propagated = _build(pg, _payload(world, _native(pg, world, "propagated"), code=other))
    assert direct["compartment"] != propagated["compartment"]
    for result in (direct, propagated):
        assert {key.rsplit("/", 1)[1] for key in _stored(world, result["compartment"])} == {
            TABLE,
            "inputs.json",
            "MANIFEST.json",
            "SHA256SUMS",
        }
    assert _bundles(pg) == 2


@pytest.mark.integration
@pytest.mark.parametrize("late", ["window", "corpus"])
def test_the_guard_refuses_a_reference_after_the_windows_t0(
    pg: Session, world: World, late: str
) -> None:
    pset = _native(pg, world)
    ref = (
        f"evaluation_set:{world.window.id}"
        if late == "window"
        else f"annotation_set:{world.window.new_annotation_set_id}"
    )
    with pytest.raises(LeakageRefusal, match="reaches release 227"):
        _build(pg, _payload(world, pset, refs=[f"cut_photo:{world.photo.id}", ref]))
    pg.rollback()
    assert _stored(world) == set() and _bundles(pg) == 0


@pytest.mark.integration
def test_the_guard_refuses_a_reference_it_cannot_date(pg: Session, world: World) -> None:
    pset = _native(pg, world)
    with pytest.raises(LeakageRefusal, match="cannot be dated"):
        _build(pg, _payload(world, pset, refs=[f"annotation_set:{uuid.uuid4()}"]))
    pg.rollback()
    assert _stored(world) == set()


def _register(pg: Session, world: World, pset: PredictionSet, fitted_on: uuid.UUID) -> ModelWeights:
    """The count table registered as weights under a key of its own, fitted on ``fitted_on``."""
    blob = world.store.get(pset.meta["evidence_artifact"]["uri"])
    key = f"model-weights/count_map/registered-{hashlib.sha256(blob).hexdigest()[:16]}.parquet"
    world.store.put(key, blob)
    info = weights_service.WeightsInfo(
        kind="count_map", name="registered", trained_on_annotation_set_id=fitted_on
    )
    row = weights_service.register_by_reference(
        pg, world.store, info, key, hashlib.sha256(blob).hexdigest()
    )
    pg.commit()
    return row


@pytest.mark.integration
def test_a_registered_weights_file_is_dated_by_its_row(pg: Session, world: World) -> None:
    pset = _native(pg, world)
    late = _register(pg, world, pset, world.window.new_annotation_set_id)
    with pytest.raises(LeakageRefusal, match=f"model_weights:{late.id} reaches release 227"):
        _build(pg, _payload(world, pset, refs=[], uri=late.uri))
    pg.rollback()
    assert _stored(world) == set()


@pytest.mark.integration
def test_a_window_an_input_names_is_the_methods_training_window(pg: Session, world: World) -> None:
    pset = _native(pg, world)
    earlier = AnnotationSet(
        source="goa", source_version="194", ontology_snapshot_id=world.photo.ontology_snapshot_id
    )
    pg.add(earlier)
    pg.flush()
    snapshot = world.photo.ontology_snapshot_id
    fitting = EvaluationSet(
        old_annotation_set_id=earlier.id,
        new_annotation_set_id=world.photo.annotation_set_id,
        pivot_snapshot_id=snapshot,
        old_native_snapshot_id=snapshot,
        new_native_snapshot_id=snapshot,
        window_role="training",
        stats={},
    )
    pg.add(fitting)
    pg.commit()
    result = _build(pg, _payload(world, pset, refs=[f"evaluation_set:{fitting.id}"]))
    method = pg.get(Method, uuid.UUID(result["method_id"]))
    assert [(w.evaluation_set_id, w.role) for w in method.training_windows] == [(fitting.id, "fit")]
    assert result["training_windows"] == [str(fitting.id)]
    weights = pg.get(ModelWeights, uuid.UUID(result["model_weights_id"]))
    assert weights.trained_on_annotation_set_id == world.photo.annotation_set_id


@pytest.mark.integration
def test_another_recipe_at_the_same_cut_is_refused_before_anything_is_stored(
    pg: Session, world: World
) -> None:
    pset = _native(pg, world)
    first = _build(pg, _payload(world, pset))
    stored = _stored(world)
    with pytest.raises(BundleRefused, match="already applies another bundle or recipe"):
        _build(pg, _payload(world, pset, recipe={"variant": "another"}))
    pg.rollback()
    assert _stored(world) == stored and first["compartment"]


@pytest.mark.integration
def test_an_input_whose_bytes_are_not_its_sha256_is_refused(pg: Session, world: World) -> None:
    pset = _native(pg, world)
    with pytest.raises(BundleRefused, match="the payload gives"):
        _build(pg, _payload(world, pset, sha256="0" * 64))
    pg.rollback()
    assert _stored(world) == set() and _bundles(pg) == 0


def test_the_payload_refuses_an_unsafe_path_and_a_malformed_reference() -> None:
    base = {
        "method_code": CODE,
        "evaluation_set_id": str(uuid.uuid4()),
        "recipe": {},
        "inputs": [{"path": TABLE, "uri": "k", "sha256": "a" * 64, "refs": []}],
    }
    assert op.BuildMethodBundlePayload.model_validate(base).inputs[0].path == TABLE
    for change in (
        {"path": "../escape"},
        {"refs": ["cut_photo:not-a-uuid"]},
        {"refs": ["annotation_set:12"]},
        {"refs": ["two words"]},
    ):
        wrong = {**base, "inputs": [{**base["inputs"][0], **change}]}
        with pytest.raises(ValueError):
            op.BuildMethodBundlePayload.model_validate(wrong)


def test_an_undeclared_method_is_refused() -> None:
    from protea.core.method_runtime.methods import declaration

    with pytest.raises(
        BundleRefused, match="declares no method 'term-frequency-direct-reviewed-experimental'"
    ):
        declaration("term-frequency-direct-reviewed-experimental")
