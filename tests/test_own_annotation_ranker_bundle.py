"""Rung 9's bundle on Postgres: its inputs exported from a fit, built, pinned and run.

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227),
the own annotations method writes the candidates, and a fit of the ranker is registered
as its weights (a booster trained here, its inputs, its channels, one fitting window
ending at 211). Then:

- ``export_bundle_inputs`` with the fit writes the four files of the ranker's bundle: the
  fit's booster as the store holds it, how it reads the table, the window's candidates
  with their features at t0, and each candidate term's ancestors in the window's
  ontology;
- ``build_method_bundle`` packages them; the method it writes is named by the fit, the
  fit's code (its weights kind and the first twelve characters of its content digest) plus
  ``-container``, at the window's cut, pins the bundle and the fit (the weights it
  applies), and names the fit's window as its training window;
- the bundle runs through the image's predict verb, in-process, and writes one row per
  candidate;
- the same fit exported and built again on the window, at one revision, finds the method
  it already has, and a second fit at the same cut with other weights (a later stage's, or
  a refit at another revision) is a second method under a code of its own, the first one
  left as it was;
- a payload exported for one fit that carries another fit's code is refused before
  anything is stored, so the other fit's own build still writes its method;
- a bundle whose inputs name no fit, or two, is refused before anything is stored.
"""

from __future__ import annotations

import hashlib
import io
import json
import uuid
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import method_write
from protea.core.method_runtime import own_annotation_ranker as ranker
from protea.core.method_runtime import verbs
from protea.core.method_runtime.contract import BundleRefused
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import build_method_bundle as build
from protea.core.operations import export_bundle_inputs as export
from protea.core.operations import run_own_annotations as own
from protea.core.operations.fit_own_annotation_ranker import FIXED_CATEGORIES, KIND
from protea.core.own_annotation_ranker.apply import ModelInputs
from protea.core.own_annotation_ranker.features import CATEGORICAL, FEATURE_NAMES, OWN_CHANNEL_ORDER
from protea.core.own_annotation_ranker.fit import GridPoint, TrainingRows, train_booster
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.method.method import Method
from protea.services import model_weights_service as weights_service
from tests.helpers.native_methods import World, make_world
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_fit_own_annotation_ranker import write_obo

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:  # noqa: F811
    built = make_world(pg, tmp_path)
    (tmp_path / "scratch").mkdir()
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    for module in (own, export, build):
        monkeypatch.setattr(module, "artifact_store", lambda: built.store)
    for module in (export, build):
        monkeypatch.setattr(module, "scratch_root", lambda: str(tmp_path / "scratch"))
    monkeypatch.setattr(frame, "resolve_obo", write_obo)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    return built


def _candidates(pg: Session, world: World) -> str:  # noqa: F811
    payload = {"evaluation_set_id": str(world.window.id)}
    result = own.RunOwnAnnotationsOperation().execute(pg, payload, emit=lambda *a, **k: None)
    pg.commit()
    return str(result.result["prediction_set_id"])


def _fitting_window(pg: Session, world: World) -> EvaluationSet:  # noqa: F811
    """A window from 194 to the photo's 211: what the fit was fitted on."""
    start = AnnotationSet(
        source="goa", source_version="194", ontology_snapshot_id=world.photo.ontology_snapshot_id
    )
    pg.add(start)
    pg.flush()
    snapshot = world.photo.ontology_snapshot_id
    window = EvaluationSet(
        old_annotation_set_id=start.id,
        new_annotation_set_id=world.photo.annotation_set_id,
        pivot_snapshot_id=snapshot,
        old_native_snapshot_id=snapshot,
        new_native_snapshot_id=snapshot,
        stats={},
    )
    pg.add(window)
    pg.flush()
    return window


def _fit(pg: Session, world: World, windows: list[str], seed: int = 5) -> ModelWeights:  # noqa: F811
    """A registered fit of the ranker: a booster on the ranker's features, and its document.

    Another ``seed`` trains another booster, so the fit has other weights.
    """
    rng = np.random.default_rng(seed)
    n = 400
    matrix = rng.integers(0, 3, size=(n, len(FEATURE_NAMES))).astype(np.float64)
    labels = (rng.random(n) < 0.4).astype(np.float64)
    data = TrainingRows(matrix, labels, np.arange(n) % 5, FEATURE_NAMES, CATEGORICAL)
    body = train_booster(data, np.arange(n), GridPoint(4, 10), 8).model_to_string().encode()
    sha = hashlib.sha256(body).hexdigest()
    key = f"model-weights/{KIND}/booster-{sha}.txt"
    world.store.put(key, body)
    inputs = ModelInputs(
        tuple((name, name) for name in FEATURE_NAMES), {**FIXED_CATEGORIES, "organism": ()}
    )
    document = {
        "kind": KIND,
        "recipe": {"ranker": "toy", "evidence_channels": list(OWN_CHANNEL_ORDER)},
        "model_inputs": inputs.document(),
        "boosters": {"full": {"uri": key, "sha256": sha, "bytes": len(body)}},
        "fitting_windows": windows,
    }
    blob = json.dumps(document, sort_keys=True).encode()
    blob_sha = hashlib.sha256(blob).hexdigest()
    doc_key = weights_service.content_key(KIND, "ranker-toy", blob_sha, ".json")
    world.store.put(doc_key, blob)
    info = weights_service.WeightsInfo(
        kind=KIND, name="ranker-toy", trained_on_annotation_set_id=world.photo.annotation_set_id
    )
    weights = weights_service.register_by_reference(pg, world.store, info, doc_key, blob_sha)
    pg.commit()
    return weights


def _code_of(world: World, weights: ModelWeights) -> str:
    """The code of the method that applies a fit: the fit's code, as every fitted method's is
    spelled from its document, plus ``-container``."""
    document = json.loads(world.store.get(weights.uri))
    return f"{records.method_code(KIND, records.content_digest(document))}-container"


def _export(pg: Session, weights: ModelWeights, set_id: str) -> dict[str, Any]:  # noqa: F811
    payload = {"prediction_set_id": set_id, "model_weights_id": str(weights.id)}
    result = export.ExportBundleInputsOperation().execute(pg, payload, emit=lambda *a, **k: None)
    return result.result


def _applied(pg: Session, weights: ModelWeights, set_id: str) -> dict[str, Any]:  # noqa: F811
    """A stage's two steps for a fit: its bundle inputs exported, then built into its method."""
    payload = _export(pg, weights, set_id)["payload"]
    built = build.BuildMethodBundleOperation().execute(pg, payload, emit=lambda *a, **k: None)
    pg.commit()
    return built.result


@pytest.mark.integration
def test_a_fit_is_exported_built_pinned_and_run(
    pg: Session,  # noqa: F811
    world: World,
    tmp_path: Path,
) -> None:
    set_id = _candidates(pg, world)
    fitted_on = _fitting_window(pg, world)
    weights = _fit(pg, world, [str(fitted_on.id)])
    exported = _export(pg, weights, set_id)
    payload = exported["payload"]
    code = _code_of(world, weights)
    assert ranker.CODE.fullmatch(code)
    assert (payload["method_code"], payload["evaluation_set_id"]) == (code, str(world.window.id))
    files = {i["path"]: i for i in payload["inputs"]}
    assert sorted(files) == sorted(ranker.FILES)
    assert files[ranker.BOOSTER_FILE]["refs"] == [
        f"model_weights:{weights.id}",
        f"evaluation_set:{fitted_on.id}",
    ]
    table = pq.read_table(io.BytesIO(world.store.get(files[ranker.CANDIDATES_FILE]["uri"])))
    assert table.num_rows == 9 and set(table["accession"].to_pylist()) == {"T1", "T2", "T3"}
    above = pq.read_table(io.BytesIO(world.store.get(files[ranker.TERM_ANCESTORS_FILE]["uri"])))
    ancestors = dict(zip(above["go_id"].to_pylist(), above["ancestors"].to_pylist(), strict=True))
    assert ancestors["GO:0000002"] == ["GO:0000001", "GO:0000002", "GO:0008150"]

    built = build.BuildMethodBundleOperation().execute(pg, payload, emit=lambda *a, **k: None)
    pg.commit()
    method = pg.get(Method, uuid.UUID(built.result["method_id"]))
    assert (method.code, method.short_name, method.runtime) == (code, f"{code}-211", "container")
    pins = {pin.role: pin for pin in method.pins}
    assert set(pins) == {"bundle", "own-annotation-ranker"}
    assert pins["own-annotation-ranker"].refs == [f"model_weights:{weights.id}"]
    assert [str(w.evaluation_set_id) for w in method.training_windows] == [str(fitted_on.id)]

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    for stored in (world.store.root / built.result["compartment"]).iterdir():
        (bundle / stored.name).write_bytes(stored.read_bytes())
    fasta = tmp_path / "queries.fasta"
    fasta.write_text(">T1\nMA\n>T2\nMA\n>T3\nMA\n")
    record = verbs.predict(bundle, fasta, tmp_path / "predictions.tsv")
    assert record["predictions"]["rows"] == 9 and record["queries"]["with_rows"] == 3


@pytest.mark.integration
def test_a_fit_applied_again_finds_the_method_it_already_has(
    pg: Session,  # noqa: F811
    world: World,
) -> None:
    set_id = _candidates(pg, world)
    fit = _fit(pg, world, [str(_fitting_window(pg, world).id)])
    first = _applied(pg, fit, set_id)
    again = _applied(pg, fit, set_id)
    assert not first["compartment_found"] and again["compartment_found"]
    named = ("method_id", "method", "bundle_sha256")
    assert {key: again[key] for key in named} == {key: first[key] for key in named}


@pytest.mark.integration
def test_a_second_fit_at_the_same_cut_is_a_second_method_under_a_code_of_its_own(
    pg: Session,  # noqa: F811
    world: World,
) -> None:
    """A later stage, or a refit at another revision, fits the ranker again at the cut with
    other weights. Its method is built beside the first one, which stays as it was; under a
    fixed code the second bundle was refused (``BundleRefused``) on the first method."""
    set_id = _candidates(pg, world)
    windows = [str(_fitting_window(pg, world).id)]
    fits = [_fit(pg, world, windows, seed) for seed in (5, 6)]
    assert fits[0].sha256 != fits[1].sha256
    built = [_applied(pg, fit, set_id) for fit in fits]
    assert [b["method"] for b in built] == [f"{_code_of(world, fit)}-211" for fit in fits]
    assert built[0]["method"] != built[1]["method"]
    rows = pg.scalars(select(Method).where(Method.instance_release == 211)).all()
    applied = {
        row.short_name: [pin.refs for pin in row.pins if pin.role == "own-annotation-ranker"]
        for row in rows
        if row.code.startswith("own-annotation-ranker-")
    }
    assert applied == {
        b["method"]: [[f"model_weights:{fit.id}"]] for b, fit in zip(built, fits, strict=True)
    }


@pytest.mark.integration
def test_a_code_that_names_another_fit_is_refused(
    pg: Session,  # noqa: F811
    world: World,
) -> None:
    """A payload exported for one fit that carries another fit's code would write a method of
    the second fit's name that applies the first fit's model, and the second fit's own build
    would then be refused on it (``BundleRefused``, a method of that code already applies
    another bundle). It is refused before anything is written."""
    set_id = _candidates(pg, world)
    windows = [str(_fitting_window(pg, world).id)]
    fits = [_fit(pg, world, windows, seed) for seed in (5, 6)]
    payload = _export(pg, fits[0], set_id)["payload"]
    payload["method_code"] = _code_of(world, fits[1])
    with pytest.raises(BundleRefused, match="a method named by a fit applies that fit's model"):
        build.BuildMethodBundleOperation().execute(pg, payload, emit=lambda *a, **k: None)
    written = pg.scalars(select(Method).where(Method.instance_release == 211)).all()
    assert not [row for row in written if row.code.startswith("own-annotation-ranker-")]
    built = _applied(pg, fits[1], set_id)
    assert built["method"] == f"{_code_of(world, fits[1])}-211"


@pytest.mark.integration
def test_a_bundle_that_names_no_fit_is_refused(
    pg: Session,  # noqa: F811
    world: World,
) -> None:
    set_id = _candidates(pg, world)
    weights = _fit(pg, world, [])
    payload = _export(pg, weights, set_id)["payload"]
    for item in payload["inputs"]:
        item["refs"] = [r for r in item["refs"] if not r.startswith("model_weights:")]
    with pytest.raises(BundleRefused, match="name 0 weights rows of that kind"):
        build.BuildMethodBundleOperation().execute(pg, payload, emit=lambda *a, **k: None)
