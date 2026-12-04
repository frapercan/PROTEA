"""Rung 7 end to end on Postgres: a regime calibration's sources through the image equal their apply.

On the world of ``tests/helpers/calibration_world.py`` (three fitting windows and the
selection window 211->227), with the selection photo's hits and placement at the identity
the fitting photos hold (80 %, so its rows' bands are bands the fit saw), a homology vote
and term frequency are written on every window, a regime calibration of the two is fitted
on the fitting windows, keyed by every key (cell, source, channel, route and identity band
under local identity), and applied natively on the selection window: one calibrated set
per source. Then each source's image-run method is made the way the ladder's driver makes
it, as S4b ran the parity of rungs 0 to 2b:

1. ``export_bundle_inputs`` with the calibrated set and its fit (``model_weights_id``)
   writes the bundle's five files: the fit's document as the store holds it, the source's
   rows on the window with their routes and bands, the targets' t0 categories and the
   rows' terms' ancestors;
2. ``build_method_bundle`` packages them, twice (the second finds the compartment); the
   method pins the bundle and the fit (the weights it applies) and names the fitting
   windows as its training windows;
3. ``run_method`` runs it on the window twice (the same bytes; the bundle synced once)
   and on a query set of two targets, the image's ``predict`` verb run in-process on the
   node's paths (the image is not built here, and the toy fit's sources are declared by
   this test, which a separate process would not see);
4. ``check_method_parity``'s comparison holds each image-run set equal to the native
   calibrated set, row by row at nine significant digits, with the same window, corpus,
   snapshot and population (restricted to the two targets for the subset), and the
   evaluator's guard certifies it on the window.

Besides: a set the calibration did not write, a set that checks the fit on one of its
fitting windows, and a calibrated set exported without its fit are refused.
"""

from __future__ import annotations

import hashlib
import io
import uuid
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import select, update
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core._evaluation_leakage import refuse_uncertifiable_encoding
from protea.core.method_parity import compare_sets, side_of
from protea.core.method_runtime import methods, parity, regime_calibration, verbs
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.verbs import describe_document
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import _method_node as node
from protea.core.operations import _operating_point_reads as reads
from protea.core.operations import build_method_bundle, export_bundle_inputs
from protea.core.operations import ingest_method_predictions as ingest
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_method as rm
from protea.core.operations import run_term_frequency as term_frequency
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.window_placement import (
    WindowPlacement,
    WindowPlacementTarget,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers import calibration_world
from tests.helpers.calibration_world import SEED, CalibrationWorld, make_calibration_world, md5
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_fit_own_annotation_ranker import write_obo

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
DIGEST = "sha256:" + "e" * 64
IMAGE_ID = "f" * 64
#: Every key a stratum may hold.
EVERY_KEY = ["cell", "source", "channel", "route", "identity_band"]
#: The two sources, by label: their kind and their channel (term frequency counts the
#: experimental rows, the truth channel's).
SOURCES: dict[str, dict[str, Any]] = {
    "homology-truth": {"kind": "homology_vote", "channel": "truth"},
    "term-frequency": {"kind": "prior", "channel": "truth"},
}
#: The route each source's rows take at t0: the vote's best donor's, and none for a prior.
ROUTES = {"homology-truth": "experimental", "term-frequency": "no_donor"}


def _in_process(run: node.ContainerRun, work: Path, name: str, emit: Any) -> None:
    """The image's predict verb on the node's paths, in-process: this test declares the toy
    fit's sources, which a separate process would not see."""
    (work / node.LOG_FILE).write_bytes(b"")
    code = verbs.main(
        [
            "predict",
            "--bundle", str(run.bundle),
            "--query_file", str(work / "in" / node.QUERY_FILE),
            "--output", str(work / "out" / node.PREDICTIONS_FILE),
            "--method_id", run.method_id,
        ]
    )  # fmt: skip
    if code != 0:
        raise RuntimeError(f"the method's predict exited {code}")


@pytest.fixture()
def world(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> CalibrationWorld:
    monkeypatch.setattr(calibration_world, "SELECTION_HITS", calibration_world.FITTING_HITS)
    built = make_calibration_world(pg, tmp_path)
    placement = pg.execute(
        select(WindowPlacement.id).where(WindowPlacement.evaluation_set_id == built.selection.id)
    ).scalar_one()
    pg.execute(
        update(WindowPlacementTarget)
        .where(WindowPlacementTarget.placement_id == placement)
        .values(closest_identity=80.0)
    )
    pg.commit()
    store = built.store
    monkeypatch.setattr(_TRUTH_STORE, lambda: store)
    for module in (term_frequency, homology, export_bundle_inputs, build_method_bundle, rm):
        monkeypatch.setattr(module, "artifact_store", lambda: store)
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    monkeypatch.setattr(records, "calibration_store", lambda: store)
    monkeypatch.setattr(reads, "operating_point_store", lambda: store)
    monkeypatch.setattr(frame, "resolve_obo", write_obo)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    (tmp_path / "scratch").mkdir()
    (tmp_path / "bundles").mkdir()
    for module in (export_bundle_inputs, build_method_bundle, rm, node):
        monkeypatch.setattr(module, "scratch_root", lambda: str(tmp_path / "scratch"))
    monkeypatch.setattr(node, "bundle_root", lambda: str(tmp_path / "bundles"))
    monkeypatch.setattr(node, "runtime_image", lambda: "protea-method-runtime:test")
    monkeypatch.setattr(node, "image_on_node", lambda tag: node.ImageOnNode(tag, IMAGE_ID, DIGEST))
    monkeypatch.setattr(node, "image_describe", lambda image, code: describe_document(code, None))
    monkeypatch.setattr(node, "clear_previous_attempt", lambda name: None)
    monkeypatch.setattr(node, "run_container", _in_process)

    def fetched(path: str | None, uri: str | None) -> str:
        local = tmp_path / "ingested" / hashlib.sha256(str(uri).encode()).hexdigest()
        local.parent.mkdir(exist_ok=True)
        local.write_bytes(store.get(str(uri)))
        return str(local)

    monkeypatch.setattr(ingest, "resolve_encoder_artifact", fetched)
    return built


def _quiet(*_: Any, **__: Any) -> None:
    return None


def _raw(pg: Session, window: EvaluationSet, label: str) -> str:  # noqa: F811
    """A source's uncalibrated set on ``window``."""
    if label == "term-frequency":
        operation: Any = term_frequency.RunTermFrequencyOperation()
        payload: dict[str, Any] = {"population": "experimental", "variant": "propagated"}
    else:
        operation = homology.RunHomologyTransferOperation()
        payload = {
            "rule": "top_hit_identity",
            "identity": "local",
            "donor_policy": {"evidence_channels": ["truth"]},
        }
    payload = {**payload, "evaluation_set_id": str(window.id)}
    payload["_job_id"] = str(make_job(pg, operation.name))
    result = operation.execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["prediction_set_id"])


@pytest.fixture()
def calibrated(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, Any]:
    """The raw sets on every window, the fit, its sets on the selection window, and the image-run
    methods of its two sources declared."""
    raw = {label: {str(w.id): _raw(pg, w, label) for w in world.windows} for label in SOURCES}
    sources = [
        {
            "label": label,
            **SOURCES[label],
            "fit_inputs": {"prediction_sets": {w: raw[label][w] for w in world.fit_window_ids()}},
        }
        for label in SOURCES
    ]
    payload = {
        "name": "toy-regime-calibration-every-key",
        "fitting_windows": world.fit_window_ids(),
        "sources": sources,
        "strata": EVERY_KEY,
        "identity": "local",
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_regime_calibration")),
    }
    weights = str(
        FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result["weights_id"]
    )
    pg.commit()
    selection = str(world.selection.id)
    applied = ApplyRegimeCalibrationOperation().execute(
        pg,
        {
            "calibration_weights_id": weights,
            "evaluation_set_id": selection,
            "inputs": {label: raw[label][selection] for label in SOURCES},
            "_job_id": str(make_job(pg, "apply_regime_calibration")),
        },
        emit=_quiet,
    )
    pg.commit()
    sets = {label: applied.result["sets"][label]["prediction_set_id"] for label in SOURCES}
    native_code = pg.get(PredictionSet, uuid.UUID(sets["homology-truth"])).method.code
    toy = [methods.regime_calibration_source(native_code, label, label) for label in SOURCES]
    declared = MappingProxyType({**methods.DECLARED, **{d.code: d for d in toy}})
    monkeypatch.setattr(methods, "DECLARED", declared)
    monkeypatch.setattr(parity, "DECLARED", declared)
    return {"raw": raw, "weights": weights, "sets": sets, "native_code": native_code}


def _export(pg: Session, set_id: str, weights: str | None) -> dict[str, Any]:  # noqa: F811
    payload = {"prediction_set_id": set_id}
    if weights is not None:
        payload["model_weights_id"] = weights
    operation = export_bundle_inputs.ExportBundleInputsOperation()
    result = operation.execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _build(pg: Session, payload: dict[str, Any]) -> dict[str, Any]:  # noqa: F811
    result = build_method_bundle.BuildMethodBundleOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return result.result


def _run_and_ingest(pg: Session, method_id: str, **where: str) -> tuple[dict, uuid.UUID]:  # noqa: F811
    """run_method on the window or a query set, then its child ingestion; the run, the set."""
    job_id = make_job(pg, "run_method")
    payload = {"method_id": method_id, **where, "_job_id": str(job_id)}
    result = rm.RunMethodOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    child = pg.get(Job, uuid.UUID(result.result["ingest_job_id"]))
    assert (child.operation, child.parent_job_id) == ("ingest_method_predictions", job_id)
    ingested = ingest.IngestMethodPredictionsOperation().execute(pg, child.payload, emit=_quiet)
    pg.commit()
    return result.result, uuid.UUID(ingested.result["prediction_set_id"])


def _subset(pg: Session, accessions: list[str]) -> str:  # noqa: F811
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
    return str(row.id)


@pytest.mark.integration
@pytest.mark.parametrize("label", sorted(SOURCES))
def test_a_calibrated_source_through_the_image_equals_its_apply(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    calibrated: dict[str, Any],
    label: str,
) -> None:
    weights, native = calibrated["weights"], calibrated["sets"][label]
    code = f"{calibrated['native_code']}-{label}-container"
    exported = _export(pg, native, weights)
    payload = exported["payload"]
    selection = str(world.selection.id)
    assert (payload["method_code"], payload["evaluation_set_id"]) == (code, selection)
    files = {item["path"]: item for item in payload["inputs"]}
    assert list(files) == list(regime_calibration.FILES)
    fitting = [f"evaluation_set:{w}" for w in sorted(world.fit_window_ids())]
    assert files[regime_calibration.CALIBRATION_FILE]["refs"] == [
        f"model_weights:{weights}",
        *fitting,
    ]
    assert exported["native_method"] == pg.get(PredictionSet, uuid.UUID(native)).method.short_name
    # Each row is keyed at t0 by its evidence: its route, and the band of 80 % identity.
    rows = pq.read_table(io.BytesIO(world.store.get(files[regime_calibration.ROWS_FILE]["uri"])))
    assert rows.num_rows > 0 and set(rows["band"].to_pylist()) == {"60-90"}
    assert set(rows["route"].to_pylist()) == {ROUTES[label]}

    first, again = _build(pg, payload), _build(pg, payload)
    assert (first["compartment_found"], again["compartment_found"]) == (False, True)
    assert first["method_id"] == again["method_id"]
    method = pg.get(Method, uuid.UUID(first["method_id"]))
    assert (method.code, method.short_name, method.runtime) == (code, f"{code}-211", "container")
    pins = {pin.role: pin for pin in method.pins}
    assert set(pins) == {"bundle", "regime-calibration"}
    assert pins["regime-calibration"].refs == [f"model_weights:{weights}"]
    assert sorted(str(w.evaluation_set_id) for w in method.training_windows) == sorted(
        world.fit_window_ids()
    )

    run, image_set = _run_and_ingest(pg, first["method_id"], evaluation_set_id=selection)
    report = compare_sets(pg, uuid.UUID(native), image_set)
    assert report.equal, report.document()
    assert report.lines["native"] > 0 and report.sha256["native"] == report.sha256["image"]
    pset = pg.get(PredictionSet, image_set)
    assert pset.meta["producer"]["bundle_sha256"] == pins["bundle"].sha256
    assert pset.limit_per_entry == pg.get(PredictionSet, uuid.UUID(native)).limit_per_entry
    refuse_uncertifiable_encoding(pg, pset, world.selection)

    second, second_set = _run_and_ingest(pg, first["method_id"], evaluation_set_id=selection)
    assert (run["predictions_sha256"], run["bundle_fetched"]) == (
        second["predictions_sha256"],
        True,
    )
    assert second["bundle_fetched"] is False
    assert side_of(pg, image_set).rows == side_of(pg, second_set).rows

    subset = ["G1", "G2"]
    _, part = _run_and_ingest(pg, first["method_id"], query_set_id=_subset(pg, subset))
    restricted = compare_sets(pg, uuid.UUID(native), part, proteins=subset)
    assert restricted.equal and restricted.restricted_to == 2, restricted.document()


@pytest.mark.integration
def test_a_set_the_calibration_did_not_write_or_on_a_fitting_window_is_refused(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    calibrated: dict[str, Any],
) -> None:
    weights, selection = calibrated["weights"], str(world.selection.id)
    raw = calibrated["raw"]["homology-truth"][selection]
    with pytest.raises(BundleRefused, match="was not written by"):
        _export(pg, raw, weights)
    pg.rollback()
    first = world.fitting[0]
    checked = ApplyRegimeCalibrationOperation().execute(
        pg,
        {
            "calibration_weights_id": weights,
            "evaluation_set_id": str(first.id),
            "inputs": {label: calibrated["raw"][label][str(first.id)] for label in SOURCES},
            "fitting_window_check": True,
            "_job_id": str(make_job(pg, "apply_regime_calibration")),
        },
        emit=_quiet,
    )
    pg.commit()
    on_its_window = checked.result["sets"]["homology-truth"]["prediction_set_id"]
    with pytest.raises(BundleRefused, match="on its own fitting window"):
        _export(pg, on_its_window, weights)
    pg.rollback()
    # A calibrated set is exported with the fit it applied: its source's label, which the
    # fit names, picks the image-run method.
    with pytest.raises(BundleRefused, match="exported with the fit it applied"):
        _export(pg, calibrated["sets"]["homology-truth"], None)
