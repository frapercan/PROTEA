"""The trees over the sources against Postgres: exported, fitted and applied on the calibration world.

On the world of ``tests/helpers/calibration_world.py``, a homology vote of the truth
channel and term frequency are written on every window, calibrated together on the
three fitting windows (one regime calibration, the cell as its only key) and applied on
the selection window. Their stack, declared as rung 8 declares it, is exported with the
contract's source columns, the trees are fitted on the export with the binary objective,
and the fit is applied on the selection window from the two calibrated sets:

- the export's prefix names its release and its manifest; the fit registers
  ``reranker_over_sources`` weights whose document records the stack in its declared
  order, the export it read and a threshold per cell, and derives a method;
- the apply reads the declared targets and the t0 side only: with the window's truth
  unreachable it writes one set of the fitted method, on the window's targets, every
  score a probability, recording its inputs, its information-accretion set and each
  column's coverage; the same request hands that set back;
- inputs that are not the stack's labels, an input applied under another label of the
  calibration, an accretion table of another graph and one of another evidence regime
  are refused.

Every operation runs from its payload, as a worker would run it.
"""

from __future__ import annotations

import hashlib
import io
import json
import uuid
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core._artifact_identity import fetch_verified_to_file
from protea.core.method_seal import method_identity
from protea.core.operating_point import ReadAt, load_declared_threshold_for
from protea.core.operating_point.declared_for import applied_weights
from protea.core.operating_point.window_fields import prediction_set_row
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import _operating_point_reads as reads
from protea.core.operations import apply_reranker_over_sources as apply_trees
from protea.core.operations import export_reranker_dataset_from_sources as export_trees
from protea.core.operations import fit_reranker_over_sources as fit_trees
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_term_frequency as term_frequency
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.reranker_sources import train as cluster_stage
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS
from protea.core.reranker_sources.files import FITTED_RECORD, MANIFEST
from protea.core.reranker_sources.trainer import GRID, fit_steps
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers.calibration_world import (
    TARGETS,
    CalibrationWorld,
    add_accretion_set,
    make_calibration_world,
)
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_fit_own_annotation_ranker import write_obo

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"

#: The folds' seed: under it the nine targets cover the five folds, which the trees' nested
#: selection reads every one of (the ladder's seed leaves one fold of this world empty).
FOLD_SEED = "toy-folds-2"

#: The stack, by label: each sub-source's kind and channel, in its declared order.
SOURCES: dict[str, dict[str, Any]] = {
    "homology-truth": {"kind": "homology_vote", "channel": "truth"},
    "term-frequency": {"kind": "prior", "channel": "truth"},
}


@pytest.fixture()
def world(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> CalibrationWorld:
    built = make_calibration_world(pg, tmp_path)
    store = built.store
    monkeypatch.setattr(_TRUTH_STORE, lambda: store)
    for module in (term_frequency, homology):
        monkeypatch.setattr(module, "artifact_store", lambda: store)
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    monkeypatch.setattr(records, "calibration_store", lambda: store)
    monkeypatch.setattr(reads, "operating_point_store", lambda: store)
    monkeypatch.setattr(frame, "resolve_obo", write_obo)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    # A clean revision that names its code: a set written by a revision that names none is
    # handed back to nothing, so the reuse below would depend on the checkout running it.
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    for module in (export_trees, fit_trees, apply_trees):
        monkeypatch.setattr(module, "scratch_root", lambda: str(scratch))
    return built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _run(  # noqa: F811
    pg: Session, operation: Any, payload: dict[str, Any], emit: Any = _quiet
) -> dict[str, Any]:
    """One operation run from its payload with its job, as a worker runs it, committed."""
    job = str(make_job(pg, operation.name))
    result = operation.execute(pg, {**payload, "_job_id": job}, emit=emit).result
    pg.commit()
    return result


def _raw(pg: Session, window: Any, label: str) -> str:  # noqa: F811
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
    found = _run(pg, operation, {**payload, "evaluation_set_id": str(window.id)})
    return str(found["prediction_set_id"])


def _rows(pg: Session, set_id: str) -> list[tuple]:  # noqa: F811
    found = pg.execute(
        text(
            "SELECT s.protein_accession, t.go_id, u.score FROM prediction_score s "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "JOIN go_term t ON t.id = u.go_term_id WHERE s.prediction_set_id = :s "
            "ORDER BY 1, 2"
        ),
        {"s": set_id},
    )
    return [tuple(row) for row in found]


@pytest.fixture()
def trees(pg: Session, world: CalibrationWorld) -> dict[str, Any]:  # noqa: F811
    """The raw sets, their calibration and its sets on the selection window, the export, the fit."""
    raw = {label: {str(w.id): _raw(pg, w, label) for w in world.windows} for label in SOURCES}
    fitting = world.fit_window_ids()
    common = {
        "fitting_windows": fitting,
        "folds": {"count": 5, "seed": FOLD_SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    sources = [
        {
            "label": label,
            **SOURCES[label],
            "fit_inputs": {"prediction_sets": {w: raw[label][w] for w in fitting}},
        }
        for label in SOURCES
    ]
    calibration = _run(
        pg,
        FitRegimeCalibrationOperation(),
        {"name": "toy-sources-calibrated", "sources": sources, "strata": ["cell"], **common},
    )["weights_id"]
    selection = str(world.selection.id)
    applied = _run(
        pg,
        ApplyRegimeCalibrationOperation(),
        {
            "calibration_weights_id": calibration,
            "evaluation_set_id": selection,
            "inputs": {label: raw[label][selection] for label in SOURCES},
        },
    )
    sub_sources = [
        {
            "label": label,
            **SOURCES[label],
            "fit_inputs": {"out_of_fold_weights_id": calibration, "label_in_weights": label},
        }
        for label in SOURCES
    ]
    exported = _run(
        pg,
        export_trees.ExportRerankerDatasetFromSourcesOperation(),
        {"name": "toy-trees-over-sources", "sub_sources": sub_sources, **common},
    )
    events: list[tuple[str, dict[str, Any]]] = []

    def record(
        event: str, _message: str | None = None, fields: Any = None, _level: str = "info"
    ) -> None:
        events.append((event, dict(fields or {})))

    fitted = _run(
        pg,
        fit_trees.FitRerankerOverSourcesOperation(),
        {
            "name": "toy-trees-over-sources-binary",
            "dataset": exported["prefix"],
            "objective": "binary",
        },
        emit=record,
    )
    return {
        "calibrated": {label: applied["sets"][label]["prediction_set_id"] for label in SOURCES},
        "exported": exported,
        "fitted": fitted,
        "fit_events": events,
    }


def _apply_payload(
    world: CalibrationWorld, trees: dict[str, Any], **changes: Any
) -> dict[str, Any]:
    selection = str(world.selection.id)
    return {
        "calibration_weights_id": trees["fitted"]["weights_id"],
        "evaluation_set_id": selection,
        "inputs": trees["calibrated"],
        "information_accretion_set_id": world.accretion[selection],
        **changes,
    }


@pytest.mark.integration
def test_the_trees_are_fitted_on_the_export_and_applied_without_the_windows_truth(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    trees: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exported, fitted = trees["exported"], trees["fitted"]
    # Each grid point's curves and each outer fold's model end with an event carrying the
    # job's progress, which the worker writes on the job; the fit is the next to last step
    # and the done event, after the registration, the last.
    progress = [(event, f) for event, f in trees["fit_events"] if "_progress_current" in f]
    steps = fit_trees.job_steps(5)
    assert steps == fit_steps(GRID, 5) + 1
    assert [event for event, _ in progress] == (
        ["fit_reranker_over_sources.curve"] * len(GRID)
        + ["fit_reranker_over_sources.fold"] * 5
        + ["fit_reranker_over_sources.fitted", "fit_reranker_over_sources.done"]
    )
    assert [f["_progress_current"] for _, f in progress] == list(range(1, steps + 1))
    assert all(f["_progress_total"] == steps for _, f in progress)
    assert exported["prefix"].split("/")[0] == "reranker-over-sources"
    assert exported["fitting_rows"] and exported["rows"] >= exported["fitting_rows"]
    registered = records.read_fit(pg, world.store, fitted["weights_id"], (fit_trees.KIND,))
    document = registered.document
    assert [entry["label"] for entry in document["recipe"]["stack"]] == list(SOURCES)
    assert document["recipe"]["objective"] == "binary"
    assert document["declared_thresholds"]

    operation = apply_trees.ApplyRerankerOverSourcesOperation()
    payload = _apply_payload(world, trees)
    selection = world.selection

    def unreachable(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("an apply read the window's truth")

    with monkeypatch.context() as blocked:
        blocked.setattr("protea.core._evaluation_groundtruth.read_groundtruth", unreachable)
        blocked.setattr(method_write, "load_evaluation_data_for_set", unreachable)
        closing, get = selection.new_annotation_set_id, pg.get

        def guarded(entity: Any, key: Any, *args: Any, **kwargs: Any) -> Any:
            if key == closing:
                raise AssertionError("an apply read the window's t1 annotation set")
            return get(entity, key, *args, **kwargs)

        blocked.setattr(pg, "get", guarded)
        applied = _run(pg, operation, payload)

    rows = _rows(pg, applied["prediction_set_id"])
    assert rows and {protein for protein, _, _ in rows} <= set(TARGETS)
    assert all(0.0 <= score <= 1.0 for _, _, score in rows)
    assert applied["method_id"] == fitted["method_id"]
    pset = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    assert pset is not None and str(pset.method_id) == fitted["method_id"]
    assert pset.meta["evaluation_set_id"] == str(selection.id)
    assert pset.meta["input_sets"] == trees["calibrated"]
    assert pset.meta["information_accretion_set"]["id"] == payload["information_accretion_set_id"]
    counts = pset.meta["written_counts"]
    assert counts["targets"] == len(TARGETS) and counts["rows"] == applied["rows"]
    assert sorted(counts["inputs"]) == sorted(SOURCES)
    coverage = counts["column_coverage"]
    assert sorted(coverage) == sorted(SOURCE_FEATURE_COLUMNS)
    assert coverage["calibrated_homology_vote"] == coverage["calibrated_term_frequency"] == 1.0
    assert coverage["calibrated_neighbor"] == 0.0 and coverage["information_accretion"] == 1.0

    again = _run(pg, operation, payload)
    assert again["prediction_set_id"] == applied["prediction_set_id"] and again["skipped"]


def _cluster_fit(world: CalibrationWorld, prefix: str, root: Path) -> tuple[Path, str]:
    """The export copied out of the store as the cluster gets it, and the cluster stage's
    binary fit of it; the fit's folder and its record's sha256."""
    export, out = root / "export", root / "fit"
    export.mkdir(parents=True)
    sha = prefix.rsplit("/", 1)[1]
    manifest = fit_trees.read_manifest(world.store, prefix)
    fit_trees.export_files(world.store, prefix, manifest, export)
    fetch_verified_to_file(world.store, f"{prefix}/{MANIFEST}", sha, export / MANIFEST, "it")
    stage = ["--export", str(export), "--manifest-sha256", sha, "--objective", "binary"]
    assert cluster_stage.run([*stage, "--out", str(out), "--revision", "cluster"]) == 0
    return out, hashlib.sha256((out / FITTED_RECORD).read_bytes()).hexdigest()


def _comparable(document: dict[str, Any]) -> dict[str, Any]:
    """A fit's document without what names the fit or says where it ran."""
    kept = {k: v for k, v in document.items() if k not in ("name", "description", "cluster_fit")}
    return {**kept, "run": {k: v for k, v in document["run"].items() if k != "run_id"}}


@pytest.mark.integration
def test_a_fit_read_from_the_cluster_registers_the_fit_made_here(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    trees: dict[str, Any],
    tmp_path: Path,
) -> None:
    """The cluster stage fits a copy of the export with the platform's code; read back and
    held to the export, its fit registers the document the platform's own fit registered:
    the same boosters, choices, curves, cell maps, thresholds and run record."""
    prefix = trees["exported"]["prefix"]
    folder, sha = _cluster_fit(world, prefix, tmp_path / "cluster")
    payload = {"name": "toy-trees-from-the-cluster", "dataset": prefix, "objective": "binary"}
    events: list[tuple[str, dict[str, Any]]] = []

    def record(event: str, _message: Any = None, fields: Any = None, _level: Any = None) -> None:
        events.append((event, dict(fields or {})))

    read = _run(
        pg,
        fit_trees.FitRerankerOverSourcesOperation(),
        {**payload, "trees_dir": str(folder), "record_sha256": sha},
        emit=record,
    )
    here = records.read_fit(pg, world.store, trees["fitted"]["weights_id"], (fit_trees.KIND,))
    there = records.read_fit(pg, world.store, read["weights_id"], (fit_trees.KIND,))
    assert _comparable(there.document) == _comparable(here.document)
    # A fit made here records no cluster run, so its document is the one it was before.
    assert "cluster_fit" not in here.document
    ran = there.document["cluster_fit"]
    assert (ran["record_sha256"], ran["revision"], ran["largest_gap"]) == (sha, "cluster", 0.0)
    assert ran["reproduced_rows"] > 0
    assert there.document["description"].endswith("read back, held to the export.")
    # Nothing is fitted here: no curve and no fold, the read and then the fit's end.
    named = [event for event, _ in events if event.startswith("fit_reranker_over_sources.")]
    assert named == [
        "fit_reranker_over_sources.cluster_fit",
        "fit_reranker_over_sources.fitted",
        "fit_reranker_over_sources.done",
    ]
    # Where a fit was computed is not part of its identity: read under the name the platform
    # fitted it with, the cluster's fit is the platform's own weights.
    cluster = {"trees_dir": str(folder), "record_sha256": sha}
    same = _run(
        pg,
        fit_trees.FitRerankerOverSourcesOperation(),
        {**payload, **cluster, "name": "toy-trees-over-sources-binary"},
    )
    assert same["weights_id"] == trees["fitted"]["weights_id"]
    # A fit of another objective than the payload's, or a record that is not the one named,
    # is refused before anything is registered.
    weights = text("SELECT count(*) FROM model_weights WHERE kind = :kind")
    before = pg.execute(weights, {"kind": fit_trees.KIND}).scalar_one()
    refused = [
        ({**cluster, "objective": "lambdarank"}, "its \\['objective', 'parameters'\\] differ"),
        ({**cluster, "record_sha256": "0" * 64}, "the cluster fit in .* hashes to"),
    ]
    for change, match in refused:
        with pytest.raises(CalibrationRefused, match=match):
            _run(
                pg,
                fit_trees.FitRerankerOverSourcesOperation(),
                {**payload, "name": "refused", **change},
            )
        pg.rollback()
    assert pg.execute(weights, {"kind": fit_trees.KIND}).scalar_one() == before


@pytest.mark.integration
def test_a_set_of_the_trees_is_read_at_the_thresholds_its_fit_declared(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    trees: dict[str, Any],
) -> None:
    """The path a reading and a comparison at a fixed point read a declared threshold by: the
    trees' set names their weights as the weights it applied, so it is read at the thresholds
    the fit declared, on the window it was applied to. A comparison first holds both sets to
    the method seal, which classifies every field the trees' set carries."""
    fitted = trees["fitted"]
    operation = apply_trees.ApplyRerankerOverSourcesOperation()
    applied = _run(pg, operation, _apply_payload(world, trees))
    row = prediction_set_row(pg, applied["prediction_set_id"])
    assert row is not None
    assert fitted["weights_id"] in applied_weights(pg, row["method_id"])
    read = ReadAt(row, str(world.selection.id))
    declared = load_declared_threshold_for(pg, fitted["weights_id"], world.store, read)
    registered = records.read_fit(pg, world.store, fitted["weights_id"], (fit_trees.KIND,))
    block = registered.document["declared_thresholds"]
    assert declared.kind == fit_trees.KIND and declared.weights_id == fitted["weights_id"]
    assert declared.taus == {cell: float(entry["tau"]) for cell, entry in block.items()}
    identity = method_identity(row)
    assert identity["information_accretion_set"] == row["meta"]["information_accretion_set"]


@pytest.mark.integration
def test_the_apply_refuses_inputs_and_tables_the_export_did_not_read(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    trees: dict[str, Any],
) -> None:
    operation = apply_trees.ApplyRerankerOverSourcesOperation()
    calibrated = trees["calibrated"]
    one = {"homology-truth": calibrated["homology-truth"]}
    with pytest.raises(CalibrationRefused, match="the trees were fitted on sub-sources"):
        _run(pg, operation, _apply_payload(world, trees, inputs=one))
    pg.rollback()
    crossed = {
        "homology-truth": calibrated["term-frequency"],
        "term-frequency": one["homology-truth"],
    }
    with pytest.raises(CalibrationRefused, match="the fit read them for 'homology-truth'"):
        _run(pg, operation, _apply_payload(world, trees, inputs=crossed))
    pg.rollback()
    other_graph = world.accretion[world.fit_window_ids()[0]]
    with pytest.raises(CalibrationRefused, match="table of its own graph"):
        _run(pg, operation, _apply_payload(world, trees, information_accretion_set_id=other_graph))
    pg.rollback()
    selection = world.selection
    other_regime = add_accretion_set(
        pg, selection.pivot_snapshot_id, selection.old_annotation_set_id, world.root, "other"
    )
    pg.commit()
    with pytest.raises(CalibrationRefused, match="evidence regime 'other'"):
        _run(
            pg,
            operation,
            _apply_payload(world, trees, information_accretion_set_id=str(other_regime.id)),
        )


def _calibrated(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    name: str,
    fit_inputs: dict[str, dict[str, Any]],
) -> str:
    """A regime calibration of the stack's sources, each read as ``fit_inputs`` names."""
    sources = [
        {"label": label, **SOURCES[label], "fit_inputs": fit_inputs[label]} for label in SOURCES
    ]
    common = {
        "fitting_windows": world.fit_window_ids(),
        "folds": {"count": 5, "seed": FOLD_SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    payload = {"name": name, "sources": sources, "strata": ["cell"], **common}
    return str(_run(pg, FitRegimeCalibrationOperation(), payload)["weights_id"])


def _export(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    calibration: str,
) -> dict[str, Any]:
    sub_sources = [
        {
            "label": label,
            **SOURCES[label],
            "fit_inputs": {"out_of_fold_weights_id": calibration, "label_in_weights": label},
        }
        for label in SOURCES
    ]
    payload = {
        "name": "toy-trees-over-a-lower-level",
        "sub_sources": sub_sources,
        "fitting_windows": world.fit_window_ids(),
        "folds": {"count": 5, "seed": FOLD_SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    return _run(pg, export_trees.ExportRerankerDatasetFromSourcesOperation(), payload)


@pytest.mark.integration
def test_a_sub_source_calibrated_from_out_of_fold_rows_is_exported_with_those_rows_as_raw(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
) -> None:
    """A calibration that read a fitting window from a lower level's out-of-fold rows (the
    own-annotation ranker's way) has no raw set there: the export reads those rows instead.
    A kind read for its donors is refused without a set."""
    raw = {label: {str(w.id): _raw(pg, w, label) for w in world.fitting} for label in SOURCES}
    sets = {label: {"prediction_sets": raw[label]} for label in SOURCES}
    lower = _calibrated(pg, world, "toy-sources-lower-level", sets)
    from_lower = {
        label: {"out_of_fold_weights_id": lower, "label_in_weights": label} for label in SOURCES
    }

    upper = _calibrated(
        pg,
        world,
        "toy-sources-over-a-lower-level",
        {"homology-truth": sets["homology-truth"], "term-frequency": from_lower["term-frequency"]},
    )
    exported = _export(pg, world, upper)
    assert exported["fitting_rows"] and exported["rows"] >= exported["fitting_rows"]
    manifest = json.loads(
        Path(exported["files"]["reranker-dataset.json"]["uri"].removeprefix("file://")).read_text()
    )
    origins = {entry["label"]: entry["raw_scores"] for entry in manifest["stack"]}
    assert origins == {
        "homology-truth": {"form": "stored_sets"},
        "term-frequency": {
            "form": "out_of_fold_rows",
            "out_of_fold_weights_id": lower,
            "label_in_weights": "term-frequency",
        },
    }
    artifact = records.out_of_fold_artifact(
        world.store, records.read_fit(pg, world.store, lower, ("regime_calibration",))
    )
    matched = 0
    for name, file in exported["files"].items():
        if not name.startswith("window-"):
            continue
        table = pq.read_table(io.BytesIO(Path(file["uri"].removeprefix("file://")).read_bytes()))
        window = str(table["window"][0])
        held = artifact.rows("term-frequency", window)
        lower_score = dict(
            zip(
                zip(held["accession"].to_pylist(), held["term"].to_pylist(), strict=True),
                held["score"].to_pylist(),
                strict=True,
            )
        )
        exported_raw = table["raw_term_frequency"].to_pylist()
        assert any(value == value for value in exported_raw)  # not every row NaN
        pairs = zip(table["accession"].to_pylist(), table["go_id"].to_pylist(), strict=True)
        for pair, value in zip(pairs, exported_raw, strict=True):
            if pair in lower_score:
                # Restored under the window's ancestry: a term holds at least its own score.
                assert value >= lower_score[pair] - 1e-12
                matched += value == lower_score[pair]
    assert matched

    donors_from_lower = _calibrated(pg, world, "toy-sources-all-over-a-lower-level", from_lower)
    with pytest.raises(CalibrationRefused, match="read no raw set"):
        _export(pg, world, donors_from_lower)
