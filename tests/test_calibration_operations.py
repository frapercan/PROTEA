"""The calibration operations against Postgres: a reading fitted, applied, read and guarded.

On the small cut of ``tests/helpers/native_methods.py`` (one window of LAFA's frame,
role ``training``, three targets with their truth in a local store), term frequency is
written for the window's declared targets, a reading of it is fitted
(``fit_regime_calibration`` with the cell as its only key) and applied
(``apply_regime_calibration``):

- the fit registers ``regime_calibration`` weights whose document declares a threshold
  per cell, records the fold assignment drawn over the instance's photos, keeps the
  out-of-fold artifact (restored, by window and source) in the store, and derives a
  method that names the window as its fitting window and pins the weights;
- the apply reads the window's declared targets and its t0 side only: with the
  window's truth unreachable it writes the same rows, and it refuses a window that
  declares no target set; its set names the method, its input and the targets;
- the leakage guard follows a set's inputs; a fit refuses a window that is not a
  fitting window; ``pick_on_fitting_windows`` keeps the reference when no candidate
  gains, and a confirmation of such a pick is refused.

Every operation runs from its payload, as a worker would run it.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core._evaluation_leakage import refuse_uncertifiable_encoding
from protea.core.calibration.artifacts import read_artifact
from protea.core.calibration.folds import fold_assignment, instance_photos
from protea.core.leakage_guard import LeakageRefusal
from protea.core.method_seal import method_identity
from protea.core.operating_point import load_declared_threshold
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import run_term_frequency as term_frequency
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations._paired_panels_choice import refuse_unless_its_pick
from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.operations.pick_on_fitting_windows import PickOnFittingWindowsOperation
from protea.core.query_population import population_of
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import ALIAS, TERMS, World, make_world, whole_row

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
SEED = "ladder-folds-1"
NAMESPACES = {"P": "biological_process", "F": "molecular_function", "C": "cellular_component"}


def _obo() -> str:
    blocks = ["format-version: 1.2\n"]
    for go_id, (aspect, parents) in TERMS.items():
        lines = [f"[Term]\nid: {go_id}\nname: {go_id}\nnamespace: {NAMESPACES[aspect]}"]
        if go_id == ALIAS[1]:
            lines.append(f"alt_id: {ALIAS[0]}")
        lines += [f"is_a: {parent}" for parent in parents]
        blocks.append("\n".join(lines) + "\n")
    return "\n".join(blocks)


def _ia() -> str:
    roots = {"GO:0008150", "GO:0003674", "GO:0005575"}
    return "".join(f"{t}\t{0.0 if t in roots else 1.5}\n" for t in TERMS)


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

    def obo(tmpdir: str, _snapshot: Any, _emit: Any) -> str:
        path = Path(tmpdir) / "go.obo"
        path.write_text(_obo())
        return str(path)

    def ia(tmpdir: str, *_args: Any) -> str:
        path = Path(tmpdir) / "ia.tsv"
        path.write_text(_ia())
        return str(path)

    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(term_frequency, "artifact_store", lambda: built.store)
    monkeypatch.setattr(records, "calibration_store", lambda: built.store)
    monkeypatch.setattr(frame, "resolve_obo", obo)
    monkeypatch.setattr(frame, "resolve_ia_file", ia)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    return built


def _declare_targets(pg: Session, world: World) -> QuerySet:
    accessions = ["T1", "T2", "T3"]
    row = QuerySet(
        name="evaluation-targets-toy",
        source_kind="evaluation_targets",
        evaluation_set_id=world.window.id,
        artifact_uri="file:///targets",
        content_sha256=population_of(accessions)["sha256"],
        description="The window's targets.",
        job_id=make_job(pg, "export_evaluation_targets"),
    )
    pg.add(row)
    pg.flush()
    sequence = pg.execute(select(Sequence).limit(1)).scalar_one()
    pg.add_all(
        QuerySetEntry(query_set_id=row.id, accession=a, sequence_id=sequence.id) for a in accessions
    )
    pg.commit()
    return row


def _term_frequency(pg: Session, world: World) -> str:
    payload = {
        "evaluation_set_id": str(world.window.id),
        "population": "experimental",
        "variant": "propagated",
        "_job_id": str(make_job(pg, "run_term_frequency")),
    }
    result = term_frequency.RunTermFrequencyOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["prediction_set_id"])


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _fit(pg: Session, world: World, source_set: str, name: str = "toy-reading-frequency") -> dict:
    window = str(world.window.id)
    payload = {
        "name": name,
        "fit_windows": [window],
        "sources": [
            {
                "label": "term-frequency",
                "kind": "prior",
                "fit_inputs": {"prediction_sets": {window: source_set}},
            }
        ],
        "strata": ["cell"],
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_id": str(uuid.uuid4()),
        "_job_id": str(make_job(pg, "fit_regime_calibration")),
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _apply(pg: Session, world: World, weights: str, source_set: str) -> dict:
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(world.window.id),
        "inputs": {"term-frequency": source_set},
        "_job_id": str(make_job(pg, "apply_regime_calibration")),
    }
    return ApplyRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result


def _rows(pg: Session, set_id: str) -> list[tuple]:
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


@pytest.mark.integration
def test_a_reading_is_fitted_on_the_fitting_window_and_records_what_it_read(
    pg: Session, world: World
) -> None:
    _declare_targets(pg, world)
    source = _term_frequency(pg, world)
    result = _fit(pg, world, source)
    weights = pg.get(ModelWeights, uuid.UUID(result["weights_id"]))
    assert weights is not None and weights.kind == "regime_calibration"
    registered = records.read_fit(pg, world.store, result["weights_id"], ("regime_calibration",))
    document = registered.document
    assert document["recipe"]["strata"] == ["cell"] and document["fit_windows"] == [
        str(world.window.id)
    ]
    expected = fold_assignment(pg, instance_photos(pg, 227), SEED, 5)
    assert document["folds"]["digest"] == expected.digest
    assert (
        document["declared_thresholds"]
        == document["sources"]["term-frequency"]["declared_thresholds"]
    )
    declared = load_declared_threshold(pg, result["weights_id"], world.store)
    assert declared.kind == "regime_calibration" and declared.taus
    artifact = records.out_of_fold_rows(world.store, registered)
    pairs = set(zip(artifact["protein"].to_pylist(), artifact["aspect"].to_pylist(), strict=True))
    assert pairs <= {("T3", "BPO"), ("T2", "CCO"), ("T1", "MFO")}
    assert set(artifact["source"].to_pylist()) == {"term-frequency"}
    assert set(artifact["window"].to_pylist()) == {str(world.window.id)}
    assert all(0.0 <= s <= 1.0 for s in artifact["score"].to_pylist())
    assert read_artifact(world.store.get(document["out_of_fold"]["uri"])).num_rows
    method = pg.get(Method, uuid.UUID(result["method_id"]))
    assert method is not None and method.family == "embedding-reranker"
    assert [(w.evaluation_set_id, w.role) for w in method.training_windows] == [
        (world.window.id, "fit")
    ]
    assert any(f"model_weights:{weights.id}" in (pin.refs or []) for pin in method.pins)
    window_record = document["windows"][0]
    assert window_record["benchmark_pairs"] == 3 and "t0_category_disagreement" in window_record


@pytest.mark.integration
def test_the_apply_reads_the_declared_targets_and_never_the_truth(
    pg: Session, world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _term_frequency(pg, world)
    weights = _fit(pg, world, source)["weights_id"]
    with pytest.raises(CalibrationRefused, match="declares no target set"):
        _apply(pg, world, weights, source)
    pg.rollback()
    targets = _declare_targets(pg, world)

    def unreachable(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("an apply read the window's truth")

    with monkeypatch.context() as blocked:
        blocked.setattr("protea.core._evaluation_groundtruth.read_groundtruth", unreachable)
        blocked.setattr(method_write, "load_evaluation_data_for_set", unreachable)
        closing, get = world.window.new_annotation_set_id, pg.get

        def guarded(entity: Any, key: Any, *args: Any, **kwargs: Any) -> Any:
            if key == closing:
                raise AssertionError("an apply read the window's t1 annotation set")
            return get(entity, key, *args, **kwargs)

        blocked.setattr(pg, "get", guarded)
        blind = _apply(pg, world, weights, source)
        blind_set = blind["sets"]["term-frequency"]["prediction_set_id"]
        blind_rows = _rows(pg, blind_set)
    pg.rollback()
    seen = _apply(pg, world, weights, source)
    pset_id = seen["sets"]["term-frequency"]["prediction_set_id"]
    assert _rows(pg, pset_id) == blind_rows and blind_rows
    assert all(0.0 <= score <= 1.0 for _, _, score in blind_rows)
    pset = pg.get(PredictionSet, uuid.UUID(pset_id))
    assert pset is not None and pset.query_set_id == targets.id
    assert pset.meta["input_sets"] == {"term-frequency": source}
    assert set(pset.meta["input_identities"]) == {"term-frequency"}
    assert pset.meta["evaluation_set_id"] == str(world.window.id)
    method_identity(whole_row(pg, pset.id))
    again = _apply(pg, world, weights, source)
    assert again["sets"]["term-frequency"] == {"prediction_set_id": pset_id, "skipped": True}


@pytest.mark.integration
def test_the_guard_follows_a_sets_inputs(pg: Session, world: World) -> None:
    _declare_targets(pg, world)
    source = _term_frequency(pg, world)
    weights = _fit(pg, world, source)["weights_id"]
    applied = _apply(pg, world, weights, source)["sets"]["term-frequency"]["prediction_set_id"]
    pg.commit()
    clean = pg.get(PredictionSet, uuid.UUID(source))
    assert clean is not None
    refuse_uncertifiable_encoding(pg, clean, world.window)
    reader = PredictionSet(
        method_id=clean.method_id,
        annotation_set_id=world.window.old_annotation_set_id,
        ontology_snapshot_id=world.window.pivot_snapshot_id,
        limit_per_entry=1,
        meta={"input_sets": {"calibrated": applied}},
    )
    pg.add(reader)
    pg.flush()
    applied_set = pg.get(PredictionSet, uuid.UUID(applied))
    with pytest.raises(LeakageRefusal, match="fit window .* ends at release 227"):
        refuse_uncertifiable_encoding(pg, applied_set, world.window)
    with pytest.raises(LeakageRefusal, match="read its input 'calibrated'"):
        refuse_uncertifiable_encoding(pg, reader, world.window)


@pytest.mark.integration
def test_a_fit_refuses_a_window_that_is_not_a_fitting_window(pg: Session, world: World) -> None:
    source = _term_frequency(pg, world)
    world.window.window_role = "validation"
    pg.commit()
    with pytest.raises(CalibrationRefused, match="fitting"):
        _fit(pg, world, source)


@pytest.mark.integration
def test_a_pick_without_a_gain_keeps_the_reference_and_has_nothing_to_confirm(
    pg: Session, world: World
) -> None:
    source = _term_frequency(pg, world)
    first = _fit(pg, world, source, "toy-reading-frequency-a")["weights_id"]
    second = _fit(pg, world, source, "toy-reading-frequency-b")["weights_id"]
    payload = {
        "candidates": [
            {"label": "a", "weights_id": first},
            {"label": "b", "weights_id": second},
        ],
        "reference": "a",
        "order": ["a", "b"],
    }
    result = PickOnFittingWindowsOperation().execute(pg, payload, emit=_quiet).result
    assert result["pick"]["picked"] == "a" and result["pick"]["reference_stays"]
    assert np.allclose(list(result["images"]["a"].values()), list(result["images"]["b"].values()))
    job = Job(
        operation="pick_on_fitting_windows",
        queue_name="protea.jobs",
        status=JobStatus.SUCCEEDED,
        payload=payload,
    )
    pg.add(job)
    pg.flush()
    pg.add(JobEvent(job_id=job.id, event="job.succeeded", fields={"result": result}))
    pg.flush()
    comparison = ComparePairedPanelsPayload.model_validate(
        {
            "evaluation_result_id": str(uuid.uuid4()),
            "baseline_evaluation_result_id": str(uuid.uuid4()),
            "operating_point": "fixed",
            "declared_threshold_id": second,
            "baseline_declared_threshold_id": first,
            "interval_family": "simultaneous",
            "interval_method": "percentile",
            "ladder_declaration": {
                "rung": "search_space_transform",
                "role": "choice_confirmation",
                "label": "search_space_transform",
                "choice_pick_job_id": str(job.id),
            },
        }
    )
    with pytest.raises(PanelComparabilityError, match="nothing to confirm"):
        refuse_unless_its_pick(pg, comparison, None)


def _naive(pg: Session, world: World) -> str:
    payload = {
        "evaluation_set_id": str(world.window.id),
        "population": "reviewed_experimental",
        "variant": "lafa_direct",
        "_job_id": str(make_job(pg, "run_term_frequency")),
    }
    result = term_frequency.RunTermFrequencyOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["prediction_set_id"])


def _reading(pg: Session, world: World, source: str, label: str) -> str:
    window = str(world.window.id)
    payload = {
        "name": f"toy-reading-{label}",
        "fit_windows": [window],
        "sources": [
            {"label": label, "kind": "prior", "fit_inputs": {"prediction_sets": {window: source}}}
        ],
        "strata": ["cell"],
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_id": str(uuid.uuid4()),
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


def _applied_reading(pg: Session, world: World, weights: str, label: str, source: str) -> str:
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(world.window.id),
        "inputs": {label: source},
    }
    result = ApplyRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["sets"][label]["prediction_set_id"])


def _gate(pg: Session, world: World, weights: str, inputs: dict[str, str]) -> dict:
    from protea.core.operations.apply_calibrated_maximum import ApplyCalibratedMaximumOperation

    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(world.window.id),
        "inputs": inputs,
    }
    return ApplyCalibratedMaximumOperation().execute(pg, payload, emit=_quiet).result


@pytest.mark.integration
def test_the_identity_gate_and_the_guarantee_complete_a_stack(pg: Session, world: World) -> None:
    from protea.core.operations._paired_panels_choice import (
        is_guaranteed,
        refuse_guaranteed_arms,
    )
    from protea.core.operations.apply_coverage_guarantee import ApplyCoverageGuaranteeOperation
    from protea.core.operations.fit_calibrated_maximum import FitCalibratedMaximumOperation

    _declare_targets(pg, world)
    window = str(world.window.id)
    raw = {"prior": _term_frequency(pg, world), "naive": _naive(pg, world)}
    readings = {label: _reading(pg, world, raw[label], label) for label in raw}
    sources = [
        {
            "label": label,
            "kind": "prior",
            "fit_inputs": {"out_of_fold_weights_id": readings[label], "label_in_weights": label},
        }
        for label in raw
    ]
    fitted = (
        FitCalibratedMaximumOperation()
        .execute(
            pg,
            {
                "name": "toy-identity-gate",
                "fit_windows": [window],
                "sources": sources,
                "folds": {"count": 5, "seed": SEED},
                "information_accretion_set_id": str(uuid.uuid4()),
            },
            emit=_quiet,
        )
        .result
    )
    pg.commit()
    gate = records.read_fit(pg, world.store, fitted["weights_id"], ("calibrated_maximum",))
    record = gate.document["sources"]["toy-identity-gate"]["record"]
    assert record["combination"]["rule"] == "calibrated_maximum"
    assert record["winner_shares"] and gate.document["declared_thresholds"]

    inputs = {
        label: _applied_reading(pg, world, readings[label], label, raw[label]) for label in raw
    }
    with pytest.raises(CalibrationRefused, match="was not applied from weights"):
        _gate(pg, world, fitted["weights_id"], {"prior": inputs["naive"], "naive": inputs["prior"]})
    pg.rollback()
    combined = _gate(pg, world, fitted["weights_id"], inputs)
    pg.commit()
    delivered = (
        ApplyCoverageGuaranteeOperation()
        .execute(
            pg,
            {
                "prediction_set_id": combined["prediction_set_id"],
                "evaluation_set_id": window,
                "declared_threshold_id": fitted["weights_id"],
                "reserve_prediction_set_id": raw["prior"],
                "rule": "raise_best_unknown_term_to_declared_threshold",
            },
            emit=_quiet,
        )
        .result
    )
    pg.commit()
    assert delivered["pairs"] > 0
    assert (
        delivered["covered"] + delivered["forced"] + delivered["reserve"] + delivered["uncovered"]
        == delivered["pairs"]
    )
    rows = {
        "delivered": whole_row(pg, uuid.UUID(delivered["prediction_set_id"])),
        "combined": whole_row(pg, uuid.UUID(combined["prediction_set_id"])),
    }
    assert is_guaranteed(pg, rows["delivered"]) and not is_guaranteed(pg, rows["combined"])
    assert rows["delivered"]["meta"]["input_sets"] == {
        "prediction_set": combined["prediction_set_id"],
        "reserve_prediction_set": raw["prior"],
    }
    method_identity(rows["delivered"])
    adoption = ComparePairedPanelsPayload.model_validate(
        {
            "evaluation_result_id": str(uuid.uuid4()),
            "baseline_evaluation_result_id": str(uuid.uuid4()),
            "ladder_declaration": {
                "rung": "calibrated_maximum",
                "role": "against_reference",
                "stack_version": 1,
            },
        }
    )
    with pytest.raises(PanelComparabilityError, match="reads arms without it"):
        refuse_guaranteed_arms(pg, adoption, (rows["delivered"], rows["combined"]))
    cost = ComparePairedPanelsPayload.model_validate(
        {
            "evaluation_result_id": str(uuid.uuid4()),
            "baseline_evaluation_result_id": str(uuid.uuid4()),
            "ladder_declaration": {
                "rung": "calibrated_maximum",
                "role": "coverage_guarantee_cost",
                "stack_version": 1,
            },
        }
    )
    refuse_guaranteed_arms(pg, cost, (rows["delivered"], rows["combined"]))
    with pytest.raises(PanelComparabilityError, match="the set it completed"):
        refuse_guaranteed_arms(pg, cost, (rows["combined"], rows["delivered"]))


def _homology(pg: Session, world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    from protea.core.operations import run_homology_transfer as homology
    from tests.helpers.native_methods import add_self_scores

    add_self_scores(pg, world)
    pg.commit()
    monkeypatch.setattr(homology, "artifact_store", lambda: world.store)
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    result = (
        homology.RunHomologyTransferOperation()
        .execute(
            pg,
            {
                "evaluation_set_id": str(world.window.id),
                "rule": "top_hit_identity",
                "identity": "local",
                "donor_policy": {"evidence_channels": ["truth"]},
            },
            emit=_quiet,
        )
        .result
    )
    pg.commit()
    return str(result["prediction_set_id"])


def _regime(pg: Session, world: World, source: str, strata: list[str], name: str) -> str:
    window = str(world.window.id)
    payload = {
        "name": name,
        "fit_windows": [window],
        "sources": [
            {
                "label": "homology-truth",
                "kind": "homology_vote",
                "channel": "truth",
                "fit_inputs": {"prediction_sets": {window: source}},
            }
        ],
        "strata": strata,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_id": str(uuid.uuid4()),
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


def _apply_homology(pg: Session, world: World, weights: str, source: str) -> dict:
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(world.window.id),
        "inputs": {"homology-truth": source},
    }
    return ApplyRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result


@pytest.mark.integration
def test_a_homology_vote_is_keyed_by_its_best_donors_route_and_band(
    pg: Session, world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from protea.core.t0_category import t0_categories

    _declare_targets(pg, world)
    source = _homology(pg, world, tmp_path, monkeypatch)
    every_key = ["cell", "source", "channel", "route", "identity_band"]
    weights = _regime(pg, world, source, every_key, "toy-regime-homology")
    document = records.read_fit(pg, world.store, weights, ("regime_calibration",)).document
    entry = document["sources"]["homology-truth"]
    # T1's pair in molecular function: its best voter is D1, a truth member (route
    # experimental), at fident 0.8 (band 60-90); the aspect's root, which the vote
    # leaves out and the restoration adds, takes D1's donor too.
    category = t0_categories(pg, world.window, ["T1"]).category("T1", "F").code
    keys = {row["stratum"] for row in entry["record"]["before"]}
    assert keys == {f"{category}:MFO|homology-truth|truth|experimental|60-90"}
    assert entry["stratum_values"] == {
        "channel": ["truth"],
        "route": ["experimental"],
        "band": ["60-90"],
    }
    # On the window's other pairs the vote reaches T1's twin (band >90) and, for T2,
    # D1 at 30 % (band <=30): values no fitting window held, so the apply refuses.
    with pytest.raises(CalibrationRefused, match="feature coverage") as refused:
        _apply_homology(pg, world, weights, source)
    assert "<=30" in str(refused.value) and ">90" in str(refused.value)
    pg.rollback()
    by_route = _regime(
        pg, world, source, ["cell", "source", "channel", "route"], "toy-regime-homology-routes"
    )
    written = _apply_homology(pg, world, by_route, source)["sets"]["homology-truth"]
    assert written["rows"] > 0 and written["rows_scored_by_the_source_map"] > 0
