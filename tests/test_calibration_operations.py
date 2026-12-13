"""The calibration operations against Postgres: fitted on three windows, applied on the selection.

On the world of ``tests/helpers/calibration_world.py`` (three fitting windows of
LAFA's frame and the selection window, nine targets in the no-knowledge category, their
truth in a local store, each window's information-accretion set a local file), term
frequency and a homology vote are written on every window, readings and regime
calibrations are fitted on the fitting windows (each weighted by its own accretion set,
read and checked as an evaluation reads it) and applied on the selection window:

- a fit registers ``regime_calibration`` weights whose document declares a threshold
  per cell, records the fold assignment drawn over the instance's photos, keeps the
  out-of-fold artifact (restored, by window and source) in the store, and derives a
  method that names the fitting windows and pins the weights;
- an apply reads the window's declared targets and its t0 side only: with the
  window's truth unreachable it writes the same rows; its set names the method, its
  input and the targets;
- an apply records its input's stored rows and what the restoration before the map
  raised and added: the three roots per target on the propagated term frequency, which
  leaves them out, and five ancestors per target on the direct one;
- a source's sets are one arm at every fitting window and on its apply, a set is read
  at the thresholds of the weights it was applied from, and a choice's confirmation
  reads the picked candidate's set against the reference's on the selection window,
  once per choice: any other read of the choice, queued, running or done, refuses it;
- the leakage guard follows a set's inputs; a fit refuses a window that is not a
  fitting window, an accretion set of another graph or counted after its window's
  start, and an input that read a corpus or a photo later than its window's start; a
  declared threshold is read only on a window that starts after its labels end; ``pick_on_fitting_windows`` keeps the reference when no candidate
  gains, and a confirmation of such a pick is refused; the identity gate and the
  coverage guarantee complete a stack; a homology vote is keyed by its best donor's
  route and band, and a band no fitting window held is refused on the apply; the
  calibration identity of a calibration of two sources is picked once, on the image of
  rung 8's maximum fitted under each identity.

Every operation runs from its payload, as a worker would run it.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core._evaluation_leakage import refuse_uncertifiable_encoding
from protea.core.calibration.artifacts import read_artifact
from protea.core.calibration.folds import fold_assignment, instance_photos
from protea.core.leakage_guard import LeakageRefusal
from protea.core.method_seal import method_identity
from protea.core.operating_point import DeclaredThresholdUnreadable, load_declared_threshold
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import _operating_point_reads as reads
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_term_frequency as term_frequency
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations._paired_panels_choice import (
    refuse_a_confirmed_pair,
    refuse_unless_its_pick,
)
from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.operations.pick_on_fitting_windows import PickOnFittingWindowsOperation
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.calibration_world import (
    SEED,
    TARGETS,
    CalibrationWorld,
    add_accretion_set,
    make_calibration_world,
)
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import ALIAS, TERMS, whole_row

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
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
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> CalibrationWorld:
    built = make_calibration_world(pg, tmp_path)

    def obo(tmpdir: str, _snapshot: Any, _emit: Any) -> str:
        path = Path(tmpdir) / "go.obo"
        path.write_text(_obo())
        return str(path)

    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(term_frequency, "artifact_store", lambda: built.store)
    monkeypatch.setattr(homology, "artifact_store", lambda: built.store)
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    monkeypatch.setattr(records, "calibration_store", lambda: built.store)
    monkeypatch.setattr(reads, "operating_point_store", lambda: built.store)
    monkeypatch.setattr(frame, "resolve_obo", obo)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    return built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _term_frequency(
    pg: Session,
    window: EvaluationSet,
    variant: str = "propagated",
    population: str = "experimental",
) -> str:
    payload = {
        "evaluation_set_id": str(window.id),
        "population": population,
        "variant": variant,
        "_job_id": str(make_job(pg, "run_term_frequency")),
    }
    result = term_frequency.RunTermFrequencyOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["prediction_set_id"])


def _naive(pg: Session, window: EvaluationSet) -> str:
    return _term_frequency(pg, window, "lafa_direct", "reviewed_experimental")


def _homology(pg: Session, window: EvaluationSet) -> str:
    result = (
        homology.RunHomologyTransferOperation()
        .execute(
            pg,
            {
                "evaluation_set_id": str(window.id),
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


def _on_every_window(world: CalibrationWorld, write: Any) -> dict[str, str]:
    """A writer's set on every window, by window id."""
    return {str(window.id): write(window) for window in world.windows}


def _fitting(world: CalibrationWorld, sets: dict[str, str]) -> dict[str, str]:
    return {window: sets[window] for window in world.fit_window_ids()}


def _fit(
    pg: Session,
    world: CalibrationWorld,
    sources: list[dict[str, Any]],
    strata: list[str],
    name: str,
    accretion: dict[str, str] | None = None,
    **options: Any,
) -> dict[str, Any]:
    payload = {
        "name": name,
        "fitting_windows": world.fit_window_ids(),
        "sources": sources,
        "strata": strata,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": accretion or world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_regime_calibration")),
        **options,
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _reading(
    pg: Session,
    world: CalibrationWorld,
    sets: dict[str, str],
    label: str,
    name: str,
    accretion: dict[str, str] | None = None,
) -> dict[str, Any]:
    """An arm's reading: one source, the cell as its only key."""
    fit_inputs = {"prediction_sets": _fitting(world, sets)}
    source = {"label": label, "kind": "prior", "fit_inputs": fit_inputs}
    return _fit(pg, world, [source], ["cell"], name, accretion)


def _apply(
    pg: Session,
    window: EvaluationSet,
    weights: str,
    inputs: dict[str, str],
    fitting_window_check: bool = False,
) -> dict[str, Any]:
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(window.id),
        "inputs": inputs,
        "fitting_window_check": fitting_window_check,
        "_job_id": str(make_job(pg, "apply_regime_calibration")),
    }
    return ApplyRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result


def _applied(
    pg: Session,
    window: EvaluationSet,
    weights: str,
    label: str,
    source: str,
    fitting_window_check: bool = False,
) -> str:
    """The set a one-source apply wrote on ``window``."""
    result = _apply(pg, window, weights, {label: source}, fitting_window_check)
    pg.commit()
    return str(result["sets"][label]["prediction_set_id"])


def _written_counts(pg: Session, set_id: str) -> dict[str, Any]:
    pset = pg.get(PredictionSet, uuid.UUID(set_id))
    assert pset is not None
    return dict(pset.meta["written_counts"])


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
def test_a_reading_is_fitted_on_the_fitting_windows_and_records_what_it_read(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    result = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")
    weights = pg.get(ModelWeights, uuid.UUID(result["weights_id"]))
    assert weights is not None and weights.kind == "regime_calibration"
    registered = records.read_fit(pg, world.store, result["weights_id"], ("regime_calibration",))
    document = registered.document
    assert document["recipe"]["strata"] == ["cell"]
    assert document["fitting_windows"] == sorted(world.fit_window_ids())
    expected = fold_assignment(pg, instance_photos(pg, 211), SEED, 5)
    assert document["fold_assignment"]["digest"] == expected.digest
    assert document["fold_assignment"]["photo_releases"] == [160, 177, 194, 211]
    entry = document["sources"]["term-frequency"]
    assert document["declared_thresholds"] == entry["declared_thresholds"]
    assert set(entry["declared_thresholds"]) == {"NK:BPO"}
    declared = load_declared_threshold(
        pg, result["weights_id"], world.store, label="term-frequency"
    )
    assert declared.kind == "regime_calibration" and declared.taus
    artifact = records.out_of_fold_rows(world.store, registered)
    assert set(artifact["aspect"].to_pylist()) == {"BPO"}
    assert set(artifact["accession"].to_pylist()) == set(TARGETS)
    assert set(artifact["source"].to_pylist()) == {"term-frequency"}
    assert set(artifact["window"].to_pylist()) == set(world.fit_window_ids())
    assert all(0.0 <= s <= 1.0 for s in artifact["score"].to_pylist())
    assert read_artifact(world.store.get(document["out_of_fold_artifact"]["uri"])).num_rows
    method = pg.get(Method, uuid.UUID(result["method_id"]))
    assert method is not None and method.family == "embedding-reranker"
    assert method.instance_release == 211
    assert sorted((str(w.evaluation_set_id), w.role) for w in method.training_windows) == sorted(
        (window, "fit") for window in world.fit_window_ids()
    )
    assert any(f"model_weights:{weights.id}" in (pin.refs or []) for pin in method.pins)
    assert [w["benchmark_pairs"] for w in document["windows"]] == [len(TARGETS)] * 3
    assert all("t0_category_disagreement" in w for w in document["windows"])
    # Each fitting window's grid was weighted by its own accretion set, counted on its
    # opening corpus and computed on its own graph.
    accretion = document["information_accretion_sets"]
    assert {w: found["id"] for w, found in accretion.items()} == world.fit_accretion()
    opening = {str(w.id): w.old_annotation_set_id for w in world.fitting}
    assert all(found["annotation_set_id"] == str(opening[w]) for w, found in accretion.items())
    assert [accretion[w]["corpus_release"] for w in world.fit_window_ids()] == [160, 177, 194]


@pytest.mark.integration
def test_the_apply_reads_the_declared_targets_and_never_the_truth(
    pg: Session, world: CalibrationWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A clean revision that names its code: one that names none (a dirty tree, unknown) is
    # handed nothing back, so the reuse below would depend on the checkout running it.
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    weights = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")["weights_id"]
    selection = world.selection
    source = sets[str(selection.id)]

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
        blind = _apply(pg, selection, weights, {"term-frequency": source})
        blind_set = blind["sets"]["term-frequency"]["prediction_set_id"]
        blind_rows = _rows(pg, blind_set)
    pg.rollback()
    seen = _apply(pg, selection, weights, {"term-frequency": source})
    pset_id = seen["sets"]["term-frequency"]["prediction_set_id"]
    assert _rows(pg, pset_id) == blind_rows and blind_rows
    assert {protein for protein, _, _ in blind_rows} == set(TARGETS)
    assert all(0.0 <= score <= 1.0 for _, _, score in blind_rows)
    pset = pg.get(PredictionSet, uuid.UUID(pset_id))
    assert pset is not None and pset.meta["input_sets"] == {"term-frequency": source}
    assert set(pset.meta["input_identities"]) == {"term-frequency"}
    assert pset.meta["evaluation_set_id"] == str(selection.id)
    method_identity(whole_row(pg, pset.id))
    again = _apply(pg, selection, weights, {"term-frequency": source})
    assert again["sets"]["term-frequency"] == {
        "prediction_set_id": pset_id,
        "same_revision": method_write.running_revisions(),
        "skipped": True,
    }


@pytest.mark.integration
def test_the_guard_follows_a_sets_inputs(pg: Session, world: CalibrationWorld) -> None:
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    weights = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")["weights_id"]
    selection = world.selection
    applied = _applied(pg, selection, weights, "term-frequency", sets[str(selection.id)])
    clean = pg.get(PredictionSet, uuid.UUID(applied))
    assert clean is not None
    refuse_uncertifiable_encoding(pg, clean, selection)
    first = world.fitting[0]
    # On one of its own fitting windows a fit is applied only as a declared check against
    # the fit, and such a check is applied on a fitting window only.
    with pytest.raises(CalibrationRefused, match="declared as such .fitting_window_check."):
        _apply(pg, first, weights, {"term-frequency": sets[str(first.id)]})
    pg.rollback()
    with pytest.raises(CalibrationRefused, match="is not one of"):
        _apply(pg, selection, weights, {"term-frequency": sets[str(selection.id)]}, True)
    pg.rollback()
    in_sample = _applied(pg, first, weights, "term-frequency", sets[str(first.id)], True)
    checked = pg.get(PredictionSet, uuid.UUID(in_sample))
    assert checked is not None and checked.meta["written_counts"]["fitting_window_check"] is True
    assert clean.meta["written_counts"]["fitting_window_check"] is False
    raw = pg.get(PredictionSet, uuid.UUID(sets[str(first.id)]))
    assert raw is not None
    reader = PredictionSet(
        method_id=raw.method_id,
        annotation_set_id=first.old_annotation_set_id,
        ontology_snapshot_id=first.pivot_snapshot_id,
        limit_per_entry=1,
        meta={"input_sets": {"calibrated": in_sample}},
    )
    pg.add(reader)
    pg.flush()
    with pytest.raises(LeakageRefusal, match="fit window .* ends at release"):
        refuse_uncertifiable_encoding(pg, pg.get(PredictionSet, uuid.UUID(in_sample)), first)
    with pytest.raises(LeakageRefusal, match="read its input 'calibrated'"):
        refuse_uncertifiable_encoding(pg, reader, first)


@pytest.mark.integration
def test_a_fit_refuses_a_window_that_is_not_a_fitting_window(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    selection = str(world.selection.id)
    payload = {
        "name": "toy-reading-selection",
        "fitting_windows": [*world.fit_window_ids(), selection],
        "sources": [
            {"label": "term-frequency", "kind": "prior", "fit_inputs": {"prediction_sets": sets}}
        ],
        "strata": ["cell"],
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.accretion,
    }
    with pytest.raises(CalibrationRefused, match="role 'validation'"):
        FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet)


@pytest.mark.integration
def test_a_window_is_weighted_by_an_accretion_set_of_its_graph_counted_by_its_start(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    first, second = world.fitting[0], world.fitting[1]
    later = add_accretion_set(
        pg, first.pivot_snapshot_id, second.old_annotation_set_id, world.root, "late"
    )
    pg.commit()
    weighting = {**world.fit_accretion(), str(first.id): str(later.id)}
    with pytest.raises(CalibrationRefused, match="release 177.*starts at release 160"):
        _reading(pg, world, sets, "term-frequency", "toy-reading-late", weighting)
    pg.rollback()
    other_graph = {**world.fit_accretion(), str(first.id): world.accretion[str(second.id)]}
    with pytest.raises(CalibrationRefused, match="table of its own graph"):
        _reading(pg, world, sets, "term-frequency", "toy-reading-other-graph", other_graph)


def _late_copy(pg: Session, source: str, **changes: Any) -> str:
    """A copy of a stored set's row, its method or its corpus changed, with no rows."""
    found = pg.get(PredictionSet, uuid.UUID(source))
    assert found is not None
    copy = PredictionSet(
        method_id=changes.get("method_id", found.method_id),
        annotation_set_id=changes.get("annotation_set_id", found.annotation_set_id),
        ontology_snapshot_id=found.ontology_snapshot_id,
        query_set_id=found.query_set_id,
        limit_per_entry=found.limit_per_entry,
        meta=dict(found.meta or {}),
    )
    pg.add(copy)
    pg.commit()
    return str(copy.id)


@pytest.mark.integration
def test_what_a_fit_reads_and_the_threshold_a_set_is_read_at_are_dated_by_the_window(
    pg: Session, world: CalibrationWorld
) -> None:
    import dataclasses

    from protea.core.contracts.method import Pin
    from protea.core.method_write import ensure_method
    from protea.core.operating_point import ReadAt, load_declared_threshold_for

    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    first, later_photo = world.fitting[0], world.photos[177]
    # A fitting input whose donor corpus is the next cut's: its method is the window's,
    # so only the dating of what it read refuses it.
    late_corpus = _late_copy(
        pg, sets[str(first.id)], annotation_set_id=later_photo.annotation_set_id
    )
    with pytest.raises(LeakageRefusal, match="donor corpus is of 177"):
        _reading(pg, world, {**sets, str(first.id): late_corpus}, "term-frequency", "late-a")
    pg.rollback()
    # A fitting input whose method also pins a later photo.
    raw = pg.get(PredictionSet, uuid.UUID(sets[str(first.id)]))
    assert raw is not None
    spec = pg.get(Method, raw.method_id).spec()
    extra = Pin("photo", later_photo.manifest_sha256, (f"cut_photo:{later_photo.id}",))
    pinned = ensure_method(
        pg, dataclasses.replace(spec, code=f"{spec.code}-late", pins=(*spec.pins, extra))
    )
    pg.commit()
    late_pin = _late_copy(pg, sets[str(first.id)], method_id=pinned.id)
    with pytest.raises(LeakageRefusal, match=f"pin through cut_photo:{later_photo.id} is of 177"):
        _reading(pg, world, {**sets, str(first.id): late_pin}, "term-frequency", "late-b")
    pg.rollback()
    # The fitted reading declared its threshold on labels up to 211: it is read on the
    # selection window, which starts there, and refused on a fitting window.
    weights = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")["weights_id"]
    selection = world.selection
    on_selection = _applied(pg, selection, weights, "term-frequency", sets[str(selection.id)])
    in_sample = _applied(pg, first, weights, "term-frequency", sets[str(first.id)], True)
    read = ReadAt(whole_row(pg, uuid.UUID(on_selection)), str(selection.id))
    assert load_declared_threshold_for(pg, weights, world.store, read).taus
    early = ReadAt(whole_row(pg, uuid.UUID(in_sample)), str(first.id))
    with pytest.raises(LeakageRefusal, match="end at release 211.*starts at release 160"):
        load_declared_threshold_for(pg, weights, world.store, early)


@pytest.mark.integration
def test_a_source_is_one_arm_at_every_fitting_window_and_on_its_apply(
    pg: Session, world: CalibrationWorld
) -> None:
    from protea.core.operating_point import ReadAt, load_declared_threshold_for

    propagated = _on_every_window(world, lambda w: _term_frequency(pg, w))
    naive = _on_every_window(world, lambda w: _naive(pg, w))
    last = world.fit_window_ids()[-1]
    # One window's set id transposed from another arm would pool two arms in one fit.
    transposed = {**propagated, last: naive[last]}
    with pytest.raises(CalibrationRefused, match="not one arm"):
        _reading(pg, world, transposed, "term-frequency", "toy-reading-transposed")
    pg.rollback()
    weights = _reading(pg, world, propagated, "term-frequency", "toy-reading-a")["weights_id"]
    selection = world.selection
    own = str(selection.id)
    # Arm A's reading is not applied to arm B's set.
    with pytest.raises(CalibrationRefused, match="not one arm"):
        _apply(pg, selection, weights, {"term-frequency": naive[own]})
    pg.rollback()
    # A set is read at the thresholds of the weights it was applied from: never the raw
    # set, never a set applied from another reading.
    other = _reading(pg, world, naive, "term-frequency", "toy-reading-b")["weights_id"]
    applied = _applied(pg, selection, weights, "term-frequency", propagated[own])
    elsewhere = _applied(pg, selection, other, "term-frequency", naive[own])
    # Each apply records the input's stored rows and the restoration before the map. Every
    # target holds the same terms. The propagated set holds the six terms below the three
    # roots; the direct set holds the four direct terms and none of their ancestors. So the
    # restoration adds the three roots per target to the first, and GO:0000001, GO:0000003
    # and the three roots to the second, and raises nothing in either.
    roots = {"GO:0008150", "GO:0003674", "GO:0005575"}
    direct_terms = {"GO:0000002", "GO:0000005", "GO:0000006", "GO:0000004"}
    for set_id, terms in ((propagated[own], set(TERMS) - roots), (naive[own], direct_terms)):
        stored = _rows(pg, set_id)
        assert {protein for protein, _, _ in stored} == set(TARGETS)
        assert {term for _, term, _ in stored} == terms
        assert len(stored) == len(terms) * len(TARGETS)
    for set_id, held, added in ((applied, 6, 3), (elsewhere, 4, 5)):
        counts = _written_counts(pg, set_id)
        assert counts["rows_read"] == held * len(TARGETS)
        assert counts["restoration_before_the_map"] == {
            "rows_in": held * len(TARGETS),
            "rows_out": len(TERMS) * len(TARGETS),
            "raised": 0,
            "added": added * len(TARGETS),
        }
    read = ReadAt(whole_row(pg, uuid.UUID(applied)), own)
    assert load_declared_threshold_for(pg, weights, world.store, read).taus
    for stranger in (propagated[own], elsewhere):
        foreign = ReadAt(whole_row(pg, uuid.UUID(stranger)), own)
        with pytest.raises(DeclaredThresholdUnreadable, match="was not applied from weights"):
            load_declared_threshold_for(pg, weights, world.store, foreign)
    # Through the reading, a comparison reaches the sets the weights were fitted on, and a
    # reading whose input is another arm's than its fit's is refused.
    import dataclasses

    from protea.core.method_seal import CrossedMethodAxes, assert_gate
    from protea.core.operating_point.window_fields import arm_at_window
    from protea.core.operations._paired_panels_method import _reading_side

    side = _reading_side(pg, whole_row(pg, uuid.UUID(applied)))
    assert side.fit_arms is not None and sorted(side.fit_arms) == sorted(world.fit_window_ids())
    assert assert_gate("through_reading", [], side, side) == ()
    crossed = dataclasses.replace(side, input_arm=arm_at_window(pg, naive[own]))
    with pytest.raises(CrossedMethodAxes, match="fitted on another arm"):
        assert_gate("through_reading", [], crossed, side)


def _succeeded_pick(pg: Session, result: dict[str, Any]) -> str:
    """A succeeded pick_on_fitting_windows job whose recorded result is ``result``."""
    job = Job(
        operation="pick_on_fitting_windows",
        queue_name="protea.jobs",
        status=JobStatus.SUCCEEDED,
        payload={},
    )
    pg.add(job)
    pg.flush()
    pg.add(JobEvent(job_id=job.id, event="job.succeeded", fields={"result": result}))
    pg.commit()
    return str(job.id)


def _confirmation_body(pick_job: str, arm: str, base: str) -> dict[str, Any]:
    return {
        "evaluation_result_id": str(uuid.uuid4()),
        "baseline_evaluation_result_id": str(uuid.uuid4()),
        "operating_point": "fixed",
        "declared_threshold_id": arm,
        "baseline_declared_threshold_id": base,
        "interval_family": "simultaneous",
        "interval_method": "percentile",
        "ladder_declaration": {
            "rung": "search_space_transform",
            "role": "choice_confirmation",
            "label": "search_space_transform",
            "choice_pick_job_id": pick_job,
        },
    }


def _confirmation(pick_job: str, arm: str, base: str) -> ComparePairedPanelsPayload:
    return ComparePairedPanelsPayload.model_validate(_confirmation_body(pick_job, arm, base))


def _comparison_job(pg: Session, payload: dict[str, Any], status: JobStatus) -> str:
    """A compare_paired_panels job in ``status``, its payload stored as a worker stores it."""
    job = Job(
        operation="compare_paired_panels",
        queue_name="protea.jobs",
        status=status,
        payload=payload,
    )
    pg.add(job)
    pg.commit()
    return str(job.id)


@pytest.mark.integration
def test_a_confirmation_reads_the_picked_set_against_the_references_at_their_weights(
    pg: Session, world: CalibrationWorld
) -> None:
    raw = {
        "prior": _on_every_window(world, lambda w: _term_frequency(pg, w)),
        "naive": _on_every_window(world, lambda w: _naive(pg, w)),
    }
    weights = {
        label: _reading(pg, world, raw[label], label, f"toy-reading-{label}")["weights_id"]
        for label in raw
    }
    own = str(world.selection.id)
    applied = {
        label: whole_row(
            pg, uuid.UUID(_applied(pg, world.selection, weights[label], label, raw[label][own]))
        )
        for label in raw
    }
    result = {
        "choice": "search_space_transform",
        "choice_digest": "d" * 64,
        "pick": {"picked": "naive", "reference": "prior", "reference_stays": False},
        "candidates": {
            label: {"weights_id": weights[label], "label_in_weights": label} for label in raw
        },
    }
    pick = _succeeded_pick(pg, result)
    arms = (applied["naive"], applied["prior"])
    selection = (own, own)
    comparison = _confirmation(pick, weights["naive"], weights["prior"])
    refuse_unless_its_pick(pg, comparison, None, arms, selection)
    with pytest.raises(PanelComparabilityError, match="candidate's set is applied from"):
        refuse_unless_its_pick(pg, comparison, None, (arms[1], arms[0]), selection)
    swapped = _confirmation(pick, weights["prior"], weights["naive"])
    with pytest.raises(PanelComparabilityError, match="reads the picked"):
        refuse_unless_its_pick(pg, swapped, None, arms, selection)
    first = str(world.fitting[0].id)
    with pytest.raises(PanelComparabilityError, match="reads the selection window"):
        refuse_unless_its_pick(pg, comparison, None, arms, (first, own))
    other_choice = _succeeded_pick(pg, {**result, "choice": "homology_variant"})
    with pytest.raises(PanelComparabilityError, match="names its own choice's pick"):
        refuse_unless_its_pick(
            pg,
            _confirmation(other_choice, weights["naive"], weights["prior"]),
            None,
            arms,
            selection,
        )

    # Once per choice: a confirmation of another pick job of the same declaration, queued
    # with its ids spelt in capitals, is a read of the selection window for the choice.
    again = _succeeded_pick(pg, result)
    body = _confirmation_body(again, weights["naive"].upper(), weights["prior"].upper())
    body["ladder_declaration"]["choice_pick_job_id"] = again.upper()
    queued = _comparison_job(pg, body, JobStatus.QUEUED)
    with pytest.raises(PanelComparabilityError, match=f"by job {queued}"):
        refuse_unless_its_pick(pg, comparison, None, arms, selection)
    # A comparison reading the pick and its reference under any role, either way round, is
    # one too.
    pg.get(Job, uuid.UUID(queued)).status = JobStatus.FAILED
    pg.commit()
    refuse_unless_its_pick(pg, comparison, None, arms, selection)
    plain = {
        key: value
        for key, value in _confirmation_body(pick, weights["prior"], weights["naive"]).items()
        if key != "ladder_declaration"
    }
    against = {
        **plain,
        "ladder_declaration": {
            "rung": "calibrated_maximum",
            "role": "against_reference",
            "stack_version": 1,
        },
    }
    running = _comparison_job(pg, against, JobStatus.RUNNING)
    with pytest.raises(PanelComparabilityError, match=f"by job {running}"):
        refuse_unless_its_pick(pg, comparison, None, arms, selection)
    # The comparison's own job is not an earlier read of itself.
    refuse_unless_its_pick(pg, comparison, running.upper(), arms, selection)
    pg.get(Job, uuid.UUID(running)).status = JobStatus.CANCELLED
    pg.commit()

    # Keyed on the choice and the selection window too: a confirmation of the same choice
    # on the same window refuses this one, whatever declaration and pair it read.
    read_on_selection = EvaluationResult(
        evaluation_set_id=world.selection.id,
        prediction_set_id=applied["naive"]["id"],
        results={},
    )
    pg.add(read_on_selection)
    pg.commit()
    elsewhere = _confirmation_body(
        _succeeded_pick(pg, {**result, "choice_digest": "e" * 64}),
        str(uuid.uuid4()),
        str(uuid.uuid4()),
    )
    elsewhere["evaluation_result_id"] = str(read_on_selection.id)
    same_choice = _comparison_job(pg, elsewhere, JobStatus.SUCCEEDED)
    with pytest.raises(PanelComparabilityError, match=f"by job {same_choice}"):
        refuse_unless_its_pick(pg, comparison, None, arms, selection)
    pg.get(Job, uuid.UUID(same_choice)).status = JobStatus.FAILED
    pg.commit()

    # Once confirmed, the pair is read by no other adoption comparison, either way round,
    # by its weights or by its results; a comparison that adopts nothing still reads it.
    confirmed_body = _confirmation_body(pick, weights["naive"], weights["prior"])
    confirmed = _comparison_job(pg, confirmed_body, JobStatus.SUCCEEDED)

    def later(role: str, arm: str, base: str, results: tuple[str, str] | None = None) -> Any:
        body = {
            **{k: v for k, v in _confirmation_body(pick, arm, base).items()},
            "ladder_declaration": {"rung": "calibrated_maximum", "role": role, "stack_version": 1},
        }
        if results is not None:
            body["evaluation_result_id"], body["baseline_evaluation_result_id"] = results
        return ComparePairedPanelsPayload.model_validate(body)

    pair = (weights["naive"], weights["prior"])
    results_pair = (
        confirmed_body["baseline_evaluation_result_id"],
        confirmed_body["evaluation_result_id"],
    )
    for after in (
        later("against_reference", *pair),
        later("against_reference", *reversed(pair)),
        later("against_reference", str(uuid.uuid4()), str(uuid.uuid4()), results_pair),
    ):
        with pytest.raises(PanelComparabilityError, match=f"job {confirmed} confirmed"):
            refuse_a_confirmed_pair(pg, after, None)
    refuse_a_confirmed_pair(pg, later("coverage_guarantee_cost", *pair), None)


@pytest.mark.integration
def test_a_pick_without_a_gain_keeps_the_reference_and_has_nothing_to_confirm(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    one = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency-a")
    other = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency-b")
    # One calibration under two names is one weights row and one method.
    assert (one["weights_id"], one["method_id"]) == (other["weights_id"], other["method_id"])
    assert one["method"].startswith("regime-calibration-") and one["method"].endswith("-211")
    first, second = one["weights_id"], other["weights_id"]
    payload = {
        "choice": "search_space_transform",
        "candidates": [
            {"label": "a", "weights_id": first},
            {"label": "b", "weights_id": second},
        ],
        "reference": "a",
        "order": ["a", "b"],
    }
    result = PickOnFittingWindowsOperation().execute(pg, payload, emit=_quiet).result
    assert result["pick"]["picked"] == "a" and result["pick"]["reference_stays"]
    assert result["choice"] == "search_space_transform" and len(result["choice_digest"]) == 64
    assert [c["label"] for c in result["choice_declaration"]["candidates"]] == ["a", "b"]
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
    own = str(world.selection.id)
    with pytest.raises(PanelComparabilityError, match="nothing to confirm"):
        refuse_unless_its_pick(pg, comparison, None, ({}, {}), (own, own))


def _maximum(
    pg: Session,
    world: CalibrationWorld,
    readings: dict[str, str],
    name: str,
    rule: str = "calibrated_maximum",
) -> dict[str, Any]:
    from protea.core.operations.fit_calibrated_maximum import FitCalibratedMaximumOperation

    sub_sources = [
        {
            "label": label,
            "kind": "prior",
            "fit_inputs": {"out_of_fold_weights_id": weights, "label_in_weights": label},
        }
        for label, weights in readings.items()
    ]
    payload = {
        "name": name,
        "fitting_windows": world.fit_window_ids(),
        "sub_sources": sub_sources,
        "rule": rule,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    result = FitCalibratedMaximumOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _gate(
    pg: Session, window: EvaluationSet, weights: str, inputs: dict[str, str]
) -> dict[str, Any]:
    from protea.core.operations.apply_calibrated_maximum import ApplyCalibratedMaximumOperation

    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(window.id),
        "inputs": inputs,
    }
    return ApplyCalibratedMaximumOperation().execute(pg, payload, emit=_quiet).result


def _guarantee(
    pg: Session, window: EvaluationSet, completed: str, weights: str, reserve: str
) -> dict[str, Any]:
    from protea.core.operations.apply_coverage_guarantee import ApplyCoverageGuaranteeOperation

    payload = {
        "prediction_set_id": completed,
        "evaluation_set_id": str(window.id),
        "declared_threshold_id": weights,
        "reserve_prediction_set_id": reserve,
        "rule": "raise_best_unknown_term_to_declared_threshold",
    }
    return ApplyCoverageGuaranteeOperation().execute(pg, payload, emit=_quiet).result


@pytest.mark.integration
def test_the_identity_gate_and_the_guarantee_complete_a_stack(
    pg: Session, world: CalibrationWorld
) -> None:
    from protea.core.operations._paired_panels_choice import (
        is_guaranteed,
        refuse_guaranteed_arms,
    )

    selection = world.selection
    raw = {
        "prior": _on_every_window(world, lambda w: _term_frequency(pg, w)),
        "naive": _on_every_window(world, lambda w: _naive(pg, w)),
    }
    readings = {
        label: _reading(pg, world, raw[label], label, f"toy-reading-{label}")["weights_id"]
        for label in raw
    }
    fitted = _maximum(pg, world, readings, "toy-identity-gate")
    # The name is in nothing hashed: the same maximum under another name is one weights row
    # and one method, and its out-of-fold artifact labels its output by the kind.
    renamed = _maximum(pg, world, readings, "toy-identity-gate-renamed")
    assert (renamed["weights_id"], renamed["method_id"]) == (
        fitted["weights_id"],
        fitted["method_id"],
    )
    gate = records.read_fit(pg, world.store, fitted["weights_id"], ("calibrated_maximum",))
    artifact = records.out_of_fold_rows(world.store, gate)
    assert set(artifact["source"].to_pylist()) == {"calibrated_maximum"}
    record = gate.document["record"]
    assert record["combination"]["rule"] == "calibrated_maximum"
    assert record["winner_shares"] and gate.document["declared_thresholds"]
    assert sorted(gate.document["recipe"]["sub_sources"]) == ["naive", "prior"]

    own = str(selection.id)
    inputs = {
        label: _applied(pg, selection, readings[label], label, raw[label][own]) for label in raw
    }
    crossed = {"prior": inputs["naive"], "naive": inputs["prior"]}
    with pytest.raises(CalibrationRefused, match="was not applied from weights"):
        _gate(pg, selection, fitted["weights_id"], crossed)
    pg.rollback()
    combined = _gate(pg, selection, fitted["weights_id"], inputs)
    pg.commit()
    delivered = _guarantee(
        pg, selection, combined["prediction_set_id"], fitted["weights_id"], raw["prior"][own]
    )
    pg.commit()
    # Every target in every aspect is a pair; the cells the fit declared no threshold
    # for (molecular function, cellular component) are counted and left as they are.
    assert delivered["pairs"] == 3 * len(TARGETS)
    assert delivered["without_a_threshold"] == 2 * len(TARGETS)
    assert (
        delivered["covered"]
        + delivered["forced"]
        + delivered["reserve"]
        + delivered["uncovered"]
        + delivered["without_a_threshold"]
        == delivered["pairs"]
    )
    assert record["runner_up_shares"]["NK:BPO"]
    rows = {
        "delivered": whole_row(pg, uuid.UUID(delivered["prediction_set_id"])),
        "combined": whole_row(pg, uuid.UUID(combined["prediction_set_id"])),
    }
    assert is_guaranteed(pg, rows["delivered"]) and not is_guaranteed(pg, rows["combined"])
    assert rows["delivered"]["meta"]["input_sets"] == {
        "prediction_set": combined["prediction_set_id"],
        "reserve_prediction_set": raw["prior"][own],
    }
    method_identity(rows["delivered"])
    # The guarantee stays the last step: a set read from a delivered set is guaranteed
    # too, no apply reads one, and the guarantee completes only a set applied from the
    # final arm's weights, at those weights.
    producer = pg.get(PredictionSet, uuid.UUID(raw["prior"][own]))
    assert producer is not None
    downstream = PredictionSet(
        method_id=producer.method_id,
        annotation_set_id=selection.old_annotation_set_id,
        ontology_snapshot_id=selection.pivot_snapshot_id,
        limit_per_entry=1,
        meta={"input_sets": {"delivered": delivered["prediction_set_id"]}},
    )
    pg.add(downstream)
    pg.flush()
    assert is_guaranteed(pg, whole_row(pg, downstream.id))
    with pytest.raises(CalibrationRefused, match="completed by the coverage guarantee"):
        _guarantee(
            pg, selection, delivered["prediction_set_id"], fitted["weights_id"], raw["prior"][own]
        )
    pg.rollback()
    with pytest.raises(CalibrationRefused, match="of kind 'regime_calibration'; this step reads"):
        _guarantee(pg, selection, inputs["prior"], readings["prior"], raw["naive"][own])
    pg.rollback()
    with pytest.raises(DeclaredThresholdUnreadable, match="was not applied from weights"):
        _guarantee(pg, selection, inputs["prior"], fitted["weights_id"], raw["naive"][own])
    pg.rollback()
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


@pytest.mark.integration
@pytest.mark.parametrize("rule", ["weighted_vote_by_out_of_fold_average_precision", "consensus"])
def test_rung_11as_comparators_combine_every_sub_source_and_apply_to_a_window(
    pg: Session, world: CalibrationWorld, rule: str
) -> None:
    """GOLabeler's weighted vote and consensus over two sub-sources of one kind, fitted and applied.

    Neither reads a homology or a neighbour source by kind; the weighted vote records
    each sub-source's average precision per aspect, in full and per outer fold, and the
    consensus records nothing it fitted but its cell maps. The apply writes one set of
    probabilities on the selection window from the two calibrated sets.
    """
    selection = world.selection
    raw = {
        "prior": _on_every_window(world, lambda w: _term_frequency(pg, w)),
        "naive": _on_every_window(world, lambda w: _naive(pg, w)),
    }
    readings = {
        label: _reading(pg, world, raw[label], label, f"toy-reading-{label}")["weights_id"]
        for label in raw
    }
    fitted = _maximum(pg, world, readings, f"toy-{rule}", rule)
    assert fitted["rule"] == rule
    gate = records.read_fit(pg, world.store, fitted["weights_id"], ("calibrated_maximum",))
    record = gate.document["record"]
    assert gate.document["recipe"]["rule"] == record["combination"]["rule"] == rule
    assert record["combination"]["labels_by_kind"] == {}
    assert gate.document["declared_thresholds"] and "winner_shares" not in record
    if rule == "consensus":
        assert "average_precisions" not in record["combination"]
        assert all("average_precisions" not in fold for fold in record["outer_folds"])
    else:
        weights = record["combination"]["average_precisions"]
        assert weights and all(sorted(found) == ["naive", "prior"] for found in weights.values())
        assert all(0.0 <= v <= 1.0 for found in weights.values() for v in found.values())
        assert all(
            set(fold["average_precisions"]) <= set(weights) for fold in record["outer_folds"]
        )
    own = str(selection.id)
    inputs = {
        label: _applied(pg, selection, readings[label], label, raw[label][own]) for label in raw
    }
    combined = _gate(pg, selection, fitted["weights_id"], inputs)
    pg.commit()
    scores = [row[2] for row in _rows(pg, combined["prediction_set_id"])]
    assert scores and all(0.0 <= score <= 1.0 for score in scores)


@pytest.mark.integration
def test_the_comparators_read_idbar_from_the_donors_hits_and_the_evalue_from_the_vote(
    pg: Session, world: CalibrationWorld, tmp_path: Path
) -> None:
    from protea.core.homology import transfer
    from protea.core.operations._calibration_rows import AttributeReader
    from protea.core.operations._comparator_features import comparator_features
    from tests.helpers.calibration_world import DONORS, FITTING_HITS, SEQUENCES

    first = world.fitting[0]
    vote = _homology(pg, first)
    side, _ = frame.apply_side(pg, str(first.id), tmp_path / "side")
    reader = AttributeReader(pg, side, "global", world.store)
    evalue, idbar = comparator_features(pg, reader, vote)
    donors = [hit for hit in FITTING_HITS if hit[0] in DONORS]
    for target in TARGETS:
        # Every target hits D1 and D2 at 80 % over 100 residues, and N1 at 95 %: N1 holds no
        # row, so it is no donor at the arm's level and IDbar is the mean of the donors' two
        # global identities; the best e-value is the smaller of its best voters'.
        expected = np.mean(
            [
                transfer.global_identity(f, n, len(SEQUENCES[target]), len(SEQUENCES[d]))
                for d, f, n, _, _ in donors
            ]
        )
        assert idbar[target] == pytest.approx(expected)
        assert evalue[target] == pytest.approx(min(e for _, _, _, e, _ in donors))


@pytest.mark.integration
def test_the_fold_assignment_is_kept_once_per_instance_and_every_draw_checked_against_it(
    pg: Session, world: CalibrationWorld
) -> None:
    import json

    from protea.core.calibration.folds import (
        FoldsDiffer,
        PhotoWithoutManifest,
        assign_folds,
        assignment_key,
    )

    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    first = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")
    photos = instance_photos(pg, 211)
    manifests = {str(p.id): p.manifest_sha256 for p in world.photos.values()}
    key = assignment_key(SEED, 5, {photo: manifests[photo] for photo, _ in photos})
    kept = json.loads(world.store.get(key))
    assert kept["digest"] == fold_assignment(pg, photos, SEED, 5).digest
    assert fold_assignment(pg, photos, SEED, 5, world.store).digest == kept["digest"]
    # A kept assignment that does not hash to its digest, or that is not the draw of its
    # photos' members, is refused; so is a photo without a manifest to name it by.
    world.store.put(key, json.dumps({**kept, "folds": {**kept["folds"], "G1": 9}}).encode())
    with pytest.raises(FoldsDiffer, match="does not hash to the digest"):
        fold_assignment(pg, photos, SEED, 5, world.store)
    other = assign_folds([("G1", None)], seed="another-seed", count=5, photos=photos)
    world.store.put(key, json.dumps(other.document()).encode())
    with pytest.raises(FoldsDiffer, match="is not the one its photos' members draw"):
        fold_assignment(pg, photos, SEED, 5, world.store)
    with pytest.raises(PhotoWithoutManifest, match="have no manifest"):
        fold_assignment(pg, [*photos, (str(uuid.uuid4()), 211)], SEED, 5, world.store)
    world.store.put(key, json.dumps(kept).encode())
    # Two registrations of one content that raced each other: every later one reads the
    # first row registered.
    weights = pg.get(ModelWeights, uuid.UUID(first["weights_id"]))
    assert weights is not None
    twin = ModelWeights(
        kind=weights.kind,
        name=f"{weights.name}-raced",
        format=weights.format,
        uri=f"{weights.uri}.raced",
        sha256=weights.sha256,
        size_bytes=weights.size_bytes,
        meta=dict(weights.meta),
        trained_on_annotation_set_id=weights.trained_on_annotation_set_id,
    )
    pg.add(twin)
    pg.commit()
    again = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency-again")
    assert again["weights_id"] == first["weights_id"]


def _two_source_calibration(
    pg: Session, world: CalibrationWorld, raw: dict[str, dict[str, str]], identity: str
) -> str:
    """A regime calibration of the homology vote and term frequency under one identity."""
    sources = [
        {
            "label": "homology-truth",
            "kind": "homology_vote",
            "fit_inputs": {"prediction_sets": _fitting(world, raw["homology-truth"])},
        },
        {
            "label": "term-frequency",
            "kind": "prior",
            "fit_inputs": {"prediction_sets": _fitting(world, raw["term-frequency"])},
        },
    ]
    payload = {
        "name": f"toy-regime-{identity}",
        "fitting_windows": world.fit_window_ids(),
        "sources": sources,
        "strata": ["cell", "source", "route", "identity_band"],
        "identity": identity,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


def _maximum_of_calibrations(
    pg: Session, world: CalibrationWorld, calibrations: dict[str, str], name: str
) -> str:
    """Rung 8's maximum over the two sub-sources, each read from the calibration named for it."""
    from protea.core.operations.fit_calibrated_maximum import FitCalibratedMaximumOperation

    kinds = {"homology-truth": "homology_vote", "term-frequency": "prior"}
    payload = {
        "name": name,
        "fitting_windows": world.fit_window_ids(),
        "sub_sources": [
            {
                "label": label,
                "kind": kinds[label],
                "fit_inputs": {"out_of_fold_weights_id": weights, "label_in_weights": label},
            }
            for label, weights in calibrations.items()
        ],
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    result = FitCalibratedMaximumOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


@pytest.mark.integration
def test_the_calibration_identity_is_picked_once_on_the_maximums_image(
    pg: Session, world: CalibrationWorld
) -> None:
    raw = {
        "homology-truth": _on_every_window(world, lambda w: _homology(pg, w)),
        "term-frequency": _on_every_window(world, lambda w: _term_frequency(pg, w)),
    }
    regime = {
        identity: _two_source_calibration(pg, world, raw, identity)
        for identity in ("local", "global")
    }
    both = ("homology-truth", "term-frequency")
    maxima = {
        identity: _maximum_of_calibrations(
            pg, world, dict.fromkeys(both, regime[identity]), f"toy-maximum-{identity}"
        )
        for identity in regime
    }

    def pick(candidates: dict[str, str], **extra: Any) -> dict[str, Any]:
        payload = {
            "choice": "calibration_identity",
            "candidates": [{"label": c, "weights_id": w, **extra} for c, w in candidates.items()],
            "reference": next(iter(candidates)),
            "order": list(candidates),
        }
        return PickOnFittingWindowsOperation().execute(pg, payload, emit=_quiet).result

    result = pick(maxima)
    assert result["choice"] == "calibration_identity"
    for identity, weights in maxima.items():
        image_from = result["candidates"][identity]["image_from"]
        assert image_from["weights_id"] == weights and image_from["identity"] == identity
        assert image_from["rule"] == "calibrated_maximum"
        assert image_from["out_of_fold_artifact"]["sha256"]
        assert {sub["weights_id"] for sub in image_from["sub_sources"].values()} == {
            regime[identity]
        }
        assert {sub["identity"] for sub in image_from["sub_sources"].values()} == {identity}
    # Never on one sub-source's image, never one pick per sub-source.
    with pytest.raises(CalibrationRefused, match="one sub-source's image"):
        pick(regime, label_in_weights="homology-truth")
    # A maximum whose sub-sources mix identities is no candidate.
    mixed = _maximum_of_calibrations(
        pg,
        world,
        {"homology-truth": regime["local"], "term-frequency": regime["global"]},
        "toy-maximum-mixed",
    )
    with pytest.raises(CalibrationRefused, match="a candidate is one identity"):
        pick({"local": maxima["local"], "mixed": mixed})
    with pytest.raises(CalibrationRefused, match="named once"):
        pick({"local": maxima["local"], "again": maxima["local"]})


@pytest.mark.integration
def test_a_fit_read_in_batches_of_a_few_rows_is_the_fit_read_whole(
    pg: Session, world: CalibrationWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fit reads each source window by window in batches of whole proteins, restores and
    evaluates each window's out-of-fold scores batch by batch, and writes its artifact in
    order: a batch boundary between every two proteins changes no number of the regime
    calibration (every key, so the homology's routes and bands are read batch by batch)
    or of the maximum over it, and no byte of either out-of-fold artifact."""
    from protea.core.operations import _calibration_fit as fit_rows
    from protea.core.operations import _calibration_rows as rows

    raw = {
        "homology-truth": _on_every_window(world, lambda w: _homology(pg, w)),
        "term-frequency": _on_every_window(world, lambda w: _term_frequency(pg, w)),
    }
    both = ("homology-truth", "term-frequency")

    def stack(name: str) -> tuple[records.Registered, records.Registered]:
        sources = [
            {
                "label": "homology-truth",
                "kind": "homology_vote",
                "channel": "truth",
                "fit_inputs": {"prediction_sets": _fitting(world, raw["homology-truth"])},
            },
            {
                "label": "term-frequency",
                "kind": "prior",
                "channel": "truth",
                "fit_inputs": {"prediction_sets": _fitting(world, raw["term-frequency"])},
            },
        ]
        every_key = ["cell", "source", "channel", "route", "identity_band"]
        regime = _fit(pg, world, sources, every_key, f"toy-regime-{name}")["weights_id"]
        maximum = _maximum_of_calibrations(
            pg, world, dict.fromkeys(both, regime), f"toy-maximum-{name}"
        )
        return tuple(  # type: ignore[return-value]
            records.read_fit(pg, world.store, weights, kinds)
            for weights, kinds in (
                (regime, ("regime_calibration",)),
                (maximum, ("calibrated_maximum",)),
            )
        )

    whole = stack("whole")
    monkeypatch.setattr(rows, "ROWS_PER_BATCH", 2)
    monkeypatch.setattr(rows, "FIRST_BATCH_TARGETS", 1)
    monkeypatch.setattr(fit_rows, "ROWS_PER_BATCH", 2)
    batched = stack("batched")
    for before, after in zip(whole, batched, strict=True):
        for part in ("sources", "windows", "declared_thresholds", "record"):
            assert after.document.get(part) == before.document.get(part), part
        assert (
            after.document["out_of_fold_artifact"]["sha256"]
            == (before.document["out_of_fold_artifact"]["sha256"])
        )
    entry = whole[0].document["sources"]["homology-truth"]
    assert {row["stratum"] for row in entry["record"]["before"]} == {
        "NK:BPO|homology-truth|truth|experimental|60-90"
    }


def _homology_source(world: CalibrationWorld, sets: dict[str, str]) -> dict[str, Any]:
    return {
        "label": "homology-truth",
        "kind": "homology_vote",
        "channel": "truth",
        "fit_inputs": {"prediction_sets": _fitting(world, sets)},
    }


@pytest.mark.integration
def test_a_homology_vote_is_keyed_by_its_best_donors_route_and_band(
    pg: Session, world: CalibrationWorld
) -> None:
    sets = _on_every_window(world, lambda w: _homology(pg, w))
    every_key = ["cell", "source", "channel", "route", "identity_band"]
    source = _homology_source(world, sets)
    weights = _fit(pg, world, [source], every_key, "toy-regime-homology")["weights_id"]
    document = records.read_fit(pg, world.store, weights, ("regime_calibration",)).document
    entry = document["sources"]["homology-truth"]
    # Every target hits D1 and D2 at 80 % on the fitting photos: its rows' best donors are
    # truth members (route experimental) in the band 60-90, and the aspect's root, which
    # the vote leaves out and the restoration adds, takes a descendant's donor.
    keys = {row["stratum"] for row in entry["record"]["before"]}
    assert keys == {"NK:BPO|homology-truth|truth|experimental|60-90"}
    assert entry["stratum_values"] == {
        "channel": ["truth"],
        "route": ["experimental"],
        "band": ["60-90"],
    }
    # On the selection photo the same donors are hit at 95 % and at 30 %: bands no
    # fitting window held, so the apply refuses.
    selection = world.selection
    own = sets[str(selection.id)]
    with pytest.raises(CalibrationRefused, match="feature coverage") as refused:
        _apply(pg, selection, weights, {"homology-truth": own})
    assert "<=30" in str(refused.value) and ">90" in str(refused.value)
    pg.rollback()
    routes = ["cell", "source", "channel", "route"]
    by_route = _fit(pg, world, [source], routes, "toy-regime-homology-routes")["weights_id"]
    written = _apply(pg, selection, by_route, {"homology-truth": own})
    assert written["sets"]["homology-truth"]["rows"] > 0


def _without_ends(document: Any) -> Any:
    """A document with every map's block ends left out."""
    if isinstance(document, dict):
        return {k: _without_ends(v) for k, v in document.items() if k != "ends"}
    if isinstance(document, list):
        return [_without_ends(v) for v in document]
    return document


@pytest.mark.integration
def test_a_fit_that_keeps_the_raw_order_within_blocks_changes_only_how_its_maps_read(
    pg: Session, world: CalibrationWorld
) -> None:
    """``keep_raw_order_within_blocks`` fits the plain fit's merges and maps, records each
    map's block ends and the declaration in its recipe, and its apply reads the maps
    keeping the raw order: on the selection window, every row the plain apply orders keeps
    that order, and every score stays within [0, 1]."""
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    source = {
        "label": "term-frequency",
        "kind": "prior",
        "fit_inputs": {"prediction_sets": _fitting(world, sets)},
    }
    fits = {
        "plain": _fit(pg, world, [source], ["cell"], "toy-reading-plain"),
        "kept": _fit(
            pg,
            world,
            [source],
            ["cell"],
            "toy-reading-kept",
            keep_raw_order_within_blocks=True,
        ),
    }
    documents = {
        name: records.read_fit(pg, world.store, fit["weights_id"], ("regime_calibration",)).document
        for name, fit in fits.items()
    }
    assert "keep_raw_order_within_blocks" not in documents["plain"]["recipe"]
    assert documents["kept"]["recipe"]["keep_raw_order_within_blocks"] is True
    assert fits["kept"]["method_id"] != fits["plain"]["method_id"]
    plain, kept = (documents[n]["sources"]["term-frequency"]["maps"] for n in ("plain", "kept"))
    assert "ends" not in str(plain)
    assert all("ends" in m for m in (*kept["maps"], kept["source_map"]))
    assert _without_ends(kept) == plain
    selection, own = world.selection, sets[str(world.selection.id)]
    applied = {
        name: dict(
            ((protein, term), score)
            for protein, term, score in _rows(
                pg, _applied(pg, selection, fit["weights_id"], "term-frequency", own)
            )
        )
        for name, fit in fits.items()
    }
    assert applied["kept"].keys() == applied["plain"].keys()
    rows = sorted(applied["plain"])
    before = np.array([applied["plain"][row] for row in rows])
    after = np.array([applied["kept"][row] for row in rows])
    assert np.all((after >= 0.0) & (after <= 1.0))
    ordered = before[:, None] < before[None, :]
    assert np.all((after[:, None] < after[None, :])[ordered])
    # The toy's term frequencies tie terms the prior scored apart in one block; kept, they part.
    assert np.unique(after).size > np.unique(before).size
