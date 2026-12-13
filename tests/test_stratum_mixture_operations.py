"""The stratum mixture's operations against Postgres, on the calibration world.

On the world of ``tests/helpers/calibration_world.py`` (three fitting windows and the
selection window, their targets placed), a homology vote and term frequency are written
on every window and each is read through a regime calibration with the cell as its only
key. The mixture of the two:

- is fitted on the fitting windows through the members' out-of-fold artifacts, and
  registers ``stratum_mixture_weights`` whose document holds the table and its sha256,
  the declared threshold per cell and an out-of-fold artifact of its own; its method,
  ``stratum-mixture-<digest>``, explains its rows and pins the table and both members'
  calibrations; the table's parquet rendering is kept under its sha256;
- fitted again is the same weights row, the same table;
- applied to the selection window, writes one compact set and no explanation row, the
  evidence parquet recorded in the set's meta, and refuses a set not applied from a
  member's calibration; every row's explanation (its stratum, the level and weights that
  mixed it and its top member) is recomputed on request
  (:mod:`protea.core.explainers.stratum_mixture`) equal to the payload the writer used to
  store per row, and is not available, with the stored scores, under other mixture code or
  without a readable input; a set written with explanation rows serves them as stored;
- as the one-member-per-stratum selector, is fitted as a diagnostic and refused on any
  window but its own fitting windows;
- beside a mixture that also takes rung 11a's consensus over the two readings, is a
  candidate of the choice of the mixture's members (``mixture_members``), picked on each
  mixture's own fitting-window image as its weights record it; the consensus itself, the
  selector and one membership named twice are refused as candidates, and a mixture is
  refused under another choice; a members pick is confirmed once on the selection window,
  its picked mixture's set against its reference's.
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
from sqlalchemy import select, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core.explainers import stratum_mixture as explainer
from protea.core.method_seal import method_identity
from protea.core.operating_point.declared_for import applied_weights
from protea.core.operations import _calibration_frame as frame
from protea.core.operations import _calibration_records as records
from protea.core.operations import _operating_point_reads as reads
from protea.core.operations import apply_stratum_mixture as mixture_apply
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_term_frequency as term_frequency
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations._paired_panels_choice import refuse_unless_its_pick
from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload
from protea.core.operations.apply_calibrated_maximum import ApplyCalibratedMaximumOperation
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.apply_stratum_mixture import ApplyStratumMixtureOperation
from protea.core.operations.fit_calibrated_maximum import FitCalibratedMaximumOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.operations.fit_stratum_mixture import FitStratumMixtureOperation, table_key
from protea.core.operations.pick_on_fitting_windows import PickOnFittingWindowsOperation
from protea.core.operations.run_count_map import term_ids
from protea.core.stratum_mixture import MixtureTable
from protea.core.stratum_mixture.table import read_parquet_header
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.calibration_world import SEED, CalibrationWorld, make_calibration_world
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import whole_row
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_fit_own_annotation_ranker import write_obo

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
MEMBERS = ("homology-truth", "term-frequency")


@pytest.fixture()
def world(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> CalibrationWorld:
    built = make_calibration_world(pg, tmp_path)
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(term_frequency, "artifact_store", lambda: built.store)
    monkeypatch.setattr(homology, "artifact_store", lambda: built.store)
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    monkeypatch.setattr(records, "calibration_store", lambda: built.store)
    monkeypatch.setattr(reads, "operating_point_store", lambda: built.store)
    monkeypatch.setattr(frame, "resolve_obo", write_obo)
    monkeypatch.setattr(method_write, "artifact_store", lambda: built.store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    return built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _raw(pg: Session, world: CalibrationWorld) -> dict[str, dict[str, str]]:  # noqa: F811
    """The two members' raw sets on every window, by window id."""

    def vote(window: Any) -> str:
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

    def frequency(window: Any) -> str:
        payload = {
            "evaluation_set_id": str(window.id),
            "population": "experimental",
            "variant": "propagated",
            "_job_id": str(make_job(pg, "run_term_frequency")),
        }
        result = term_frequency.RunTermFrequencyOperation().execute(pg, payload, emit=_quiet)
        pg.commit()
        return str(result.result["prediction_set_id"])

    writers = {"homology-truth": vote, "term-frequency": frequency}
    return {label: {str(w.id): writers[label](w) for w in world.windows} for label in MEMBERS}


def _reading(pg: Session, world: CalibrationWorld, sets: dict[str, str], label: str) -> str:  # noqa: F811
    """A member's reading: a regime calibration with the cell as its only key."""
    fitting = {window: sets[window] for window in world.fit_window_ids()}
    payload = {
        "name": f"toy-reading-{label}",
        "fitting_windows": world.fit_window_ids(),
        "sources": [{"label": label, "kind": "prior", "fit_inputs": {"prediction_sets": fitting}}],
        "strata": ["cell"],
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_regime_calibration")),
    }
    result = FitRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


def _mixture(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    readings: dict[str, str],
    weighting: str = "simplex",
    inner: dict[str, str] | None = None,
) -> dict[str, Any]:
    """The mixture of ``readings`` (member to calibration), each read under its own label
    in its calibration unless ``inner`` names another."""
    inner = inner or {}
    payload = {
        "name": f"toy-stratum-mixture-{weighting.replace('_', '-')}",
        "fitting_windows": world.fit_window_ids(),
        "members": [
            {
                "label": label,
                "out_of_fold_weights_id": weights,
                "label_in_weights": inner.get(label, label),
            }
            for label, weights in readings.items()
        ],
        "weighting": weighting,
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_stratum_mixture")),
    }
    result = FitStratumMixtureOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _calibrated(pg: Session, window: Any, weights: str, label: str, source: str) -> str:  # noqa: F811
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(window.id),
        "inputs": {label: source},
        "_job_id": str(make_job(pg, "apply_regime_calibration")),
    }
    result = ApplyRegimeCalibrationOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["sets"][label]["prediction_set_id"])


def _apply(pg: Session, window: Any, weights: str, inputs: dict[str, str]) -> dict[str, Any]:  # noqa: F811
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(window.id),
        "inputs": inputs,
        "_job_id": str(make_job(pg, "apply_stratum_mixture")),
    }
    result = ApplyStratumMixtureOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return result


def _written_by_the_apply(monkeypatch: pytest.MonkeyPatch) -> list[mixture_apply.MixedWindow]:
    """Every window the apply mixes, kept as it reaches ``write_mixed``."""
    kept: list[mixture_apply.MixedWindow] = []
    write = mixture_apply.write_mixed

    def keep(session: Session, mixed: mixture_apply.MixedWindow, job_id: Any) -> Any:
        kept.append(mixed)
        return write(session, mixed, job_id)

    monkeypatch.setattr(mixture_apply, "write_mixed", keep)
    return kept


def _payloads_written(mixed: mixture_apply.MixedWindow) -> dict[tuple[str, str], Any]:
    """(accession, go_id) to the payload the apply stored per row before, as jsonb hands it back."""
    pairs = zip(
        mixed.restored["protein_accession"].to_pylist(),
        mixed.restored["go_id"].to_pylist(),
        strict=True,
    )
    return {
        (str(p), str(t)): json.loads(json.dumps(payload))
        for (p, t), payload in zip(pairs, mixed.explained.payloads, strict=True)
    }


def _explanation_rows(pg: Session, set_id: Any) -> int:  # noqa: F811
    found = pg.execute(
        text("SELECT count(*) FROM prediction_explanation WHERE prediction_set_id = :s"),
        {"s": set_id},
    )
    return int(found.scalar_one())


def _every_row_explained_as_written(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    set_id: Any,
    expected: dict[tuple[str, str], Any],
    status: str = explainer.COMPUTED,
) -> None:
    """Every target's rows explained on request, row by row the payload the writer stored."""
    explainer._CACHE.clear()
    seen: dict[tuple[str, str], Any] = {}
    for accession in sorted({p for p, _ in expected}):
        found = explainer.explain_target(pg, set_id, accession, store=world.store)
        assert found.status == status, found.status
        scores = [r.score for r in found.rows]
        assert scores == sorted(scores, reverse=True)
        for row in found.rows:
            seen[(accession, row.go_id)] = row.explanation
    assert seen == expected
    accession, go_id = next(iter(expected))
    one = explainer.explain_target(pg, set_id, accession, go_id, store=world.store)
    assert [(r.go_id, r.explanation) for r in one.rows] == [(go_id, expected[accession, go_id])]


@pytest.mark.integration
def test_the_mixture_is_fitted_applied_and_every_row_explained(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = _raw(pg, world)
    readings = {label: _reading(pg, world, raw[label], label) for label in MEMBERS}
    fitted = _mixture(pg, world, readings)

    registered = records.read_fit(
        pg, world.store, fitted["weights_id"], ("stratum_mixture_weights",)
    )
    document = registered.document
    table = MixtureTable.from_document(document["table"])
    assert table.sha256 == document["table_sha256"] == fitted["table_sha256"]
    assert table.members == MEMBERS
    assert table.nodes[0].key == ()
    assert set(document["declared_thresholds"]) and document["th_step"] == records.TH_STEP
    assert document["trained_on_annotation_set_id"] == str(world.fitting[-1].new_annotation_set_id)
    artifact = records.out_of_fold_rows(world.store, registered)
    assert set(artifact["source"].to_pylist()) == {"stratum_mixture_weights"}

    method = pg.get(Method, fitted["method_id"])
    assert method is not None and method.code.startswith("stratum-mixture-")
    assert method.explains and method.family == "embedding-reranker"
    roles = sorted(pin.role for pin in method.pins)
    assert roles == ["calibration-input", "calibration-input", "stratum-mixture"]

    blob = world.store.get(table_key(table.sha256))
    header = read_parquet_header(blob)
    assert sorted(header["members"]) == sorted(MEMBERS)
    assert header["fold_assignment_digest"] == document["recipe"]["folds"]["digest"]
    assert pq.read_table(io.BytesIO(blob)).num_rows == len(table.nodes) * len(MEMBERS)

    again = _mixture(pg, world, readings)
    assert again["weights_id"] == fitted["weights_id"]
    assert again["table_sha256"] == fitted["table_sha256"]

    selection = world.selection
    inputs = {
        label: _calibrated(pg, selection, readings[label], label, raw[label][str(selection.id)])
        for label in MEMBERS
    }
    written = _written_by_the_apply(monkeypatch)
    applied = _apply(pg, selection, fitted["weights_id"], inputs)
    assert applied["rows"] > 0
    assert sum(applied["rows_by_level"].values()) == applied["rows"]
    pset = pg.get(PredictionSet, applied["prediction_set_id"])
    assert pset is not None and pset.method_id == method.id
    assert pset.meta["input_sets"] == dict(sorted(inputs.items()))
    assert pset.meta["table_sha256"] == table.sha256
    # The seal classifies every key the apply writes, so a comparison can read the mixture.
    method_identity({c.name: getattr(pset, c.key) for c in PredictionSet.__table__.columns})
    evidence = pset.meta["evidence_artifact"]
    assert applied["evidence_artifact"] == evidence
    blob = Path(str(evidence["uri"]).removeprefix("file://")).read_bytes()
    assert hashlib.sha256(blob).hexdigest() == evidence["sha256"]
    facts = pq.read_table(io.BytesIO(blob))
    assert facts.num_rows == applied["rows"]
    assert (
        facts.schema.metadata[explainer.MIXTURE_CODE_KEY] == explainer.MIXTURE_CODE_SHA256.encode()
    )
    assert _explanation_rows(pg, pset.id) == 0
    expected = _payloads_written(written[0])
    assert len(expected) == applied["rows"]
    for payload in expected.values():
        assert set(payload) == {"stratum", "level", "weights", "top_member"}
        assert set(payload["weights"]) == set(MEMBERS)
        assert payload["top_member"] in (*MEMBERS, None)
    _every_row_explained_as_written(pg, world, pset.id, expected)
    assert fitted["weights_id"] in applied_weights(pg, method.id)

    again_applied = _apply(pg, selection, fitted["weights_id"], inputs)
    assert again_applied["prediction_set_id"] == applied["prediction_set_id"]

    swapped = dict(inputs)
    swapped["homology-truth"] = raw["homology-truth"][str(selection.id)]
    with pytest.raises(CalibrationRefused, match="was not applied from weights"):
        _apply(pg, selection, fitted["weights_id"], swapped)


@pytest.mark.integration
def test_the_selector_is_a_diagnostic_of_the_fitting_windows_only(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
) -> None:
    raw = _raw(pg, world)
    readings = {label: _reading(pg, world, raw[label], label) for label in MEMBERS}
    fitted = _mixture(pg, world, readings, "one_member_per_stratum")
    registered = records.read_fit(
        pg, world.store, fitted["weights_id"], ("stratum_mixture_weights",)
    )
    table = MixtureTable.from_document(registered.document["table"])
    assert all(sorted(node.weights) == [0.0, 1.0] for node in table.nodes)
    selection = world.selection
    inputs = {
        label: _calibrated(pg, selection, readings[label], label, raw[label][str(selection.id)])
        for label in MEMBERS
    }
    with pytest.raises(CalibrationRefused, match="diagnostic"):
        _apply(pg, selection, fitted["weights_id"], inputs)
    methods = pg.execute(select(Method.code).where(Method.code.like("stratum-mixture-%"))).all()
    assert len(methods) == 1


def _consensus(pg: Session, world: CalibrationWorld, readings: dict[str, str]) -> str:  # noqa: F811
    """Rung 11a's consensus over the members' readings: a calibrated maximum a mixture may take."""
    payload = {
        "name": "toy-consensus",
        "fitting_windows": world.fit_window_ids(),
        "sub_sources": [
            {
                "label": label,
                "kind": "prior",
                "fit_inputs": {"out_of_fold_weights_id": weights, "label_in_weights": label},
            }
            for label, weights in readings.items()
        ],
        "rule": "consensus",
        "folds": {"count": 5, "seed": SEED},
        "information_accretion_set_ids": world.fit_accretion(),
        "_job_id": str(make_job(pg, "fit_calibrated_maximum")),
    }
    result = FitCalibratedMaximumOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return str(result["weights_id"])


def _pick(pg: Session, choice: str, candidates: dict[str, str]) -> dict[str, Any]:  # noqa: F811
    """The pick of ``choice`` among ``candidates`` (label to weights id), the first the reference."""
    payload = {
        "choice": choice,
        "candidates": [{"label": c, "weights_id": w} for c, w in candidates.items()],
        "reference": next(iter(candidates)),
        "order": list(candidates),
    }
    return PickOnFittingWindowsOperation().execute(pg, payload, emit=_quiet).result


@pytest.mark.integration
def test_the_mixtures_members_are_picked_on_each_mixtures_own_image(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
) -> None:
    """Two mixtures that differ in one member: rung 11a's consensus over the other two."""
    raw = _raw(pg, world)
    readings = {label: _reading(pg, world, raw[label], label) for label in MEMBERS}
    consensus = _consensus(pg, world, readings)
    with_consensus = {**readings, "consensus": consensus}
    inner = {"consensus": "calibrated_maximum"}
    mixtures = {
        "without_the_consensus": _mixture(pg, world, readings)["weights_id"],
        "with_the_consensus": _mixture(pg, world, with_consensus, inner=inner)["weights_id"],
    }
    result = _pick(pg, "mixture_members", mixtures)
    assert result["choice"] == "mixture_members"
    assert result["pick"]["picked"] in mixtures
    for label, weights in mixtures.items():
        document = records.read_fit(pg, world.store, weights, ("stratum_mixture_weights",)).document
        # The image is the one the mixture's fit declared its thresholds on.
        assert result["images"][label] == {
            cell: found["f_micro_w_rendered"] for cell, found in document["cells"].items()
        }
        assert result["candidates"][label]["members"] == document["recipe"]["members"]
        assert result["candidates"][label]["label_in_weights"] is None
    assert result["fitting"]["fitting_windows"] == sorted(world.fit_window_ids())

    # The consensus itself, the selector and one membership named twice are no candidates.
    plain = mixtures["without_the_consensus"]
    with pytest.raises(CalibrationRefused, match="are not stratum mixtures"):
        _pick(pg, "mixture_members", {"mixture": plain, "consensus": consensus})
    selector = _mixture(pg, world, with_consensus, "one_member_per_stratum", inner=inner)
    with pytest.raises(CalibrationRefused, match="weighted 'one_member_per_stratum'"):
        _pick(pg, "mixture_members", {"mixture": plain, "selector": selector["weights_id"]})
    with pytest.raises(CalibrationRefused, match="take the same members"):
        _pick(pg, "mixture_members", {"mixture": plain, "again": plain})
    # A stratum mixture is a candidate of its members' choice only.
    with pytest.raises(CalibrationRefused, match="whose one choice is 'mixture_members'"):
        _pick(pg, "reranker_objective", mixtures)


def _recorded_pick(pg: Session, result: dict[str, Any], status: JobStatus) -> str:  # noqa: F811
    """A pick_on_fitting_windows job in ``status`` whose recorded result is ``result``."""
    job = Job(
        operation="pick_on_fitting_windows",
        queue_name="protea.jobs",
        status=status,
        payload={},
    )
    pg.add(job)
    pg.flush()
    pg.add(JobEvent(job_id=job.id, event="job.succeeded", fields={"result": result}))
    pg.commit()
    return str(job.id)


def _members_confirmation(pick_job: str, arm: str, base: str) -> ComparePairedPanelsPayload:
    """The confirmation of a members pick: the stratum mixture's rung, no stack version."""
    return ComparePairedPanelsPayload.model_validate(
        {
            "evaluation_result_id": str(uuid.uuid4()),
            "baseline_evaluation_result_id": str(uuid.uuid4()),
            "operating_point": "fixed",
            "declared_threshold_id": arm,
            "baseline_declared_threshold_id": base,
            "interval_family": "simultaneous",
            "interval_method": "percentile",
            "ladder_declaration": {
                "rung": "stratum_mixture",
                "role": "choice_confirmation",
                "label": "mixture_members",
                "choice_pick_job_id": pick_job,
            },
        }
    )


@pytest.mark.integration
def test_a_members_pick_is_confirmed_on_the_selection_window_by_its_mixtures_sets(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
) -> None:
    """Two mixtures that differ in one member, rung 11a's consensus, each applied on the
    selection window."""
    raw = _raw(pg, world)
    readings = {label: _reading(pg, world, raw[label], label) for label in MEMBERS}
    consensus = _consensus(pg, world, readings)
    with_consensus = {**readings, "consensus": consensus}
    inner = {"consensus": "calibrated_maximum"}
    mixtures = {
        "without_the_consensus": _mixture(pg, world, readings)["weights_id"],
        "with_the_consensus": _mixture(pg, world, with_consensus, inner=inner)["weights_id"],
    }
    result = _pick(pg, "mixture_members", mixtures)
    selection = world.selection
    own = str(selection.id)
    inputs = {
        label: _calibrated(pg, selection, readings[label], label, raw[label][own])
        for label in MEMBERS
    }
    combined = ApplyCalibratedMaximumOperation().execute(
        pg,
        {"calibration_weights_id": consensus, "evaluation_set_id": own, "inputs": inputs},
        emit=_quiet,
    )
    pg.commit()
    applied = {
        "without_the_consensus": _apply(pg, selection, mixtures["without_the_consensus"], inputs),
        "with_the_consensus": _apply(
            pg,
            selection,
            mixtures["with_the_consensus"],
            {**inputs, "consensus": str(combined.result["prediction_set_id"])},
        ),
    }
    sets = {
        label: whole_row(pg, uuid.UUID(str(found["prediction_set_id"])))
        for label, found in applied.items()
    }
    # The pick is recorded as one that moved off its reference, whichever the toy world picks.
    moved = {
        **result,
        "pick": {
            "picked": "with_the_consensus",
            "reference": "without_the_consensus",
            "reference_stays": False,
        },
    }
    pick = _recorded_pick(pg, moved, JobStatus.SUCCEEDED)
    arms = (sets["with_the_consensus"], sets["without_the_consensus"])
    windows = (own, own)
    confirmation = _members_confirmation(
        pick, mixtures["with_the_consensus"], mixtures["without_the_consensus"]
    )
    declared = confirmation.ladder_declaration
    assert declared is not None and declared.record()["stack_version"] is None
    refuse_unless_its_pick(pg, confirmation, None, arms, windows)

    # The arms are the candidates' sets, the right way round, on the selection window.
    with pytest.raises(PanelComparabilityError, match="candidate's set is applied from"):
        refuse_unless_its_pick(pg, confirmation, None, (arms[1], arms[0]), windows)
    swapped = _members_confirmation(
        pick, mixtures["without_the_consensus"], mixtures["with_the_consensus"]
    )
    with pytest.raises(PanelComparabilityError, match="reads the picked"):
        refuse_unless_its_pick(pg, swapped, None, arms, windows)
    first = str(world.fitting[0].id)
    with pytest.raises(PanelComparabilityError, match="reads the selection window"):
        refuse_unless_its_pick(pg, confirmation, None, arms, (first, own))
    # The confirmation names its own choice's pick, a pick that moved off its reference.
    other = _recorded_pick(pg, {**moved, "choice": "reranker_objective"}, JobStatus.SUCCEEDED)
    with pytest.raises(PanelComparabilityError, match="names its own choice's pick"):
        refuse_unless_its_pick(
            pg,
            _members_confirmation(other, *(mixtures[k] for k in reversed(list(mixtures)))),
            None,
            arms,
            windows,
        )
    stays = _recorded_pick(
        pg,
        {**moved, "pick": {**moved["pick"], "reference_stays": True}},
        JobStatus.SUCCEEDED,
    )
    with pytest.raises(PanelComparabilityError, match="nothing to confirm"):
        refuse_unless_its_pick(
            pg,
            _members_confirmation(
                stays, mixtures["with_the_consensus"], mixtures["without_the_consensus"]
            ),
            None,
            arms,
            windows,
        )

    # Once per choice: a confirmation already queued for the choice refuses this one, by name.
    queued = Job(
        operation="compare_paired_panels",
        queue_name="protea.jobs",
        status=JobStatus.QUEUED,
        payload=confirmation.model_dump(mode="json"),
    )
    pg.add(queued)
    pg.commit()
    with pytest.raises(PanelComparabilityError, match=f"by job {queued.id}"):
        refuse_unless_its_pick(pg, confirmation, None, arms, windows)
    # The comparison's own job is not an earlier read of itself.
    refuse_unless_its_pick(pg, confirmation, str(queued.id), arms, windows)


@pytest.mark.integration
def test_a_mixtures_explanation_is_not_available_without_its_inputs_or_its_code(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = _raw(pg, world)
    readings = {label: _reading(pg, world, raw[label], label) for label in MEMBERS}
    fitted = _mixture(pg, world, readings)
    selection = world.selection
    inputs = {
        label: _calibrated(pg, selection, readings[label], label, raw[label][str(selection.id)])
        for label in MEMBERS
    }
    written = _written_by_the_apply(monkeypatch)
    applied = _apply(pg, selection, fitted["weights_id"], inputs)
    set_id = applied["prediction_set_id"]
    expected = _payloads_written(written[0])
    accession = next(iter(expected))[0]
    stored = {t: s for (p, t), s in _stored_scores(pg, set_id).items() if p == accession}

    def answer(reason: str) -> None:
        explainer._CACHE.clear()
        found = explainer.explain_target(pg, set_id, accession, store=world.store)
        assert found.status.startswith(f"{explainer.NOT_AVAILABLE}: {reason}"), found.status
        assert {r.go_id: r.score for r in found.rows} == stored
        assert all(r.explanation is None for r in found.rows)

    outside = explainer.explain_target(pg, set_id, "P00000", store=world.store)
    assert outside.status == f"{explainer.NOT_AVAILABLE}: P00000 is not a target the set read"
    assert outside.rows == ()

    with monkeypatch.context() as other:
        other.setattr(explainer, "MIXTURE_CODE_SHA256", "0" * 64)
        answer("the set was explained by mixture code")

    path = Path(str(applied["evidence_artifact"]["uri"]).removeprefix("file://"))
    kept = path.read_bytes()
    # Deleted after a read: the cache is kept and the store's existence check refuses it.
    explainer._CACHE.clear()
    first = explainer.explain_target(pg, set_id, accession, store=world.store)
    assert first.status == explainer.COMPUTED
    path.unlink()
    found = explainer.explain_target(pg, set_id, accession, store=world.store)
    assert found.status.startswith(f"{explainer.NOT_AVAILABLE}: a stored input could not be read")
    assert {r.go_id: r.score for r in found.rows} == stored
    assert all(r.explanation is None for r in found.rows)
    answer("a stored input could not be read")
    # Replaced in place: refused when it is next read from the store.
    path.write_bytes(kept[:-1] + bytes([kept[-1] ^ 1]))
    answer("a stored input could not be read")
    path.write_bytes(kept)
    _every_row_explained_as_written(pg, world, set_id, expected)

    pset = pg.get(PredictionSet, set_id)
    assert pset is not None
    ids = term_ids(pg, selection.pivot_snapshot_id)
    rows = ((p, ids[t], payload) for (p, t), payload in expected.items())
    assert method_write.copy_explanations(pg, pset, rows) == len(expected)
    pg.commit()
    path.unlink()
    _every_row_explained_as_written(pg, world, set_id, expected, explainer.STORED)


def _stored_scores(pg: Session, set_id: Any) -> dict[tuple[str, str], float]:  # noqa: F811
    found = pg.execute(
        text(
            "SELECT s.protein_accession, t.go_id, u.score FROM prediction_score s "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "JOIN go_term t ON t.id = u.go_term_id WHERE s.prediction_set_id = CAST(:s AS uuid)"
        ),
        {"s": str(set_id)},
    )
    return {(str(p), str(t)): float(s) for p, t, s in found}


def test_the_explainers_cache_holds_its_byte_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(explainer, "CACHED_BYTES", 100)
    monkeypatch.setattr(explainer, "_CACHE", type(explainer._CACHE)())
    for i in range(10):
        assert explainer._cached(f"{i:064x}", lambda i=i: (i, 40)) == i
        assert sum(size for _, size in explainer._CACHE.values()) <= 100
    assert list(explainer._CACHE) == [f"{i:064x}" for i in (8, 9)]
    assert explainer._cached(f"{9:064x}", lambda: ("reloaded", 40)) == 9
    assert explainer._cached("f" * 64, lambda: ("alone", 500)) == "alone"
    assert list(explainer._CACHE) == ["f" * 64]


def test_the_mixture_code_digest_covers_the_writers_three_files() -> None:
    root = Path(explainer.__file__).resolve().parents[3]
    digest = hashlib.sha256()
    for name in (
        "protea.core.stratum_mixture.apply",
        "protea.core.stratum_mixture.table",
        "protea.core.operations.apply_stratum_mixture",
    ):
        digest.update(name.encode() + b"\0")
        digest.update((root / (name.replace(".", "/") + ".py")).read_bytes())
    assert explainer.mixture_code_sha256() == digest.hexdigest() == explainer.MIXTURE_CODE_SHA256
