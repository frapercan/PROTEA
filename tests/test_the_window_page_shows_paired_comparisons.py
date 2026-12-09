"""The window page shows the paired comparisons of its results.

``compare_paired_panels`` writes no row of its own; its job is its record. The
window's comparisons are read from those jobs: the latest whole-panel comparison
of each pair of the window's results, with per panel the difference, its
interval, the interval's method, the verdict and the paired population; a
simultaneous comparison with its family's level, coverage and bound errors, and
one read at declared thresholds with each one's weights.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.services._annotations_paired_helpers import (
    comparison_to_dict,
    list_paired_comparisons_data,
)
from tests.helpers.windows import make_window
from tests.test_run_count_map import pg  # noqa: F401

PANEL = {
    "delta": 0.012,
    "ci_low": 0.004,
    "ci_high": 0.02,
    "interval_method": "bca",
    "verdict": "a_greater",
    "status": "ok",
    "n_paired": 22681,
    "effect_of_interest": 0.01,
    "minimum_detectable_effect": 0.0034,
    "diagnostics": {"kept": "in the job only"},
}


def _result(delta: float) -> dict[str, Any]:
    return {
        "method_axis": ["embedding_config_id"],
        "operating_point": "reselected_per_resample",
        "weighting": "ia_weighted",
        "n_resamples": 2000,
        "seed": 0,
        "confidence": 0.95,
        "panels": {"PK:BPO": {**PANEL, "delta": delta}},
    }


def test_a_comparison_keeps_what_the_page_shows() -> None:
    finished = datetime(2026, 11, 21, 12, tzinfo=UTC)
    row = {
        "job_id": "j1",
        "evaluation_result_id": "a",
        "baseline_evaluation_result_id": "b",
        "finished_at": finished,
        "result": _result(0.012),
    }
    shown = comparison_to_dict(row)
    assert shown["panels"]["PK:BPO"] == {
        **{k: v for k, v in PANEL.items() if k != "diagnostics"},
        "monte_carlo_error": None,
    }
    assert shown["method_axis"] == ["embedding_config_id"]
    assert shown["finished_at"] == finished.isoformat()
    # A per-panel comparison read at one tau records no family and no declared threshold.
    for field in ("interval_family", "simultaneous_level", "declared_threshold_id"):
        assert shown[field] is None


def test_the_panels_outside_a_declared_coverage_reach_the_page_only_when_there_are_some() -> None:
    row = {
        "job_id": "j1",
        "evaluation_result_id": "a",
        "baseline_evaluation_result_id": "b",
        "finished_at": None,
        "result": {**_result(0.012), "outside_the_declared_coverage": ["NK:BPO"]},
    }
    assert comparison_to_dict(row)["outside_the_declared_coverage"] == ["NK:BPO"]
    plain = comparison_to_dict({**row, "result": _result(0.012)})
    assert "outside_the_declared_coverage" not in plain


#: What a simultaneous comparison read at each arm's declared threshold adds to its result.
SIMULTANEOUS = {
    "interval_family": "simultaneous",
    "simultaneous_level": 0.0071,
    "joint_coverage": 0.9502,
    "monte_carlo_error": 0.0009,
    "declared_threshold_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a001",
    "baseline_declared_threshold_id": "4b8f0b48-1f0e-4f45-9c43-5d3e21b2a002",
}


def _simultaneous(delta: float) -> dict[str, Any]:
    result = _result(delta)
    result["operating_point"] = "fixed"
    result["panels"]["PK:BPO"] = {
        **result["panels"]["PK:BPO"],
        "interval_method": "percentile",
        "monte_carlo_error": {"low": 0.0009, "high": 0.0004},
    }
    return {**result, **SIMULTANEOUS}


def test_a_simultaneous_interval_reaches_the_page_as_one() -> None:
    row = {
        "job_id": "j2",
        "evaluation_result_id": "a",
        "baseline_evaluation_result_id": "b",
        "finished_at": None,
        "result": _simultaneous(0.012),
    }
    shown = comparison_to_dict(row)
    assert {field: shown[field] for field in SIMULTANEOUS} == SIMULTANEOUS
    assert shown["panels"]["PK:BPO"]["monte_carlo_error"] == {"low": 0.0009, "high": 0.0004}
    assert shown["panels"]["PK:BPO"]["interval_method"] == "percentile"


def _job(pg: Session, payload: dict[str, Any], result: dict[str, Any], minute: int) -> uuid.UUID:  # noqa: F811
    job = Job(
        operation="compare_paired_panels",
        queue_name="protea.evaluations",
        status=JobStatus.SUCCEEDED,
        payload=payload,
        finished_at=datetime(2026, 11, 21, 12, tzinfo=UTC) + timedelta(minutes=minute),
    )
    pg.add(job)
    pg.flush()
    pg.add(JobEvent(job_id=job.id, event="job.succeeded", fields={"result": result}))
    pg.flush()
    return job.id


@pytest.mark.integration
def test_the_window_shows_the_latest_whole_panel_comparison_of_each_pair(pg: Session) -> None:  # noqa: F811
    window = make_window(pg, snapshot_version="paired")
    other = make_window(pg, snapshot_version="paired-elsewhere")
    # The results' prediction sets are beside the point here.
    pg.execute(text("SET session_replication_role = 'replica'"))
    ids = []
    for eset in (window, window, other):
        r = EvaluationResult(evaluation_set_id=eset, prediction_set_id=uuid.uuid4(), results={})
        pg.add(r)
        pg.flush()
        ids.append(str(r.id))
    a, b, foreign = ids
    pair = {"evaluation_result_id": a, "baseline_evaluation_result_id": b}
    _job(pg, pair, _result(0.010), minute=0)
    latest = _job(pg, pair, _result(0.012), minute=5)
    banded = _job(pg, {**pair, "restrict_to_stratum": {"homology": ">90"}}, _result(0.5), minute=9)
    _job(pg, {"evaluation_result_id": foreign, "baseline_evaluation_result_id": b}, _result(0.9), 1)
    pg.commit()

    shown = list_paired_comparisons_data(pg, window)

    assert [(c["job_id"], c["panels"]["PK:BPO"]["delta"]) for c in shown] == [(str(latest), 0.012)]
    assert shown[0]["restrict_to_stratum"] is None
    assert shown[0]["model_weights"] == {}
    assert list_paired_comparisons_data(pg, other) == []

    # A band asks for the comparisons restricted to it, and only those: the later
    # restricted job never stood in for the whole panel above, nor for another band.
    (on_band,) = list_paired_comparisons_data(pg, window, {"homology": ">90"})
    assert on_band["job_id"] == str(banded)
    assert on_band["restrict_to_stratum"] == {"homology": ">90"}
    assert list_paired_comparisons_data(pg, window, {"homology": "60-90"}) == []
    with pytest.raises(ValueError, match="not one of"):
        list_paired_comparisons_data(pg, window, {"homology": "close"})


@pytest.mark.integration
def test_a_comparison_at_declared_thresholds_names_each_ones_weights(pg: Session) -> None:  # noqa: F811
    """Each declared threshold the comparison names, with its weights' kind and sha256."""
    window = make_window(pg, snapshot_version="paired-declared")
    pg.execute(text("SET session_replication_role = 'replica'"))
    ids = []
    for _ in range(2):
        r = EvaluationResult(evaluation_set_id=window, prediction_set_id=uuid.uuid4(), results={})
        pg.add(r)
        pg.flush()
        ids.append(str(r.id))
    arm = SIMULTANEOUS["declared_threshold_id"]
    pg.add(
        ModelWeights(
            id=uuid.UUID(arm),
            kind="operating_threshold",
            name="ladder-toy-transport-threshold-arm-raw",
            format="json",
            uri="model-weights/operating_threshold/arm.json",
            sha256="a" * 64,
            size_bytes=2,
            meta={},
        )
    )
    pair = {"evaluation_result_id": ids[0], "baseline_evaluation_result_id": ids[1]}
    _job(pg, pair, _simultaneous(0.012), minute=0)
    pg.commit()

    (shown,) = list_paired_comparisons_data(pg, window)

    assert shown["interval_family"] == "simultaneous"
    # The baseline's id names no row here, and is shown unresolved rather than dropped.
    assert shown["model_weights"] == {
        arm: {"kind": "operating_threshold", "sha256": "a" * 64},
        SIMULTANEOUS["baseline_declared_threshold_id"]: None,
    }
