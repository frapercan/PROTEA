"""The calibration records a reader reads: per-source thresholds, method codes, confirmations.

A fit of several sources declares a threshold block per source, and a set applied
from it is read at the block of the input label it applied; a fit's method code is
its name as a slug, shortened with its digest; a comparison names its method gate,
and only the gate through the reading takes ``reading`` in its axis; a choice's
confirmation reads its pick against its reference, at their weights, once.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from pydantic import ValidationError

from protea.core.operating_point import (
    DECLARING_WEIGHT_KINDS,
    DeclaredThresholdUnreadable,
    applied_label,
    declared_block,
    parse_declared_threshold,
)
from protea.core.operations._calibration_records import method_code
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations._paired_panels_choice import refuse_unless_its_pick
from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload
from protea.infrastructure.orm.models.embedding.model_weights import WEIGHT_KINDS


def _document(**sources: float) -> dict[str, Any]:
    return {
        "version": "1",
        "th_step": 0.01,
        "sources": {
            label: declared_block(0.01, {"NK:BPO": tau}, {"NK:BPO": False})
            for label, tau in sources.items()
        },
    }


class TestDeclaredThresholdsPerSource:
    def test_the_kinds_are_registered_and_declare(self) -> None:
        for kind in ("regime_calibration", "calibrated_maximum"):
            assert kind in WEIGHT_KINDS and kind in DECLARING_WEIGHT_KINDS

    def test_a_set_reads_the_block_of_the_label_it_applied(self) -> None:
        document = _document(homology=0.3, ours=0.45)
        read = parse_declared_threshold(document, weights_id="w", kind="k", label="ours")
        assert read.tau("NK:BPO") == 0.45
        with pytest.raises(DeclaredThresholdUnreadable, match="per source"):
            parse_declared_threshold(document, weights_id="w", kind="k")
        with pytest.raises(DeclaredThresholdUnreadable, match="per source"):
            parse_declared_threshold(document, weights_id="w", kind="k", label="other")

    def test_a_single_source_reads_its_top_block_and_refuses_a_foreign_label(self) -> None:
        document = _document(ours=0.45)
        document["declared_thresholds"] = document["sources"]["ours"]["declared_thresholds"]
        assert parse_declared_threshold(document, weights_id="w", kind="k").tau("NK:BPO") == 0.45
        with pytest.raises(DeclaredThresholdUnreadable, match="its own fit declared"):
            parse_declared_threshold(document, weights_id="w", kind="k", label="homology")

    def test_the_label_of_an_applied_set_is_its_one_input(self) -> None:
        assert applied_label({"input_sets": {"ours": "x"}}) == "ours"
        assert applied_label({"input_sets": {"a": "x", "b": "y"}}) is None
        assert applied_label({}) is None and applied_label(None) is None


def test_a_method_code_is_the_name_as_a_slug_shortened_with_the_digest() -> None:
    assert method_code("ladder-toy-reading.ours_v1", "a" * 64) == "ladder-toy-reading-ours-v1"
    long = method_code("x" * 80, "0123456789ab" + "f" * 52)
    assert len(long) <= 59 and long.endswith("-0123456789ab")


class TestTheMethodGatePayload:
    IDS = {
        "evaluation_result_id": str(uuid.uuid4()),
        "baseline_evaluation_result_id": str(uuid.uuid4()),
    }

    def test_the_reading_axis_needs_the_gate_through_the_reading(self) -> None:
        ok = ComparePairedPanelsPayload.model_validate(
            {**self.IDS, "method_gate": "through_reading", "method_axis": ["reading", "scoring"]}
        )
        assert ok.method_gate == "through_reading"
        assert ComparePairedPanelsPayload.model_validate(self.IDS).method_gate == "direct"
        with pytest.raises(ValidationError, match="only method_gate='through_reading'"):
            ComparePairedPanelsPayload.model_validate({**self.IDS, "method_axis": ["reading"]})
        with pytest.raises(ValidationError):
            ComparePairedPanelsPayload.model_validate({**self.IDS, "method_gate": "sideways"})


class _Rows:
    def __init__(self, row: Any) -> None:
        self._row = row

    def first(self) -> Any:
        return self._row


class _Session:
    """Answers the pick's job row and the earlier confirmations of that pick."""

    def __init__(self, pick: Any, earlier: Any = None) -> None:
        self.pick, self.earlier = pick, earlier

    def execute(self, statement: Any, params: dict[str, Any]) -> _Rows:
        return _Rows(self.earlier if "pick" in params else self.pick)


PICK = str(uuid.uuid4())
WEIGHTS = {"raw": str(uuid.uuid4()), "whiten": str(uuid.uuid4())}
RESULT = {
    "pick": {"picked": "whiten", "reference": "raw", "reference_stays": False},
    "candidates": {label: {"weights_id": w} for label, w in WEIGHTS.items()},
}


def _confirmation(**over: Any) -> ComparePairedPanelsPayload:
    body = {
        "evaluation_result_id": str(uuid.uuid4()),
        "baseline_evaluation_result_id": str(uuid.uuid4()),
        "operating_point": "fixed",
        "declared_threshold_id": WEIGHTS["whiten"],
        "baseline_declared_threshold_id": WEIGHTS["raw"],
        "interval_family": "simultaneous",
        "interval_method": "percentile",
        "ladder_declaration": {
            "rung": "search_space_transform",
            "role": "choice_confirmation",
            "label": "search_space_transform",
            "choice_pick_job_id": PICK,
        },
        **over,
    }
    return ComparePairedPanelsPayload.model_validate(body)


class TestAChoicesConfirmation:
    def test_the_pick_against_its_reference_at_their_weights_passes(self) -> None:
        session = _Session(("pick_on_fitting_windows", "SUCCEEDED", {"result": RESULT}))
        refuse_unless_its_pick(session, _confirmation(), str(uuid.uuid4()))  # type: ignore[arg-type]

    def test_other_weights_or_other_intervals_are_refused(self) -> None:
        session = _Session(("pick_on_fitting_windows", "SUCCEEDED", {"result": RESULT}))
        swapped = _confirmation(
            declared_threshold_id=WEIGHTS["raw"], baseline_declared_threshold_id=WEIGHTS["whiten"]
        )
        with pytest.raises(PanelComparabilityError, match="reads the picked"):
            refuse_unless_its_pick(session, swapped, None)  # type: ignore[arg-type]
        per_panel = _confirmation(interval_family="per_panel")
        with pytest.raises(PanelComparabilityError, match="simultaneous"):
            refuse_unless_its_pick(session, per_panel, None)  # type: ignore[arg-type]

    def test_a_second_confirmation_of_one_pick_is_refused(self) -> None:
        session = _Session(
            ("pick_on_fitting_windows", "SUCCEEDED", {"result": RESULT}), earlier=("job-1",)
        )
        with pytest.raises(PanelComparabilityError, match="once per choice"):
            refuse_unless_its_pick(session, _confirmation(), None)  # type: ignore[arg-type]

    def test_a_job_that_is_not_a_succeeded_pick_is_refused(self) -> None:
        for row in (
            None,
            ("compare_paired_panels", "SUCCEEDED", {}),
            ("pick_on_fitting_windows", "FAILED", None),
        ):
            with pytest.raises(PanelComparabilityError):
                refuse_unless_its_pick(_Session(row), _confirmation(), None)  # type: ignore[arg-type]

    def test_a_comparison_of_another_role_is_not_a_confirmation(self) -> None:
        other = ComparePairedPanelsPayload.model_validate(
            {
                "evaluation_result_id": str(uuid.uuid4()),
                "baseline_evaluation_result_id": str(uuid.uuid4()),
            }
        )
        refuse_unless_its_pick(_Session(None), other, None)  # type: ignore[arg-type]
