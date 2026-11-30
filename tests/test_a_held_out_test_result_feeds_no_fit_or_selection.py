"""A result on the held-out test is a test, and no fit or selection reads a test.

Only the final frozen method is evaluated on a window of role ``held_out_test``,
once, by the author's word. Its results carry ADR-D40's leakage role ``test``
(``evaluate_prediction_set``): derived when the request names none, and refused, before
anything is scored, when the request names another. A ``test`` result feeds no fit
and no selection: ``declare_operating_threshold`` refuses it whatever window it is
on, and so does a ``compare_paired_panels`` whose ladder declaration has an adoption
role. A comparison that decides nothing still reads it, which is how the held-out
test is reported.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from protea.core.ladder_declaration import ADOPTION_ROLES, LadderDeclaration
from protea.core.operations import compare_paired_panels as comparison
from protea.core.operations import declare_operating_threshold as threshold
from protea.core.operations._evaluate_prediction_set_payload import EvaluatePredictionSetPayload
from protea.core.operations._operating_point_reads import OperatingPointRefused
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations.evaluate_prediction_set import (
    DERIVED_LEAKAGE_ROLES,
    EvaluatePredictionSetOperation,
)

_A = "aaaaaaaa-0000-0000-0000-000000000001"
_B = "bbbbbbbb-0000-0000-0000-000000000002"


def _payload(**fields: Any) -> EvaluatePredictionSetPayload:
    return EvaluatePredictionSetPayload(
        evaluation_set_id=str(uuid.uuid4()), prediction_set_id=str(uuid.uuid4()), **fields
    )


def _window(role: str | None) -> SimpleNamespace:
    return SimpleNamespace(id=uuid.uuid4(), window_role=role)


# ----------------------------------------------------------------- the stamp


class TestTheResultIsATest:
    def test_the_held_out_test_derives_the_test_role(self) -> None:
        assert DERIVED_LEAKAGE_ROLES["held_out_test"] == "test"
        _, _, role, _ = EvaluatePredictionSetOperation._build_eval_provenance(
            _payload(), _window("held_out_test")
        )
        assert role == "test"

    def test_a_request_that_names_test_is_honoured(self) -> None:
        _, _, role, _ = EvaluatePredictionSetOperation._build_eval_provenance(
            _payload(leakage_role="test"), _window("held_out_test")
        )
        assert role == "test"

    @pytest.mark.parametrize("asked", ["select", "probe"])
    def test_a_request_for_another_role_is_refused(self, asked: str) -> None:
        with pytest.raises(ValueError, match="is a held-out test"):
            EvaluatePredictionSetOperation._build_eval_provenance(
                _payload(leakage_role=asked), _window("held_out_test")
            )

    @pytest.mark.parametrize("role", ["training", "validation", "valid", "test", None])
    def test_another_window_keeps_the_request_it_was_given(self, role: str | None) -> None:
        _, _, leakage, _ = EvaluatePredictionSetOperation._build_eval_provenance(
            _payload(leakage_role="probe"), _window(role)
        )
        assert leakage == "probe"

    def test_the_refusal_comes_before_anything_is_scored(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        inputs = SimpleNamespace(eval_set=_window("held_out_test"))
        monkeypatch.setattr(
            EvaluatePredictionSetOperation,
            "_load_evaluation_inputs",
            staticmethod(lambda session, p, emit: inputs),
        )
        store, pipeline = MagicMock(), MagicMock()
        monkeypatch.setattr(
            "protea.core.operations.evaluate_prediction_set.get_artifact_store", store
        )
        monkeypatch.setattr(EvaluatePredictionSetOperation, "_run_evaluation_pipeline", pipeline)
        payload = {
            "evaluation_set_id": str(uuid.uuid4()),
            "prediction_set_id": str(uuid.uuid4()),
            "leakage_role": "select",
        }
        with pytest.raises(ValueError, match="is a held-out test"):
            EvaluatePredictionSetOperation().execute(MagicMock(), payload, emit=MagicMock())
        store.assert_not_called()
        pipeline.assert_not_called()


# ---------------------------------------------------------------------- a fit


def _read(leakage_role: str | None, window_role: str = "training") -> SimpleNamespace:
    """One result read as declare_operating_threshold reads it, up to its grid."""
    result = SimpleNamespace(
        id=uuid.uuid4(), leakage_role=leakage_role, results={"reading": {"score_reading": "raw"}}
    )
    return SimpleNamespace(
        result=result,
        result_id=str(result.id),
        window=_window(window_role),
        tau_grid=MagicMock(side_effect=AssertionError("refused before the grids are read")),
    )


class TestNoThresholdIsFittedOnATest:
    def test_a_test_result_is_refused_even_on_a_fitting_window(self) -> None:
        reads = [_read("select"), _read("test")]
        with pytest.raises(OperatingPointRefused, match="carries the leakage role 'test'"):
            threshold._refuse_unpoolable(reads)

    def test_a_result_on_the_held_out_test_is_refused_by_its_leakage_role(self) -> None:
        with pytest.raises(OperatingPointRefused, match="nothing is fitted on a test"):
            threshold._refuse_unpoolable([_read("test", window_role="held_out_test")])


# ---------------------------------------------------------------- a selection


def _comparison(role: str | None) -> Any:
    declaration = None if role is None else {"rung": "own_annotations", "role": role}
    return comparison.ComparePairedPanelsPayload(
        evaluation_result_id=_A,
        baseline_evaluation_result_id=_B,
        ladder_declaration=declaration,
    )


def _provenances(a: str | None, b: str | None) -> tuple[dict[str, Any], dict[str, Any]]:
    return ({"id": _A, "leakage_role": a}, {"id": _B, "leakage_role": b})


class TestNothingIsSelectedOnATest:
    def test_the_declaration_used_here_decides(self) -> None:
        declared = LadderDeclaration(rung="own_annotations", role="against_reference")
        assert declared.adopts and declared.role in ADOPTION_ROLES

    @pytest.mark.parametrize(("a", "b"), [("test", "test"), ("select", "test")])
    def test_a_comparison_that_decides_refuses_a_test(self, a: str, b: str) -> None:
        with pytest.raises(PanelComparabilityError, match="nothing is selected on a test"):
            comparison._refuse_a_test_in_a_selection(
                _comparison("against_reference"), _provenances(a, b)
            )

    def test_a_comparison_that_decides_reads_two_selection_results(self) -> None:
        comparison._refuse_a_test_in_a_selection(
            _comparison("against_reference"), _provenances("select", "select")
        )

    def test_a_comparison_with_no_ladder_role_reports_a_test(self) -> None:
        comparison._refuse_a_test_in_a_selection(_comparison(None), _provenances("test", "test"))

    def test_the_operation_refuses_before_it_reads_a_prediction_set(self) -> None:
        """The guard runs right after the frame gate, before the method gate's queries."""
        row = {
            "evaluation_set_id": "window-1",
            "prediction_set_id": "pred-1",
            "scoring_config_id": None,
            "reranker_model_id": None,
            "frame": "lafa",
            "temporal_window": "227->230",
            "frame_digest": "f-0000000000000000000000",
            "leakage_role": "test",
            "results": {},
        }
        rows = {_A: {**row, "id": _A}, _B: {**row, "id": _B}}

        def execute(statement: Any, params: dict[str, Any] | None = None) -> Any:
            bound = params or {}
            if "id" not in bound:
                raise AssertionError(f"the guard should have refused before {statement}")
            found = MagicMock()
            found.mappings.return_value.first.return_value = rows.get(bound["id"])
            return found

        session = SimpleNamespace(execute=execute)
        payload = {
            "evaluation_result_id": _A,
            "baseline_evaluation_result_id": _B,
            "ladder_declaration": {"rung": "own_annotations", "role": "against_reference"},
        }
        with pytest.raises(PanelComparabilityError, match="nothing is selected on a test"):
            comparison.ComparePairedPanelsOperation().execute(
                session, payload, emit=lambda *args, **kwargs: None
            )
