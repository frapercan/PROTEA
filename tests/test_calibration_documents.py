"""The calibration records a reader reads: per-source thresholds, method codes, method gates.

A fit of several sources declares a threshold block per source, and a set applied
from it is read at the block of the input label it applied (a raw set, naming no
label, is refused); a fitted method's code is its weights kind with its content
digest, so one calibration under two names is one method; a comparison names its method gate, and only the gate through the reading
takes ``reading`` in its axis. A choice's confirmation is tested against Postgres
(``tests/test_calibration_operations.py``).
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
from protea.core.operations._calibration_records import content_digest, method_code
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

    def test_a_single_source_is_read_by_its_label_only(self) -> None:
        document = _document(ours=0.45)
        document["declared_thresholds"] = document["sources"]["ours"]["declared_thresholds"]
        read = parse_declared_threshold(document, weights_id="w", kind="k", label="ours")
        assert read.tau("NK:BPO") == 0.45
        # A raw set names no label: the top-level block is the weights' list's, never a
        # raw set's thresholds.
        for label in (None, "homology"):
            with pytest.raises(DeclaredThresholdUnreadable, match="its own fit declared"):
                parse_declared_threshold(document, weights_id="w", kind="k", label=label)

    def test_a_document_of_one_output_is_read_at_its_top_block(self) -> None:
        document = {"version": "1", "th_step": 0.01}
        document.update(declared_block(0.01, {"NK:BPO": 0.3}, {"NK:BPO": False}))
        assert parse_declared_threshold(document, weights_id="w", kind="k").tau("NK:BPO") == 0.3

    def test_the_label_of_an_applied_set_is_its_one_input(self) -> None:
        assert applied_label({"input_sets": {"ours": "x"}}) == "ours"
        assert applied_label({"input_sets": {"a": "x", "b": "y"}}) is None
        assert applied_label({}) is None and applied_label(None) is None


def test_every_fit_that_declares_thresholds_names_its_weights_as_the_weights_its_sets_applied() -> (
    None
):
    """A set is read at its own fit's thresholds only when its method pins the fit's weights
    under a role the check names (``APPLIED_PIN_ROLES``). Both methods that apply a fit's weights
    pin them under the role :func:`method_name_of_kind` spells: the fitted method
    (``fitted_spec``) and the method of an image's bundle (``applied_pins``). So every kind that
    declares thresholds has that role there. The trees over the sources' role was missing, so a
    set of the trees was refused at the thresholds its own fit declared."""
    from protea.core.operating_point.declared_for import APPLIED_PIN_ROLES
    from protea.core.operations._calibration_records import method_name_of_kind

    fitted = [kind for kind in DECLARING_WEIGHT_KINDS if kind != "operating_threshold"]
    assert "reranker_over_sources" in fitted
    assert [kind for kind in fitted if method_name_of_kind(kind) not in APPLIED_PIN_ROLES] == []


def test_a_bundle_pins_the_weights_it_applies_under_their_fitted_methods_role() -> None:
    """An image's method that applies a fit's weights pins them under the fitted method's role,
    not under the kind's spelling: ``stratum_mixture_weights`` is ``stratum-mixture``, the role
    the check names, where the kind spelled with hyphens would be read at no fit's thresholds."""
    import uuid
    from types import SimpleNamespace

    from protea.core.operating_point.declared_for import APPLIED_PIN_ROLES
    from protea.core.operations.build_method_bundle import applied_pins

    weights = SimpleNamespace(id=uuid.uuid4(), kind="stratum_mixture_weights", sha256="f" * 64)

    class _Session:
        def get(self, _model: object, row_id: object) -> object:
            return weights if row_id == weights.id else None

    declared = SimpleNamespace(code="mixture-image", applies_weights=weights.kind)
    item = SimpleNamespace(refs=[f"model_weights:{weights.id}"])
    (pin,) = applied_pins(_Session(), declared, [item])  # type: ignore[arg-type]
    assert pin.role == "stratum-mixture" and pin.role in APPLIED_PIN_ROLES


def test_a_method_code_is_the_kind_with_the_fits_content_digest() -> None:
    digest = "0123456789ab" + "f" * 52
    assert method_code("regime_calibration", digest) == "regime-calibration-0123456789ab"
    assert method_code("calibrated_maximum", digest) == "calibrated-maximum-0123456789ab"
    # One calibration under two names has one content, so one method.
    document = {"kind": "regime_calibration", "name": "a", "description": "A.", "maps": [1]}
    renamed = {**document, "name": "b", "description": "B."}
    assert content_digest(document) == content_digest(renamed)
    assert content_digest(document) != content_digest({**document, "maps": [2]})


def test_a_choices_digest_is_the_same_whatever_order_its_candidates_are_listed_in() -> None:
    from protea.core.operations._calibration_payload import PickOnFittingWindowsPayload

    ids = {label: str(uuid.uuid4()) for label in ("raw", "whiten", "centre")}

    def declared(listed: list[str], order: list[str]) -> PickOnFittingWindowsPayload:
        return PickOnFittingWindowsPayload.model_validate(
            {
                "choice": "search_space_transform",
                "candidates": [{"label": c, "weights_id": ids[c].upper()} for c in listed],
                "reference": "raw",
                "order": order,
            }
        )

    one = declared(["raw", "whiten", "centre"], ["raw", "whiten", "centre"])
    listed_otherwise = declared(["centre", "whiten", "raw"], ["raw", "whiten", "centre"])
    assert one.choice_digest() == listed_otherwise.choice_digest()
    # The reference first, the others sorted by their canonical form, ids spelt canonically.
    candidates = one.choice_declaration()["candidates"]
    assert [c["label"] for c in candidates] == ["raw", "centre", "whiten"]
    assert candidates[0]["weights_id"] == ids["raw"]
    # The declared order breaks ties, so it is part of what was declared.
    reordered = declared(["raw", "whiten", "centre"], ["raw", "centre", "whiten"])
    assert reordered.choice_digest() != one.choice_digest()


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
