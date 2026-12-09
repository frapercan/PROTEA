"""A prediction set's declared coverage: how it is spelt, read, carried on and picked over.

The evaluator's branches are tested in ``test_evaluate_prediction_set.py``, the paired
comparison's in ``test_compare_paired_panels.py``, the operating point's in
``test_operating_point_operations.py`` and the writers against Postgres in
``test_run_co_annotation.py`` and ``test_a_co_annotation_source_is_calibrated.py``.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from protea.core._method_seal_execution_meta import EXECUTION_META
from protea.core.declared_coverage import (
    COVERED_KNOWLEDGE_CATEGORIES,
    OUTSIDE_THE_DECLARED_COVERAGE,
    MalformedCoverageDeclaration,
    cells_outside_the_declared_coverage,
    covered_settings,
    declaration,
    declaration_of_the_union,
    settings_outside_the_declared_coverage,
)
from protea.core.domain.cell import (
    CELLS,
    KNOWLEDGE_CATEGORY_OF_SETTING,
    SETTING_OF_KNOWLEDGE_CATEGORY,
    SETTINGS,
)
from protea.core.method_seal import _IDENTITY_META
from protea.core.operations import _calibration_records as records
from protea.core.operations import pick_on_fitting_windows as pick
from protea.core.operations import run_co_annotation

_CONCEPTS = Path(__file__).resolve().parents[1] / "protea/core/semantic_model/concepts.json"

#: What co-annotation declares: no row for a target without knowledge.
PARTIAL = {COVERED_KNOWLEDGE_CATEGORIES: ["limited_knowledge", "partial_knowledge"]}


def _knowledge_category_values() -> list[str]:
    """The values of the vendored semantic model's knowledge category, in its order."""
    cards = json.loads(_CONCEPTS.read_text())["concepts"]
    (card,) = [c for c in cards if c.get("id") == "knowledge_category"]
    return list(card["values"])


def test_a_setting_is_spelt_as_the_semantic_model_spells_its_knowledge_category() -> None:
    assert list(KNOWLEDGE_CATEGORY_OF_SETTING) == list(SETTINGS)
    assert list(KNOWLEDGE_CATEGORY_OF_SETTING.values()) == _knowledge_category_values()
    assert {v: k for k, v in SETTING_OF_KNOWLEDGE_CATEGORY.items()} == KNOWLEDGE_CATEGORY_OF_SETTING


def test_a_set_without_the_key_covers_every_setting() -> None:
    assert covered_settings(None) == SETTINGS
    assert covered_settings({}) == SETTINGS
    assert covered_settings({"written_counts": {}}) == SETTINGS
    assert covered_settings(PARTIAL) == ("LK", "PK")
    # Read in report order whatever order it was written in.
    reversed_order = {COVERED_KNOWLEDGE_CATEGORIES: ["partial_knowledge", "no_knowledge"]}
    assert covered_settings(reversed_order) == ("NK", "PK")


@pytest.mark.parametrize(
    ("declared", "message"),
    [
        ("limited_knowledge", "non-empty list"),
        ({"limited_knowledge": True}, "non-empty list"),
        ([], "non-empty list"),
        (None, "non-empty list"),
        (["limited_knowledge", "LK"], r"\['LK'\] are not knowledge categories"),
        (["limited_knowledge", 1], "are not knowledge categories"),
        (["limited_knowledge", "limited_knowledge"], "more than once"),
    ],
)
def test_a_declaration_a_reader_cannot_read_is_refused_by_name(declared: Any, message: str) -> None:
    with pytest.raises(MalformedCoverageDeclaration, match=message) as refused:
        covered_settings({COVERED_KNOWLEDGE_CATEGORIES: declared}, owner="prediction set X")
    assert "prediction set X" in str(refused.value)


def test_every_setting_declares_nothing_and_a_part_declares_itself_canonically() -> None:
    assert declaration(SETTINGS) == {}
    assert declaration(["PK", "LK"]) == PARTIAL
    for refused in ([], ["XK"]):
        with pytest.raises(ValueError, match="covers some of the settings"):
            declaration(refused)


def test_a_set_from_one_input_copies_it_and_from_several_covers_their_union() -> None:
    assert declaration_of_the_union([PARTIAL]) == PARTIAL
    assert declaration_of_the_union([None]) == {}
    assert declaration_of_the_union([PARTIAL, PARTIAL]) == PARTIAL
    # Any input covering a setting covers it in the combination.
    assert declaration_of_the_union([PARTIAL, {"written_counts": {}}]) == {}
    only_partial = {COVERED_KNOWLEDGE_CATEGORIES: ["partial_knowledge"]}
    only_none = {COVERED_KNOWLEDGE_CATEGORIES: ["no_knowledge"]}
    assert declaration_of_the_union([only_partial, only_none]) == {
        COVERED_KNOWLEDGE_CATEGORIES: ["no_knowledge", "partial_knowledge"]
    }
    with pytest.raises(MalformedCoverageDeclaration, match="input set 2"):
        declaration_of_the_union([PARTIAL, {COVERED_KNOWLEDGE_CATEGORIES: []}])


def test_an_apply_records_the_coverage_of_its_inputs() -> None:
    row = {"id": "set-1", "meta": PARTIAL}
    other = {"id": "set-2", "meta": {"written_counts": {}}}
    assert records.coverage_record({"co-annotation": row}) == PARTIAL
    assert records.coverage_record({"co-annotation": row, "homology": other}) == {}
    assert records.coverage_record({"homology": other}) == {}


def test_the_guarantee_covers_its_set_and_every_setting_a_threshold_names() -> None:
    completed = {"id": "set-1", "meta": PARTIAL}
    nine = dict.fromkeys(CELLS, 0.3)
    six = {cell: 0.3 for cell in CELLS if not cell.startswith("NK:")}
    # The final arm declares a threshold in every cell: a term is forced in every setting.
    assert records.guaranteed_coverage(completed, nine) == {}
    # A threshold in the six cells the set covers forces nothing for no knowledge.
    assert records.guaranteed_coverage(completed, six) == PARTIAL
    assert records.guaranteed_coverage({"id": "set-2", "meta": None}, six) == {}


def test_co_annotation_declares_limited_and_partial_knowledge() -> None:
    assert declaration(run_co_annotation.COVERED_SETTINGS) == PARTIAL


def test_the_key_is_an_execution_field_of_the_method_seal() -> None:
    assert COVERED_KNOWLEDGE_CATEGORIES in EXECUTION_META
    assert COVERED_KNOWLEDGE_CATEGORIES not in _IDENTITY_META


def test_a_result_names_what_it_left_out_by_setting_and_by_cell() -> None:
    results = {"LK": {}, "PK": {}, OUTSIDE_THE_DECLARED_COVERAGE: {"NK": {"targets": 3}}}
    assert settings_outside_the_declared_coverage(results) == ("NK",)
    assert cells_outside_the_declared_coverage(results) == ("NK:MFO", "NK:BPO", "NK:CCO")
    assert settings_outside_the_declared_coverage({"NK": {}}) == ()
    assert settings_outside_the_declared_coverage(None) == ()


# The pick on the fitting windows, over candidates covering six cells ---------------------


def _six_cell_document(gain: float) -> dict[str, Any]:
    """A calibrated maximum's document whose image holds the six cells of LK and PK."""
    cells = {
        cell: {"f_micro_w_rendered": round(0.30 + gain + 0.01 * i, 4)}
        for i, cell in enumerate(c for c in CELLS if not c.startswith("NK:"))
    }
    return {
        "cells": cells,
        "fitting_windows": ["w1", "w2", "w3"],
        "fold_assignment": {"digest": "d" * 64},
        "th_step": 0.01,
        "information_accretion_sets": {"w1": {"id": "ia-1"}},
    }


def test_candidates_covering_six_cells_are_accepted_and_picked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A co-annotation stack fits thresholds in six cells; its candidates are picked on them."""
    weights = {
        "11111111-1111-1111-1111-111111111111": _six_cell_document(0.0),
        "22222222-2222-2222-2222-222222222222": _six_cell_document(0.02),
    }

    def read_fit(_session: Any, _store: Any, weights_id: str, kinds: Any) -> Any:
        assert "calibrated_maximum" in kinds
        return SimpleNamespace(
            weights=SimpleNamespace(id=weights_id, kind="calibrated_maximum"),
            document=weights[weights_id],
        )

    monkeypatch.setattr(records, "read_fit", read_fit)
    monkeypatch.setattr(records, "calibration_store", lambda: object())
    payload = {
        "choice": "search_space_transform",
        "candidates": [
            {"label": "reference", "weights_id": "11111111-1111-1111-1111-111111111111"},
            {"label": "gaining", "weights_id": "22222222-2222-2222-2222-222222222222"},
        ],
        "reference": "reference",
        "order": ["reference", "gaining"],
    }
    seen: list[Any] = []
    out = pick.PickOnFittingWindowsOperation().execute(
        None, payload, emit=lambda *event: seen.append(event)
    )
    result = out.result
    assert result["pick"]["picked"] == "gaining"
    assert sorted(result["images"]["gaining"]) == sorted(c for c in CELLS if not c.startswith("NK"))
    (row,) = [r for r in result["pick"]["table"] if r["label"] == "gaining"]
    assert row["cells_gaining"] == 6 and not row["out"]
