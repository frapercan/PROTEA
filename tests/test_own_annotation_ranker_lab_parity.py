"""The comparisons of rung 9's laboratory parity, on rows built by hand.

``scripts/own_annotation_ranker_lab_parity.py`` reads the store and the laboratory's
files; what it compares is pure: the laboratory's table in the platform's spelling,
column by column on the rows both sides hold, and the scores at the six decimals the
reference file holds, with the evaluator's four read both ways.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pyarrow as pa

from protea.core.own_annotation_ranker.features import FEATURE_NAMES

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "own_annotation_ranker_lab_parity.py"
_spec = importlib.util.spec_from_file_location("own_annotation_ranker_lab_parity", _SCRIPT)
assert _spec is not None and _spec.loader is not None
parity = importlib.util.module_from_spec(_spec)
sys.modules["own_annotation_ranker_lab_parity"] = parity
_spec.loader.exec_module(parity)


def test_every_laboratory_column_is_a_platform_feature() -> None:
    assert set(parity.LAB_COLUMNS.values()) <= set(FEATURE_NAMES)
    assert len(parity.LAB_COLUMNS) == 26 and len(parity.LAB_BOOSTER) == 27
    assert [f for f, _ in parity.LAB_BOOSTER[:3]] == ["celda", "aspecto", "taxon"]
    assert parity.LAB_BOOSTER[-1] == ("coan_conocidas", "coannotation_bound")


def test_the_laboratorys_table_reads_in_the_platforms_spelling() -> None:
    columns = {name: [0, 1] for name in parity.LAB_COLUMNS}
    columns.update(
        {"protein": ["P1", "P2"], "go_id": ["A", "B"], "celda": [2, 0], "aspecto": [1, 2]}
    )
    read = parity.lab_as_platform(pa.table(columns))
    assert (read["accession"], read["t0_category"], read["aspect"]) == (
        ["P1", "P2"],
        ["PK", "NK"],
        ["F", "C"],
    )
    assert read["code_IEA"] == [0, 1]


def test_columns_differ_by_row_and_by_key() -> None:
    lab = {"accession": ["P1", "P1", "P2"], "go_id": ["A", "B", "A"], "x": [1, 2.0, 3]}
    platform = {"accession": ["P1", "P1", "P3"], "go_id": ["B", "A", "A"], "x": [2.0, 1.5, 3]}
    found = parity.compare_columns(lab, platform, ["x"])
    assert (found["rows_compared"], found["only_lab"]["rows"], found["only_platform"]["rows"]) == (
        2,
        1,
        1,
    )
    assert found["columns_that_differ"]["x"]["rows"] == 1
    assert found["columns_that_differ"]["x"]["largest_difference"] == 0.5
    assert not found["equal"]
    same = parity.compare_columns(lab, lab, ["x"])
    assert same["equal"] and same["columns_that_differ"] == {}


def test_scores_are_equal_at_the_six_decimals_the_reference_holds() -> None:
    reference = {("P1", "A"): "0.000150", ("P1", "B"): "0.500000"}
    platform = {("P1", "A"): 0.0001504, ("P1", "B"): 0.5000004}
    found = parity.compare_scores(reference, platform)
    assert found["equal"] and found["scores_differing_at_six_decimals"]["rows"] == 0
    four = found["scores_differing_at_four_decimals"]
    # 0.0001504 reads 0.0002, the file's 0.000150 reads 0.0001: the file's rounding.
    assert four["at_full_precision"]["rows"] == 1 and four["rendered_as_the_reference"]["rows"] == 0
    moved = parity.compare_scores(reference, {**platform, ("P1", "B"): 0.51})
    assert not moved["equal"] and moved["scores_differing_at_six_decimals"]["rows"] == 1
