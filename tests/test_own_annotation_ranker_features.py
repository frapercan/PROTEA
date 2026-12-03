"""The own-annotation ranker's feature table, computed by hand on a small cut.

Every column of :data:`protea.core.own_annotation_ranker.features.FEATURES` is checked
on hand-built facts: the codes and channels behind a term, the rows that imply it,
the frequencies, the closure, the counts per aspect, the target's knowledge and the
co-annotation bound, whose Wilson lower bound is checked against its formula. The
documentation page of rung 9 names every column.
"""

from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import pytest

from protea.core.method_runtime.own_annotations import OwnTerm
from protea.core.own_annotation_ranker.coannotation import (
    ANCHOR_CAP,
    coannotation_bound,
    wilson_lower_bound,
)
from protea.core.own_annotation_ranker.features import (
    CATEGORICAL,
    CHANNEL_BIT,
    FEATURE_NAMES,
    KEY_COLUMNS,
    OWN_CHANNEL_ORDER,
    SCHEMA,
    CutStatistics,
    OwnRowCount,
    TargetState,
    admitted_channels,
    every_channel,
    feature_table,
)

ROOT = Path(__file__).resolve().parents[1]
#: is_a parents: B and C under A; D under B. X is another aspect's root.
PARENTS = {"B": {"A"}, "C": {"A"}, "D": {"B"}}
ASPECT_OF = {"A": "P", "B": "P", "C": "P", "D": "P", "X": "F"}
#: Four proteins' closed experimental states at t0.
CORPUS = [{"A", "B"}, {"A", "B", "C"}, {"A"}, {"C"}]


def _cut(direct: dict[str, int] | None = None) -> CutStatistics:
    bound = coannotation_bound(CORPUS, ["A", "B", "C", "D"])
    holders = {t: int(n) for t, n in zip(bound.terms, bound.holders, strict=True) if n}
    return CutStatistics(PARENTS, ASPECT_OF, holders, direct or {"A": 5, "B": 1}, bound)


def _table():
    candidates = {
        "Q1": [
            OwnTerm("A", "P", ("IEA",), CHANNEL_BIT["orthology_electronic"]),
            OwnTerm(
                "B",
                "P",
                ("IEA", "ISS"),
                CHANNEL_BIT["curated"] | CHANNEL_BIT["orthology_electronic"],
            ),
            OwnTerm("D", "P", ("ISS", "TAS"), CHANNEL_BIT["curated"]),
        ]
    }
    rows = {
        "Q1": [
            OwnRowCount("D", "ISS", "curated", 2),
            OwnRowCount("B", "IEA", "orthology_electronic", 1),
        ]
    }
    states = {
        "Q1": TargetState(
            known={"P": frozenset({"A", "C"})},
            categories={"P": "PK", "F": "LK", "C": "LK"},
            organism=9606,
        )
    }
    return feature_table(candidates, rows, states, _cut())


def test_the_wilson_lower_bound_is_its_formula() -> None:
    n, k, z = 4.0, 1.0, 1.96
    p = k / n
    by_hand = (p + z * z / (2 * n) - z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))) / (
        1 + z * z / n
    )
    assert wilson_lower_bound(np.array([k]), np.array([n]))[0] == pytest.approx(by_hand)
    # One protein holding both terms is not certainty: the bound of 1 out of 1 is about 0.21.
    assert 0.2 < wilson_lower_bound(np.array([1.0]), np.array([1.0]))[0] < 0.21


def test_the_bound_counts_holders_and_anchors_by_the_cap() -> None:
    bound = coannotation_bound(CORPUS, ["A", "B", "C", "D"])
    assert bound.holders.tolist() == [3, 2, 2, 0]
    assert set(bound.anchor_row) == {"A", "B", "C"}  # D is held by none
    capped = coannotation_bound(CORPUS, ["A", "B", "C", "D"], cap=2)
    assert set(capped.anchor_row) == {"B", "C"}  # A is held by three
    assert ANCHOR_CAP == 1000
    column = bound.column()
    # B given A: one of A's three holders... two hold B: 2 of 3.
    expected = wilson_lower_bound(np.array([2.0]), np.array([3.0]))[0].astype(np.float32)
    assert bound.best({"A"}, [column["B"]])[0] == pytest.approx(float(expected))
    # The best over the anchors; nothing known, nothing anchored.
    assert bound.best({"A", "C"}, [column["B"]])[0] == bound.best({"A"}, [column["B"]])[0]
    assert bound.best(set(), [column["B"]]).tolist() == [0.0]
    assert bound.best({"D"}, [column["B"]]).tolist() == [0.0]


def test_every_column_of_a_target_by_hand() -> None:
    rows = {r["go_id"]: r for r in _table().to_pylist()}
    a, b, d = rows["A"], rows["B"], rows["D"]
    assert [r["aspect"] for r in (a, b, d)] == ["P", "P", "P"]
    assert {r["t0_category"] for r in (a, b, d)} == {"PK"}
    assert {r["organism"] for r in (a, b, d)} == {9606}
    # The codes behind each term, and a code outside the twelve.
    assert (a["code_IEA"], a["code_ISS"], a["distinct_codes"], a["code_other"]) == (1, 0, 1, 0)
    assert (d["code_ISS"], d["code_other"], d["distinct_codes"]) == (1, 1, 2)
    # Stated or only implied, and the rows whose closure holds the term (with their count).
    assert (a["stated_directly"], b["stated_directly"], d["stated_directly"]) == (0, 1, 1)
    assert (a["supporting_rows"], b["supporting_rows"], d["supporting_rows"]) == (3, 3, 2)
    # The frequencies at t0, as log(1 + n).
    assert a["experimental_frequency"] == pytest.approx(math.log1p(3))
    assert d["experimental_frequency"] == 0.0
    assert (a["direct_frequency"], b["direct_frequency"]) == (math.log1p(5), math.log1p(1))
    # The closure, itself included, and the counts per aspect.
    assert (a["ancestors"], b["ancestors"], d["ancestors"]) == (1, 2, 3)
    assert {r["own_terms_in_aspect"] for r in (a, b, d)} == {3}
    assert {r["direct_own_terms_in_aspect"] for r in (a, b, d)} == {2}
    assert {(r["known_terms_in_aspect"], r["known_terms"]) for r in (a, b, d)} == {(2, 2)}
    # The channels behind each term, from its mask.
    assert (b["channel_curated"], b["channel_orthology_electronic"]) == (1, 1)
    assert (d["channel_curated"], d["channel_orthology_electronic"]) == (1, 0)
    assert a["channel_signature_electronic"] == 0


def test_the_coannotation_bound_is_the_best_over_the_known_anchors() -> None:
    rows = {r["go_id"]: r for r in _table().to_pylist()}
    bound = coannotation_bound(CORPUS, ["A", "B", "C", "D"])
    column = bound.column()
    expected = bound.best({"A", "C"}, [column["B"]])[0]
    assert rows["B"]["coannotation_bound"] == pytest.approx(float(expected))
    assert rows["D"]["coannotation_bound"] == 0.0


def test_a_target_without_knowledge_has_none_and_its_rows_order() -> None:
    candidates = {
        "Q2": [OwnTerm("C", "P", ("IBA",), CHANNEL_BIT["phylogenetic"])],
        "Q1": [OwnTerm("X", "F", ("IEA",), None), OwnTerm("A", "P", ("IEA",), None)],
    }
    states = {"Q2": TargetState({}, {"P": "NK", "F": "NK", "C": "NK"})}
    table = feature_table(candidates, {}, states, _cut())
    assert table.column_names == SCHEMA.names
    keys = list(zip(table["accession"].to_pylist(), table["go_id"].to_pylist(), strict=True))
    assert keys == [("Q1", "X"), ("Q1", "A"), ("Q2", "C")]  # targets, then aspects F before P
    q2 = table.to_pylist()[2]
    assert (q2["t0_category"], q2["known_terms"], q2["coannotation_bound"]) == ("NK", 0, 0.0)
    assert q2["organism"] is None and q2["supporting_rows"] == 0


def test_the_columns_are_declared_once_and_documented() -> None:
    assert len(set(FEATURE_NAMES)) == len(FEATURE_NAMES) == 32
    assert SCHEMA.names == [*KEY_COLUMNS, *(n for n in FEATURE_NAMES if n != "aspect")]
    assert CATEGORICAL == ("t0_category", "aspect", "organism")
    page = (ROOT / "docs/source/architecture/own-annotation-ranker.rst").read_text()
    undocumented = [name for name in FEATURE_NAMES if f"``{name}``" not in page]
    assert not undocumented


def test_the_channel_set_is_read_in_order() -> None:
    assert admitted_channels(None) == OWN_CHANNEL_ORDER and every_channel(OWN_CHANNEL_ORDER)
    recipe = admitted_channels(
        ["reviewed_field_electronic", "curated", "phylogenetic", "orthology_electronic"]
    )
    assert recipe == OWN_CHANNEL_ORDER[:4] and not every_channel(recipe)
    with pytest.raises(ValueError, match="truth"):
        admitted_channels(["truth"])
