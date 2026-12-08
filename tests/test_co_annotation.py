"""Co-annotation from known terms: the leaves, the counts and the apply, on tiny ontologies.

Every expected score below is worked out by hand on this population (closed states):

- P: BP <- P_A <- {P_C, P_D}; BP <- P_B; BP <- P_E (held by no member)
- F: MF <- F_A; MF <- F_B
- C: CC <- C_A

========  ======================  ===========  ===========
member    P                       F            C
========  ======================  ===========  ===========
M1        BP, P_A, P_C            MF, F_A
M2        BP, P_A, P_D            MF, F_B
M3        BP, P_A                 MF, F_A      CC, C_A
M4        BP, P_B                              CC, C_A
M5                                MF, F_B
========  ======================  ===========  ===========

n: BP 4, P_A 3, P_B 1, P_C 1, P_D 1; MF 4, F_A 2, F_B 2; CC 2, C_A 2. The prior's
denominators are P 4, F 4, C 2, so the priors are P_A 3/4, P_B, P_C and P_D 1/4, F_A
and F_B 1/2, C_A 1. A leaf's denominator in the aspect Y scored is n(k, Y), the members
holding it and a term of Y: in P, n(k) itself; in F, P_A 3 (M1, M2, M3); in C, P_A 1
(M3), P_B 1 (M4), P_C and F_B 0. A brute-force reading of the formula, term by term,
with its own reading of the leaves and a member target counted without itself, checks
the apply's pruning and its counts on a seeded random ontology.
"""

from __future__ import annotations

import io
import itertools
import random
from collections.abc import Mapping
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core import term_frequency
from protea.core.co_annotation_counts import (
    count_population,
    cycle_components,
    known_leaves,
    needed_leaves,
    target_knowledge,
)
from protea.core.count_map.reading import FLOOR_CUT
from protea.core.method_runtime import co_annotation as runtime
from protea.core.method_runtime.co_annotation import (
    COUNT_TABLE,
    JOINS,
    Counts,
    Knowledge,
    Reading,
    co_annotation_rows,
    counts_table,
    predict,
    read_counts,
    scored,
    write_co_annotation_inputs,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.operating_point.grid import SCORE_RENDERING
from protea.core.t0_category import categories_of

BP, MF, CC = "GO:0008150", "GO:0003674", "GO:0005575"
P_A, P_B, P_C, P_D, P_E = "GO:0000010", "GO:0000011", "GO:0000012", "GO:0000013", "GO:0000014"
F_A, F_B = "GO:0000020", "GO:0000021"
C_A = "GO:0000030"

PARENTS: dict[str, frozenset[str]] = {
    P_A: frozenset({BP}),
    P_B: frozenset({BP}),
    P_C: frozenset({P_A}),
    P_D: frozenset({P_A}),
    P_E: frozenset({BP}),
    F_A: frozenset({MF}),
    F_B: frozenset({MF}),
    C_A: frozenset({CC}),
}

POPULATION: dict[str, dict[str, set[str]]] = {
    "M1": {"P": {BP, P_A, P_C}, "F": {MF, F_A}},
    "M2": {"P": {BP, P_A, P_D}, "F": {MF, F_B}},
    "M3": {"P": {BP, P_A}, "F": {MF, F_A}, "C": {CC, C_A}},
    "M4": {"P": {BP, P_B}, "C": {CC, C_A}},
    "M5": {"F": {MF, F_B}},
}

#: The targets' closed states at t0, and their denials.
TARGETS: dict[str, dict[str, set[str]]] = {
    # Partial knowledge in P (one leaf, P_A), limited knowledge in F and C.
    "T_PK": {"P": {BP, P_A}},
    # Two leaves in P (P_A lies under neither: P_C is under it), partial knowledge in F,
    # limited knowledge in C from the leaves of P and F.
    "T_TWO": {"P": {BP, P_A, P_C, P_B}, "F": {MF, F_B}},
    # No knowledge.
    "T_NK": {},
    # T_PK's state, denied P_C at the cut.
    "T_DENIED": {"P": {BP, P_A}},
    # A leaf no member holds.
    "T_UNHELD": {"P": {BP, P_E}},
}
NEGATIVES = {"T_DENIED": {P_C}}


def _knowledge() -> dict[str, Knowledge]:
    return target_knowledge(TARGETS, TARGETS, NEGATIVES, PARENTS)


def _read(join: str, shrinkage: float) -> dict[str, dict[str, float]]:
    knowledge = _knowledge()
    counted = count_population(POPULATION, knowledge)
    rows = co_annotation_rows(counted.counts, knowledge, TARGETS, Reading(join, shrinkage))
    found: dict[str, dict[str, float]] = {}
    for target, go_id, _, score in rows:
        found.setdefault(target, {})[go_id] = score
    return found


# The leaves ------------------------------------------------------------------------------


def test_a_leaf_is_a_known_term_no_other_known_term_lies_under() -> None:
    cycles = cycle_components(PARENTS)
    assert cycles == {}
    assert known_leaves({BP, P_A}, PARENTS, cycles) == {P_A}
    assert known_leaves({BP, P_A, P_C, P_B}, PARENTS, cycles) == {P_C, P_B}
    assert known_leaves({BP}, PARENTS, cycles) == {BP}


def test_a_cycle_of_the_ontology_is_read_as_one_term() -> None:
    # X and Y lie under each other (GO 2024-06-10 has such cycles); Z lies under X.
    x, y, z = "GO:0000101", "GO:0000102", "GO:0000103"
    parents = {x: {BP, y}, y: {x}, z: {x}}
    cycles = cycle_components(parents)
    assert cycles == {x: x, y: x}
    assert known_leaves({BP, x, y}, parents, cycles) == {x, y}
    assert known_leaves({BP, x, y, z}, parents, cycles) == {z}


def test_each_target_knows_its_closed_state_its_leaves_and_its_denials() -> None:
    knowledge = _knowledge()
    assert set(knowledge) == {"T_PK", "T_TWO", "T_DENIED", "T_UNHELD"}
    assert knowledge["T_TWO"].leaves == {"P": {P_C, P_B}, "F": {F_B}}
    assert knowledge["T_DENIED"].denied == {P_C}
    assert needed_leaves(knowledge) == {
        "P": {P_A, P_B, P_C, P_E},
        "F": {P_A, F_B, P_E},
        "C": {P_A, P_B, P_C, F_B, P_E},
    }


def test_the_category_is_the_t0_categorys() -> None:
    knowledge = _knowledge()
    expected = categories_of(TARGETS, TARGETS)
    for (target, aspect), category in expected.items():
        got = runtime.knowledge_category(knowledge.get(target, Knowledge()), aspect)
        assert got == category.code, (target, aspect)


def test_the_roots_and_aspects_are_the_term_frequencys() -> None:
    assert runtime.ROOTS == term_frequency.ROOTS
    assert runtime.ASPECTS == term_frequency.ASPECTS


# The counts ------------------------------------------------------------------------------


def test_the_counts_hold_the_terms_their_holders_and_the_pairs_the_leaves_read() -> None:
    counted = count_population(POPULATION, _knowledge())
    counts = counted.counts
    holders = {term: int(n) for term, n in zip(counts.terms, counts.holders, strict=True)}
    expected = {BP: 4, P_A: 3, P_B: 1, P_C: 1, P_D: 1, MF: 4, F_A: 2, F_B: 2, CC: 2, C_A: 2}
    assert holders == expected
    assert counts.denominators == {"P": 4, "F": 4, "C": 2}
    assert counted.members == set(POPULATION)
    pairs = {
        aspect: {
            (block.leaves[r], counts.terms[counts.span(aspect)[0] + c]): int(v)
            for r, c, v in zip(*_coordinates(block.counts), strict=True)
        }
        for aspect, block in counts.pairs.items()
    }
    # Never to a root or to the leaf itself.
    assert pairs == {
        "P": {(P_A, P_C): 1, (P_A, P_D): 1, (P_C, P_A): 1},
        "F": {(P_A, F_A): 2, (P_A, F_B): 1},
        "C": {(P_A, C_A): 1, (P_B, C_A): 1},
    }
    # Every leaf read is counted, one without a pair or held by no member (P_E) included,
    # with the members holding it and a term of the aspect: n(k) for a leaf of the aspect.
    counted_leaves = {
        aspect: dict(zip(block.leaves, block.in_aspect.tolist(), strict=True))
        for aspect, block in counts.pairs.items()
    }
    assert counted_leaves == {
        "P": {P_A: 3, P_B: 1, P_C: 1, P_E: 0},
        "F": {P_A: 3, P_E: 0, F_B: 2},
        "C": {P_A: 1, P_B: 1, P_C: 0, P_E: 0, F_B: 0},
    }
    assert counted.record["leaves_read"] == {"P": 4, "F": 3, "C": 5}
    assert counted.record["leaves_with_pairs"] == {"P": 2, "F": 1, "C": 2}
    assert counted.record["pairs"] == {"P": 3, "F": 2, "C": 2}


def _coordinates(matrix: object) -> tuple[list[int], list[int], list[int]]:
    coo = matrix.tocoo()  # type: ignore[attr-defined]
    return coo.row.tolist(), coo.col.tolist(), coo.data.tolist()


def test_the_prior_is_the_term_frequencys_propagated_prior() -> None:
    counts = count_population(POPULATION, {}).counts
    vector = term_frequency.propagated(POPULATION)
    assert vector.denominators == counts.denominators
    for term, aspect, held in zip(counts.terms, counts.aspects, counts.holders, strict=True):
        if term in vector.scores:
            assert vector.scores[term] == held / counts.denominators[aspect]


def test_the_counts_go_to_a_table_and_come_back_unchanged() -> None:
    counts = count_population(POPULATION, _knowledge()).counts
    table = counts_table(counts, {"population": "experimental"})
    # A row per term, per leaf counted (4 in P, 3 in F, 5 in C) and per pair.
    assert table.num_rows == len(counts.terms) + 12 + 7
    assert table.schema.metadata[b"population"] == b"experimental"
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    again = read_counts(pq.read_table(io.BytesIO(buffer.getvalue())))
    assert again.same_as(counts)
    assert read_counts(table).same_as(counts)
    # An aspect whose leaves hold no pair keeps its leaves, on either side of the table.
    lean = count_population(POPULATION, {"T_TWO": _knowledge()["T_TWO"]}).counts
    assert lean.pairs["F"].leaves == (F_B,) and lean.pairs["F"].counts.nnz == 0
    assert read_counts(counts_table(lean)).same_as(lean)


def test_a_count_table_that_repeats_a_name_or_puts_a_row_out_of_place_is_refused() -> None:
    counts = count_population(POPULATION, _knowledge()).counts
    table = counts_table(counts)
    rows = table.to_pylist()

    def rebuilt(*extra: dict) -> pa.Table:
        # Row by row, with the denominators the schema's metadata holds.
        return pa.Table.from_pylist([*rows, *extra]).replace_schema_metadata(table.schema.metadata)

    assert read_counts(rebuilt()).same_as(counts)

    def refused(extra: dict, why: str) -> None:
        with pytest.raises(BundleRefused, match=why):
            read_counts(rebuilt(extra))

    refused(rows[0], "own row twice")
    leaf = next(r for r in rows if r["known_go_id"] is not None and r["go_id"] is None)
    pair = next(r for r in rows if r["known_go_id"] is not None and r["go_id"] is not None)
    refused(leaf, "counts a leaf in . twice")
    refused(pair, "lists a pair read in . twice")
    refused({**pair, "go_id": "GO:9999999"}, "not a counted term of the aspect")
    refused({**pair, "known_go_id": P_D}, "has no leaf row there")
    refused({**leaf, "known_go_id": None}, "neither a leaf nor a term")


# The apply -------------------------------------------------------------------------------


UNHELD = {P_A: 0.75, P_B: 0.25, P_C: 0.25, P_D: 0.25, F_A: 0.5, F_B: 0.5, C_A: 1.0}


def test_the_shrinkage_at_zero() -> None:
    # The maximum reads the counts alone. C reads P_A over n(P_A, C) = 1, and T_TWO's C
    # reads P_B alone, the one leaf of the three with a holder in C.
    best = {
        "T_PK": {P_C: 1 / 3, P_D: 1 / 3, F_A: 2 / 3, F_B: 1 / 3, C_A: 1.0},
        "T_TWO": {C_A: 1.0},
        "T_DENIED": {P_D: 1 / 3, F_A: 2 / 3, F_B: 1 / 3, C_A: 1.0},
        # No knowledge, and a leaf no member holds read without the prior: no row.
    }
    # Noisy-OR keeps its leak: one leaf gives the larger of its estimate and the prior.
    noisy = {
        "T_PK": {P_B: 1 / 4, P_C: 1 / 3, P_D: 1 / 3, F_A: 2 / 3, F_B: 1 / 2, C_A: 1.0},
        "T_TWO": {P_D: 1 / 4, F_A: 1 / 2, C_A: 1.0},
        "T_DENIED": {P_B: 1 / 4, P_D: 1 / 3, F_A: 2 / 3, F_B: 1 / 2, C_A: 1.0},
        # Leaves that all say nothing leave the leak alone.
        "T_UNHELD": UNHELD,
    }
    for join, expected in (("max", best), ("noisy_or", noisy)):
        found = _read(join, 0.0)
        assert found.keys() == expected.keys(), join
        for target, scores in expected.items():
            assert found[target] == pytest.approx(scores, rel=1e-12), (join, target)


def test_both_joins_with_the_prior() -> None:
    noisy, best = _read("noisy_or", 1.0), _read("max", 1.0)
    # No leaf of T_TWO shares a member with P_D or F_A: each leaf's estimate,
    # (0 + 1/4) / (1 + 1) and (0 + 1/2) / (2 + 1), is under the prior, the leak.
    assert noisy["T_TWO"] == pytest.approx({P_D: 1 / 4, F_A: 1 / 2, C_A: 1.0})
    assert best["T_TWO"] == pytest.approx({P_D: 1 / 8, F_A: 1 / 6, C_A: 1.0})
    # A leaf no member holds gives the prior when m is positive.
    assert noisy["T_UNHELD"] == pytest.approx(UNHELD)
    assert best["T_UNHELD"] == pytest.approx(UNHELD)


def _priors(counts: Counts) -> dict[str, float]:
    return {
        term: held / counts.denominators[aspect]
        for term, aspect, held in zip(counts.terms, counts.aspects, counts.holders, strict=True)
    }


def test_a_large_shrinkage_reads_the_prior_whatever_the_number_of_leaves() -> None:
    # Every leaf's estimate tends to the prior, and the leak takes the prior once: one leaf
    # or several, both joins tend to it (T_TWO reads two leaves in P, three in C).
    prior = _priors(count_population(POPULATION, _knowledge()).counts)
    for join in JOINS:
        found = _read(join, 1e9)
        assert found["T_TWO"][P_D] == pytest.approx(0.25, rel=1e-6)
        assert set(found["T_PK"]) == {P_B, P_C, P_D, F_A, F_B, C_A}
        for target, scores in found.items():
            for go_id, score in scores.items():
                assert score == pytest.approx(prior[go_id], rel=1e-6), (join, target, go_id)


@pytest.mark.parametrize("shrinkage", [0.0, 0.5, 3.0])
def test_one_leaf_gives_the_larger_of_its_estimate_and_the_prior(shrinkage: float) -> None:
    # T_PK reads one leaf in every aspect, P_A: the maximum gives its estimate, noisy-OR the
    # larger of that and the prior. Every prior here is above the floor.
    knowledge = {"T_PK": _knowledge()["T_PK"]}
    counts = count_population(POPULATION, knowledge).counts
    prior = _priors(counts)

    def read(join: str) -> dict[str, float]:
        rows = co_annotation_rows(counts, knowledge, ["T_PK"], Reading(join, shrinkage))
        return {go_id: score for _, go_id, _, score in rows}

    noisy, best = read("noisy_or"), read("max")
    assert set(noisy) == {P_B, P_C, P_D, F_A, F_B, C_A}
    for go_id, score in noisy.items():
        assert score == pytest.approx(max(best.get(go_id, 0.0), prior[go_id]), rel=1e-12)


def test_nothing_known_and_nothing_denied_is_ever_written() -> None:
    knowledge = _knowledge()
    for join, m in itertools.product(("noisy_or", "max"), (0.0, 1.0, 1e9)):
        for target, go_id, _, _ in _rows(knowledge, Reading(join, m)):
            state = knowledge[target]
            assert go_id not in set().union(*state.known.values()), (target, go_id)
            assert go_id not in state.denied and go_id not in runtime.ROOTS


def _rows(knowledge: Mapping[str, Knowledge], reading: Reading) -> list[runtime.Row]:
    counts = count_population(POPULATION, knowledge).counts
    return list(co_annotation_rows(counts, knowledge, TARGETS, reading))


def test_a_score_is_written_when_its_four_decimal_rendering_reaches_the_floor() -> None:
    x, y, z = "GO:0000201", "GO:0000202", "GO:0000203"
    parents = {x: {BP}, y: {BP}, z: {BP}}
    target = {"T": {"P": {BP, x}}}

    def read(holders_of_x: int) -> dict[str, float]:
        population = {f"M{i}": {"P": {BP, x}} for i in range(holders_of_x)}
        population["M0"]["P"] |= {y, z}
        population["M1"]["P"] |= {y}
        knowledge = target_knowledge(target, target, {}, parents)
        counts = count_population(population, knowledge).counts
        rows = co_annotation_rows(counts, knowledge, target, Reading("noisy_or", 0.0))
        return {go_id: score for _, go_id, _, score in rows}

    # 2 / 201 = 0.00995... renders 0.0100, at the floor; 1 / 201 renders 0.0050.
    assert read(201) == pytest.approx({y: 2 / 201}, rel=1e-12)
    assert SCORE_RENDERING % (2 / 201) == "0.0100" and 2 / 201 >= FLOOR_CUT
    # 2 / 202 = 0.00990... renders 0.0099, under it.
    assert read(202) == {}


# The image's predict path ------------------------------------------------------------------


def test_the_image_reads_the_same_rows_from_a_bundle(tmp_path: Path) -> None:
    knowledge = _knowledge()
    counts = count_population(POPULATION, knowledge).counts
    reading = Reading("noisy_or", 2.5)
    code = "co-annotation-noisy-or-shrinkage-2p5-experimental"
    pq.write_table(counts_table(counts), tmp_path / COUNT_TABLE)
    write_co_annotation_inputs(tmp_path, code, reading, knowledge, counts)
    queries = {target: "MSEQ" for target in [*TARGETS, "NOT_IN_THE_BUNDLE"]}
    native = list(co_annotation_rows(counts, knowledge, queries, reading))
    assert list(predict(tmp_path, queries, native_code=code)) == native
    assert {row[0] for row in native} == {"T_PK", "T_TWO", "T_DENIED", "T_UNHELD"}
    # The rows are the apply's, spelled out.
    spelled = [
        (target, counts.terms[i], counts.aspects[i], score)
        for target, terms, scores in scored(counts, knowledge, queries, reading)
        for i, score in zip(terms.tolist(), scores.tolist(), strict=True)
    ]
    assert spelled == native
    with pytest.raises(BundleRefused, match="reproduces"):
        list(predict(tmp_path, queries, native_code="co-annotation-max-shrinkage-0-experimental"))


def test_a_reading_is_a_join_and_a_finite_shrinkage_at_or_above_zero() -> None:
    assert Reading("max", -0.0).shrinkage == 0.0
    for join, m in (("mean", 1.0), ("max", -1.0), ("max", float("inf")), ("max", True)):
        with pytest.raises(BundleRefused):
            Reading(join, m)  # type: ignore[arg-type]


def test_counts_out_of_order_are_refused() -> None:
    with pytest.raises(BundleRefused, match="aspect then GO id order"):
        Counts((F_A, P_A), ("F", "P"), np.ones(2, np.int64), {}, {})


def test_a_target_whose_leaf_the_counts_did_not_count_is_refused(tmp_path: Path) -> None:
    knowledge = _knowledge()
    # Counted for T_PK alone: its leaf P_A, in every aspect.
    counts = count_population(POPULATION, {"T_PK": knowledge["T_PK"]}).counts
    reading = Reading("noisy_or", 1.0)
    # A target that reads the same leaves, or nothing, is scored.
    read = list(co_annotation_rows(counts, knowledge, ["T_PK", "T_DENIED", "T_NK"], reading))
    assert {target for target, *_ in read} == {"T_PK", "T_DENIED"}
    # T_TWO reads P_C and P_B, which these counts never counted: refused, not read from the
    # prior alone.
    refused = r"T_TWO reads the leaves \['GO:0000011', 'GO:0000012'\] in P"
    with pytest.raises(BundleRefused, match=refused):
        list(co_annotation_rows(counts, knowledge, ["T_TWO"], reading))
    # The same through a bundle whose count table was counted for other targets.
    code = "co-annotation-noisy-or-shrinkage-1-experimental"
    pq.write_table(counts_table(counts), tmp_path / COUNT_TABLE)
    write_co_annotation_inputs(tmp_path, code, reading, knowledge, counts)
    with pytest.raises(BundleRefused, match="did not count"):
        list(predict(tmp_path, {"T_TWO": "MSEQ"}, native_code=code))


# A target that is a member --------------------------------------------------------------

K, X, W, Z = "GO:0000301", "GO:0000302", "GO:0000303", "GO:0000304"


def _member_world() -> tuple[dict, dict, dict, dict[str, Knowledge]]:
    """T and M hold K, only M holds X and N holds W; T is a member, U has T's state."""
    parents = {term: frozenset({BP}) for term in (K, X, W, Z)}
    population = {"T": {"P": {BP, K}}, "M": {"P": {BP, K, X}}, "N": {"P": {BP, W}}}
    targets = {"T": population["T"], "U": population["T"]}
    knowledge = target_knowledge(targets, targets, {}, parents, members={"T"})
    return parents, population, targets, knowledge


def test_a_member_target_is_left_out_of_its_own_evidence(tmp_path: Path) -> None:
    parents, population, targets, knowledge = _member_world()
    assert (knowledge["T"].member, knowledge["U"].member) == (True, False)
    counts = count_population(population, knowledge).counts
    # U reads n(K) = 2, so X scores 1/2 at m = 0; T, left out, reads n(K) = 1 and X scores
    # 1. The prior's denominator is 3 for U and 2 for T, so W's leak is 1/3 against 1/2.
    expected = {
        "max": {"T": {X: 1.0}, "U": {X: 0.5}},
        "noisy_or": {"T": {X: 1.0, W: 0.5}, "U": {X: 0.5, W: 1 / 3}},
    }
    for join, scores in expected.items():
        reading = Reading(join, 0.0)
        found: dict[str, dict[str, float]] = {}
        for target, go_id, _, score in co_annotation_rows(counts, knowledge, targets, reading):
            found.setdefault(target, {})[go_id] = score
        assert found.keys() == scores.keys()
        oracle = _by_the_formula((parents, population, targets, {}), reading)
        for target, wanted in scores.items():
            assert found[target] == pytest.approx(wanted, rel=1e-12), (join, target)
            assert oracle[target] == pytest.approx(wanted, rel=1e-12), (join, target)
    # The bundle carries the membership; a query it does not name is never a member.
    code = "co-annotation-noisy-or-shrinkage-0-experimental"
    reading = Reading("noisy_or", 0.0)
    pq.write_table(counts_table(counts), tmp_path / COUNT_TABLE)
    write_co_annotation_inputs(tmp_path, code, reading, knowledge, counts)
    bundled = runtime.read_knowledge(tmp_path, ["T", "U", "NEW"])
    assert {target: state.member for target, state in bundled.items()} == {"T": True, "U": False}
    queries = {target: "MSEQ" for target in ("T", "U", "NEW")}
    native = list(co_annotation_rows(counts, knowledge, queries, reading))
    assert list(predict(tmp_path, queries, native_code=code)) == native


def test_a_member_the_counts_do_not_count_is_refused() -> None:
    parents, population, _, knowledge = _member_world()
    # V holds Z, which no member counted holds: marked a member, it was not counted.
    stray = target_knowledge(["V"], {"V": {"P": {BP, Z}}}, {}, parents, members={"V"})
    counts = count_population(population, {**knowledge, **stray}).counts
    with pytest.raises(BundleRefused, match="V is a member of the population"):
        list(co_annotation_rows(counts, stray, ["V"], Reading("max", 1.0)))


# Against the formula, term by term ------------------------------------------------------


def _random_world(seed: int) -> tuple[dict[str, frozenset[str]], dict, dict, dict]:
    """A random ontology of three aspects, a population and targets, closed upwards."""
    rng = random.Random(seed)
    parents: dict[str, frozenset[str]] = {}
    by_aspect: dict[str, list[str]] = {}
    for a, root in (("P", BP), ("F", MF), ("C", CC)):
        terms = [root]
        for i in range(30):
            term = f"GO:{a}{i:06d}"
            parents[term] = frozenset(rng.sample(terms, min(len(terms), rng.choice((1, 1, 2)))))
            terms.append(term)
        by_aspect[a] = terms

    def closed(direct: set[str]) -> set[str]:
        seen, stack = set(direct), list(direct)
        while stack:
            for parent in parents.get(stack.pop(), ()):
                if parent not in seen:
                    seen.add(parent)
                    stack.append(parent)
        return seen

    def state() -> dict[str, set[str]]:
        found = {}
        for a, terms in by_aspect.items():
            if rng.random() < 0.6:
                found[a] = closed(set(rng.sample(terms[1:], rng.randint(1, 3))))
        return found

    population = {f"M{i:03d}": state() for i in range(120)}
    targets = {f"T{i:02d}": state() for i in range(25)}
    negatives = {target: _below(rng, by_aspect, parents) for target in list(targets)[:8]}
    return parents, population, targets, negatives


def _below(rng: random.Random, by_aspect: dict, parents: dict) -> set[str]:
    """A NOT term and everything under it."""
    top = rng.choice(by_aspect[rng.choice("PFC")][1:])
    found, grew = {top}, True
    while grew:
        grew = False
        for child, ups in parents.items():
            if child not in found and ups & found:
                found.add(child)
                grew = True
    return found


def _above(term: str, parents: Mapping[str, frozenset[str]]) -> set[str]:
    """Every term above ``term``, walked edge by edge."""
    seen: set[str] = set()
    stack = list(parents.get(term, ()))
    while stack:
        up = stack.pop()
        if up not in seen:
            seen.add(up)
            stack.extend(parents.get(up, ()))
    return seen


def _leaves_by_definition(known: set[str], parents: Mapping[str, frozenset[str]]) -> set[str]:
    """The known terms no other known term lies strictly under, read from the ancestors alone."""
    above = {term: _above(term, parents) for term in known}
    return {k for k in known if not any(k in above[j] and j not in above[k] for j in known - {k})}


def test_the_oracles_leaves_are_the_definitions() -> None:
    # Its own reading of the leaves agrees with the hand-worked ones, a cycle included.
    assert _leaves_by_definition({BP, P_A, P_C, P_B}, PARENTS) == {P_C, P_B}
    x, y, z = "GO:0000101", "GO:0000102", "GO:0000103"
    cyclic = {x: frozenset({BP, y}), y: frozenset({x}), z: frozenset({x})}
    assert _leaves_by_definition({BP, x, y}, cyclic) == {x, y}
    assert _leaves_by_definition({BP, x, y, z}, cyclic) == {z}


def _counted(population: Mapping[str, Mapping[str, set[str]]]) -> tuple[dict, dict]:
    """Each term's holders, and the members holding a term of each aspect, as sets."""
    holders: dict[str, set[str]] = {}
    with_terms: dict[str, set[str]] = {a: set() for a in "PFC"}
    for member, state in population.items():
        for a, terms in state.items():
            if terms:
                with_terms[a].add(member)
            for term in terms:
                holders.setdefault(term, set()).add(member)
    return holders, with_terms


def _leak(p: list[float], prior: float) -> float:
    """Noisy-OR with the prior as its leak, from its definition."""
    if prior >= 1:
        return 1.0
    q = [max(0.0, (v - prior) / (1 - prior)) for v in p]
    return 1 - (1 - prior) * float(np.prod([1 - x for x in q]))


def _by_the_formula(
    world: tuple[dict, dict, dict, dict], reading: Reading
) -> dict[str, dict[str, float]]:
    """Every candidate of every target, scored from the definition with no pruning.

    It reads the leaves itself (:func:`_leaves_by_definition`), not with the code under
    test, and leaves a target that is a member out of its own evidence by counting the
    population without it.
    """
    parents, population, targets, negatives = world
    m = reading.shrinkage
    aspect_of = {t: a for state in population.values() for a, terms in state.items() for t in terms}
    found: dict[str, dict[str, float]] = {}
    for target, state in targets.items():
        holders, with_terms = _counted({a: s for a, s in population.items() if a != target})
        known = {a: t for a, t in state.items() if t}
        for aspect in "PFC":
            if aspect in known:
                leaves = _leaves_by_definition(known[aspect], parents)
            elif known:
                leaves = set().union(*(_leaves_by_definition(t, parents) for t in known.values()))
            else:
                continue
            # n(k, Y): the members holding the leaf and a term of the aspect scored.
            within = {k: len(holders.get(k, set()) & with_terms[aspect]) for k in leaves}
            read = [k for k in sorted(leaves) if within[k] + m > 0]
            out = known.get(aspect, set()) | negatives.get(target, set()) | runtime.ROOTS
            for term in sorted(t for t in holders if aspect_of[t] == aspect and t not in out):
                prior = len(holders[term]) / len(with_terms[aspect])
                p = [
                    (len(holders.get(k, set()) & holders[term]) + m * prior) / (within[k] + m)
                    for k in read
                ]
                if reading.join == "noisy_or":
                    score = _leak(p, prior)
                elif p:
                    score = max(p)
                else:
                    continue
                if float(SCORE_RENDERING % score) >= term_frequency.GRID_FLOOR:
                    found.setdefault(target, {})[term] = score
    return found


READINGS = [("noisy_or", 0.0), ("noisy_or", 0.5), ("noisy_or", 40.0), ("max", 0.0), ("max", 3.0)]


@pytest.mark.parametrize(("join", "shrinkage"), READINGS)
def test_the_apply_scores_every_candidate_the_formula_does(join: str, shrinkage: float) -> None:
    parents, population, targets, negatives = _random_world(seed=211)
    # Ten targets are members of the population as well, with their own states.
    members = set(sorted(targets)[:10])
    population = {**population, **{target: targets[target] for target in members}}
    reading = Reading(join, shrinkage)
    knowledge = target_knowledge(targets, targets, negatives, parents, members)
    assert sum(state.member for state in knowledge.values()) >= 5
    counts = count_population(population, knowledge).counts
    found: dict[str, dict[str, float]] = {}
    for target, go_id, _, score in co_annotation_rows(counts, knowledge, targets, reading):
        found.setdefault(target, {})[go_id] = score
    expected = _by_the_formula((parents, population, targets, negatives), reading)
    assert found.keys() == expected.keys()
    for target, scores in expected.items():
        assert found[target] == pytest.approx(scores, rel=1e-12), target
