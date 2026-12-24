"""The candidate rule of the acquisition half: its arms, its mirror, its null and its causes.

The descendant arm is the parent arm with the endpoints of every edge swapped, and each arm
equals its own definition cell by cell on an axis drawn at random; the candidate cells move not
at all when every label of the step moves, which is the structural form of "nothing is fitted
on a label"; the recorded figures of the eight held-out steps are reproduced by the module's
own pooling, counts digit for digit; the arm is carried by the platform's description-length
rule rather than by a threshold, and an arm no denser than its own size-only draw is refused;
and the causes of the misses partition the step's gains with no residual.
"""

from __future__ import annotations

import numpy as np

from protea.core.knowledge_presence import candidate_rule as rule

#: The eight held-out steps of the fitting window at cut 211, as the readings recorded them:
#: the rule's cells and gains, the descendant arm's cells beyond the rule and the gains only it
#: reaches, the step's own gains, the arithmetic ceiling of the rule's cells (the step's gains
#: inside the eligible grid) and the grid itself. Declared here as a fixture of RECORDED
#: figures, so the module's pooling is held to them and no reading of this module is believed
#: that moves one of them.
RECORDED: tuple[dict[str, int], ...] = (
    {
        "release_to": 195,
        "rule_cells": 13_325_322,
        "rule_cells_in_grid": 13_325_322,
        "rule_gains": 516,
        "arm_cells_beyond": 906_873,
        "arm_gains_only": 172,
        "step_gains": 3_205,
        "ceiling": 2_087,
        "grid": 6_531_167_845,
    },
    {
        "release_to": 196,
        "rule_cells": 13_297_163,
        "rule_cells_in_grid": 13_297_160,
        "rule_gains": 559,
        "arm_cells_beyond": 908_463,
        "arm_gains_only": 106,
        "step_gains": 2_811,
        "ceiling": 2_156,
        "grid": 5_550_886_980,
    },
    {
        "release_to": 197,
        "rule_cells": 13_288_988,
        "rule_cells_in_grid": 13_288_988,
        "rule_gains": 722,
        "arm_cells_beyond": 908_347,
        "arm_gains_only": 186,
        "step_gains": 4_467,
        "ceiling": 3_417,
        "grid": 5_568_871_916,
    },
    {
        "release_to": 199,
        "rule_cells": 13_692_606,
        "rule_cells_in_grid": 13_692_606,
        "rule_gains": 403,
        "arm_cells_beyond": 904_970,
        "arm_gains_only": 75,
        "step_gains": 2_721,
        "ceiling": 1_767,
        "grid": 6_622_472_006,
    },
    {
        "release_to": 200,
        "rule_cells": 13_734_824,
        "rule_cells_in_grid": 13_734_824,
        "rule_gains": 1_123,
        "arm_cells_beyond": 903_229,
        "arm_gains_only": 300,
        "step_gains": 7_528,
        "ceiling": 5_754,
        "grid": 5_630_839_288,
    },
    {
        "release_to": 201,
        "rule_cells": 13_851_791,
        "rule_cells_in_grid": 13_848_280,
        "rule_gains": 1_006,
        "arm_cells_beyond": 908_285,
        "arm_gains_only": 902,
        "step_gains": 5_855,
        "ceiling": 4_551,
        "grid": 5_566_656_436,
    },
    {
        "release_to": 204,
        "rule_cells": 12_286_142,
        "rule_cells_in_grid": 12_285_870,
        "rule_gains": 3_485,
        "arm_cells_beyond": 904_119,
        "arm_gains_only": 327,
        "step_gains": 10_319,
        "ceiling": 8_638,
        "grid": 5_179_642_995,
    },
    {
        "release_to": 205,
        "rule_cells": 12_265_809,
        "rule_cells_in_grid": 12_263_927,
        "rule_gains": 3_809,
        "arm_cells_beyond": 888_393,
        "arm_gains_only": 705,
        "step_gains": 15_611,
        "ceiling": 13_454,
        "grid": 5_044_340_524,
    },
)


def a_step(
    present: list[tuple[int, int]],
    edges: list[tuple[int, int]],
    corpus: list[tuple[int, int]] | None = None,
    width: int = 6,
    dead: tuple[int, ...] = (),
) -> rule.Step:
    """A step from (protein, term) pairs, the axis' edges as (child, parent), and dead terms."""
    held = np.sort(np.array([p * width + t for p, t in present], dtype=np.int64))
    under = np.sort(np.array([p * width + t for p, t in corpus or ()], dtype=np.int64))
    live = np.ones(width, dtype=bool)
    live[list(dead)] = False
    return rule.Step(
        width=width,
        present=held,
        annotated=np.unique(held // width),
        under_any_code=under,
        edge_child=np.array([c for c, _ in edges], dtype=np.int64),
        edge_parent=np.array([p for _, p in edges], dtype=np.int64),
        live=live,
    )


def keys(step: rule.Step, cells: np.ndarray) -> set[tuple[int, int]]:
    """Cells back as (protein, term), which is how the assertions below read."""
    return {(int(k) // step.width, int(k) % step.width) for k in cells}


def test_the_descendant_arm_is_the_parent_arm_with_the_endpoints_swapped() -> None:
    # Term 1 is a child of term 0 and term 2 a child of term 1. Protein 0 holds term 0 only,
    # protein 1 term 2 only, so the parent arm walks down from 0 and the descendant arm up
    # from 2, and neither offers a pair its protein already holds.
    step = a_step(present=[(0, 0), (1, 2)], edges=[(1, 0), (2, 1)])
    holders = rule.holders_of(step)
    down, parents_on = rule.parent_cells(step, holders)
    up, children_on = rule.descendant_cells(step, holders)
    assert keys(step, down) == {(0, 1)}
    assert keys(step, up) == {(1, 1)}
    assert parents_on.tolist() == [1] and children_on.tolist() == [1]
    # Swapping the endpoints of the axis turns each arm into the other, exactly.
    mirrored = rule.Step(
        width=step.width,
        present=step.present,
        annotated=step.annotated,
        under_any_code=step.under_any_code,
        edge_child=step.edge_parent,
        edge_parent=step.edge_child,
        live=step.live,
    )
    other = rule.holders_of(mirrored)
    assert np.array_equal(rule.parent_cells(mirrored, other)[0], up)
    assert np.array_equal(rule.descendant_cells(mirrored, other)[0], down)


def test_every_arm_equals_its_own_definition_cell_by_cell() -> None:
    # The arms are built by a vectorised expansion over the edges. The definition is a loop
    # over every edge and every held pair, which is what the expansion has to equal: the arm
    # is a claim about a set, and a faster way of building it has to build the same set.
    drawn = np.random.default_rng(211)
    for _ in range(25):
        proteins, width = int(drawn.integers(3, 10)), int(drawn.integers(4, 12))
        held = drawn.random((proteins, width)) < 0.3
        corpus = drawn.random((proteins, width)) < 0.2
        edges = [
            (int(drawn.integers(0, width)), int(drawn.integers(0, width)))
            for _ in range(int(drawn.integers(1, 2 * width)))
        ]
        pairs = [(p, t) for p in range(proteins) for t in range(width) if held[p, t]]
        if not pairs:
            continue
        step = a_step(
            present=pairs,
            edges=edges,
            corpus=[(p, t) for p in range(proteins) for t in range(width) if corpus[p, t]],
            width=width,
        )
        holders = rule.holders_of(step)
        for arm, holds, offers in (
            (rule.parent_cells(step, holders), 1, 0),
            (rule.descendant_cells(step, holders), 0, 1),
        ):
            wanted: dict[tuple[int, int], int] = {}
            for edge in edges:
                for protein, term in pairs:
                    if term == edge[holds] and not held[protein, edge[offers]]:
                        cell = (protein, edge[offers])
                        wanted[cell] = wanted.get(cell, 0) + 1
            got = {
                (int(key) // step.width, int(key) % step.width): int(n)
                for key, n in zip(arm[0].tolist(), arm[1].tolist(), strict=True)
            }
            assert {k: wanted[k] for k in sorted(wanted)} == {k: got[k] for k in sorted(got)}
        promotion = {
            (p, t)
            for p in range(proteins)
            for t in range(width)
            if corpus[p, t] and not held[p, t] and held[p].any()
        }
        assert keys(step, rule.promotion_cells(step)) == promotion


def test_the_rule_is_its_two_arms_and_holds_no_cell_the_protein_already_has() -> None:
    step = a_step(
        present=[(0, 0), (1, 1)],
        edges=[(1, 0), (2, 1)],
        corpus=[(0, 3), (0, 0), (2, 4)],
    )
    # (0, 0) is present, so the promotion arm drops it; protein 2 holds nothing in truth, so
    # its corpus pair is outside the wall; (0, 3) is the only promotion cell left.
    assert keys(step, rule.promotion_cells(step)) == {(0, 3)}
    assert keys(step, rule.the_rule(step)) == {(0, 3), (0, 1), (1, 2)}
    assert keys(step, rule.with_the_descendant_arm(step)) == {(0, 3), (0, 1), (1, 2), (1, 0)}
    assert not set(rule.the_rule(step).tolist()) & set(step.present.tolist())


def test_the_candidate_cells_do_not_move_when_every_label_moves() -> None:
    # The structural form of "nothing is fitted on a label": the arms take a Step and the
    # labels enter only through reach(), so inverting every gain of the step cannot move one
    # cell. A rule that read a label to choose a cell would fail here.
    step = a_step(present=[(0, 0), (1, 2), (2, 1)], edges=[(1, 0), (2, 1)], corpus=[(0, 3)])
    cells = rule.with_the_descendant_arm(step)
    every = np.arange(3 * step.width, dtype=np.int64)
    for gained in (np.empty(0, dtype=np.int64), cells, np.setdiff1d(every, step.present)):
        assert np.array_equal(rule.with_the_descendant_arm(step), cells)
        assert rule.reach(step, cells, gained).cells == len(cells)


def test_the_recorded_eight_steps_reproduce_digit_for_digit() -> None:
    rule_steps, both_steps, arm_steps = [], [], []
    for row in RECORDED:
        grid = rule.Grid(proteins=1, terms=row["grid"])
        for cells, in_grid, gains, into in (
            (row["rule_cells"], row["rule_cells_in_grid"], row["rule_gains"], rule_steps),
            (
                row["rule_cells"] + row["arm_cells_beyond"],
                row["rule_cells_in_grid"] + row["arm_cells_beyond"],
                row["rule_gains"] + row["arm_gains_only"],
                both_steps,
            ),
            (row["arm_cells_beyond"], row["arm_cells_beyond"], row["arm_gains_only"], arm_steps),
        ):
            into.append(
                rule.Reach(
                    cells=cells,
                    cells_in_grid=in_grid,
                    gains=gains,
                    level=rule.a_draw_matching_the_size(in_grid, grid, row["step_gains"]),
                    ceiling=row["ceiling"],
                    step_gains=row["step_gains"],
                )
            )
    the_rule, both, arm = (rule.pooled(one) for one in (rule_steps, both_steps, arm_steps))
    # The counts, exactly as the records carry them.
    assert (the_rule.cells, the_rule.cells_in_grid, the_rule.gains) == (
        105_742_645,
        105_736_977,
        11_623,
    )
    assert (both.cells, both.cells_in_grid, both.gains) == (112_975_324, 112_969_656, 14_396)
    assert (arm.cells, arm.gains) == (7_232_679, 2_773)
    assert the_rule.step_gains == both.step_gains == 52_517
    assert the_rule.ceiling == both.ceiling == 41_824
    # The rule's cells outside the grid, which is the one record correction the readings carry.
    assert the_rule.cells - the_rule.cells_in_grid == 5_668
    assert [r.cells - r.cells_in_grid for r in rule_steps] == [0, 3, 0, 0, 0, 3_511, 272, 1_882]
    # The densities and the null's own level, to the precision a float level can carry.
    assert round(the_rule.gains_per_million_cells or 0.0, 2) == 109.92
    assert round(arm.gains_per_million_cells or 0.0, 2) == 383.40
    assert abs(the_rule.level - 124.91637634756661) < 1e-6
    assert round(arm.level / (arm.cells / 1e6), 4) == 1.2055
    assert round(arm.lift_over_the_level or 0.0, 1) == 318.0
    assert round(the_rule.room_used or 0.0, 4) == 0.2757
    assert round(both.room_used or 0.0, 4) == 0.3421
    assert round(both.cells / the_rule.cells - 1, 6) == 0.068399


def test_the_descendant_arm_is_carried_by_the_bits_rule_and_says_what_would_flip_it() -> None:
    priced = rule.admitted(cells=7_232_679, gains=2_773, level=8.718_988_6)
    assert priced.admitted
    # The price of a parameter is the platform's own, and the result says how far it would
    # have to move: a threshold would say nothing of the kind.
    assert priced.cost_multiplier == rule.PARAMETER_COST_IN_HALF_LOGS
    assert round(priced.parameter_cost_bits, 2) == 11.39
    assert round(priced.weight_in_bits, 2) == 19_064.89
    assert round(priced.the_cost_would_have_to_rise_by or 0.0, 1) == 1_673.4
    assert round(priced.bits_per_million_cells or 0.0, 1) == 2_635.9
    at_the_flip = rule.admitted(
        cells=priced.cells,
        gains=priced.gains,
        level=priced.level,
        cost_multiplier=priced.cost_multiplier * (priced.the_cost_would_have_to_rise_by or 0.0),
    )
    assert not at_the_flip.admitted
    assert abs(at_the_flip.parameter_cost_bits - priced.weight_in_bits) < 1e-6


def test_an_arm_no_denser_than_its_own_size_only_draw_is_not_carried() -> None:
    # An arm that reaches exactly what its size alone would reach saves nothing, and an arm
    # that reaches a little less than that saves nothing either: both are refused, and that
    # is the arm this module would have to report as a loser rather than hide.
    assert not rule.admitted(cells=1_000_000, gains=10, level=10.0).admitted
    assert not rule.admitted(cells=1_000_000, gains=8, level=10.0).admitted
    assert rule.admitted(cells=1_000_000, gains=10, level=10.0).weight_in_bits == 0.0
    # And one twice as dense over a million cells clears the ten bits a parameter costs.
    assert rule.admitted(cells=1_000_000, gains=40, level=10.0).admitted


def test_the_causes_of_the_misses_partition_the_gains_with_no_residual() -> None:
    step = a_step(
        present=[(0, 0), (1, 2)],
        edges=[(1, 0), (2, 1)],
        corpus=[(3, 4)],
        dead=(5,),
    )
    cells = rule.the_rule(step)
    gained = np.sort(
        np.array(
            [
                0 * step.width + 1,  # reached: the parent arm proposes it
                1 * step.width + 1,  # inside the grid, outside the rule, a child is on it
                1 * step.width + 3,  # inside the grid, outside the rule, nothing says so
                0 * step.width + 5,  # the term is not in the step's ontology
                3 * step.width + 0,  # the corpus knows the protein, truth does not annotate it
                4 * step.width + 0,  # the corpus knows nothing of the protein
            ],
            dtype=np.int64,
        )
    )
    found = rule.causes_of_the_misses(step, gained, cells)
    assert set(found) == set(rule.CAUSES)
    assert sum(found.values()) == len(gained)
    assert found[rule.CAUSES[0]] == 1
    assert found["the corpus knows nothing of the protein at the step"] == 1
    assert found["the term is not in the ontology at or before the step"] == 1
    assert found["inside the grid and outside the rule: a child of the term is on the protein"] == 1
    assert (
        found["the corpus knows the protein under another code but truth does not annotate it"] == 1
    )


def test_a_cell_on_a_term_the_step_s_ontology_dropped_is_outside_the_grid() -> None:
    step = a_step(present=[(0, 0)], edges=[(5, 0)], corpus=[(0, 4)], dead=(5,))
    cells = rule.the_rule(step)
    assert keys(step, cells) == {(0, 4), (0, 5)}
    measured = rule.reach(step, cells, np.empty(0, dtype=np.int64))
    assert measured.cells == 2 and measured.cells_in_grid == 1
    assert rule.grid_of(step) == rule.Grid(proteins=1, terms=5)
