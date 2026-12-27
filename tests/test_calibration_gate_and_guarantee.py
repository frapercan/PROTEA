"""Rung 8 and the recipe's last step: the calibrated maximum, its comparators, the guarantee.

The maximum is at or above each calibrated sub-source and records its winner; the
comparators of rungs 8 and 11a are the literature's formulas, and the weighted vote's
average precisions are fitted on the training folds only; the per-cell recalibration
is fitted out of fold. The guarantee raises a target's best unknown term to ``g4``, the smallest
four-decimal value the evaluator counts at the cell's threshold, read through the real
evaluator: counted at the declared threshold and not at the next element of the grid;
the reserve only when no candidate is left; never a root, never a known term.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest
from pydantic import ValidationError

from protea.core.calibration.artifacts import (
    artifact_bytes,
    out_of_fold_table,
    read_artifact,
    rows_of,
)
from protea.core.calibration.calibration_stratum import HOMOLOGY_VOTE, NEAREST_NEIGHBOUR
from protea.core.calibration.guarantee import (
    FORCED,
    RESERVE,
    TargetFacts,
    apply_guarantee,
    written,
    written_threshold,
)
from protea.core.calibration.maximum import (
    TWO_SOURCE_RULES,
    Combination,
    CombinationRows,
    SourceMatrix,
    average_precision,
    average_precisions_per_aspect,
    best_micro_f,
    cascade,
    consensus,
    fit_combination,
    fit_convex_alpha,
    fit_out_of_fold,
    identity_weighted_mix,
    maximum_of,
    no_runner_up_shares,
    runner_up_shares,
    top_identity_mean,
    weighted_vote,
    winner_shares,
)
from protea.core.operating_point import grid
from protea.core.operating_point.hierarchy import ancestry_from_obo
from protea.core.operations._calibration_payload import FitCalibratedMaximumPayload
from protea.core.operations._evaluate_prediction_set_grid_artifact import tau_grid_for
from tests.helpers.operating_point import write_frame


def _matrix(scores: list[list[float]], proposed: list[list[bool]] | None = None) -> SourceMatrix:
    values = np.asarray(scores, dtype=float)
    mask = np.asarray(proposed, dtype=bool) if proposed is not None else values > 0
    return SourceMatrix(("homology", "ours"), values, mask)


class TestTheMaximumAndItsComparators:
    def test_the_maximum_is_at_or_above_every_source_and_names_its_winner(self) -> None:
        matrix = _matrix([[0.2, 0.7], [0.9, 0.1], [0.0, 0.4]], [[1, 1], [1, 1], [0, 1]])
        value, winner, runner = maximum_of(matrix)
        assert value.tolist() == [0.7, 0.9, 0.4]
        assert np.all(value[:, None] >= np.where(matrix.proposed, matrix.scores, 0))
        assert winner.tolist() == [1, 0, 1] and runner.tolist() == [0, 1, -1]
        cells = np.array(["NK:BPO"] * 3, dtype=object)
        shares = winner_shares(matrix, cells, winner)
        assert shares["NK:BPO"] == pytest.approx({"homology": 1 / 3, "ours": 2 / 3})
        second = runner_up_shares(matrix, cells, runner)
        assert second["NK:BPO"] == pytest.approx({"homology": 1 / 3, "ours": 1 / 3})
        assert no_runner_up_shares(cells, runner) == pytest.approx({"NK:BPO": 1 / 3})

    def test_the_identity_weighted_mix_is_interlabelgos_formula(self) -> None:
        assert top_identity_mean([0.9, 0.2, 0.8, 0.7, 0.6, 0.5]) == pytest.approx(0.7)
        assert top_identity_mean([]) == 0.0
        mixed = identity_weighted_mix(np.array([0.5, 0.5]), np.array([1.0, 1.0]), np.array([0, 1]))
        w_one = 0.33 + 0.67 * np.exp(-3.0)
        assert mixed.tolist() == pytest.approx([0.5, w_one * 0.5 + (1 - w_one) * 1.0])

    def test_the_cascade_reads_the_homology_source_below_its_evalue(self) -> None:
        chosen = cascade(
            np.array([0.1, 0.1, 0.1]), np.array([0.9, 0.9, 0.9]), np.array([1e-5, 0.01, np.inf])
        )
        assert chosen.tolist() == [0.9, 0.1, 0.1]

    def test_the_convex_alpha_is_the_grid_value_of_the_best_micro_f(self) -> None:
        rng = np.random.default_rng(1)
        labels = (rng.random(400) < 0.3).astype(float)
        homology = np.where(labels == 1, 0.8, 0.2) + rng.normal(0, 0.05, 400)
        neighbour = rng.random(400)
        homology = np.clip(homology, 0, 1)
        alpha = fit_convex_alpha(neighbour, homology, labels)
        brute = [
            best_micro_f(a * homology + (1 - a) * neighbour, labels) for a in np.arange(101) / 100
        ]
        assert alpha == pytest.approx(int(np.argmax(brute)) / 100) and alpha > 0.5
        assert best_micro_f(np.array([0.9, 0.1]), np.array([1.0, 0.0])) == pytest.approx(1.0)

    def test_the_per_cell_recalibration_is_fitted_out_of_fold(self) -> None:
        rng = np.random.default_rng(2)
        n = 1000
        rows = CombinationRows(
            matrix=_matrix(rng.random((n, 2)).tolist()),
            cells=np.where(rng.random(n) < 0.5, "NK:BPO", "PK:MFO").astype(object),
            aspects=np.full(n, "BPO", dtype=object),
            idbar=np.zeros(n),
            best_evalue=np.full(n, np.inf),
        )
        labels = (rng.random(n) < rows.matrix.scores.max(axis=1)).astype(float)
        folds = rng.integers(0, 5, n)
        fitted = fit_out_of_fold(
            "calibrated_maximum", rows, (labels, folds, np.ones(n, bool)), {}, 5
        )
        assert np.all((fitted.out_of_fold >= 0) & (fitted.out_of_fold <= 1))
        again = Combination.from_document(fitted.full.document())
        assert np.array_equal(again(rows), fitted.full(rows))
        for fit in fitted.nested.fold_fits:
            assert fit.fold not in fit.training_folds


def _precision_at_every_score(scores: np.ndarray, labels: np.ndarray) -> float:
    """The average precision read the long way: each distinct score, from the highest."""
    total = labels.sum()
    found, before = 0.0, 0.0
    for tau in sorted(set(scores.tolist()), reverse=True):
        kept = scores >= tau
        recall = labels[kept].sum() / total
        found += (recall - before) * labels[kept].mean()
        before = recall
    return found


class TestTheComparatorsOverEverySource:
    """Rung 11a's comparators, GOLabeler's weighted vote and consensus."""

    def test_the_average_precision_reads_tied_rows_together(self) -> None:
        assert average_precision(np.array([0.9, 0.8, 0.7, 0.6]), np.array([1, 0, 1, 0])) == (
            pytest.approx((1 + 2 / 3) / 2)
        )
        # The two rows at 0.5 enter together: precision 1/2 at recall 1/2, then 2/3 at 1.
        tied = average_precision(np.array([0.5, 0.5, 0.1]), np.array([1, 0, 1]))
        assert tied == pytest.approx(0.5 * 0.5 + 0.5 * 2 / 3)
        assert average_precision(np.array([0.3, 0.2]), np.array([0, 0])) == 0.0
        rng = np.random.default_rng(3)
        for _ in range(20):
            scores = np.round(rng.random(60), 1)
            labels = (rng.random(60) < 0.4).astype(float)
            assert average_precision(scores, labels) == pytest.approx(
                _precision_at_every_score(scores, labels)
            )

    def test_the_weighted_vote_weighs_each_source_by_its_aspects_weight(self) -> None:
        matrix = _matrix([[0.8, 0.2], [0.5, 1.0], [0.4, 0.4], [0.9, 0.9]])
        aspects = np.array(["BPO", "BPO", "MFO", "CCO"], dtype=object)
        weights = {"BPO": {"homology": 0.6, "ours": 0.2}, "MFO": {"homology": 0.0, "ours": 0.0}}
        voted = weighted_vote(matrix, aspects, weights)
        # MFO's weights sum to 0 and CCO has none: both vote 0.
        assert voted.tolist() == pytest.approx(
            [(0.6 * 0.8 + 0.2 * 0.2) / 0.8, (0.6 * 0.5 + 0.2 * 1.0) / 0.8, 0.0, 0.0]
        )

    def test_the_consensus_is_one_minus_the_product_of_the_misses(self) -> None:
        matrix = _matrix([[0.5, 0.5], [0.0, 0.4], [1.0, 0.2]])
        assert consensus(matrix).tolist() == pytest.approx([0.75, 0.4, 1.0])

    def test_the_consensus_is_at_or_above_the_maximum_on_every_row(self) -> None:
        """Which of the two rules adds mass is a property of the formulas, not of a reading.

        The recipe's maximum is the conservative rule and the consensus is the one that adds,
        because for scores in [0, 1] dropping all but one factor of the product leaves that
        source's own score, so the consensus cannot fall below any of them and therefore not
        below their maximum. The module docstring prices that added mass at the break-even bar
        and records the windows where it was measured to pay; this pins the ordering the
        pricing assumes, so an edit cannot quietly swap which rule is the cautious one.
        """
        rng = np.random.default_rng(26122026)
        for sources in (1, 2, 3, 7):
            scores = np.round(rng.random((200, sources)), 3)
            scores[0] = 0.0  # a row no source proposes: both rules say nothing
            scores[1] = 1.0  # a row every source is certain of
            matrix = SourceMatrix(tuple(f"source{i}" for i in range(sources)), scores, scores > 0)
            both = consensus(matrix), maximum_of(matrix)[0]
            assert np.all(both[0] >= both[1] - 1e-12), f"{sources} sources"
            assert both[0][0] == pytest.approx(0.0)
            assert both[1][0] == pytest.approx(0.0)
            assert both[0][1] == pytest.approx(1.0)

    def test_the_votes_weights_are_fitted_on_the_training_folds_alone(self) -> None:
        rng = np.random.default_rng(4)
        n = 1200
        labels = (rng.random(n) < 0.3).astype(float)
        strong = np.clip(np.where(labels == 1, 0.7, 0.3) + rng.normal(0, 0.15, n), 0, 1)
        rows = CombinationRows(
            matrix=_matrix(np.column_stack([strong, rng.random(n)]).tolist()),
            cells=np.where(rng.random(n) < 0.5, "NK:BPO", "NK:MFO").astype(object),
            aspects=np.where(rng.random(n) < 0.5, "BPO", "MFO").astype(object),
            idbar=np.zeros(n),
            best_evalue=np.full(n, np.inf),
        )
        folds = rng.integers(0, 5, n)
        rule = "weighted_vote_by_out_of_fold_average_precision"
        fitted = fit_out_of_fold(rule, rows, (labels, folds, np.ones(n, bool)), {}, 5)
        full = fitted.full.average_precisions
        assert full == average_precisions_per_aspect(rows.matrix, rows.aspects, labels)
        assert all(found["homology"] > found["ours"] for found in full.values())
        for fit in fitted.nested.fold_fits:
            training = np.isin(folds, list(fit.training_folds))
            assert fit.model.average_precisions == average_precisions_per_aspect(
                SourceMatrix(
                    rows.matrix.labels, rows.matrix.scores[training], rows.matrix.proposed[training]
                ),
                rows.aspects[training],
                labels[training],
            )
        assert np.all((fitted.out_of_fold >= 0) & (fitted.out_of_fold <= 1))
        again = Combination.from_document(fitted.full.document())
        assert again.average_precisions == full
        assert np.array_equal(again(rows), fitted.full(rows))

    @pytest.mark.parametrize("rule", ["calibrated_maximum", "consensus", "convex_mix_per_aspect"])
    def test_only_the_weighted_votes_document_holds_its_weights(self, rule: str) -> None:
        rows = CombinationRows(
            matrix=_matrix([[0.2, 0.7], [0.9, 0.1], [0.6, 0.4], [0.1, 0.3]]),
            cells=np.full(4, "NK:BPO", dtype=object),
            aspects=np.full(4, "BPO", dtype=object),
            idbar=np.zeros(4),
            best_evalue=np.full(4, np.inf),
        )
        by_kind = {HOMOLOGY_VOTE: "homology", NEAREST_NEIGHBOUR: "ours"}
        fitted = fit_combination(rule, rows, np.array([0.0, 1.0, 1.0, 0.0]), by_kind)
        # The other rules' documents are as they were before rung 11a's comparators, so a
        # rung-8 fit made again hashes to the weights it registered then.
        assert set(fitted.document()) == {"rule", "labels_by_kind", "alphas", "cell_maps"}
        vote = fit_combination(
            "weighted_vote_by_out_of_fold_average_precision",
            rows,
            np.array([0.0, 1.0, 1.0, 0.0]),
            {},
        )
        assert vote.document()["average_precisions"] == {
            "BPO": {"homology": pytest.approx(1.0), "ours": pytest.approx(0.5)}
        }


_WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"


def _rule_payload(rule: str, kinds: list[str]) -> dict[str, object]:
    return {
        "name": "toy-rule",
        "fitting_windows": [_WINDOW],
        "sub_sources": [
            {
                "label": f"source-{i}",
                "kind": kind,
                "fit_inputs": {
                    "out_of_fold_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
                    "label_in_weights": f"source-{i}",
                },
            }
            for i, kind in enumerate(kinds)
        ],
        "rule": rule,
        "folds": {"count": 5, "seed": "toy-folds"},
        "information_accretion_set_ids": {_WINDOW: "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"},
    }


class TestTheSubSourcesARuleReads:
    @pytest.mark.parametrize(
        "rule",
        ["calibrated_maximum", "weighted_vote_by_out_of_fold_average_precision", "consensus"],
    )
    def test_the_maximum_and_rung_11as_comparators_read_any_sub_sources(self, rule: str) -> None:
        kinds = ["prior", "homology_vote", "homology_vote", "nearest_neighbour"]
        p = FitCalibratedMaximumPayload.model_validate(_rule_payload(rule, kinds))
        assert p.rule == rule and len(p.sub_sources) == 4

    @pytest.mark.parametrize("rule", sorted(TWO_SOURCE_RULES))
    def test_rung_8s_comparators_read_one_homology_and_one_neighbour_source(
        self, rule: str
    ) -> None:
        FitCalibratedMaximumPayload.model_validate(
            _rule_payload(rule, ["homology_vote", "nearest_neighbour"])
        )
        with pytest.raises(ValidationError, match="combines one homology_vote source"):
            FitCalibratedMaximumPayload.model_validate(
                _rule_payload(rule, ["prior", "homology_vote", "nearest_neighbour"])
            )


class TestTheOutOfFoldArtifact:
    def test_it_round_trips_and_names_its_sources(self) -> None:
        table = out_of_fold_table(
            "w1",
            "ours",
            (
                ["P1", "P2"],
                ["BPO", "MFO"],
                ["GO:1", "GO:2"],
                np.array([0.5, 0.2]),
                np.array([3, 1]),
            ),
        )
        back = read_artifact(artifact_bytes([table]))
        assert back.num_rows == 2 and rows_of(back, "ours").num_rows == 2
        with pytest.raises(ValueError, match="holds no source"):
            rows_of(back, "homology")


TERM = "GO:0000004"  # bp_leaf_b, a term no NK protein of the frame holds


class TestTheGuarantee:
    def test_g4_is_the_smallest_written_value_counted_at_the_threshold(self) -> None:
        taus = tau_grid_for(0.01)
        assert taus[5] == 0.060000000000000005
        assert written_threshold(taus[5]) == 0.0601
        assert written_threshold(0.5) == 0.5
        assert written_threshold(taus[47]) >= taus[47]
        assert float(f"{written_threshold(taus[47]):.4f}") >= taus[47]

    def test_a_forced_term_counts_at_the_threshold_and_not_at_the_next_element(
        self, tmp_path: Path
    ) -> None:
        inputs = write_frame(tmp_path / "frame")
        taus = tau_grid_for(0.01)
        g4 = written_threshold(taus[5])
        scores = grid.score_table(["P2"], ["GO:0000006"], [g4])
        ancestry = ancestry_from_obo(inputs.obo_path)
        evaluation = grid.evaluate_to_grid(scores, inputs, tmp_path / "g4", ancestry=ancestry)
        panel = grid.cell_panels(evaluation, "unweighted")["NK:BPO"]
        row = panel.accessions.index("P2")
        assert panel.pred[row, 5] > 0 and panel.pred[row, 6] == 0

    def _facts(self, t0_state: dict[str, dict[str, set[str]]] | None = None) -> TargetFacts:
        parents = {"GO:2": {"GO:1"}, "GO:3": {"GO:2", "GO:1"}, "GO:1": set()}
        taus = tau_grid_for(0.01)
        return TargetFacts(
            cell_of={("P", "P"): "PK:BPO", ("Q", "P"): "NK:BPO"},
            taus={"PK:BPO": taus[5], "NK:BPO": taus[29]},
            t0_state=t0_state or {},
            aspect_of={"GO:1": "P", "GO:2": "P", "GO:3": "P"},
            ancestors_of=lambda t: frozenset(parents.get(t, set()) | {t}),
            roots=frozenset({"GO:1"}),
        )

    def test_the_best_unknown_term_below_the_threshold_is_forced_with_its_ancestors(self) -> None:
        facts = self._facts(t0_state={"P": {"P": {"GO:3", "GO:1"}}})
        done = apply_guarantee(
            {"P": {"GO:3": 0.9, "GO:2": 0.02, "GO:1": 0.9}, "Q": {"GO:2": 0.5}},
            {},
            ("P", "Q"),
            facts,
        )
        assert done.flags == {("P", "GO:2"): FORCED}
        assert done.rows["P"]["GO:2"] == 0.0601 and done.rows["P"]["GO:3"] == 0.9
        assert done.counts["covered"] == 1 and done.counts[FORCED] == 1
        assert done.counts["cells"]["PK:BPO"][FORCED] == 1

    def test_a_score_counts_as_covered_by_its_written_form(self) -> None:
        # The grid's element for 0.06 is 0.060000000000000005: a score of 0.06003 is above
        # it, but written 0.0600 it is not counted there, so it is raised to g4; 0.0601 is.
        facts = self._facts()
        for score, forced in ((0.06003, True), (0.0601, False), (0.06005000001, False)):
            done = apply_guarantee({"P": {"GO:2": score}}, {}, ("P",), facts)
            assert (("P", "GO:2") in done.flags) is forced, score
            assert done.rows["P"]["GO:2"] == (0.0601 if forced else score)
        # 23 of the grid's 99 elements sit above their own four-decimal spelling: at each,
        # a score just above the element is written below it and must be raised.
        taus = tau_grid_for(0.01)
        assert sum(1 for t in taus if written(t + 3e-5) < t) == 23

    def test_the_reserve_is_read_only_when_no_candidate_is_left_and_never_a_root(self) -> None:
        facts = self._facts()
        done = apply_guarantee(
            {"P": {"GO:1": 0.95}, "Q": {"GO:2": 0.01}},
            {"P": {"GO:1": 0.99, "GO:3": 0.2}, "Q": {"GO:3": 0.99}},
            ("P", "Q"),
            facts,
        )
        assert done.flags == {("P", "GO:3"): RESERVE, ("Q", "GO:2"): FORCED}
        assert done.rows["P"]["GO:3"] == 0.0601 and done.rows["P"]["GO:2"] == 0.0601
        assert done.rows["P"]["GO:1"] == 0.95
        assert done.rows["Q"]["GO:2"] == written_threshold(tau_grid_for(0.01)[29])
        assert all(term != "GO:1" for (_, term) in done.flags)
        assert done.counts["ancestors_added"] == 2

    def test_nothing_is_forced_to_one_and_a_target_without_any_term_is_counted(self) -> None:
        facts = self._facts()
        done = apply_guarantee({}, {}, ("P", "Q"), facts)
        assert done.counts["uncovered"] == 2 and not done.flags
        assert max((v for r in done.rows.values() for v in r.values()), default=0.0) < 1.0

    def test_every_pair_is_counted_overall_and_per_cell(self) -> None:
        facts = self._facts()
        # Q's molecular function falls in a cell that declares no threshold: counted, untouched.
        cells = {**facts.cell_of, ("Q", "F"): "NK:MFO"}
        facts = TargetFacts(
            cells, facts.taus, facts.t0_state, facts.aspect_of, facts.ancestors_of, facts.roots
        )
        done = apply_guarantee({"P": {"GO:2": 0.9}, "Q": {"GO:2": 0.01}}, {}, ("P", "Q"), facts)
        counts = done.counts
        assert counts["pairs"] == 3 and counts["without_a_threshold"] == 1
        assert counts["covered"] + counts[FORCED] + counts["without_a_threshold"] == 3
        assert counts["cells"]["PK:BPO"]["covered"] == 1
        assert counts["cells"]["NK:BPO"][FORCED] == 1
        assert counts["cells"]["NK:MFO"] == {
            "pairs": 1,
            "covered": 0,
            FORCED: 0,
            RESERVE: 0,
            "uncovered": 0,
            "without_a_threshold": 1,
        }


def test_a_table_of_scores_keeps_its_columns() -> None:
    table = grid.score_table(["P1"], ["GO:1"], [0.5])
    assert table.schema.names == ["protein_accession", "go_id", "score"]
    assert table["score"].type == pa.float64()
