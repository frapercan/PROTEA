"""The maps a stratum is calibrated by: isotonic step functions, their merges, Venn-Abers.

Pool-adjacent-violators on known vectors, ties pooled before it, the step function
read between and outside its blocks; the merges along bands, routes and channels by
out-of-fold squared error, never across sources or aspects, a degenerate stratum
merged with its matching key's stratum along the author's category directions or
refused; the Venn-Abers pair against a brute-force
insertion; one source's nested regime fit, its out-of-fold scores and its records.
"""

from __future__ import annotations

import json

import numpy as np
import pytest

from protea.core.calibration import isotonic
from protea.core.calibration.isotonic import (
    StepFunction,
    brier,
    constant,
    fit_isotonic,
    pooled_ties,
)
from protea.core.calibration.merging import (
    FORCED_LEVELS,
    FoldScorer,
    StratumRows,
    UnmergeableStratum,
    choose_merges,
)
from protea.core.calibration.nested import EmptyFoldModel, FoldLayout
from protea.core.calibration.regime import (
    SourceFrame,
    StrataMaps,
    apply_maps,
    fit_maps,
    fit_source,
    seen_values,
    unseen_values,
)
from protea.core.calibration.calibration_stratum import (
    StratumKey,
    adjacent_categories,
    band_of,
    cell_of,
    declared,
    validate_strata,
)
from protea.core.calibration.venn_abers import (
    out_of_fold_widths,
    venn_abers_pairs,
    width_record,
)


def _pav(y: list[float], w: list[float]) -> list[float]:
    """Pool-adjacent-violators written out, the reference the library is checked against."""
    blocks = [[yi * wi, wi, 1] for yi, wi in zip(y, w, strict=True)]
    i = 0
    while i < len(blocks) - 1:
        if blocks[i][0] / blocks[i][1] > blocks[i + 1][0] / blocks[i + 1][1]:
            a, b = blocks[i], blocks.pop(i + 1)
            blocks[i] = [a[0] + b[0], a[1] + b[1], a[2] + b[2]]
            i = max(i - 1, 0)
        else:
            i += 1
    return [b[0] / b[1] for b in blocks for _ in range(b[2])]


class TestIsotonic:
    def test_pool_adjacent_violators_on_known_vectors(self) -> None:
        scores = np.arange(6.0)
        labels = np.array([1, 0, 0, 1, 0, 1], dtype=float)
        fitted = fit_isotonic(scores, labels)
        assert fitted(scores).tolist() == pytest.approx([1 / 3, 1 / 3, 1 / 3, 0.5, 0.5, 1.0])
        assert fitted.blocks == 3

    def test_it_agrees_with_the_written_out_algorithm(self) -> None:
        rng = np.random.default_rng(3)
        scores = rng.random(300)
        labels = (rng.random(300) < scores).astype(float)
        order = np.argsort(scores)
        expected = _pav(labels[order].tolist(), [1.0] * 300)
        assert fit_isotonic(scores, labels)(scores[order]) == pytest.approx(expected)

    def test_tied_scores_are_pooled_before_the_fit(self) -> None:
        unique, sums, counts = pooled_ties(np.array([0.2, 0.2, 0.5]), np.array([1.0, 0.0, 1.0]))
        assert unique.tolist() == [0.2, 0.5] and sums.tolist() == [1.0, 1.0]
        assert counts.tolist() == [2.0, 1.0]
        fitted = fit_isotonic(np.array([0.2, 0.2, 0.5]), np.array([1.0, 0.0, 1.0]))
        assert fitted(np.array([0.2])).tolist() == [0.5]

    @pytest.mark.parametrize("kind", [bool, np.float64, np.int64])
    def test_ties_of_binary_labels_are_pooled_by_counting_as_by_weights(self, kind: type) -> None:
        rng = np.random.default_rng(11)
        scores = np.round(rng.random(20_000), 3)  # many ties, and scores no positive holds
        labels = (rng.random(20_000) < scores**3).astype(kind)
        counted = pooled_ties(scores, labels)
        weighted = isotonic._pooled_by_inverse(scores, labels)
        for mine, theirs in zip(counted, weighted, strict=True):
            assert mine.dtype == theirs.dtype == np.float64
            assert mine.tobytes() == theirs.tobytes()
        assert np.flatnonzero(counted[1] == 0).size > 0
        fitted = fit_isotonic(scores, labels).document()
        assert fitted == fit_isotonic(scores, labels.astype(np.float64)).document()

    @pytest.mark.parametrize("kind", [bool, np.float64, np.int64, "weights"])
    def test_both_signed_zeros_pool_into_one_score_written_zero(self, kind: object) -> None:
        rng = np.random.default_rng(3)
        zeros = rng.choice([0.0, -0.0], 50_000)
        scores = np.where(rng.random(50_000) < 0.2, zeros, np.round(rng.random(50_000), 3))
        scores[:7] = [0.0, -0.0, 0.5, -0.0, 0.0, 0.5, 0.25]
        hits = rng.random(50_000) < 0.4
        labels = hits * rng.random(50_000) if kind == "weights" else hits.astype(kind)
        canonical = np.where(scores == 0.0, 0.0, scores)  # every -0.0 made 0.0
        # the pooling this replaced (np.unique's inverse and weighted counts), on canonical zeros
        unique, inverse = np.unique(canonical, return_inverse=True)
        weights = np.asarray(labels, dtype=np.float64)
        before = (
            unique,
            np.bincount(inverse, weights=weights, minlength=unique.size),
            np.bincount(inverse, minlength=unique.size).astype(np.float64),
        )
        pooled = pooled_ties(scores, labels)
        for mine, theirs in zip(pooled, before, strict=True):
            assert mine.tobytes() == theirs.tobytes()
        assert np.flatnonzero(pooled[0] == 0.0).size == 1 and not np.signbit(pooled[0]).any()
        written = json.dumps(fit_isotonic(scores, labels).document(), sort_keys=True)
        assert written == json.dumps(fit_isotonic(canonical, labels).document(), sort_keys=True)
        assert "-0.0" not in written

    def test_a_score_of_minus_zero_alone_is_written_zero(self) -> None:
        unique, sums, counts = pooled_ties(np.array([-0.0, -0.0, 0.5]), np.array([0, 1, 1]))
        assert unique.tobytes() == np.array([0.0, 0.5]).tobytes()
        assert sums.tolist() == [1.0, 1.0] and counts.tolist() == [2.0, 1.0]

    def test_labels_other_than_zero_and_one_are_pooled_by_weights(self) -> None:
        unique, sums, counts = pooled_ties(np.array([0.2, 0.2, 0.5]), np.array([0.5, 0.25, 2.0]))
        assert unique.tolist() == [0.2, 0.5] and sums.tolist() == [0.75, 2.0]
        assert counts.tolist() == [2.0, 1.0]

    def test_the_step_function_reads_between_and_outside_its_blocks(self) -> None:
        step = StepFunction(np.array([0.1, 0.4, 0.8]), np.array([0.0, 0.3, 0.9]))
        read = step(np.array([0.0, 0.1, 0.39, 0.4, 0.79, 0.8, 1.0]))
        assert read.tolist() == [0.0, 0.0, 0.0, 0.3, 0.3, 0.9, 0.9]
        assert StepFunction.from_document(step.document())(np.array([0.5])).tolist() == [0.3]
        assert constant(0.25)(np.array([0.0, 0.9])).tolist() == [0.25, 0.25]
        with pytest.raises(ValueError, match="do not decrease"):
            StepFunction(np.array([0.1, 0.2]), np.array([0.5, 0.4]))

    def test_the_brier_score_is_the_mean_squared_error(self) -> None:
        assert brier(np.array([0.5, 1.0]), np.array([1.0, 1.0])) == pytest.approx(0.125)


class TestStrata:
    def test_a_cell_is_the_category_by_the_evaluator_aspect(self) -> None:
        assert cell_of("PK", "P") == "PK:BPO" and cell_of("NK", "MFO") == "NK:MFO"
        with pytest.raises(ValueError):
            cell_of("XK", "P")

    def test_bands_and_categories_follow_their_orders(self) -> None:
        assert band_of(None) == "none" and band_of(30.0) == "<=30" and band_of(95.0) == ">90"
        assert band_of(12.0, twin=True) == ">90"
        # The author's rule: limited and no knowledge share "nothing known in this aspect".
        assert adjacent_categories("NK") == ("LK",)
        assert adjacent_categories("LK") == ("NK", "PK")
        assert adjacent_categories("PK") == ("LK",)

    def test_the_declared_keys_hold_the_cell_and_split_nothing_else(self) -> None:
        assert validate_strata(["identity_band", "cell"]) == ("cell", "identity_band")
        with pytest.raises(ValueError, match="must name the cell"):
            validate_strata(["source"])
        with pytest.raises(ValueError, match="keys are"):
            validate_strata(["cell", "depth"])
        key = StratumKey("PK", "BPO", "ours", "truth", "experimental", ">90")
        assert declared(key, ["cell"]) == StratumKey("PK", "BPO", "ours", "*", "*", "*")
        assert StratumKey.from_text(key.text()) == key


def _table(rng: np.random.Generator, keys: list[StratumKey], n: int, rate) -> StratumRows:
    index = rng.integers(0, len(keys), n)
    scores = rng.random(n)
    labels = (rng.random(n) < rate(index, scores)).astype(float)
    return StratumRows(tuple(keys), index, scores, labels, rng.integers(0, 5, n))


class TestMerges:
    def test_bands_that_calibrate_alike_merge_and_bands_that_differ_stay_apart(self) -> None:
        rng = np.random.default_rng(11)
        bands = ["none", "<=30", "30-60", "60-90", ">90"]
        keys = [StratumKey("NK", "BPO", "ours", "*", "*", b) for b in bands]
        # Two regimes: the three lower bands calibrate alike, the two upper ones alike.
        table = _table(rng, keys, 6000, lambda k, s: np.where(k < 3, 0.1 * s, 0.2 + 0.8 * s))
        plan = choose_merges(table, range(5))
        texts = [sorted(keys[k].band for k in group) for group in plan.strata]
        assert sorted(texts) == [sorted(bands[:3]), sorted(bands[3:])]
        assert all(step.level == "band" for step in plan.log)

    def test_sources_and_aspects_never_merge(self) -> None:
        rng = np.random.default_rng(5)
        keys = [
            StratumKey("NK", aspect, source, "*", "*", "*")
            for aspect in ("BPO", "MFO")
            for source in ("ours", "homology")
        ]
        table = _table(rng, keys, 4000, lambda k, s: 0.5 * s)
        plan = choose_merges(table, range(5))
        for group in plan.strata:
            assert len({keys[k].source for k in group}) == 1
            assert len({keys[k].aspect for k in group}) == 1

    def test_routes_pool_into_their_parent_when_no_worse(self) -> None:
        rng = np.random.default_rng(2)
        keys = [
            StratumKey("LK", "CCO", "ours", "truth", route, "*")
            for route in ("experimental", "reviewed")
        ]
        table = _table(rng, keys, 3000, lambda k, s: s)
        plan = choose_merges(table, range(5))
        assert len(plan.strata) == 1
        assert [step.level for step in plan.log] == ["route"]

    @staticmethod
    def _categories(present: tuple[str, ...], empty: str) -> tuple[list[StratumKey], object]:
        """One stratum per category of ``present``, the ``empty`` one without a positive."""
        rng = np.random.default_rng(4)
        keys = [StratumKey(c, "MFO", "ours", "*", "*", "*") for c in present]
        gone = present.index(empty)
        table = _table(rng, keys, 3000, lambda k, s: np.where(k == gone, 0.0, s))
        return keys, choose_merges(table, range(5))

    @staticmethod
    def _merged(keys: list[StratumKey], plan: object) -> list[set[str]]:
        return [
            {keys[k].category for k in group}
            for group in plan.strata  # type: ignore[attr-defined]
            if len(group) > 1
        ]

    def test_a_degenerate_stratum_merges_along_the_authors_directions(self) -> None:
        # No knowledge toward limited, never toward partial.
        keys, plan = self._categories(("NK", "LK", "PK"), "NK")
        assert self._merged(keys, plan) == [{"NK", "LK"}]
        steps = [step for step in plan.log if step.level == "category"]  # type: ignore[attr-defined]
        assert [step.joined for step in steps] == [("NK", "LK")]
        # Limited toward no knowledge first, then partial when no knowledge holds no twin.
        keys, plan = self._categories(("NK", "LK", "PK"), "LK")
        assert self._merged(keys, plan) == [{"NK", "LK"}]
        keys, plan = self._categories(("LK", "PK"), "LK")
        assert self._merged(keys, plan) == [{"LK", "PK"}]
        # Partial toward limited.
        keys, plan = self._categories(("NK", "LK", "PK"), "PK")
        assert self._merged(keys, plan) == [{"LK", "PK"}]

    def test_a_stratum_no_rule_can_merge_is_refused(self) -> None:
        # No knowledge merges toward limited only: with no limited twin it is refused.
        with pytest.raises(UnmergeableStratum, match=r"NK:MFO.*\['LK'\]"):
            self._categories(("NK", "PK"), "NK")


class TestADegenerateStratumIsCoarsenedInsideItsCell:
    """Section 3.10 of the design's second version, as the final design amends it: bands,
    then the route into its parent, then the channel, the category only as a last resort;
    each forced merge under its own level."""

    @staticmethod
    def _plan(keys: list[StratumKey], degenerate: int, seed: int = 21) -> object:
        """Rows over ``keys``: the others calibrate apart, ``degenerate`` holds no positive."""
        rng = np.random.default_rng(seed)
        n = 6000
        index = rng.integers(0, len(keys), n)
        scores = rng.random(n)
        slopes = np.linspace(0.15, 0.9, len(keys))[index]
        labels = (rng.random(n) < slopes * scores).astype(float)
        labels[index == degenerate] = 0.0
        table = StratumRows(tuple(keys), index, scores, labels, rng.integers(0, 5, n))
        return choose_merges(table, range(5))

    @staticmethod
    def _forced(plan: object) -> list[object]:
        return [s for s in plan.log if s.level in FORCED_LEVELS]  # type: ignore[attr-defined]

    @staticmethod
    def _group_of(plan: object, k: int) -> set[int]:
        (group,) = [set(g) for g in plan.strata if k in g]  # type: ignore[attr-defined]
        return group

    def test_first_with_its_nearest_band_in_its_channel_and_route(self) -> None:
        bands = ("30-60", "60-90", ">90")
        keys = [StratumKey("NK", "BPO", "ours", "*", "*", band) for band in bands]
        plan = self._plan(keys, degenerate=2)
        assert [step.level for step in self._forced(plan)] == ["forced_band"]
        assert self._group_of(plan, 2) == {1, 2} and self._group_of(plan, 0) == {0}

    def test_then_with_its_channel_the_routes_pooled(self) -> None:
        routes = ("experimental", "reviewed", "curated")
        keys = [StratumKey("NK", "BPO", "ours", "truth", route, "*") for route in routes]
        plan = self._plan(keys, degenerate=2)
        assert [step.level for step in self._forced(plan)] == ["forced_route"]
        assert self._group_of(plan, 2) == {0, 1, 2}

    def test_then_with_its_cell_the_channels_pooled(self) -> None:
        channels = ("truth", "curated", "phylogenetic")
        keys = [StratumKey("NK", "BPO", "ours", channel, "*", "*") for channel in channels]
        plan = self._plan(keys, degenerate=2)
        assert [step.level for step in self._forced(plan)] == ["forced_channel"]
        assert self._group_of(plan, 2) == {0, 1, 2}
        assert not [step for step in plan.log if step.level == "category"]  # type: ignore[attr-defined]

    def test_a_cell_degenerate_as_one_stratum_joins_the_sub_sources_cell_of_another_category(
        self,
    ) -> None:
        # The no-knowledge cell is one stratum without a positive; the limited cell keeps two
        # bands apart. The category step joins the whole limited cell, no exact twin needed.
        keys = [
            StratumKey("NK", "MFO", "ours", "*", "*", ">90"),
            StratumKey("LK", "MFO", "ours", "*", "*", "30-60"),
            StratumKey("LK", "MFO", "ours", "*", "*", "60-90"),
        ]
        plan = self._plan(keys, degenerate=0)
        steps = [s for s in plan.log if s.level == "category"]  # type: ignore[attr-defined]
        assert [step.joined for step in steps] == [("NK", "LK")]
        assert self._group_of(plan, 0) == {0, 1, 2}


class TestVennAbers:
    def _brute(self, cal_s, cal_y, s: float, y: float) -> float:
        scores = np.append(cal_s, s)
        labels = np.append(cal_y, y)
        return float(fit_isotonic(scores, labels)(np.array([s]))[0])

    def test_the_pair_is_the_isotonic_value_with_the_test_row_added(self) -> None:
        rng = np.random.default_rng(9)
        cal_s = np.round(rng.random(80), 2)
        cal_y = (rng.random(80) < cal_s).astype(float)
        tests = np.array([0.0, 0.33, cal_s[5], 0.71, 1.0])
        p0, p1 = venn_abers_pairs(cal_s, cal_y, tests)
        for i, s in enumerate(tests):
            assert p0[i] == pytest.approx(self._brute(cal_s, cal_y, float(s), 0.0))
            assert p1[i] == pytest.approx(self._brute(cal_s, cal_y, float(s), 1.0))
        assert np.all(p0 <= p1)

    def test_the_widths_are_read_at_quantiles_and_on_the_folds(self) -> None:
        rng = np.random.default_rng(8)
        scores = rng.random(200)
        labels = (rng.random(200) < scores).astype(float)
        record = width_record(scores, labels, scores, positions=11)
        assert record["positions"] <= 11 and 0.0 <= record["width_mean"] <= 1.0
        folds = rng.integers(0, 5, 200)
        widths = out_of_fold_widths(scores, labels, folds, 5)
        assert widths["positions"] > 0 and widths["width_max"] <= 1.0


def _frame(rng: np.random.Generator, n: int = 3000) -> SourceFrame:
    keys = tuple(
        StratumKey(c, "BPO", "ours", "truth", r, b)
        for c in ("NK", "PK")
        for r in ("experimental", "reviewed")
        for b in ("none", ">90")
    )
    index = rng.integers(0, len(keys), n)
    scores = rng.random(n)
    labels = (rng.random(n) < scores * np.where(index % 2, 0.9, 0.3)).astype(float)
    fitting = rng.random(n) < 0.9
    proteins = np.array([f"P{i % 400}" for i in range(n)], dtype=object)
    folds = np.array([int(p[1:]) % 5 for p in proteins])
    return SourceFrame("ours", keys, index, scores, folds, fitting, labels, proteins)


class TestRegimeFit:
    def test_every_scoring_row_gets_an_out_of_fold_probability(self) -> None:
        frame = _frame(np.random.default_rng(12))
        fitted = fit_source(frame, 5)
        assert fitted.out_of_fold.shape == frame.scores.shape
        assert np.all((fitted.out_of_fold >= 0) & (fitted.out_of_fold <= 1))
        record = fitted.record
        assert {"before", "after", "merges", "nested", "source_map"} <= set(record)
        assert sum(s["rows"] for s in record["after"]) == int(frame.fitting.sum())
        assert all("venn_abers" in s and "map" in s for s in record["after"])
        assert len(record["nested"]["outer_folds"]) == 5

    def test_a_fold_model_never_reads_its_own_fold(self) -> None:
        frame = _frame(np.random.default_rng(13))
        fitted = fit_source(frame, 5)
        for fit in fitted.nested.fold_fits:
            assert fit.fold not in fit.training_folds
        # Flipping the labels of fold 0 leaves fold 0's out-of-fold scores as they were.
        flipped = SourceFrame(
            frame.label,
            frame.keys,
            frame.key_index,
            frame.scores,
            frame.folds,
            frame.fitting,
            np.where(frame.folds == 0, 1.0 - frame.labels, frame.labels),
            frame.proteins,
        )
        again = fit_source(flipped, 5)
        mine = frame.folds == 0
        assert np.array_equal(fitted.out_of_fold[mine], again.out_of_fold[mine])

    def test_the_full_maps_survive_their_document_and_map_unseen_keys_by_the_source(self) -> None:
        frame = _frame(np.random.default_rng(14))
        maps = fit_source(frame, 5).full
        again = StrataMaps.from_document(maps.document())
        keys = [frame.keys[k] for k in frame.key_index[:50]]
        assert np.array_equal(
            apply_maps(maps, keys, frame.scores[:50])[0],
            apply_maps(again, keys, frame.scores[:50])[0],
        )
        unseen = StratumKey("LK", "BPO", "ours", "truth", "experimental", "none")
        values, fallback = apply_maps(again, [unseen], np.array([0.5]))
        assert fallback == 1 and values[0] == pytest.approx(maps.source_map(np.array([0.5]))[0])

    def test_a_value_no_fitting_row_held_is_named(self) -> None:
        frame = _frame(np.random.default_rng(15))
        maps = fit_source(frame, 5).full
        new = StratumKey("NK", "BPO", "ours", "truth", "uniref_neighbour", "30-60")
        assert unseen_values(seen_values(maps.plan.keys), [new]) == {
            "route": ["uniref_neighbour"],
            "band": ["30-60"],
        }

    def test_a_monotone_map_per_cell_keeps_each_cells_exact_best_f(self) -> None:
        rng = np.random.default_rng(16)
        scores = rng.random(500)
        labels = (rng.random(500) < scores).astype(float)

        def best_f(s: np.ndarray) -> float:
            order = np.argsort(-s, kind="stable")
            hits = np.cumsum(labels[order])
            ranked = s[order]
            ends = np.r_[np.flatnonzero(ranked[1:] != ranked[:-1]), ranked.size - 1]
            return float(np.max(2 * hits[ends] / (ends + 1 + labels.sum())))

        assert best_f(scores) == pytest.approx(best_f(scores**3 * 0.5 + 0.1))


def test_a_map_fitted_on_no_row_is_refused() -> None:
    keys = (StratumKey("PK", "MFO", "ours", "*", "*", "*"),)
    table = StratumRows(keys, np.zeros(2, np.int64), np.ones(2), np.ones(2), np.zeros(2, np.int64))
    plan = choose_merges(table, ())
    with pytest.raises(EmptyFoldModel, match="at least one training row"):
        fit_maps(table, np.array([], dtype=np.int64), plan)


def _rows_of(keys: tuple[StratumKey, ...], index, folds, labels) -> SourceFrame:
    """A source's scoring rows, every row fitted, one protein per row, scores rising."""
    n = len(labels)
    return SourceFrame(
        "ours",
        keys,
        np.asarray(index, dtype=np.int64),
        np.linspace(0.05, 0.95, n),
        np.asarray(folds, dtype=np.int64),
        np.ones(n, bool),
        np.asarray(labels, dtype=float),
        np.array([f"P{i}" for i in range(n)], dtype=object),
    )


class TestDegeneracyIsJudgedOnTheOuterFoldsTrainingFolds:
    """design-final 3.10: a stratum with no positive or no negative in some outer fold's
    training folds, each taken whole, never the smaller unions of the merges' own
    cross-validation."""

    def test_positives_in_two_proteins_of_two_folds_need_no_merge(self) -> None:
        # The positives sit in folds 0 and 1 only. Every outer fold's training folds hold
        # one of them, so no plan is degenerate: the full plan, and S_0 and S_1, whose
        # inner unions without fold 1 or fold 0 would hold none.
        keys = (StratumKey("NK", "BPO", "ours", "*", "*", "*"),)
        folds = [0, 1, 2, 3, 4] * 6
        labels = [1.0 if i in (0, 1) else 0.0 for i in range(30)]
        fitted = fit_source(_rows_of(keys, [0] * 30, folds, labels), 5)
        assert fitted.out_of_fold.shape == (30,)
        layout = FoldLayout(5)
        table = _rows_of(keys, [0] * 30, folds, labels).fitting_rows()
        for outer in (0, 1):
            training = layout.outer_training(outer)
            scorer = FoldScorer(table, training, layout.training_parts(training))
            assert not scorer.degenerate(frozenset({0}))
            # The unions the merges' own cross-validation reads would call it degenerate.
            inner = FoldScorer(
                table, training, [tuple(f for f in training if f != g) for g in training]
            )
            assert inner.degenerate(frozenset({0}))

    def test_a_small_stratum_without_a_positive_is_coarsened_inside_its_cell(self) -> None:
        # Its rows sit where the pooled map would predict positives, so the Brier merges keep
        # it apart; it joins its nearest band in its cell, in every nested plan, and no
        # category step is needed: the twin in the limited cell is not asked for.
        big = [StratumKey(c, "BPO", "ours", "*", "*", "60-90") for c in ("NK", "LK")]
        small = StratumKey("NK", "BPO", "ours", "*", "*", ">90")
        rng = np.random.default_rng(3)
        n = 400
        index = np.where(np.arange(n) >= n - 40, 2, rng.integers(0, 2, n))
        labels = np.where(index == 2, 0.0, (rng.random(n) < 0.4).astype(float))
        folds = np.arange(n) % 5
        fitted = fit_source(_rows_of((*big, small), index, folds, labels), 5)
        (merged,) = [group for group in fitted.full.plan.strata if 2 in group]
        assert set(merged) == {0, 2}
        levels = [step.level for step in fitted.full.plan.log]
        assert "forced_band" in levels and "category" not in levels
        for fold in fitted.nested.fold_fits:
            assert any(step.level == "forced_band" for step in fold.model.plan.log)


def test_a_source_whose_rows_all_fall_in_one_fold_is_refused() -> None:
    # The model of that fold would be trained on no row.
    keys = (StratumKey("PK", "MFO", "ours", "*", "*", "*"),)
    frame = SourceFrame(
        "ours",
        keys,
        np.zeros(3, dtype=np.int64),
        np.array([0.2, 0.6, 0.9]),
        np.array([2, 2, 2]),
        np.ones(3, bool),
        np.array([0.0, 1.0, 1.0]),
        np.array(["P1", "P1", "P1"], dtype=object),
    )
    with pytest.raises(EmptyFoldModel, match="fold 2"):
        fit_source(frame, 5)
