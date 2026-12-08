"""A map that keeps the raw order within its blocks: the declared option of rung 7's calibration.

Isotonic pooling merges adjacent scores whose outcome rates on the fitting rows do not
increase, so one block's value goes to scores the source ranked apart. Stage S6's
failure review (section 2.4.2) found the direct term-frequency prior's NK:CCO map
merging the membrane terms with mitochondrion: the calibrated set could keep the three
membrane terms only together with six terms ranked below them. A fit declared with
``keep_raw_order_within_blocks`` keeps the plain fit's merges, starts and levels, and
reads a score by its block's level moved inside a band by its place in the block. These
tests pin the worked case, the read's monotonicity and bounds, and that the plain path
writes and reads exactly what it did before the option existed.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import numpy as np
import pytest

from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.calibration.isotonic import StepFunction, fit_isotonic
from protea.core.calibration.regime import SourceFrame, StrataMaps, apply_maps, fit_source
from protea.core.operations._calibration_payload import FitRegimeCalibrationPayload
from protea.core.operations.fit_regime_calibration import recipe

#: The evaluator's grid of thresholds: 0.01 to 0.99, a term kept at a score at or above it.
GRID = np.round(np.arange(1, 100) * 0.01, 2)


def _rendered(scores: np.ndarray) -> np.ndarray:
    """Scores as the evaluator reads them, written with four decimals."""
    return np.array([float("%.4f" % s) for s in scores])


def _best_on_the_grid(scores: np.ndarray, truth: np.ndarray) -> tuple[float, float, int]:
    """One protein's best F on the grid: the F, the lowest threshold reaching it, terms kept."""
    best = (0.0, 0.0, 0)
    for tau in GRID:
        kept = scores >= tau
        if not kept.any():
            continue
        hits = int((kept & truth).sum())
        precision, recall = hits / int(kept.sum()), hits / int(truth.sum())
        f = 2 * precision * recall / (precision + recall) if hits else 0.0
        if f > best[0]:
            best = (f, float(tau), int(kept.sum()))
    return best


class TestTheWorkedCase:
    """The direct prior's NK:CCO cell (S6 failure review, section 2.4.2), as a map's blocks.

    The review's levels near the operating point, each with the restored raw scores of
    target A0A1D8PCL1 it holds: eight terms at 0.2277 (the root, nucleus, organelle and
    the like) in the 0.5474 block; cytoplasm and cytosol at 0.2159 in the 0.3127 block;
    the nine terms of the 0.0711 block, plasma membrane, membrane and cell periphery at
    0.1653, mitochondrion at 0.0892 and five terms at 0.0801; and three terms near 0.05
    in the 0.0538 block. The review gives no block's fitted range, so each block's start
    and end are set around the target's scores it holds, and a lowest block below them.
    The protein's truth is taken to be the thirteen terms the restored raw scores keep
    at their best threshold (0.09), so the raw order reaches an F of 1 and the plain
    map's best threshold (0.08) keeps ten terms, as in the review.
    """

    STARTS = np.array([0.0, 0.0350, 0.0790, 0.2100, 0.2250])
    ENDS = np.array([0.0300, 0.0560, 0.2040, 0.2200, 0.2400])
    LEVELS = np.array([0.0102, 0.0538, 0.0711, 0.3127, 0.5474])
    RAW = np.array(
        [0.2277] * 8
        + [0.2159] * 2
        + [0.1653] * 3
        + [0.0892]
        + [0.0801] * 5
        + [0.0531, 0.0469, 0.05]
    )
    TRUE = np.array([True] * 13 + [False] * 9)

    def test_the_plain_map_ties_the_membrane_terms_with_the_six_below_them(self) -> None:
        plain = StepFunction(self.STARTS, self.LEVELS)
        calibrated = plain(self.RAW)
        assert np.all(calibrated[10:19] == 0.0711)
        f, tau, kept = _best_on_the_grid(_rendered(calibrated), self.TRUE)
        assert (kept, tau) == (10, 0.08)
        assert f == pytest.approx(2 * 10 / 23)

    def test_the_map_that_keeps_the_raw_order_recovers_the_thirteen_terms(self) -> None:
        kept_order = StepFunction(self.STARTS, self.LEVELS, self.ENDS)
        calibrated = kept_order(self.RAW)
        membrane, mitochondrion, lowest = calibrated[10], calibrated[13], calibrated[14]
        assert membrane > mitochondrion > lowest
        # Every term stays nearer its own block's level than any other block's.
        assert np.all(np.abs(calibrated[10:19] - 0.0711) <= (0.0711 - 0.0538) / 2)
        f, tau, kept = _best_on_the_grid(_rendered(calibrated), self.TRUE)
        assert (f, kept) == (1.0, 13)
        assert 0.0538 < tau <= 0.0711 + (0.0711 - 0.0538) / 2

    def test_the_order_between_blocks_is_the_plain_maps(self) -> None:
        plain = StepFunction(self.STARTS, self.LEVELS)(self.RAW)
        kept = StepFunction(self.STARTS, self.LEVELS, self.ENDS)(self.RAW)
        assert np.all(_pairs_below(kept)[_pairs_below(plain)])


def _pairs_below(values: np.ndarray) -> np.ndarray:
    """``[i, j]`` is whether value ``i`` lies strictly below value ``j``."""
    return values[:, None] < values[None, :]


def _random_map(rng: np.random.Generator) -> StepFunction:
    """A map with every shape a block may take: single-score blocks, equal levels, 0 and 1."""
    blocks = int(rng.integers(1, 12))
    edges = np.sort(rng.choice(np.arange(1, 400), size=2 * blocks, replace=False)) / 400.0
    starts, ends = edges[0::2], edges[1::2]
    single = rng.random(blocks) < 0.3
    ends = np.where(single, starts, ends)
    levels = np.sort(rng.choice([0.0, 1.0, *rng.random(6)], size=blocks))
    if blocks > 2 and rng.random() < 0.3:
        levels[1] = levels[0]
    return StepFunction(starts, levels, ends)


def _scores_around(rng: np.random.Generator, step: StepFunction) -> np.ndarray:
    """Scores everywhere a map is read: its starts and ends, between and outside its blocks."""
    assert step.ends is not None
    return np.sort(
        np.concatenate(
            (
                step.starts,
                step.ends,
                (step.starts + step.ends) / 2,
                rng.uniform(-0.2, 1.2, 200),
                [-np.inf, np.inf],
            )
        )
    )


class TestTheRead:
    @pytest.mark.parametrize("seed", range(40))
    def test_the_read_is_monotone_within_zero_and_one_and_keeps_each_score_by_its_level(
        self, seed: int
    ) -> None:
        rng = np.random.default_rng(seed)
        step = _random_map(rng)
        scores = _scores_around(rng, step)
        values = step(scores)
        assert np.all(np.diff(values) >= 0.0)
        assert np.all((values >= 0.0) & (values <= 1.0))
        plain = StepFunction(step.starts, step.values)(scores)
        # A score never comes nearer another block's level than its own, and two scores
        # the plain map orders keep that order.
        nearest = np.min(np.abs(values[:, None] - step.values[None, :]), axis=1)
        assert np.all(np.abs(values - plain) <= nearest + 1e-12)
        assert np.all(_pairs_below(values)[_pairs_below(plain)])

    @pytest.mark.parametrize("seed", range(40))
    def test_distinct_scores_inside_a_block_with_room_are_kept_apart(self, seed: int) -> None:
        rng = np.random.default_rng(100 + seed)
        step = _random_map(rng)
        assert step.ends is not None
        lowest, highest, half = step._bands()
        for j in range(step.blocks):
            start, end = step.starts[j], step.ends[j]
            if end == start or half[j] == 0.0:
                continue
            inside = np.linspace(start, end, 9)
            assert np.all(np.diff(step(inside)) > 0.0)
            assert step(np.array([start]))[0] == pytest.approx(step.values[j] - half[j])
            assert step(np.array([end]))[0] == pytest.approx(step.values[j] + half[j])
            assert lowest[j] <= step.values[j] - half[j] + 1e-12
            assert step.values[j] + half[j] <= highest[j] + 1e-12

    def test_the_level_is_the_middle_of_a_block_and_the_value_of_a_single_score(self) -> None:
        step = StepFunction(
            np.array([0.1, 0.4, 0.6]), np.array([0.2, 0.5, 0.9]), np.array([0.3, 0.4, 0.8])
        )
        assert step(np.array([0.2, 0.4, 0.7])).tolist() == pytest.approx([0.2, 0.5, 0.9])
        assert step(np.array([0.4]))[0] == 0.5
        # Past a single-score block's score, up to the next start: the top of its band.
        assert step(np.array([0.45]))[0] == pytest.approx(0.5 + 0.15)
        # Below the first start: the bottom of the first band; above the last end, the top.
        assert step(np.array([-1.0, 5.0])).tolist() == pytest.approx([0.1, 0.95])

    def test_a_map_without_ends_cannot_keep_the_raw_order(self) -> None:
        with pytest.raises(ValueError, match="ends"):
            StepFunction(np.array([0.0]), np.array([0.5])).keeping_raw_order(np.array([0.1]))

    @pytest.mark.parametrize(
        ("starts", "ends"),
        [([0.0, 0.5], [0.1]), ([0.0, 0.5], [-0.1, 0.6]), ([0.0, 0.5], [0.5, 0.6])],
    )
    def test_ends_out_of_their_blocks_are_refused(self, starts: list, ends: list) -> None:
        with pytest.raises(ValueError):
            StepFunction(np.array(starts), np.array([0.2, 0.4]), np.array(ends))


def _labelled(rng: np.random.Generator, n: int) -> tuple[np.ndarray, np.ndarray]:
    scores = np.round(rng.random(n), 2)
    labels = (rng.random(n) < 0.2 + 0.6 * np.sin(6 * scores) ** 2).astype(float)
    return scores, labels


class TestTheFit:
    @pytest.mark.parametrize("seed", range(10))
    def test_a_fit_keeps_the_plain_starts_and_levels_and_records_each_blocks_end(
        self, seed: int
    ) -> None:
        rng = np.random.default_rng(200 + seed)
        scores, labels = _labelled(rng, 500)
        plain = fit_isotonic(scores, labels)
        kept = fit_isotonic(scores, labels, keep_raw_order_within_blocks=True)
        assert plain.ends is None and kept.ends is not None
        assert np.array_equal(plain.starts, kept.starts)
        assert np.array_equal(plain.values, kept.values)
        # Each block's end is the largest score it pools: the score before the next start.
        distinct = np.unique(scores)
        nexts = np.searchsorted(distinct, kept.starts[1:]) - 1
        assert np.array_equal(kept.ends, np.append(distinct[nexts], distinct[-1]))
        assert np.all(np.diff(kept(distinct)) >= 0.0)

    def test_the_plain_document_and_read_are_unchanged(self) -> None:
        scores, labels = _labelled(np.random.default_rng(3), 400)
        plain = fit_isotonic(scores, labels)
        document = plain.document()
        assert list(document) == ["starts", "values"]
        again = StepFunction.from_document(json.loads(json.dumps(document)))
        assert again.ends is None
        grid = np.linspace(-0.1, 1.1, 301)
        index = np.clip(np.searchsorted(plain.starts, grid, side="right") - 1, 0, plain.blocks - 1)
        assert np.array_equal(again(grid), plain.values[index])

    def test_a_kept_document_reads_back_the_same_map(self) -> None:
        scores, labels = _labelled(np.random.default_rng(4), 400)
        kept = fit_isotonic(scores, labels, keep_raw_order_within_blocks=True)
        document = json.loads(json.dumps(kept.document()))
        assert list(document) == ["starts", "values", "ends"]
        again = StepFunction.from_document(document)
        grid = np.linspace(-0.1, 1.1, 301)
        assert np.array_equal(again(grid), kept(grid))


def _frame(rng: np.random.Generator, n: int = 3000) -> SourceFrame:
    keys = tuple(
        StratumKey(c, "BPO", "ours", "truth", r, b)
        for c in ("NK", "PK")
        for r in ("experimental", "reviewed")
        for b in ("none", ">90")
    )
    index = rng.integers(0, len(keys), n)
    scores = np.round(rng.random(n), 3)
    labels = (rng.random(n) < scores * np.where(index % 2, 0.9, 0.3)).astype(float)
    fitting = rng.random(n) < 0.9
    proteins = np.array([f"P{i % 400}" for i in range(n)], dtype=object)
    folds = np.array([int(p[1:]) % 5 for p in proteins])
    return SourceFrame("ours", keys, index, scores, folds, fitting, labels, proteins)


def _without_ends(document: object) -> object:
    """A document with every map's ``ends`` left out."""
    if isinstance(document, dict):
        return {k: _without_ends(v) for k, v in document.items() if k != "ends"}
    if isinstance(document, list):
        return [_without_ends(v) for v in document]
    return document


class TestTheRegimeFit:
    @pytest.mark.parametrize("seed", [21, 22])
    def test_the_merges_and_maps_are_the_plain_fits_and_only_the_read_moves(
        self, seed: int
    ) -> None:
        frame = _frame(np.random.default_rng(seed))
        plain = fit_source(frame, 5)
        kept = fit_source(frame, 5, keep_raw_order_within_blocks=True)
        assert "ends" not in json.dumps(plain.record)
        assert _without_ends(kept.record) == plain.record
        assert _without_ends(kept.full.document()) == plain.full.document()
        assert all(m.ends is not None for m in (*kept.full.maps, kept.full.source_map))
        for fit in kept.nested.fold_fits:
            assert all(m.ends is not None for m in fit.model.maps)
        # Out of fold, every row stays nearer its plain block's level than any other level,
        # and rows a plain map orders keep that order.
        moved, still = kept.out_of_fold, plain.out_of_fold
        assert np.all((moved >= 0.0) & (moved <= 1.0))
        for fold in range(5):
            for key in range(len(frame.keys)):
                rows = np.flatnonzero((frame.folds == fold) & (frame.key_index == key))
                order = np.argsort(frame.scores[rows], kind="stable")
                assert np.all(np.diff(moved[rows][order]) >= 0.0)
                assert np.all(np.diff(still[rows][order]) >= 0.0)
                apart = still[rows][:, None] < still[rows][None, :]
                assert np.all((moved[rows][:, None] < moved[rows][None, :])[apart])

    def test_the_full_maps_read_back_from_their_document_keep_the_raw_order(self) -> None:
        frame = _frame(np.random.default_rng(23))
        maps = fit_source(frame, 5, keep_raw_order_within_blocks=True).full
        again = StrataMaps.from_document(json.loads(json.dumps(maps.document())))
        keys = [frame.keys[k] for k in frame.key_index[:400]]
        mapped, _ = apply_maps(again, keys, frame.scores[:400])
        assert np.array_equal(mapped, apply_maps(maps, keys, frame.scores[:400])[0])
        plain = StrataMaps.from_document(_without_ends(maps.document()))  # type: ignore[arg-type]
        assert not np.array_equal(mapped, apply_maps(plain, keys, frame.scores[:400])[0])


class TestTheDeclaration:
    PAYLOAD = {
        "name": "a-reading",
        "fitting_windows": ["00000000-0000-0000-0000-000000000001"],
        "sources": [
            {
                "label": "prior",
                "kind": "prior",
                "fit_inputs": {
                    "prediction_sets": {
                        "00000000-0000-0000-0000-000000000001": (
                            "00000000-0000-0000-0000-000000000002"
                        )
                    }
                },
            }
        ],
        "strata": ["cell"],
        "folds": {"seed": "ladder-folds-1"},
        "information_accretion_set_ids": {
            "00000000-0000-0000-0000-000000000001": "00000000-0000-0000-0000-000000000003"
        },
    }
    INSTANCE = SimpleNamespace(folds=SimpleNamespace(digest="d" * 64))

    def test_a_fit_that_does_not_declare_it_writes_the_recipe_it_wrote_before(self) -> None:
        p = FitRegimeCalibrationPayload.model_validate(self.PAYLOAD)
        assert p.keep_raw_order_within_blocks is False
        written = recipe(p, self.INSTANCE)  # type: ignore[arg-type]
        assert list(written) == [
            "calibration",
            "calibrator",
            "strata",
            "identity",
            "merge",
            "folds",
            "fitting_windows",
            "sources",
        ]

    def test_a_fit_that_declares_it_records_it_in_its_recipe(self) -> None:
        p = FitRegimeCalibrationPayload.model_validate(
            {**self.PAYLOAD, "keep_raw_order_within_blocks": True}
        )
        assert recipe(p, self.INSTANCE)["keep_raw_order_within_blocks"] is True  # type: ignore[arg-type]

    def test_the_declaration_is_a_boolean(self) -> None:
        with pytest.raises(ValueError):
            FitRegimeCalibrationPayload.model_validate(
                {**self.PAYLOAD, "keep_raw_order_within_blocks": "yes"}
            )
