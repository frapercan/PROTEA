"""The convex mix's micro F counts each threshold's rows without sorting them, and picks the same alpha.

``fit_convex_alpha`` reads the micro F of 101 mixes per aspect, on every fold
model of a rung-8 fit. Each read sorted the aspect's rows (an argsort per alpha)
and searched the sorted scores at each of the 99 thresholds. It now counts, in
one pass, how many thresholds each row's score clears, and sums those counts
from the top: the same ``score >= tau`` per row and threshold, so the same
number of rows kept and the same true positives at every threshold.

The reference below is the sorting implementation as it was, verbatim. Every
count, every micro F and every chosen alpha must equal it exactly, on random
fixtures built to sit on the thresholds, next to them and beyond them.
"""

from __future__ import annotations

import numpy as np
import pytest

from protea.core.calibration import maximum
from protea.core.calibration.maximum import (
    CONVEX_ALPHA_GRID,
    CONVEX_THRESHOLDS,
    best_micro_f,
    fit_convex_alpha,
)


def _sorted_counts(scores: np.ndarray, labels: np.ndarray) -> tuple[list[int], list[float]]:
    """Rows kept and true positives per threshold, by the sort and the search, as it was."""
    labels = np.asarray(labels, dtype=np.float64)
    order = np.argsort(-scores, kind="stable")
    ranked, hits = scores[order], np.cumsum(labels[order])
    kept_all, tp_all = [], []
    for tau in CONVEX_THRESHOLDS:
        kept = int(np.searchsorted(-ranked, -tau, side="right"))
        kept_all.append(kept)
        tp_all.append(float(hits[kept - 1]) if kept else 0.0)
    return kept_all, tp_all


def _sorted_best_micro_f(scores: np.ndarray, labels: np.ndarray) -> float:
    """``best_micro_f`` as it was."""
    labels = np.asarray(labels, dtype=np.float64)
    positives = labels.sum()
    if positives == 0:
        return 0.0
    order = np.argsort(-scores, kind="stable")
    ranked, hits = scores[order], np.cumsum(labels[order])
    best = 0.0
    for tau in CONVEX_THRESHOLDS:
        kept = int(np.searchsorted(-ranked, -tau, side="right"))
        tp = hits[kept - 1] if kept else 0.0
        best = max(best, 2.0 * tp / (kept + positives))
    return best


def _sorted_alpha(neighbour: np.ndarray, homology: np.ndarray, labels: np.ndarray) -> float:
    """``fit_convex_alpha`` over the sorting ``best_micro_f``, as it was."""
    values = [
        _sorted_best_micro_f(alpha * homology + (1.0 - alpha) * neighbour, labels)
        for alpha in CONVEX_ALPHA_GRID
    ]
    return float(CONVEX_ALPHA_GRID[int(np.argmax(values))])


def _scores(rng: np.random.Generator, n: int) -> np.ndarray:
    """Scores on, just below and just above the thresholds, ties, zeros, ones and beyond."""
    thresholds = np.asarray(CONVEX_THRESHOLDS, dtype=np.float64)
    on = rng.choice(thresholds, size=n)
    pools = [
        rng.random(n),
        np.round(rng.random(n), 2),
        on,
        np.nextafter(on, 0.0),
        np.nextafter(on, 1.0),
        rng.choice([0.0, 1.0, 0.5, 0.25], size=n),
        rng.uniform(-0.5, 1.5, size=n),
    ]
    pick = rng.integers(0, len(pools), size=n)
    return np.choose(pick, pools)


def _labels(rng: np.random.Generator, n: int, rate: float) -> np.ndarray:
    return (rng.random(n) < rate).astype(np.float64)


_CASES = [
    (seed, n, rate)
    for seed, (n, rate) in enumerate(
        [
            (1, 1.0),
            (2, 0.5),
            (7, 0.3),
            (50, 0.1),
            (300, 0.5),
            (1000, 0.05),
            (5000, 0.2),
            (20000, 0.02),
        ]
    )
]


class TestEveryCountIsTheSortsCount:
    @pytest.mark.parametrize(("seed", "n", "rate"), _CASES)
    def test_rows_kept_and_true_positives_at_every_threshold(
        self, seed: int, n: int, rate: float
    ) -> None:
        rng = np.random.default_rng(seed)
        scores, labels = _scores(rng, n), _labels(rng, n, rate)
        kept, hits = maximum._kept_and_hits(scores, labels)
        expected_kept, expected_hits = _sorted_counts(scores, labels)
        assert kept.tolist() == expected_kept
        assert hits.tolist() == expected_hits

    def test_a_nan_score_is_kept_at_no_threshold(self) -> None:
        scores = np.array([np.nan, 0.5, np.nan, 0.99, 0.01, np.inf, -np.inf])
        labels = np.array([1.0, 1.0, 0.0, 0.0, 1.0, 1.0, 0.0])
        kept, hits = maximum._kept_and_hits(scores, labels)
        assert (kept.tolist(), hits.tolist()) == _sorted_counts(scores, labels)

    def test_no_rows(self) -> None:
        kept, hits = maximum._kept_and_hits(np.array([]), np.array([]))
        assert kept.tolist() == [0] * len(CONVEX_THRESHOLDS)
        assert hits.tolist() == [0.0] * len(CONVEX_THRESHOLDS)


class TestTheMicroFAndTheAlphaAreTheSorts:
    @pytest.mark.parametrize(("seed", "n", "rate"), _CASES)
    def test_the_best_micro_f_of_every_mix(self, seed: int, n: int, rate: float) -> None:
        rng = np.random.default_rng(100 + seed)
        neighbour, homology = _scores(rng, n), _scores(rng, n)
        labels = _labels(rng, n, rate)
        for alpha in CONVEX_ALPHA_GRID:
            mixed = alpha * homology + (1.0 - alpha) * neighbour
            assert best_micro_f(mixed, labels) == _sorted_best_micro_f(mixed, labels)

    @pytest.mark.parametrize(("seed", "n", "rate"), _CASES)
    def test_the_chosen_alpha(self, seed: int, n: int, rate: float) -> None:
        rng = np.random.default_rng(200 + seed)
        # Calibrated probabilities with the zeros of a source that proposes nothing.
        neighbour = np.where(rng.random(n) < 0.3, 0.0, rng.random(n))
        homology = np.where(rng.random(n) < 0.5, 0.0, np.round(rng.random(n), 3))
        labels = _labels(rng, n, rate)
        assert fit_convex_alpha(neighbour, homology, labels) == _sorted_alpha(
            neighbour, homology, labels
        )

    def test_no_positive_reads_zero(self) -> None:
        scores = np.array([0.2, 0.9])
        assert best_micro_f(scores, np.zeros(2)) == 0.0 == _sorted_best_micro_f(scores, np.zeros(2))
