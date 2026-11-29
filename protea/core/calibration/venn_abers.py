"""The Venn-Abers pair of a stratum: how far its calibration can move with one more row.

For a test score ``s`` and a calibration set of (score, label) rows, ``p0`` is the
isotonic regression's value at ``s`` once the row ``(s, 0)`` is added, and ``p1``
its value once ``(s, 1)`` is (Vovk and Petej 2014, inductive Venn-Abers). The
width ``p1 - p0`` says how much a single row can still move the calibrated value
there, which is the uncertainty of a stratum the out-of-fold Brier score does not
show.

**Exact, and bounded.** Each pair is one pool-adjacent-violators pass over the
calibration set's distinct scores with the test row pooled in (a test score equal
to a calibration score joins its tie), so it is exact; a stratum's record reads
it at the quantiles of its out-of-fold scores (:func:`width_record`), at most
:data:`WIDTH_POSITIONS` of them, so the cost stays a few hundred passes a stratum.
"""

from __future__ import annotations

from typing import Any

import numpy as np
from scipy.optimize import isotonic_regression

from protea.core.calibration.isotonic import pooled_ties

#: The most test positions a stratum's widths are read at: its scores' percentiles.
WIDTH_POSITIONS = 101


def _value_with(
    unique: np.ndarray, sums: np.ndarray, counts: np.ndarray, score: float, label: float
) -> float:
    """The isotonic value at ``score`` with the row ``(score, label)`` pooled in."""
    position = int(np.searchsorted(unique, score, side="left"))
    if position < unique.size and unique[position] == score:
        sums, counts = sums.copy(), counts.copy()
        sums[position] += label
        counts[position] += 1.0
    else:
        sums = np.insert(sums, position, label)
        counts = np.insert(counts, position, 1.0)
    fitted = isotonic_regression(sums / counts, weights=counts, increasing=True)
    return float(np.asarray(fitted.x)[position])


def venn_abers_pairs(
    calibration_scores: np.ndarray, calibration_labels: np.ndarray, test_scores: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """``(p0, p1)`` at each test score, against the calibration rows."""
    if np.asarray(calibration_scores).size == 0:
        raise ValueError("a Venn-Abers pair needs at least one calibration row")
    unique, sums, counts = pooled_ties(calibration_scores, calibration_labels)
    tests = np.asarray(test_scores, dtype=np.float64)
    p0 = np.array([_value_with(unique, sums, counts, float(s), 0.0) for s in tests])
    p1 = np.array([_value_with(unique, sums, counts, float(s), 1.0) for s in tests])
    return p0, p1


def width_record(
    calibration_scores: np.ndarray,
    calibration_labels: np.ndarray,
    test_scores: np.ndarray,
    positions: int = WIDTH_POSITIONS,
) -> dict[str, Any]:
    """The pair at the test scores' quantiles: where, ``p0``, ``p1``, and the width's summary."""
    tests = np.asarray(test_scores, dtype=np.float64)
    if tests.size == 0 or np.asarray(calibration_scores).size == 0:
        return {"positions": 0}
    at = np.unique(np.quantile(tests, np.linspace(0.0, 1.0, positions), method="nearest"))
    p0, p1 = venn_abers_pairs(calibration_scores, calibration_labels, at)
    width = p1 - p0
    return {
        "positions": int(at.size),
        "scores": at.tolist(),
        "p0": p0.tolist(),
        "p1": p1.tolist(),
        "width_mean": float(width.mean()),
        "width_median": float(np.median(width)),
        "width_max": float(width.max()),
    }


#: The test positions per held-out fold of a stratum's out-of-fold widths.
FOLD_POSITIONS = 21


def out_of_fold_widths(
    scores: np.ndarray, labels: np.ndarray, folds: np.ndarray, count: int
) -> dict[str, Any]:
    """A stratum's widths on its own folds: each fold's quantiles against the other folds' rows."""
    scores = np.asarray(scores, dtype=np.float64)
    labels = np.asarray(labels, dtype=np.float64)
    folds = np.asarray(folds)
    widths: list[np.ndarray] = []
    for held in range(count):
        test = folds == held
        if not test.any() or test.all():
            continue
        at = np.unique(
            np.quantile(scores[test], np.linspace(0.0, 1.0, FOLD_POSITIONS), method="nearest")
        )
        p0, p1 = venn_abers_pairs(scores[~test], labels[~test], at)
        widths.append(p1 - p0)
    if not widths:
        return {"positions": 0}
    width = np.concatenate(widths)
    return {
        "positions": int(width.size),
        "width_mean": float(width.mean()),
        "width_median": float(np.median(width)),
        "width_max": float(width.max()),
    }


__all__ = [
    "FOLD_POSITIONS",
    "WIDTH_POSITIONS",
    "out_of_fold_widths",
    "venn_abers_pairs",
    "width_record",
]
