"""The monotone step function a stratum is calibrated by: isotonic regression of the labels.

Pool-adjacent-violators on the labels ordered by score
(``scipy.optimize.isotonic_regression``, scipy 1.12 or later), with equal scores
pooled first so a tie can never be split between two values. The fitted function
is a right-continuous step function: block ``j`` starts at the smallest score it
holds and gives every score from there up to the next block's start its value, a
score below the first block takes the first block's value. It is stored as its
block starts and values (:meth:`StepFunction.document`), so the map an apply step
uses is exactly the one the fit wrote.

The squared error helpers are what the merges compare (the out-of-fold Brier
score is a sum of squared errors over the rows divided by their number).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy.optimize import isotonic_regression


@dataclass(frozen=True)
class StepFunction:
    """A non-decreasing step function: block starts (increasing) and block values."""

    starts: np.ndarray
    values: np.ndarray

    def __post_init__(self) -> None:
        if self.starts.ndim != 1 or self.starts.shape != self.values.shape or not self.starts.size:
            raise ValueError("a step function has one value per block start and one block")
        if np.any(np.diff(self.starts) <= 0) or np.any(np.diff(self.values) < 0):
            raise ValueError("a step function's starts increase and its values do not decrease")

    def __call__(self, scores: np.ndarray) -> np.ndarray:
        """The value of each score: the block whose start is the largest at or below it."""
        index = np.searchsorted(self.starts, np.asarray(scores, dtype=np.float64), side="right")
        return self.values[np.clip(index - 1, 0, self.values.size - 1)]

    @property
    def blocks(self) -> int:
        return int(self.values.size)

    def document(self) -> dict[str, Any]:
        return {"starts": self.starts.tolist(), "values": self.values.tolist()}

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> StepFunction:
        return cls(
            np.asarray(document["starts"], dtype=np.float64),
            np.asarray(document["values"], dtype=np.float64),
        )


def constant(value: float) -> StepFunction:
    """The step function with one block: ``value`` for every score (a score below it clips)."""
    return StepFunction(np.array([0.0]), np.array([float(value)]))


def pooled_ties(
    scores: np.ndarray, labels: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The distinct scores, ascending, with their label sums and their row counts.

    Labels that are all 0 or 1 (booleans, or numbers) are pooled by counting: the
    distinct scores and their row counts from one sorted copy of the scores, each
    score's label sum as the number of its positive rows, counted on the positive rows'
    scores alone. A sum of zeros and ones is an exact integer in float64 in any order,
    so the sums are the ones a weighted sum of the labels per score gives
    (:func:`_pooled_by_inverse`, which any other labels take), and only a sorted copy of
    the scores and its run mask are as long as the rows, where that path holds six
    arrays as long as the rows: it is the peak of a fit's memory.

    The zeros are canonical: -0.0 and 0.0 compare equal, so they pool into one score
    whichever path pools them, and that score is written 0.0. Which of the two a sort
    meets first depends on the order of the rows and on the sort numpy picks for the
    processor, so the pooled zero is set once pooled rather than taken from the sort;
    the result is the one pooling the scores with every -0.0 made 0.0 first gives,
    without that copy as long as the rows.
    """
    scores = np.asarray(scores, dtype=np.float64)
    positive = _positive_rows(np.asarray(labels))
    if positive is None:
        return _pooled_by_inverse(scores, labels)
    unique, counts = np.unique(scores, return_counts=True)
    hits, per_hit = np.unique(scores[positive], return_counts=True)
    sums = np.zeros(unique.size, dtype=np.float64)
    sums[np.searchsorted(unique, hits)] = per_hit
    return _unsigned_zero(unique), sums, counts.astype(np.float64)


def _unsigned_zero(unique: np.ndarray) -> np.ndarray:
    """``unique`` (distinct pooled scores, a fresh array) with its zero written 0.0."""
    unique[unique == 0.0] = 0.0
    return unique


def _positive_rows(labels: np.ndarray) -> np.ndarray | None:
    """Which rows are labelled 1, when every label is 0 or 1; None otherwise."""
    if labels.dtype == np.bool_:
        return labels
    positive = labels == 1
    if not np.all(positive | (labels == 0)):
        return None
    return positive


def _pooled_by_inverse(
    scores: np.ndarray, labels: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """:func:`pooled_ties` for any labels: each row's distinct score, and weighted counts."""
    labels = np.asarray(labels, dtype=np.float64)
    unique, inverse = np.unique(scores, return_inverse=True)
    sums = np.bincount(inverse, weights=labels, minlength=unique.size)
    counts = np.bincount(inverse, minlength=unique.size).astype(np.float64)
    return _unsigned_zero(unique), sums, counts


def fit_isotonic(scores: np.ndarray, labels: np.ndarray) -> StepFunction:
    """The isotonic regression of ``labels`` (0 or 1) on ``scores``, as a step function."""
    if np.asarray(scores).size == 0:
        raise ValueError("an isotonic map is fitted on at least one row")
    unique, sums, counts = pooled_ties(scores, labels)
    fitted = isotonic_regression(sums / counts, weights=counts, increasing=True)
    starts = np.asarray(fitted.blocks[:-1], dtype=np.int64)
    values = np.clip(np.asarray(fitted.x, dtype=np.float64)[starts], 0.0, 1.0)
    return StepFunction(unique[starts], values)


def squared_error(predicted: np.ndarray, labels: np.ndarray) -> float:
    """The sum of squared differences: a Brier score times the number of rows."""
    diff = np.asarray(predicted, dtype=np.float64) - np.asarray(labels, dtype=np.float64)
    return float(np.dot(diff, diff))


def brier(predicted: np.ndarray, labels: np.ndarray) -> float:
    """The mean squared difference between a probability and its 0 or 1 label."""
    n = np.asarray(labels).size
    return squared_error(predicted, labels) / n if n else 0.0


__all__ = [
    "StepFunction",
    "brier",
    "constant",
    "fit_isotonic",
    "pooled_ties",
    "squared_error",
]
