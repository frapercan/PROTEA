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
    """The distinct scores, ascending, with their label sums and their row counts."""
    scores = np.asarray(scores, dtype=np.float64)
    labels = np.asarray(labels, dtype=np.float64)
    unique, inverse = np.unique(scores, return_inverse=True)
    sums = np.bincount(inverse, weights=labels, minlength=unique.size)
    counts = np.bincount(inverse, minlength=unique.size).astype(np.float64)
    return unique, sums, counts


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
