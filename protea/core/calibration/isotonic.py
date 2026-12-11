"""The monotone step function a stratum is calibrated by: isotonic regression of the labels.

Pool-adjacent-violators on the labels ordered by score
(``scipy.optimize.isotonic_regression``, scipy 1.12 or later), with equal scores
pooled first so a tie can never be split between two values. The fitted function
is a right-continuous step function: block ``j`` starts at the smallest score it
holds and gives every score from there up to the next block's start its value, a
score below the first block takes the first block's value. It is stored as its
block starts and values (:meth:`StepFunction.document`), so the map an apply step
uses is exactly the one the fit wrote.

**Keeping the raw order within blocks.** Pooling merges adjacent scores whose
outcome rates on the fitting rows do not increase, so a block gives one value to
scores the source ranked apart, and a threshold can keep a block's highest scores
only together with its lowest. A map fitted with ``keep_raw_order_within_blocks``
also records each block's end, the largest score the block pools (``ends``), and
reads a score by its block's level and its place in the block
(:meth:`StepFunction.keeping_raw_order`): the block's fitted range, from its start
to its end, is laid linearly over a band centred on the level, from ``level - half``
to ``level + half``, where ``half`` is half the distance from the level to the
nearer of its neighbouring levels (0 below the first block, 1 above the last). A
score at the middle of the range, or the one score of a block fitted on a single
score, takes the level itself; a score past the block's end (up to the next
block's start, or anywhere above the last block's end) takes the top of the band,
and a score below the first block's start its bottom. Each band lies between the
half-way points to the neighbouring levels, and a half-way point belongs to the
block above it, so a score never comes nearer another block's level than its own,
two scores the plain map orders keep that order, the whole read is non-decreasing
and within [0, 1], and within a block it is strictly increasing wherever the band
is wider than a point (a block whose level is 0 or 1 has no room on one side, and
its scores keep the level). The starts, the levels and every merge are the plain
map's; only the read differs. A map without ``ends`` is read as the plain step
function.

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
    """A non-decreasing step function: block starts (increasing) and block values.

    ``ends``, when given, holds each block's end, the largest score it pools, and the
    function keeps the raw order within its blocks (:meth:`keeping_raw_order`); without
    it the function is the plain step function.
    """

    starts: np.ndarray
    values: np.ndarray
    ends: np.ndarray | None = None

    def __post_init__(self) -> None:
        if self.starts.ndim != 1 or self.starts.shape != self.values.shape or not self.starts.size:
            raise ValueError("a step function has one value per block start and one block")
        if np.any(np.diff(self.starts) <= 0) or np.any(np.diff(self.values) < 0):
            raise ValueError("a step function's starts increase and its values do not decrease")
        if self.ends is not None:
            if self.ends.shape != self.starts.shape:
                raise ValueError("a step function's ends hold one end per block")
            if np.any(self.ends < self.starts) or np.any(self.ends[:-1] >= self.starts[1:]):
                raise ValueError(
                    "a block ends at or after its start and before the next one starts"
                )

    def __call__(self, scores: np.ndarray) -> np.ndarray:
        """The value of each score: the block whose start is the largest at or below it.

        A function with ``ends`` also reads the score's place in its block
        (:meth:`keeping_raw_order`).
        """
        if self.ends is not None:
            return self.keeping_raw_order(scores)
        index = np.searchsorted(self.starts, np.asarray(scores, dtype=np.float64), side="right")
        return self.values[np.clip(index - 1, 0, self.values.size - 1)]

    def keeping_raw_order(self, scores: np.ndarray) -> np.ndarray:
        """Each score's block level, moved inside the block's band by its place in the block.

        The construction is the module's "Keeping the raw order within blocks". Each
        value is held between the half-way points to the neighbouring levels, computed
        once per pair of blocks and the upper one left to the block above, so the read
        stays non-decreasing in floating point too, and two blocks of different levels
        never meet.
        """
        if self.ends is None:
            raise ValueError(
                "a step function keeps the raw order within its blocks only when it records "
                "their ends"
            )
        scores = np.asarray(scores, dtype=np.float64)
        last = self.values.size - 1
        block = np.clip(np.searchsorted(self.starts, scores, side="right") - 1, 0, last)
        lowest, highest, half = self._bands()
        place = _place_in_block(scores, self.starts[block], self.ends[block])
        moved = self.values[block] + (2.0 * place - 1.0) * half[block]
        return np.clip(np.clip(moved, lowest[block], highest[block]), 0.0, 1.0)

    def _bands(self) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Per block: the lowest and the highest value it may take, and its band's half-width.

        The half-width is half the distance to the nearer neighbouring level (0 below the
        first block, 1 above the last). A block's values lie from the half-way point to
        the level below (0 for the first block) to just under the half-way point to the
        level above (1 for the last block): the half-way point itself is the upper block's.
        """
        values = self.values
        below = np.concatenate(([0.0], values[:-1]))
        above = np.concatenate((values[1:], [1.0]))
        half = np.maximum(np.minimum(values - below, above - values) / 2.0, 0.0)
        halfway = (values[:-1] + values[1:]) / 2.0
        lowest = np.concatenate(([0.0], halfway))
        highest = np.concatenate((np.nextafter(halfway, -np.inf), [1.0]))
        return lowest, highest, half

    @property
    def blocks(self) -> int:
        return int(self.values.size)

    def document(self) -> dict[str, Any]:
        out: dict[str, Any] = {"starts": self.starts.tolist(), "values": self.values.tolist()}
        if self.ends is not None:
            out["ends"] = self.ends.tolist()
        return out

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> StepFunction:
        ends = document.get("ends")
        return cls(
            np.asarray(document["starts"], dtype=np.float64),
            np.asarray(document["values"], dtype=np.float64),
            None if ends is None else np.asarray(ends, dtype=np.float64),
        )


def _place_in_block(scores: np.ndarray, starts: np.ndarray, ends: np.ndarray) -> np.ndarray:
    """Where each score sits in its block's fitted range: 0 at the start, 1 at the end.

    A score past the end takes 1, and a score below the start (below the first block)
    takes 0. In a block fitted on a single score, that score takes 0.5, the level, a
    higher one 1 and a lower one 0. A score that is not a number takes 1, the place of
    the last block's end, as the plain step function reads it in the last block.
    """
    width = ends - starts
    offset = scores - starts
    spread = width > 0.0
    place = np.where(spread, offset / np.where(spread, width, 1.0), 0.5 + 0.5 * np.sign(offset))
    return np.clip(np.nan_to_num(place, nan=1.0), 0.0, 1.0)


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


def fit_isotonic(
    scores: np.ndarray, labels: np.ndarray, *, keep_raw_order_within_blocks: bool = False
) -> StepFunction:
    """The isotonic regression of ``labels`` (0 or 1) on ``scores``, as a step function.

    With ``keep_raw_order_within_blocks`` the function also records each block's end,
    the largest score it pools, and keeps the raw order within its blocks; its starts
    and values are the plain function's.
    """
    if np.asarray(scores).size == 0:
        raise ValueError("an isotonic map is fitted on at least one row")
    unique, sums, counts = pooled_ties(scores, labels)
    fitted = isotonic_regression(sums / counts, weights=counts, increasing=True)
    starts = np.asarray(fitted.blocks[:-1], dtype=np.int64)
    values = np.clip(np.asarray(fitted.x, dtype=np.float64)[starts], 0.0, 1.0)
    if not keep_raw_order_within_blocks:
        return StepFunction(unique[starts], values)
    ends = np.asarray(fitted.blocks[1:], dtype=np.int64) - 1
    return StepFunction(unique[starts], values, unique[ends])


def squared_error(predicted: np.ndarray, labels: np.ndarray) -> float:
    """The sum of squared differences: a Brier score times the number of rows.

    Summed by numpy's pairwise sum, never by a BLAS dot product, whose order of addition
    follows the machine's kernel and its thread count: the merges compare these sums and
    their records keep them, so a fit gives the same bits on any node (a cluster stage's
    fit reads back as the platform's own).
    """
    diff = np.asarray(predicted, dtype=np.float64) - np.asarray(labels, dtype=np.float64)
    return float(np.sum(diff * diff))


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
