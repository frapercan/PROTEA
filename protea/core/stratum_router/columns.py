"""The columns a router reads: the members' probabilities, then the shape of their vector.

A light module, kept apart from the fit for one reason that is not tidiness. The explainer
digests the bytes of the code that decides what a row says, and refuses a stored explanation
written by other code. If that digest covered the fit, then changing how the boosters are
TRAINED, which cannot change what any stored row says, would invalidate every explanation
already written. So what a row contributes lives here and the fit imports it.
"""

from __future__ import annotations

import numpy as np

from protea.core.stratum_router.refusal import RouterUnfittable

__all__ = ["SHAPE_COLUMNS", "column_names", "features"]


#: The summaries of a row's member vector that go in beside the probabilities. A tree can
#: only split on what it is given, and these are the shape of the vector rather than its
#: entries: the entries say which member, the summaries say what kind of row it is.
#:
#: The first is counted and NOT named "members proposing", because the side-by-side fills a
#: member's absent row with 0 and an isotonic calibration emits exact zeros for a block with no
#: positive label, so a zero is two different things and this column cannot tell them apart.
SHAPE_COLUMNS: tuple[str, ...] = (
    "probabilities_above_zero",
    "largest",
    "second_largest",
    "gap_between_the_two_largest",
    "mean_probability",
    "spread_of_probabilities",
)


def features(probabilities: np.ndarray) -> np.ndarray:
    """A row's member probabilities followed by :data:`SHAPE_COLUMNS`.

    ``probabilities`` is ``(rows, members)`` and the answer is
    ``(rows, members + len(SHAPE_COLUMNS))``, the members first and in their given order, so
    a fitted router's column order is the members' order and nothing has to be remembered
    beside it.
    """
    if probabilities.ndim != 2 or probabilities.shape[1] == 0:
        raise RouterUnfittable(f"probabilities must be (rows, members), got {probabilities.shape}")
    p = np.asarray(probabilities, dtype=np.float32)
    ordered = np.sort(p, axis=1)
    largest = ordered[:, -1:]
    second = ordered[:, -2:-1] if p.shape[1] > 1 else np.zeros_like(largest)
    return np.hstack(
        [
            p,
            (p > 0).sum(axis=1, keepdims=True).astype(np.float32),
            largest,
            second,
            largest - second,
            p.mean(axis=1, keepdims=True),
            p.std(axis=1, keepdims=True),
        ]
    )


def column_names(members: tuple[str, ...]) -> tuple[str, ...]:
    """The fitted router's columns, in order: the members, then the shape.

    A member whose label is one of :data:`SHAPE_COLUMNS` is refused here by name. LightGBM
    refuses a repeated feature name itself, but with a message that does not say which member
    collided, and it would escape as a library error rather than as a refusal of the fit.
    """
    collide = sorted(set(members) & set(SHAPE_COLUMNS))
    if collide:
        raise RouterUnfittable(
            f"member label(s) {collide} are also names of the shape columns {list(SHAPE_COLUMNS)}"
        )
    return tuple(members) + SHAPE_COLUMNS
