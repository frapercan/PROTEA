"""Apply the router: each row answered from its whole member vector, and what it can say of that.

The mixture explains a row by its stratum, the level and the weights that mixed it, because its
score IS ``sum_m w_m * c_m`` and each member's contribution is ``w_m * c_m``. A router produces
no weights and its score is a tree ensemble's, so no member holds a contribution that adds up to
the score. What a routed row can honestly say is the booster's input row, named: each member's
calibrated probability, the shape of that vector (:data:`SHAPE_COLUMNS`) and the score the
booster gave the row.

Beside that it can say what the model itself answers about a counterfactual row: the score with
one member muted, member by member (:func:`muted_scores`), and which member's muting lowers it
most (:func:`answered_from`), which is the row-level form of the question the mechanism exists to
ask, whether two rows of one stratum are answered from different members. **Muting is not a
decomposition.** The muted scores do not sum to the score and nothing is attributed by
subtracting them: each one is the model's own answer about a row where that member proposed
nothing, a row it has seen often in training, and the difference is what the model does with
that row rather than a share of this one.

One apply for the operation (:mod:`protea.core.operations.apply_stratum_router`) and for the
explainer (:mod:`protea.core.explainers.stratum_router`), so a row explained on request is
explained by the code that wrote it. The columns are built by the fit's own
:func:`~protea.core.stratum_router.columns.features`, which is row-wise (a sort, a mean and a spread
per row), so one row's columns are the same computed alone or in a batch and a single protein's
rows recompute exactly.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import numpy as np

from protea.core.stratum_router.columns import SHAPE_COLUMNS, features


def routed_scores(booster: Any, columns: np.ndarray) -> np.ndarray:
    """Every row's score from the booster over every fitting row, on the fit's own columns.

    ``columns`` is :func:`~protea.core.stratum_router.columns.features` of the rows' member
    probabilities, built by the caller because the writer explains each row from the same
    columns it scored it on. Nothing is mixed: a row's score is the ensemble's prediction on
    its own feature row. Read in batches, so a window's whole matrix is never cast at once.
    """
    # Imported here, as the fit imports LightGBM inside its trainer: importing this module
    # must stay as light as importing the package it lives in, which is numpy alone.
    from protea.core.reranker_sources.trainer import predict_in_batches

    return predict_in_batches(booster, np.asarray(columns, dtype=np.float64))


def muted_scores(booster: Any, probabilities: np.ndarray) -> np.ndarray:
    """Each row re-scored with one member muted: ``(rows, members)``, one column per member.

    Column ``m`` is every row's score with member ``m``'s probability set to 0.0 and the shape
    columns REBUILT: muting changes how many probabilities are above zero, the largest and the
    second largest, their gap, the mean and the spread, so the row handed to the booster must be
    a row :func:`~protea.core.stratum_router.columns.features` would have made. One batched
    prediction per member, so a target costs its members' count plus one.
    """
    p = np.asarray(probabilities, dtype=np.float64)
    if p.ndim != 2:
        raise ValueError(f"the probabilities must be (rows, members), got {p.shape}")
    out = np.empty(p.shape, dtype=np.float64)
    for member in range(p.shape[1]):
        silenced = p.copy()
        silenced[:, member] = 0.0
        out[:, member] = routed_scores(booster, features(silenced))
    return out


def leading_member(members: tuple[str, ...], probabilities: Sequence[float]) -> str | None:
    """The member whose calibrated probability is the largest on the row, None when none is.

    A fact of the row's inputs and not a claim about its score: the score is a tree ensemble's,
    so the largest probability is no contribution to it. The first column wins a tie, as the
    mixture's argmax does.
    """
    if len(members) != len(probabilities):
        raise ValueError(f"{len(probabilities)} probabilities against members {list(members)}")
    largest = int(np.argmax(np.asarray(probabilities, dtype=np.float64)))
    return None if float(probabilities[largest]) <= 0.0 else members[largest]


def answered_from(
    members: tuple[str, ...], routed_score: float, muted: Sequence[float]
) -> str | None:
    """The member whose muting lowers the row's score most, None when no muting lowers it.

    ``muted`` is the row of :func:`muted_scores`. None is this rule's form of the mixture's -1:
    a row no member's silence moves down names no member, and a row where every member's
    silence raises the score is such a row.
    """
    if len(members) != len(muted):
        raise ValueError(f"{len(muted)} muted scores against members {list(members)}")
    lowered = [routed_score - float(value) for value in muted]
    most = int(np.argmax(np.asarray(lowered, dtype=np.float64)))
    return members[most] if lowered[most] > 0.0 else None


def is_own_row(routed_score: float | None, score: float) -> bool:
    """Whether the written score is the router's own on the row, the mixture's own-row rule.

    A row the restoration raised, or added under the window's ancestry, carries a score the
    router did not give it, so nothing about which member answered it may be said of it.
    """
    return routed_score is not None and routed_score == score


def row_explanation(
    members: tuple[str, ...],
    columns: Sequence[float] | None,
    routed_score: float | None,
    score: float,
    probabilities: Sequence[float] | None = None,
) -> dict[str, Any]:
    """A written row's explanation: the booster's input row, named, and the score it gave.

    ``columns`` is the row's whole feature row as
    :func:`~protea.core.stratum_router.columns.features` built it (the members, then
    :data:`SHAPE_COLUMNS`), or None for a row the restoration added, which the router never
    scored. ``routed_score`` is the router's score of the row (None for such a row) and
    ``score`` the one written; a row whose written score is not its routed one names no leading
    member (:func:`is_own_row`), and ``routed_score`` beside the row's score is what says which
    of the two happened.

    ``probabilities`` are the members' probabilities AS THE SET HOLDS THEM, in double precision.
    They are reported in place of the first columns of the feature row, which are the same
    numbers cast to single precision for the booster: a reader comparing the explanation with
    the evidence parquet this row names as its source would otherwise find them disagree in the
    seventh decimal on every row. The shape summaries are reported as the booster saw them,
    because that is what they are. Left out, the feature row's own entries are reported, which
    is what a caller holding nothing else can say.
    """
    if columns is not None and len(columns) != len(members) + len(SHAPE_COLUMNS):
        raise ValueError(
            f"{len(columns)} columns against members {list(members)} and the shape "
            f"{list(SHAPE_COLUMNS)}"
        )
    if probabilities is not None and len(probabilities) != len(members):
        raise ValueError(f"{len(probabilities)} probabilities against members {list(members)}")
    if probabilities is not None:
        probabilities = list(probabilities)
    elif columns is not None:
        probabilities = list(columns[: len(members)])
    own = is_own_row(routed_score, score)
    return {
        "member_probabilities": (
            None
            if probabilities is None
            else {label: _rounded(v) for label, v in zip(members, probabilities, strict=True)}
        ),
        "vector_shape": (
            None
            if columns is None
            else {
                name: _rounded(v)
                for name, v in zip(SHAPE_COLUMNS, columns[len(members) :], strict=True)
            }
        ),
        "leading_member": (
            leading_member(members, probabilities) if own and probabilities is not None else None
        ),
        "routed_score": None if routed_score is None else _rounded(routed_score),
    }


def muted_explanation(
    members: tuple[str, ...],
    routed_score: float | None,
    muted: Sequence[float] | None,
    score: float,
) -> dict[str, Any]:
    """What muting says of one row: each member's muted score, and the member it is answered from.

    Beside :func:`row_explanation` and never inside it: the writer stores neither, and this one
    costs one prediction per member, which belongs to a request about one target and not to a
    window's write. ``muted`` is None for a row the router never scored. The member is named
    under the same own-row rule the leading member is named under.
    """
    if muted is None or routed_score is None:
        return {"muted": None, "answered_from": None}
    return {
        "muted": {label: _rounded(v) for label, v in zip(members, muted, strict=True)},
        "answered_from": (
            answered_from(members, float(routed_score), muted)
            if is_own_row(routed_score, score)
            else None
        ),
    }


def _rounded(value: Any) -> float:
    """A float as an explanation carries it: nine decimals, and no negative zero."""
    return round(float(value), 9) + 0.0


__all__ = [
    "answered_from",
    "is_own_row",
    "leading_member",
    "muted_explanation",
    "muted_scores",
    "routed_scores",
    "row_explanation",
]
