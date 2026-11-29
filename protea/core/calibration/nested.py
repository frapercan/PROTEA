"""Nested selection: a fit's choices are made without the labels of the fold they score.

Every choice a fit makes from labels is nested in the outer folds of the shared
assignment (:mod:`protea.core.calibration.folds`). For each outer fold ``f``:

1. **Choice** ``S_f`` from the folds other than ``f`` only.
2. **Fold model** ``M_f``, trained on every fold but ``f`` with ``S_f``.
3. ``M_f`` scores fold ``f``: these rows form the out-of-fold artifact.

and the **full model**, which the apply step uses, is trained on every fold with
the full choice ``S*``. Two ways of choosing are provided, one function each:

- :func:`nested_grid_selection`, for a grid of candidates (penalties, leaves and
  rounds, epochs): the inner validation fold is ``g(f) = (f + 1) mod count``;
  each candidate is trained on the folds other than ``f`` and ``g(f)`` and its
  loss read on ``g(f)``; ``S_f`` is the candidate of least inner loss (ties to
  the declared order), and ``S*`` the candidate of least pooled loss, the sum
  over ``f`` of the inner losses on ``g(f)`` (the five ``g(f)`` cover every fold
  once). A choice that counts rounds may be rescaled to the rows it is finally
  trained on: by ``rows(all but f) / rows(all but f and g(f))`` for ``M_f`` and by
  ``rows(all) / mean over f of rows(all but f and g(f))`` for the full model.
- :func:`nested_cross_validated`, for a choice that is itself a cross-validation
  over the folds it may read (regime calibration's strata merges): ``S_f`` is
  chosen by a cross-validation inside the folds other than ``f``, and ``S*`` by
  one over every fold.

The records (:meth:`NestedFit.record`) keep ``S_f`` per fold, ``S*``, the inner
and pooled curves, the rows each model was trained on and the rescaling factors.
The second-order dependence of stacking (other proteins' inputs come from models
that saw this protein) is the recorded approximation of stacked generalisation.

The module is pure and imports neither the database nor the store, so a cluster
stage (the heads' training) runs it from the same file.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np


class EmptyFoldModel(ValueError):
    """A fold model would be trained on no row: refused, never scored as knowing nothing."""


@dataclass(frozen=True)
class FoldLayout:
    """The folds of an assignment, and which of them each step of a nested fit reads."""

    count: int

    def __post_init__(self) -> None:
        if self.count < 3:
            raise ValueError(
                f"nested selection needs at least three folds (an outer, an inner and one to "
                f"train on), not {self.count}"
            )

    @property
    def all(self) -> tuple[int, ...]:
        return tuple(range(self.count))

    def inner(self, outer: int) -> int:
        """The inner validation fold of ``outer``: the next fold, wrapping around."""
        return (outer + 1) % self.count

    def outer_training(self, outer: int) -> tuple[int, ...]:
        """The folds a fold model trains on: every fold but ``outer``."""
        return tuple(f for f in self.all if f != outer)

    def inner_training(self, outer: int) -> tuple[int, ...]:
        """The folds a candidate trains on while choosing for ``outer``."""
        return tuple(f for f in self.all if f not in (outer, self.inner(outer)))

    def training_parts(self, available: Sequence[int]) -> tuple[tuple[int, ...], ...]:
        """The training folds of each outer fold a choice from ``available`` serves.

        A fold's choice ``S_f`` (every fold but ``f``) serves one model, trained on those
        folds as one part; the full choice ``S*`` (every fold) serves every outer fold's
        model, each trained on every fold but its own.
        """
        folds = tuple(sorted(int(f) for f in available))
        if folds != self.all:
            return (folds,)
        return tuple(self.outer_training(outer) for outer in self.all)


def in_folds(folds: np.ndarray, which: Sequence[int]) -> np.ndarray:
    """The rows whose fold is one of ``which``."""
    return np.isin(np.asarray(folds), np.asarray(list(which), dtype=np.int64))


@dataclass(frozen=True)
class FoldFit[Model]:
    """One outer fold: its choice, the model trained on the other folds, and what it read."""

    fold: int
    choice: Any
    model: Model
    training_folds: tuple[int, ...]
    training_rows: int
    curve: tuple[float, ...] | None = None
    rescale: float | None = None


@dataclass(frozen=True)
class NestedFit[Model]:
    """The fold models, the full model, and the record of every choice."""

    layout: FoldLayout
    fold_fits: tuple[FoldFit[Model], ...]
    full_choice: Any
    full_model: Model
    full_rows: int
    pooled_curve: tuple[float, ...] | None = None
    full_rescale: float | None = None
    candidates: tuple[Any, ...] = field(default=())

    def model_of(self, fold: int) -> Model:
        """The model that scores ``fold``: trained on every other fold."""
        return self.fold_fits[fold].model

    def out_of_fold(
        self, folds: np.ndarray, score: Callable[[Model, np.ndarray], np.ndarray]
    ) -> np.ndarray:
        """Each row scored by the model of its own fold: ``score(model, rows)`` per fold."""
        folds = np.asarray(folds)
        out = np.full(folds.shape[0], np.nan, dtype=np.float64)
        for fit in self.fold_fits:
            rows = np.flatnonzero(folds == fit.fold)
            if rows.size:
                out[rows] = score(fit.model, rows)
        if np.isnan(out).any():
            raise ValueError("a row's fold is outside the assignment's folds")
        return out

    def record(self, describe: Callable[[Any], Any] = repr) -> dict[str, Any]:
        """``S_f`` per fold, ``S*``, the curves, the rows and the rescaling factors."""
        return {
            "count": self.layout.count,
            "candidates": [describe(c) for c in self.candidates] if self.candidates else None,
            "outer_folds": [
                {
                    "fold": fit.fold,
                    "choice": describe(fit.choice),
                    "training_folds": list(fit.training_folds),
                    "training_rows": fit.training_rows,
                    "inner_fold": self.layout.inner(fit.fold) if fit.curve is not None else None,
                    "inner_curve": list(fit.curve) if fit.curve is not None else None,
                    "rescale": fit.rescale,
                }
                for fit in self.fold_fits
            ],
            "full": {
                "choice": describe(self.full_choice),
                "rows": self.full_rows,
                "pooled_curve": list(self.pooled_curve) if self.pooled_curve else None,
                "rescale": self.full_rescale,
            },
        }


@dataclass(frozen=True)
class GridProblem[Model, Choice]:
    """What a grid selection calls: train, read a loss, and optionally rescale a choice.

    ``fit(rows, choice)`` trains on the row indices given; ``loss(model, rows)``
    reads a loss on them (lower is better); ``rescale(choice, factor)``, when
    given, returns the choice for a training set ``factor`` times the size it was
    chosen on (a number of rounds), else the choice is used as it is.
    """

    fit: Callable[[np.ndarray, Choice], Model]
    loss: Callable[[Model, np.ndarray], float]
    rescale: Callable[[Choice, float], Choice] | None = None


def _argmin(curve: Sequence[float] | np.ndarray) -> int:
    """The first index of the least value: ties to the declared order."""
    return int(np.argmin(np.asarray(curve, dtype=np.float64)))


def _rows(folds: np.ndarray, which: Sequence[int]) -> np.ndarray:
    return np.flatnonzero(in_folds(folds, which))


def nested_grid_selection[Model, Choice](
    folds: np.ndarray,
    candidates: Sequence[Choice],
    problem: GridProblem[Model, Choice],
    *,
    count: int,
) -> NestedFit[Model]:
    """Choose among ``candidates`` nested in the folds; fold models and the full model."""
    if not candidates:
        raise ValueError("a grid selection needs at least one candidate")
    layout = FoldLayout(count)
    folds = np.asarray(folds, dtype=np.int64)
    fits: list[FoldFit[Model]] = []
    curves: list[np.ndarray] = []
    inner_sizes: list[int] = []
    for outer in layout.all:
        train, held = (
            _rows(folds, layout.inner_training(outer)),
            _rows(folds, (layout.inner(outer),)),
        )
        curve = np.array(
            [problem.loss(problem.fit(train, c), held) for c in candidates], dtype=np.float64
        )
        curves.append(curve)
        inner_sizes.append(int(train.size))
        choice = candidates[_argmin(curve)]
        outer_rows = _rows(folds, layout.outer_training(outer))
        factor = outer_rows.size / max(train.size, 1)
        used = problem.rescale(choice, factor) if problem.rescale is not None else choice
        fits.append(
            FoldFit(
                fold=outer,
                choice=used,
                model=problem.fit(outer_rows, used),
                training_folds=layout.outer_training(outer),
                training_rows=int(outer_rows.size),
                curve=tuple(float(v) for v in curve),
                rescale=float(factor) if problem.rescale is not None else None,
            )
        )
    pooled = np.sum(curves, axis=0)
    every = _rows(folds, layout.all)
    full_factor = every.size / max(float(np.mean(inner_sizes)), 1.0)
    best = candidates[_argmin(pooled)]
    full_choice = problem.rescale(best, full_factor) if problem.rescale is not None else best
    return NestedFit(
        layout=layout,
        fold_fits=tuple(fits),
        full_choice=full_choice,
        full_model=problem.fit(every, full_choice),
        full_rows=int(every.size),
        pooled_curve=tuple(float(v) for v in pooled),
        full_rescale=float(full_factor) if problem.rescale is not None else None,
        candidates=tuple(candidates),
    )


def nested_cross_validated[Model, Choice](
    folds: np.ndarray,
    choose: Callable[[tuple[int, ...]], Choice],
    fit: Callable[[np.ndarray, Choice], Model],
    *,
    count: int,
) -> NestedFit[Model]:
    """A choice that is a cross-validation over the folds it may read, nested in the folds.

    ``choose(training_folds)`` makes the choice from those folds' rows only (a
    cross-validation inside them); ``fit(rows, choice)`` trains on the row indices.
    A fold whose model would be trained on no row (every row in that fold) is refused
    (:class:`EmptyFoldModel`).
    """
    layout = FoldLayout(count)
    folds = np.asarray(folds, dtype=np.int64)
    fits: list[FoldFit[Model]] = []
    for outer in layout.all:
        training = layout.outer_training(outer)
        rows = _rows(folds, training)
        if rows.size == 0:
            raise EmptyFoldModel(
                f"every training row is in fold {outer}: a model fitted without it would know "
                "nothing, and the fold's out-of-fold scores would not be scores"
            )
        choice = choose(training)
        fits.append(
            FoldFit(
                fold=outer,
                choice=choice,
                model=fit(rows, choice),
                training_folds=training,
                training_rows=int(rows.size),
            )
        )
    every = _rows(folds, layout.all)
    full_choice = choose(layout.all)
    return NestedFit(
        layout=layout,
        fold_fits=tuple(fits),
        full_choice=full_choice,
        full_model=fit(every, full_choice),
        full_rows=int(every.size),
    )


def rescaled_rounds(rounds: int, factor: float) -> int:
    """A number of rounds rescaled to a training set ``factor`` times larger, rounded."""
    return max(1, int(round(rounds * factor)))


__all__ = [
    "EmptyFoldModel",
    "FoldFit",
    "FoldLayout",
    "GridProblem",
    "NestedFit",
    "in_folds",
    "nested_cross_validated",
    "nested_grid_selection",
    "rescaled_rounds",
]
