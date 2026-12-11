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
  ``rows(all) / mean over f of rows(all but f and g(f))`` for the full model. A
  grid may be widened past an edge a choice reached (a penalty grid extended by a
  decade, an epoch bound doubled), each choice by its own curve alone: ``S_f`` by
  the inner curve of ``f`` and ``S*`` by the pooled curve, so no choice ranges
  over candidates that the labels of the fold it scores added, as long as the
  problem's fits and losses read nothing of the rows they are not given.
- :func:`nested_cross_validated`, for a choice that is itself a cross-validation
  over the folds it may read (regime calibration's strata merges): ``S_f`` is
  chosen by a cross-validation inside the folds other than ``f``, and ``S*`` by
  one over every fold.

The records (:meth:`NestedFit.record`) keep ``S_f`` per fold, ``S*``, the inner
and pooled curves, the rows each model was trained on and the rescaling factors,
and, with a ``widen`` rule, the candidates each choice ranged over.
The second-order dependence of stacking (other proteins' inputs come from models
that saw this protein) is the recorded approximation of stacked generalisation,
for a fit whose inputs are other models' out-of-fold scores. A problem whose fits
read more than the rows they are given records its own dependence. A supervised
head has none, and its nesting is exact: it reads label-free embedding vectors, so
it has no stacked inputs, and every fit of a head scores one vocabulary, fixed by
the cut's ontology and never by a label, so its fits and its losses read the
labels of the rows they are given and of no other (:mod:`protea.core.heads.fit`).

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
    """One outer fold: its choice, the model trained on the other folds, and what it read.

    ``candidates`` are the ones the choice ranged over when the selection has a ``widen``
    rule (the grid, and what the rule added for this choice), its ``curve`` then over
    them; None without one.
    """

    fold: int
    choice: Any
    model: Model
    training_folds: tuple[int, ...]
    training_rows: int
    curve: tuple[float, ...] | None = None
    rescale: float | None = None
    candidates: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class NestedFit[Model]:
    """The fold models, the full model, and the record of every choice.

    ``candidates`` is the selection's grid; ``full_candidates`` the ones the full choice
    ranged over when the selection has a ``widen`` rule, ``pooled_curve`` then over them;
    None without one.
    """

    layout: FoldLayout
    fold_fits: tuple[FoldFit[Model], ...]
    full_choice: Any
    full_model: Model
    full_rows: int
    pooled_curve: tuple[float, ...] | None = None
    full_rescale: float | None = None
    candidates: tuple[Any, ...] = field(default=())
    full_candidates: tuple[Any, ...] | None = None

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
        """``S_f`` per fold, ``S*``, the curves, the rows and the rescaling factors; with a
        ``widen`` rule, also the candidates each choice ranged over."""

        def ranged(candidates: tuple[Any, ...] | None) -> dict[str, Any]:
            return {} if candidates is None else {"candidates": [describe(c) for c in candidates]}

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
                    **ranged(fit.candidates),
                }
                for fit in self.fold_fits
            ],
            "full": {
                "choice": describe(self.full_choice),
                "rows": self.full_rows,
                "pooled_curve": list(self.pooled_curve) if self.pooled_curve else None,
                "rescale": self.full_rescale,
                **ranged(self.full_candidates),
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


@dataclass
class _GridSelection[Model, Choice]:
    """One grid selection's folds, grid and problem, the losses of the candidates its
    ``widen`` rule added, each read once on an outer fold's inner fold, and the inner rows
    of the outer fold being selected, found once and dropped when its choice is made (a
    widened pooled curve finds each fold's again, once, and drops them when it is read)."""

    folds: np.ndarray
    layout: FoldLayout
    grid: tuple[Choice, ...]
    problem: GridProblem[Model, Choice]
    widen: Callable[[tuple[Choice, ...], np.ndarray], Sequence[Choice]] | None
    added: dict[tuple[int, Choice], float] = field(default_factory=dict)
    parts: dict[int, tuple[np.ndarray, np.ndarray]] = field(default_factory=dict)

    def inner_parts(self, outer: int) -> tuple[np.ndarray, np.ndarray]:
        """The rows ``outer``'s inner models train on, and the rows of its inner fold.

        Found once per outer fold and handed to every candidate as the same two read-only
        arrays, so a problem may recognise them by identity (the trees read a candidate's
        inner loss off a curve) and a grid of thousands of candidates, every round of a
        curve, does not scan the folds once per candidate.
        """
        if outer not in self.parts:
            inner = (self.layout.inner(outer),)
            train = _rows(self.folds, self.layout.inner_training(outer))
            held = _rows(self.folds, inner)
            train.flags.writeable = False
            held.flags.writeable = False
            self.parts[outer] = (train, held)
        return self.parts[outer]

    def inner_loss(self, outer: int, choice: Choice) -> float:
        """``choice`` trained on ``outer``'s inner training rows, read on its inner fold."""
        train, held = self.inner_parts(outer)
        return float(self.problem.loss(self.problem.fit(train, choice), held))

    def ranged(self, curve: np.ndarray) -> tuple[Choice, ...] | None:
        """The candidates a choice whose curve over the grid is ``curve`` ranges over: what
        ``widen`` returns, which holds the whole grid; None without a ``widen`` rule."""
        if self.widen is None:
            return None
        ranged = tuple(self.widen(self.grid, curve))
        if not set(self.grid) <= set(ranged):
            raise ValueError("a widened choice ranges over the whole grid and what it adds")
        return ranged

    def over(
        self, curve: np.ndarray, ranged: tuple[Choice, ...] | None, outers: Sequence[int]
    ) -> np.ndarray:
        """``curve`` over ``ranged``: the grid's values kept, each added candidate's loss read
        on the inner folds of ``outers`` (each once in the selection) and summed."""
        if ranged is None:
            return curve
        for key in ((o, c) for c in ranged if c not in self.grid for o in outers):
            if key not in self.added:
                self.added[key] = self.inner_loss(*key)
        values = curve.tolist()
        return np.array(
            [
                values[self.grid.index(c)]
                if c in self.grid
                else sum(self.added[(o, c)] for o in outers)
                for c in ranged
            ],
            dtype=np.float64,
        )

    def fold_fit(
        self, outer: int, ranged: tuple[Choice, ...] | None, curve: np.ndarray, inner_rows: int
    ) -> FoldFit[Model]:
        """Outer fold ``outer``'s choice, the argmin of ``curve`` over ``ranged`` (the grid
        when None), and its fold model, the choice rescaled to the rows it trains on when
        the problem rescales."""
        choice = (ranged or self.grid)[_argmin(curve)]
        outer_rows = _rows(self.folds, self.layout.outer_training(outer))
        factor = outer_rows.size / max(inner_rows, 1)
        rescale = self.problem.rescale
        used = rescale(choice, factor) if rescale is not None else choice
        return FoldFit(
            fold=outer,
            choice=used,
            model=self.problem.fit(outer_rows, used),
            training_folds=self.layout.outer_training(outer),
            training_rows=int(outer_rows.size),
            curve=tuple(float(v) for v in curve),
            rescale=float(factor) if rescale is not None else None,
            candidates=ranged,
        )


def nested_grid_selection[Model, Choice](
    folds: np.ndarray,
    candidates: Sequence[Choice],
    problem: GridProblem[Model, Choice],
    *,
    count: int,
    widen: Callable[[tuple[Choice, ...], np.ndarray], Sequence[Choice]] | None = None,
    on_fold: Callable[[FoldFit[Model]], None] | None = None,
) -> NestedFit[Model]:
    """Choose among ``candidates`` nested in the folds; fold models and the full model.

    ``widen``, when given, widens the grid by each choice's own curve alone (the module's
    docstring): ``widen(grid, curve)`` returns the candidates that choice ranges over, the
    whole grid and what it adds, in their declared order, from its own curve over the
    grid (the inner curve of ``f`` for ``S_f``, the pooled curve for ``S*``). An added
    candidate is read as the grid's are, on that choice's inner folds; candidates are
    then hashable. ``on_fold``, when given, is called with each outer fold's fit as soon
    as its fold model is trained, in the folds' order, so a long selection can report
    where it is; it changes nothing the selection computes.
    """
    if not candidates:
        raise ValueError("a grid selection needs at least one candidate")
    layout = FoldLayout(count)
    state = _GridSelection(
        np.asarray(folds, dtype=np.int64), layout, tuple(candidates), problem, widen
    )
    fits: list[FoldFit[Model]] = []
    curves: list[np.ndarray] = []
    inner_sizes: list[int] = []
    for outer in layout.all:
        curve = np.array([state.inner_loss(outer, c) for c in state.grid], dtype=np.float64)
        curves.append(curve)
        inner_sizes.append(int(state.inner_parts(outer)[0].size))
        own = state.ranged(curve)
        fits.append(state.fold_fit(outer, own, state.over(curve, own, (outer,)), inner_sizes[-1]))
        # One fold's rows held at a time: only a widened pooled curve reads them again.
        state.parts.pop(outer)
        if on_fold is not None:
            on_fold(fits[-1])
    full_candidates = state.ranged(np.sum(curves, axis=0))
    pooled = state.over(np.sum(curves, axis=0), full_candidates, layout.all)
    # Nothing reads an inner fold after the pooled curve: the full model trains with none
    # of them held.
    state.parts.clear()
    every = _rows(state.folds, layout.all)
    full_factor = every.size / max(float(np.mean(inner_sizes)), 1.0)
    best = (full_candidates or state.grid)[_argmin(pooled)]
    full_choice = problem.rescale(best, full_factor) if problem.rescale is not None else best
    return NestedFit(
        layout=layout,
        fold_fits=tuple(fits),
        full_choice=full_choice,
        full_model=problem.fit(every, full_choice),
        full_rows=int(every.size),
        pooled_curve=tuple(float(v) for v in pooled),
        full_rescale=float(full_factor) if problem.rescale is not None else None,
        candidates=state.grid,
        full_candidates=full_candidates,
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
    folds = np.asarray(folds)
    if not np.issubdtype(folds.dtype, np.integer):
        folds = folds.astype(np.int64)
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
