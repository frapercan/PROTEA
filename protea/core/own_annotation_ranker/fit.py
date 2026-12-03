"""The nested fit of the own-annotation ranker: LightGBM on the fitting windows' rows, every choice nested.

The trees are fitted on the rows of the fitting windows only (the candidates of each
window's benchmark pairs, without the partial-knowledge known terms, the terms outside
the terms of interest and the roots), labelled 1 when the term is among the pair's
gains. Three things are chosen from labels, and each is chosen nested in the shared
folds (:func:`protea.core.calibration.nested.nested_grid_selection`, the one nested
module every fit reuses): the number of leaves, the minimum rows in a leaf (the grid
:data:`GRID`, leaves {15, 63} by minimum leaf {50, 200}) and the rounds.

**A candidate is a grid point and a number of rounds.** For each outer fold ``f`` and
grid point, a booster is trained on the folds other than ``f`` and its inner fold
``g(f)``, one round at a time, and its log loss on ``g(f)`` read after every round: the
inner curve. The five boosters of a grid point grow together, and stop when each curve
and their sum (the pooled curve) has gone :data:`PATIENCE` rounds without a new least
value, or at :data:`MAXIMUM_ROUNDS`; so every curve and the pooled curve hold their least
value with the same patience early stopping gives one booster. ``S_f``, the choice for
``f``, is the candidate of least inner loss of ``f``; ``S*``, the choice of the full
model, the candidate of least pooled loss. Ties go to the declared order: the grid's
order, then fewer rounds.

**The models.** The fold model ``M_f`` is trained on every fold but ``f`` with ``S_f``'s
rounds rescaled by the ratio of its rows to the inner rows ``S_f`` was chosen on; it
scores fold ``f``, and those scores are the out-of-fold scores. The full model, which
the apply reads, is trained on every row with ``S*``'s rounds rescaled by the ratio of
every row to the mean inner rows. Every booster is LightGBM's binary objective with
learning rate 0.05 and the laboratory's other constants (:data:`BASE_PARAMETERS`),
deterministic on a fixed number of threads.

Pure: numpy and LightGBM.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, cast

import lightgbm as lgb
import numpy as np

from protea.core.calibration.nested import (
    FoldLayout,
    GridProblem,
    NestedFit,
    in_folds,
    nested_grid_selection,
    rescaled_rounds,
)

#: The learning rate of every booster.
LEARNING_RATE = 0.05
#: Rounds without a new least inner loss before a curve stops.
PATIENCE = 100
#: The most rounds a curve grows to.
MAXIMUM_ROUNDS = 5000
#: Every parameter but the grid's: LightGBM's binary objective with the laboratory's
#: constants (``ordena_propias.py``), deterministic on a fixed number of threads.
BASE_PARAMETERS: dict[str, Any] = {
    "objective": "binary",
    "metric": "binary_logloss",
    "learning_rate": LEARNING_RATE,
    "feature_fraction": 0.8,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "lambda_l2": 1.0,
    "seed": 0,
    "deterministic": True,
    "force_col_wise": True,
    "num_threads": 8,
    "verbosity": -1,
}


@dataclass(frozen=True)
class GridPoint:
    """One point of the grid: the leaves of a tree and the minimum rows in a leaf."""

    leaves: int
    minimum_leaf: int

    def parameters(self) -> dict[str, Any]:
        """Every parameter of a booster at this point."""
        return {
            **BASE_PARAMETERS,
            "num_leaves": self.leaves,
            "min_data_in_leaf": self.minimum_leaf,
        }

    def document(self) -> dict[str, int]:
        return {"leaves": self.leaves, "minimum_leaf": self.minimum_leaf}


#: The declared grid: leaves {15, 63} by minimum leaf {50, 200}, in this order.
GRID: tuple[GridPoint, ...] = tuple(
    GridPoint(leaves, minimum) for leaves in (15, 63) for minimum in (50, 200)
)


@dataclass(frozen=True)
class Candidate:
    """A grid point (its position in the grid) and a number of rounds."""

    point: int
    rounds: int


@dataclass(frozen=True)
class TrainingRows:
    """The rows a fit trains on: the trees' input, the labels and each row's fold."""

    matrix: np.ndarray
    labels: np.ndarray
    folds: np.ndarray
    feature_names: tuple[str, ...]
    categorical: tuple[str, ...]

    def dataset(self, rows: np.ndarray, point: GridPoint, reference: Any = None) -> lgb.Dataset:
        """The LightGBM dataset of ``rows``."""
        return lgb.Dataset(
            self.matrix[rows],
            label=self.labels[rows],
            feature_name=list(self.feature_names),
            categorical_feature=list(self.categorical),
            params=point.parameters(),
            reference=reference,
            free_raw_data=False,
        )


def train_booster(
    data: TrainingRows, rows: np.ndarray, point: GridPoint, rounds: int
) -> lgb.Booster:
    """A booster trained on ``rows`` at ``point`` for ``rounds`` rounds."""
    return lgb.train(point.parameters(), data.dataset(rows, point), num_boost_round=rounds)


def _rows(folds: np.ndarray, which: Sequence[int]) -> np.ndarray:
    return np.flatnonzero(in_folds(folds, which))


def _stopped(round_: int, best_rounds: Sequence[int], pooled_best: int, patience: int) -> bool:
    return round_ - pooled_best >= patience and all(round_ - b >= patience for b in best_rounds)


@dataclass
class _InnerBooster:
    """One outer fold's booster on its inner rows, and the raw scores of its inner fold so far."""

    booster: lgb.Booster
    held: np.ndarray
    labels: np.ndarray
    raw: np.ndarray

    def grow(self, round_: int) -> float:
        """One more round; the inner fold's log loss after it.

        The new tree's raw output is added to each inner row's score, as LightGBM adds it
        to a row's score, and the loss is summed here: LightGBM's own metric sums over
        threads in an order that moves its last digits from run to run, and a choice
        read off a curve must not.
        """
        self.booster.update()
        self.raw += self.booster.predict(
            self.held, start_iteration=round_ - 1, num_iteration=1, raw_score=True
        )
        return raw_log_loss(self.labels, self.raw)


def raw_log_loss(labels: np.ndarray, raw: np.ndarray) -> float:
    """LightGBM's ``binary_logloss`` of raw scores: the sigmoid, clipped at 1e-15."""
    return log_loss(labels, 1.0 / (1.0 + np.exp(-np.asarray(raw, dtype=np.float64))))


def inner_curves(
    data: TrainingRows, point: GridPoint, layout: FoldLayout, patience: int, maximum: int
) -> np.ndarray:
    """The inner curves of one grid point: per outer fold, the log loss on its inner fold per round.

    The boosters of the outer folds grow one round at a time together, and stop when
    every curve and their sum have gone ``patience`` rounds without a new least value
    (the module docstring). Returns an array of shape (folds, rounds).
    """
    growing: list[_InnerBooster] = []
    for outer in layout.all:
        train = data.dataset(_rows(data.folds, layout.inner_training(outer)), point)
        held = _rows(data.folds, (layout.inner(outer),))
        growing.append(
            _InnerBooster(
                booster=lgb.Booster(params=point.parameters(), train_set=train),
                held=data.matrix[held],
                labels=data.labels[held],
                raw=np.zeros(held.size, dtype=np.float64),
            )
        )
    curves: list[list[float]] = [[] for _ in growing]
    least = [np.inf] * len(growing)
    best_rounds = [0] * len(growing)
    pooled_least, pooled_best = np.inf, 0
    for round_ in range(1, maximum + 1):
        for f, inner in enumerate(growing):
            loss = inner.grow(round_)
            curves[f].append(loss)
            if loss < least[f]:
                least[f], best_rounds[f] = loss, round_
        pooled = float(sum(curve[-1] for curve in curves))
        if pooled < pooled_least:
            pooled_least, pooled_best = pooled, round_
        if _stopped(round_, best_rounds, pooled_best, patience):
            break
    return np.asarray(curves, dtype=np.float64)


@dataclass(frozen=True)
class _InnerModel:
    """A candidate on an outer fold's inner rows: its loss is read off the inner curve."""

    candidate: Candidate
    fold: int


class RankerProblem:
    """What :func:`nested_grid_selection` calls: the inner curves read, every other model trained.

    The inner rows of an outer fold are recognised by their indices (the selection
    hands the same rows for every candidate of a fold), and a candidate on them is the
    curve's value at its rounds; on any other rows it is a booster trained there.
    """

    def __init__(self, data: TrainingRows, grid: Sequence[GridPoint], layout: FoldLayout) -> None:
        self.data, self.grid, self.layout = data, tuple(grid), layout
        self.inner_rows = {f: _rows(data.folds, layout.inner_training(f)) for f in layout.all}
        self.curves: dict[int, np.ndarray] = {}
        self._last: tuple[np.ndarray | None, int | None] = (None, None)

    def grow(self, patience: int, maximum: int) -> list[Candidate]:
        """Every grid point's inner curves, and the candidates they hold, in the declared order."""
        for point, at in enumerate(self.grid):
            self.curves[point] = inner_curves(self.data, at, self.layout, patience, maximum)
        return [
            Candidate(point, rounds)
            for point in range(len(self.grid))
            for rounds in range(1, self.curves[point].shape[1] + 1)
        ]

    def _inner_fold(self, rows: np.ndarray) -> int | None:
        if self._last[0] is rows:
            return self._last[1]
        found = next(
            (f for f, inner in self.inner_rows.items() if np.array_equal(inner, rows)), None
        )
        self._last = (rows, found)
        return found

    def fit(self, rows: np.ndarray, candidate: Candidate) -> lgb.Booster | _InnerModel:
        fold = self._inner_fold(rows)
        if fold is not None:
            return _InnerModel(candidate, fold)
        return train_booster(self.data, rows, self.grid[candidate.point], candidate.rounds)

    def loss(self, model: lgb.Booster | _InnerModel, rows: np.ndarray) -> float:
        if isinstance(model, _InnerModel):
            curve = self.curves[model.candidate.point][model.fold]
            return float(curve[model.candidate.rounds - 1])
        return log_loss(self.data.labels[rows], np.asarray(model.predict(self.data.matrix[rows])))

    @staticmethod
    def rescale(candidate: Candidate, factor: float) -> Candidate:
        return Candidate(candidate.point, rescaled_rounds(candidate.rounds, factor))


def log_loss(labels: np.ndarray, scores: np.ndarray) -> float:
    """The mean binary log loss, LightGBM's ``binary_logloss``."""
    p = np.clip(np.asarray(scores, dtype=np.float64), 1e-15, 1 - 1e-15)
    y = np.asarray(labels, dtype=np.float64)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))


@dataclass(frozen=True)
class RankerFit:
    """The nested fit: its fold models and full model, the grid and every inner curve."""

    nested: NestedFit[lgb.Booster]
    grid: tuple[GridPoint, ...]
    curves: dict[int, np.ndarray]

    def describe(self, candidate: Candidate) -> dict[str, int]:
        """A candidate as the record names it: its leaves, minimum leaf and rounds."""
        return {**self.grid[candidate.point].document(), "rounds": candidate.rounds}

    def record(self) -> dict[str, Any]:
        """``S_f`` per fold, ``S*``, the rows, the rescaling and every curve, per grid point."""
        nested = self.nested
        return {
            "grid": [point.document() for point in self.grid],
            "patience": PATIENCE,
            "maximum_rounds": MAXIMUM_ROUNDS,
            "parameters": BASE_PARAMETERS,
            "outer_folds": [
                {
                    "fold": fit.fold,
                    "choice": self.describe(fit.choice),
                    "training_folds": list(fit.training_folds),
                    "training_rows": fit.training_rows,
                    "inner_fold": nested.layout.inner(fit.fold),
                    "rescale": fit.rescale,
                }
                for fit in nested.fold_fits
            ],
            "full": {
                "choice": self.describe(nested.full_choice),
                "rows": nested.full_rows,
                "rescale": nested.full_rescale,
            },
            "inner_curves": {
                str(point): [[float(v) for v in curve] for curve in curves]
                for point, curves in sorted(self.curves.items())
            },
            "pooled_curves": {
                str(point): [float(v) for v in curves.sum(axis=0)]
                for point, curves in sorted(self.curves.items())
            },
        }


def fit_ranker(
    data: TrainingRows,
    count: int,
    grid: Sequence[GridPoint] = GRID,
    patience: int = PATIENCE,
    maximum: int = MAXIMUM_ROUNDS,
) -> RankerFit:
    """The nested fit over ``grid`` on the shared folds (the module docstring).

    Refused when a fold holds no row: its inner curves would be read on nothing, and
    its fold model would score no protein.
    """
    layout = FoldLayout(count)
    empty = [f for f in layout.all if not np.any(np.asarray(data.folds) == f)]
    if empty:
        raise ValueError(
            f"folds {empty} hold no row to fit on: nested selection reads every fold, as an "
            "inner fold and as an outer one"
        )
    problem = RankerProblem(data, grid, layout)
    candidates = problem.grow(patience, maximum)
    nested = nested_grid_selection(
        data.folds,
        candidates,
        GridProblem(fit=problem.fit, loss=problem.loss, rescale=problem.rescale),
        count=count,
    )
    return RankerFit(nested=_trained(nested), grid=tuple(grid), curves=problem.curves)


def _trained(nested: NestedFit[lgb.Booster | _InnerModel]) -> NestedFit[lgb.Booster]:
    """The selection's kept models, each a trained booster.

    Only an outer fold's inner rows give a curve's value instead of a model; every model
    the selection keeps (a fold model, the full model) is trained on other rows.
    """
    kept = [fit.model for fit in nested.fold_fits] + [nested.full_model]
    if not all(isinstance(model, lgb.Booster) for model in kept):
        raise TypeError("a fold model or the full model is not a trained booster")
    return cast("NestedFit[lgb.Booster]", nested)


def feature_importance(booster: lgb.Booster) -> dict[str, float]:
    """Each feature's share of the booster's total gain, largest first."""
    gains = booster.feature_importance("gain")
    total = float(np.sum(gains)) or 1.0
    shares = {str(n): float(g) / total for n, g in zip(booster.feature_name(), gains, strict=True)}
    return dict(sorted(shares.items(), key=lambda kv: (-kv[1], kv[0])))


__all__ = [
    "BASE_PARAMETERS",
    "GRID",
    "LEARNING_RATE",
    "MAXIMUM_ROUNDS",
    "PATIENCE",
    "Candidate",
    "GridPoint",
    "RankerFit",
    "RankerProblem",
    "TrainingRows",
    "feature_importance",
    "fit_ranker",
    "inner_curves",
    "log_loss",
    "raw_log_loss",
    "train_booster",
]
