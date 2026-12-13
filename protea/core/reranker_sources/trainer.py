"""The nested fit of the trees over the sources: LightGBM, one objective a fit, streamed.

THE ROWS are the candidates of the fitting windows' benchmark pairs, each with the
source families' columns, its label (1 when the term is among its pair's gains), its
protein's fold in the shared assignment, its group (the window, protein and aspect it is
ranked within) and whether it is a fitting row (inside its pair, its term scored and not a
partial-knowledge known term). Only fitting rows are fitted on; every row is scored. The
rows of a group are contiguous, so a subset of whole folds keeps its groups whole.

THE STREAMING TRAINER is protea-reranker-lab's, ported: the columns are read through an
``lgb.Sequence`` over the export's parquet files, one row group at a time
(:class:`ParquetFeatureSequence`), and binned once into one LightGBM dataset of every
row. Every booster trains on a subset of it and reads its inner fold as a validation
subset, so all share its bins and none holds the columns as floats; scores are predicted
in batches read from the same sequence (:func:`predict_in_batches`). An array of columns
in memory takes the sequence's place and gives the same fit.

THE OBJECTIVE is the fit's: ``binary``, or ``lambdarank`` over each group's candidates
with gains 0 and 1 and the NDCG it optimises cut at :data:`NDCG_DEPTH`. Which of the two
the recipe keeps is a choice among fits, read on the fitting windows' out-of-fold scores
(design 2.11), never here.

THE CHOICES are nested (:func:`protea.core.calibration.nested.nested_grid_selection`, as
the own-annotation ranker's): the leaves and the minimum rows in a leaf (:data:`GRID`,
leaves {15, 31, 63} by minimum leaf {20, 100}) and the rounds. For each outer fold ``f``
and grid point, a booster grows on the fitting rows of the folds other than ``f`` and
``g(f)`` and, after every round, its loss on the fitting rows of ``g(f)`` is read: the
binary log loss, or one minus the mean NDCG of ``g(f)``'s groups. Both are summed here in
a fixed order from the booster's own scores of those rows: LightGBM's metrics sum over
threads, and their last digits move from run to run. The five boosters of a grid point
grow together and stop when every curve and their sum have gone :data:`PATIENCE` rounds
without a new least value, or at :data:`MAXIMUM_ROUNDS`. ``S_f`` is the candidate of
least inner loss of ``f``, ``S*`` the candidate of least pooled loss; ties go to the
grid's order, then fewer rounds.

THE MODELS. ``M_f`` trains on the fitting rows of every fold but ``f`` with ``S_f``'s
rounds rescaled by the ratio of its rows to the inner rows, and scores every row of fold
``f``: the out-of-fold scores. The full model, which the apply reads, trains on every
fitting row with ``S*``'s rounds rescaled by every fitting row over the mean inner rows.
Every booster has learning rate 0.05 and the laboratory's other constants
(:data:`BASE_PARAMETERS`), deterministic on a fixed number of threads.

Pure: numpy, pyarrow and LightGBM.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import lightgbm as lgb
import numpy as np
import pyarrow.parquet as pq

from protea.core.calibration.nested import (
    FoldFit,
    FoldLayout,
    GridProblem,
    NestedFit,
    in_folds,
    nested_grid_selection,
    rescaled_rounds,
)
from protea.core.own_annotation_ranker.fit import Candidate, feature_importance, log_loss

#: The learning rate of every booster.
LEARNING_RATE = 0.05
#: Rounds without a new least inner loss before a curve stops.
PATIENCE = 100
#: The most rounds a curve grows to.
MAXIMUM_ROUNDS = 5000
#: The objectives a fit may name: one per fit, the recipe's choice read among fits.
OBJECTIVES: tuple[str, ...] = ("binary", "lambdarank")
#: The depth ``lambdarank`` optimises its NDCG to (LightGBM's truncation level), and the
#: depth its inner curves read the NDCG at.
NDCG_DEPTH = 30
#: Every parameter but the grid's and the objective's: the laboratory's constants
#: (protea-reranker-lab's ``TrainConfig``), deterministic on a fixed number of threads.
#: One binned dataset serves every grid point, so features are not pre-filtered by a
#: minimum leaf.
BASE_PARAMETERS: dict[str, Any] = {
    "learning_rate": LEARNING_RATE,
    "feature_fraction": 0.9,
    "bagging_fraction": 0.9,
    "bagging_freq": 5,
    "seed": 42,
    "deterministic": True,
    "force_col_wise": True,
    "num_threads": 8,
    "metric": "None",
    "feature_pre_filter": False,
    "verbosity": -1,
}
#: What each objective adds to the parameters.
OBJECTIVE_PARAMETERS: dict[str, dict[str, Any]] = {
    "binary": {"objective": "binary"},
    "lambdarank": {
        "objective": "lambdarank",
        "label_gain": [0, 1],
        "lambdarank_truncation_level": NDCG_DEPTH,
    },
}
#: Rows predicted at once.
PREDICT_BATCH = 100_000


def parameters(objective: str) -> dict[str, Any]:
    """Every parameter of a booster of ``objective`` but its grid point's."""
    if objective not in OBJECTIVE_PARAMETERS:
        raise ValueError(f"unknown objective {objective!r}; the objectives are {list(OBJECTIVES)}")
    return {**BASE_PARAMETERS, **OBJECTIVE_PARAMETERS[objective]}


@dataclass(frozen=True)
class GridPoint:
    """One point of the grid: the leaves of a tree and the minimum rows in a leaf."""

    leaves: int
    minimum_leaf: int

    def parameters(self, objective: str) -> dict[str, Any]:
        """Every parameter of a booster of ``objective`` at this point."""
        return {
            **parameters(objective),
            "num_leaves": self.leaves,
            "min_data_in_leaf": self.minimum_leaf,
        }

    def document(self) -> dict[str, int]:
        return {"leaves": self.leaves, "minimum_leaf": self.minimum_leaf}


#: The declared grid: leaves {15, 31, 63} by minimum leaf {20, 100}, in this order.
GRID: tuple[GridPoint, ...] = tuple(
    GridPoint(leaves, minimum) for leaves in (15, 31, 63) for minimum in (20, 100)
)


class ParquetFeatureSequence(lgb.Sequence):
    """The columns of parquet files as one matrix of floats, read one row group at a time.

    The files are read in the order given, as one run of rows. LightGBM reads it in
    slices while it bins; the fit's predictions read it by sorted row indices. One row
    group is cached, the last read. Ported from protea-reranker-lab (``sequences.py``).
    """

    batch_size = 65_536

    def __init__(self, paths: Sequence[str | Path], columns: Sequence[str]) -> None:
        if not paths:
            raise ValueError("a feature sequence reads at least one parquet file")
        self._files = [pq.ParquetFile(str(path)) for path in paths]
        self._columns = list(columns)
        groups: list[tuple[int, int, int]] = []
        starts: list[int] = []
        offset = 0
        for at, handle in enumerate(self._files):
            for group in range(handle.num_row_groups):
                size = handle.metadata.row_group(group).num_rows
                groups.append((at, group, offset))
                starts.append(offset)
                offset += size
        self._groups = groups
        self._starts = np.asarray(starts, dtype=np.int64)
        self._size = offset
        self._cached: tuple[tuple[int, int], np.ndarray] | None = None

    def __len__(self) -> int:
        return self._size

    def __getitem__(self, index: Any) -> np.ndarray:
        if isinstance(index, slice):
            start, stop, step = index.indices(self._size)
            if step != 1:
                raise NotImplementedError("a feature sequence is read in unit steps")
            return self.rows(np.arange(start, stop, dtype=np.int64))
        if isinstance(index, int | np.integer):
            at = int(index) + (self._size if int(index) < 0 else 0)
            return self.rows(np.array([at], dtype=np.int64))[0]
        return self.rows(np.asarray(index, dtype=np.int64))

    def _group(self, at: int) -> np.ndarray:
        handle, group, _ = self._groups[at]
        if self._cached is not None and self._cached[0] == (handle, group):
            return self._cached[1]
        table = self._files[handle].read_row_group(group, columns=self._columns)
        matrix = np.column_stack(
            [
                np.asarray(table.column(name).to_numpy(zero_copy_only=False), dtype=np.float64)
                for name in self._columns
            ]
        )
        self._cached = ((handle, group), matrix)
        return matrix

    def rows(self, indices: np.ndarray) -> np.ndarray:
        """The rows at ``indices``, in that order."""
        out = np.empty((indices.size, len(self._columns)), dtype=np.float64)
        if indices.size == 0:
            return out
        if indices.min() < 0 or indices.max() >= self._size:
            raise IndexError(f"row indices outside 0..{self._size - 1}")
        order = np.argsort(indices, kind="stable")
        ordered = indices[order]
        group_of = np.searchsorted(self._starts, ordered, side="right") - 1
        bounds = np.flatnonzero(np.r_[True, group_of[1:] != group_of[:-1], True])
        for begin, end in zip(bounds[:-1], bounds[1:], strict=True):
            at = int(group_of[begin])
            out[order[begin:end]] = self._group(at)[ordered[begin:end] - self._groups[at][2]]
        return out


@dataclass(frozen=True)
class TreeRows:
    """The rows a fit reads: the columns, and each row's label, fold, group and fitting flag.

    ``features`` is a matrix of floats, rows by ``feature_names``: an array, or a
    :class:`ParquetFeatureSequence` over the export's files. Categorical columns hold
    codes. A group's rows are contiguous and share one fold.
    """

    features: Any
    labels: np.ndarray
    folds: np.ndarray
    groups: np.ndarray
    fitting: np.ndarray
    feature_names: tuple[str, ...]
    categorical: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        size = len(self.features)
        for name in ("labels", "folds", "groups", "fitting"):
            if np.asarray(getattr(self, name)).shape != (size,):
                raise ValueError(f"{name} holds no value per row of the {size} rows")
        if not set(self.categorical) <= set(self.feature_names):
            raise ValueError("a categorical column is not among the columns")
        groups = np.asarray(self.groups)
        starts = np.r_[True, groups[1:] != groups[:-1]] if size else np.zeros(0, bool)
        if np.unique(groups[starts]).size != int(starts.sum()):
            raise ValueError("a group's rows are not contiguous")
        folds = np.asarray(self.folds)
        if size and np.any(folds[1:][~starts[1:]] != folds[:-1][~starts[1:]]):
            raise ValueError("a group's rows lie in more than one fold")

    @property
    def size(self) -> int:
        return len(self.features)

    def group_sizes(self) -> np.ndarray:
        """The run length of every group, in row order."""
        groups = np.asarray(self.groups)
        starts = np.flatnonzero(np.r_[True, groups[1:] != groups[:-1]])
        return np.diff(np.r_[starts, groups.size]).astype(np.int64)

    def binned(self, objective: str) -> lgb.Dataset:
        """Every row binned once: the dataset each booster's rows are a subset of."""
        dataset = lgb.Dataset(
            self.features,
            label=np.asarray(self.labels, dtype=np.float64),
            group=self.group_sizes() if objective == "lambdarank" else None,
            feature_name=list(self.feature_names),
            categorical_feature=list(self.categorical),
            params=parameters(objective),
            free_raw_data=True,
        )
        return dataset.construct()


def predict_in_batches(
    booster: lgb.Booster, features: Any, rows: np.ndarray | None = None
) -> np.ndarray:
    """The booster's scores of ``rows`` (every row when None), read in batches."""
    index = np.arange(len(features), dtype=np.int64) if rows is None else np.asarray(rows)
    out = np.empty(index.size, dtype=np.float64)
    for start in range(0, index.size, PREDICT_BATCH):
        at = index[start : start + PREDICT_BATCH]
        matrix = np.asarray(features[at], dtype=np.float64)
        out[start : start + at.size] = np.asarray(booster.predict(matrix), dtype=np.float64)
    return out


@dataclass(frozen=True)
class HeldGroups:
    """A held fold's groups, as the NDCG of its scores reads them.

    Only the rows of groups with a positive are kept (``rows``, positions in the held
    fold), with each one's group among those (``group``, ascending), each group's first
    position (``starts``) and ideal DCG; a group without a positive reads NDCG 1, as
    LightGBM reads it, and counts in ``groups``.
    """

    rows: np.ndarray
    group: np.ndarray
    starts: np.ndarray
    labels: np.ndarray
    ideal: np.ndarray
    groups: int


def _discounts(size: int) -> np.ndarray:
    return 1.0 / np.log2(np.arange(size, dtype=np.float64) + 2.0)


def held_groups(labels: np.ndarray, groups: np.ndarray) -> HeldGroups:
    """The NDCG's view of a held fold's labels and contiguous groups."""
    labels = np.asarray(labels, dtype=np.float64)
    groups = np.asarray(groups)
    if groups.size == 0:
        empty = np.zeros(0, dtype=np.int64)
        return HeldGroups(empty, empty, empty, np.zeros(0), np.zeros(0), 0)
    first = np.flatnonzero(np.r_[True, groups[1:] != groups[:-1]])
    run = np.repeat(np.arange(first.size), np.diff(np.r_[first, groups.size]))
    positives = np.bincount(run, weights=labels, minlength=first.size)
    keep = positives[run] > 0
    rows = np.flatnonzero(keep)
    kept_groups = np.flatnonzero(positives > 0)
    group = np.searchsorted(kept_groups, run[rows])
    starts = np.flatnonzero(np.r_[True, group[1:] != group[:-1]]) if rows.size else rows
    discount = np.cumsum(_discounts(NDCG_DEPTH))
    ideal = discount[np.minimum(positives[kept_groups].astype(np.int64), NDCG_DEPTH) - 1]
    return HeldGroups(rows, group, starts, labels[rows], ideal, int(first.size))


def one_minus_ndcg(held: HeldGroups, scores: np.ndarray) -> float:
    """One minus the mean NDCG at :data:`NDCG_DEPTH` over the held fold's groups.

    Within a group the candidates are ranked by score, ties kept in row order (LightGBM's
    stable sort), and a group without a positive reads 1.
    """
    if held.groups == 0:
        return 0.0
    mine = np.asarray(scores, dtype=np.float64)[held.rows]
    order = np.lexsort((-mine, held.group))
    group = held.group[order]
    position = np.arange(order.size) - held.starts[group]
    within = position < NDCG_DEPTH
    discount = np.zeros(order.size, dtype=np.float64)
    discount[within] = _discounts(NDCG_DEPTH)[position[within]]
    dcg = np.bincount(group, weights=held.labels[order] * discount, minlength=held.ideal.size)
    ndcg = float(np.sum(dcg / held.ideal)) + float(held.groups - held.ideal.size)
    return 1.0 - ndcg / held.groups


@dataclass
class _InnerBooster:
    """One outer fold's booster on its inner rows, its inner fold held as a validation set."""

    booster: lgb.Booster
    loss: Any

    def grow(self) -> float:
        """One more round; the inner fold's loss after it, from the booster's own scores."""
        self.booster.update()
        found = self.booster.eval_valid(feval=self.loss)
        return float(found[0][2])


def _rows(folds: np.ndarray, which: Sequence[int]) -> np.ndarray:
    return np.flatnonzero(in_folds(folds, which))


def _stopped(round_: int, best_rounds: Sequence[int], pooled_best: int, patience: int) -> bool:
    return round_ - pooled_best >= patience and all(round_ - b >= patience for b in best_rounds)


@dataclass(frozen=True)
class _InnerModel:
    """A candidate on an outer fold's inner rows: its loss is read off the inner curve."""

    candidate: Candidate
    fold: int


class TreeProblem:
    """What :func:`nested_grid_selection` calls: the inner curves read, every other model trained.

    The selection reads the fitting rows by their positions among the fitting rows
    (``fitting`` maps them to rows); the inner rows of an outer fold are recognised by
    those positions, and a candidate on them is the curve's value at its rounds.
    """

    def __init__(
        self,
        rows: TreeRows,
        binned: lgb.Dataset,
        objective: str,
        grid: Sequence[GridPoint],
        layout: FoldLayout,
    ) -> None:
        self.rows, self.binned, self.objective = rows, binned, objective
        self.grid, self.layout = tuple(grid), layout
        self.fitting = np.flatnonzero(np.asarray(rows.fitting, dtype=bool))
        self.folds = np.asarray(rows.folds)[self.fitting]
        self.inner_rows = {f: _rows(self.folds, layout.inner_training(f)) for f in layout.all}
        self.curves: dict[int, np.ndarray] = {}
        self._last: tuple[np.ndarray | None, int | None] = (None, None)

    def subset(self, positions: np.ndarray) -> lgb.Dataset:
        """The binned rows at ``positions`` among the fitting rows."""
        return self.binned.subset(self.fitting[positions].tolist())

    def held_loss(self, positions: np.ndarray) -> Any:
        """The loss of the fitting rows at ``positions``, as LightGBM's validation hands them."""
        labels = np.asarray(self.rows.labels, dtype=np.float64)[self.fitting[positions]]
        if self.objective == "binary":

            def binary(scores: np.ndarray, _: lgb.Dataset) -> tuple[str, float, bool]:
                return "log_loss", log_loss(labels, scores), False

            return binary
        held = held_groups(labels, np.asarray(self.rows.groups)[self.fitting[positions]])

        def ranked(scores: np.ndarray, _: lgb.Dataset) -> tuple[str, float, bool]:
            return "one_minus_ndcg", one_minus_ndcg(held, scores), False

        return ranked

    def inner_curves(self, point: GridPoint, patience: int, maximum: int) -> np.ndarray:
        """One grid point's inner curves, per outer fold the loss on its inner fold per round."""
        growing: list[_InnerBooster] = []
        for outer in self.layout.all:
            held = _rows(self.folds, (self.layout.inner(outer),))
            booster = lgb.Booster(
                params=point.parameters(self.objective),
                train_set=self.subset(self.inner_rows[outer]),
            )
            booster.add_valid(self.subset(held), "inner")
            growing.append(_InnerBooster(booster, self.held_loss(held)))
        curves: list[list[float]] = [[] for _ in growing]
        least = [np.inf] * len(growing)
        best_rounds = [0] * len(growing)
        pooled_least, pooled_best = np.inf, 0
        for round_ in range(1, maximum + 1):
            for f, inner in enumerate(growing):
                loss = inner.grow()
                curves[f].append(loss)
                if loss < least[f]:
                    least[f], best_rounds[f] = loss, round_
            pooled = float(sum(curve[-1] for curve in curves))
            if pooled < pooled_least:
                pooled_least, pooled_best = pooled, round_
            if _stopped(round_, best_rounds, pooled_best, patience):
                break
        return np.asarray(curves, dtype=np.float64)

    def grow(
        self,
        patience: int,
        maximum: int,
        on_curve: Callable[[int, np.ndarray], None] | None = None,
    ) -> list[Candidate]:
        """Every grid point's inner curves, and the candidates they hold, in the declared order.

        ``on_curve``, when given, is called with each grid point's position and curves as
        soon as they are grown."""
        for point, at in enumerate(self.grid):
            self.curves[point] = self.inner_curves(at, patience, maximum)
            if on_curve is not None:
                on_curve(point, self.curves[point])
        return [
            Candidate(point, rounds)
            for point in range(len(self.grid))
            for rounds in range(1, self.curves[point].shape[1] + 1)
        ]

    def _inner_fold(self, positions: np.ndarray) -> int | None:
        if self._last[0] is positions:
            return self._last[1]
        found = next(
            (f for f, inner in self.inner_rows.items() if np.array_equal(inner, positions)), None
        )
        self._last = (positions, found)
        return found

    def fit(self, positions: np.ndarray, candidate: Candidate) -> lgb.Booster | _InnerModel:
        fold = self._inner_fold(positions)
        if fold is not None:
            return _InnerModel(candidate, fold)
        point = self.grid[candidate.point]
        return lgb.train(
            point.parameters(self.objective),
            self.subset(positions),
            num_boost_round=candidate.rounds,
        )

    def loss(self, model: lgb.Booster | _InnerModel, positions: np.ndarray) -> float:
        if isinstance(model, _InnerModel):
            curve = self.curves[model.candidate.point][model.fold]
            return float(curve[model.candidate.rounds - 1])
        scores = predict_in_batches(model, self.rows.features, self.fitting[positions])
        return float(self.held_loss(positions)(scores, self.binned)[1])

    @staticmethod
    def rescale(candidate: Candidate, factor: float) -> Candidate:
        return Candidate(candidate.point, rescaled_rounds(candidate.rounds, factor))


@dataclass(frozen=True)
class TreeSearch:
    """What a fit searches: the grid, and when a grid point's curves stop, after
    ``patience`` rounds without a new least value or at ``maximum`` rounds."""

    grid: tuple[GridPoint, ...] = GRID
    patience: int = PATIENCE
    maximum: int = MAXIMUM_ROUNDS


#: The search every fit of the platform makes (the module docstring).
SEARCH = TreeSearch()


@dataclass(frozen=True)
class TreeFit:
    """The nested fit: its objective, fold and full models, the grid, the inner curves,
    every row's out-of-fold score (NaN for a row outside the folds) and the search made."""

    objective: str
    nested: NestedFit[lgb.Booster]
    grid: tuple[GridPoint, ...]
    curves: dict[int, np.ndarray]
    out_of_fold: np.ndarray
    search: TreeSearch = SEARCH

    @property
    def full(self) -> lgb.Booster:
        return self.nested.full_model

    def describe(self, candidate: Candidate) -> dict[str, int]:
        """A candidate as the record names it: its leaves, minimum leaf and rounds."""
        return {**self.grid[candidate.point].document(), "rounds": candidate.rounds}

    def record(self) -> dict[str, Any]:
        """``S_f`` per fold, ``S*``, the rows, the rescaling and every curve, per grid point."""
        nested = self.nested
        return {
            "objective": self.objective,
            "grid": [point.document() for point in self.grid],
            "patience": self.search.patience,
            "maximum_rounds": self.search.maximum,
            "parameters": parameters(self.objective),
            "inner_loss": "log_loss" if self.objective == "binary" else "one_minus_ndcg",
            "ndcg_depth": NDCG_DEPTH if self.objective == "lambdarank" else None,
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
            "feature_importance": feature_importance(self.full),
            "inner_curves": {
                str(point): [[float(v) for v in curve] for curve in curves]
                for point, curves in sorted(self.curves.items())
            },
            "pooled_curves": {
                str(point): [float(v) for v in curves.sum(axis=0)]
                for point, curves in sorted(self.curves.items())
            },
        }


def _trained(nested: NestedFit[lgb.Booster | _InnerModel]) -> NestedFit[lgb.Booster]:
    kept = [fit.model for fit in nested.fold_fits] + [nested.full_model]
    if not all(isinstance(model, lgb.Booster) for model in kept):
        raise TypeError("a fold model or the full model is not a trained booster")
    return cast("NestedFit[lgb.Booster]", nested)


#: What a fit reports as it goes: a step's name and its fields (:func:`fit_trees`).
Progress = Callable[[str, dict[str, Any]], None]


def fit_steps(grid: Sequence[GridPoint], count: int) -> int:
    """The steps a fit reports: a curve per grid point, a model per outer fold, and the
    full model with every row scored out of fold."""
    return len(grid) + count + 1


class _Report:
    """A fit's steps, counted and handed to its ``progress`` (:func:`fit_trees`)."""

    def __init__(self, grid: tuple[GridPoint, ...], count: int, progress: Progress | None):
        self.grid, self.progress = grid, progress
        self.steps, self.done = fit_steps(grid, count), 0

    def _step(self, name: str, fields: dict[str, Any]) -> None:
        self.done += 1
        if self.progress is not None:
            self.progress(name, {**fields, "step": self.done, "steps": self.steps})

    def curve(self, point: int, curves: np.ndarray) -> None:
        """A grid point's curves have grown."""
        self._step(
            "curve", {"point": point, **self.grid[point].document(), "rounds": curves.shape[1]}
        )

    def fold(self, fit: FoldFit[lgb.Booster | _InnerModel]) -> None:
        """An outer fold's model is trained."""
        choice = cast("Candidate", fit.choice)
        fields = {"fold": fit.fold, **self.grid[choice.point].document(), "rounds": choice.rounds}
        self._step("fold", {**fields, "training_rows": fit.training_rows})


def fit_trees(
    rows: TreeRows,
    objective: str,
    count: int,
    search: TreeSearch = SEARCH,
    progress: Progress | None = None,
) -> TreeFit:
    """The nested fit of ``objective`` by ``search`` on the shared folds (the module docstring).

    ``progress``, when given, is called as each step ends: ``curve`` once per grid point
    (its position, leaves and minimum leaf, and the rounds its curves grew), then ``fold``
    once per outer fold (the fold, its choice and the rows its model trained on). Each call
    carries ``step`` and ``steps`` (:func:`fit_steps`); the last step, the full model and
    the out-of-fold scores, is the fit's return. It changes nothing the fit computes.

    Refused for an unknown objective, and when a fold holds no fitting row: its inner
    curves would be read on nothing, and its fold model would score no protein.
    """
    parameters(objective)
    layout = FoldLayout(count)
    folds = np.asarray(rows.folds)[np.asarray(rows.fitting, dtype=bool)]
    empty = [f for f in layout.all if not np.any(folds == f)]
    if empty:
        raise ValueError(
            f"folds {empty} hold no fitting row: nested selection reads every fold, as an "
            "inner fold and as an outer one"
        )
    grid = tuple(search.grid)
    report = _Report(grid, count, progress)
    problem = TreeProblem(rows, rows.binned(objective), objective, grid, layout)
    candidates = problem.grow(search.patience, search.maximum, report.curve)
    nested = _trained(
        nested_grid_selection(
            folds,
            candidates,
            GridProblem(fit=problem.fit, loss=problem.loss, rescale=problem.rescale),
            count=count,
            on_fold=report.fold,
        )
    )
    out = np.full(rows.size, np.nan, dtype=np.float64)
    every = np.asarray(rows.folds)
    for fit in nested.fold_fits:
        mine = np.flatnonzero(every == fit.fold)
        out[mine] = predict_in_batches(fit.model, rows.features, mine)
    return TreeFit(objective, nested, grid, problem.curves, out, search)


__all__ = [
    "BASE_PARAMETERS",
    "GRID",
    "LEARNING_RATE",
    "MAXIMUM_ROUNDS",
    "NDCG_DEPTH",
    "OBJECTIVES",
    "OBJECTIVE_PARAMETERS",
    "PATIENCE",
    "SEARCH",
    "GridPoint",
    "HeldGroups",
    "ParquetFeatureSequence",
    "Progress",
    "TreeFit",
    "TreeProblem",
    "TreeRows",
    "TreeSearch",
    "fit_steps",
    "fit_trees",
    "held_groups",
    "one_minus_ndcg",
    "parameters",
    "predict_in_batches",
]
