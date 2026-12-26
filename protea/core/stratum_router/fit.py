"""The router fitted over the members' calibrated probabilities, out of fold.

The mixture mixes: its score is ``sum_m w[S(p, a), m] * c_m(p, t)``, one weight vector per
stratum, applied to every row of that stratum alike. The router does not mix. It reads the
whole vector ``c(p, t)`` of a row and answers with a probability, so two rows of the same
stratum can be answered from different members.

Why a second mechanism rather than a third ``weighting``: the mixture's weightings
(``simplex``, ``one_member_per_stratum``) both produce weights per stratum, and the apply
multiplies by them. A router produces no weights, so it cannot be expressed in that contract,
and pretending otherwise would have made the apply lie about what it did.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np


class RouterUnfittable(ValueError):
    """The rows cannot carry a router: no mass, one class only, or a fold with no rows."""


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


@dataclass(frozen=True)
class RouterShape:
    """What the router is trained on and how hard it is allowed to try.

    The defaults are the values the measurement of 2026-12-26 used, and they are here as
    named fields rather than constants in the code so a fit can state what it chose and a
    later fit can choose otherwise without an edit.
    """

    rounds: int = 200
    learning_rate: float = 0.08
    leaves: int = 63
    minimum_rows_per_leaf: int = 200
    feature_fraction: float = 0.9
    bagging_fraction: float = 0.8
    seed: int = 20261226
    threads: int = 8

    def parameters(self) -> dict[str, Any]:
        return {
            "objective": "binary",
            "learning_rate": self.learning_rate,
            "num_leaves": self.leaves,
            "min_data_in_leaf": self.minimum_rows_per_leaf,
            "feature_fraction": self.feature_fraction,
            "bagging_fraction": self.bagging_fraction,
            "bagging_freq": 1,
            "verbose": -1,
            "num_threads": self.threads,
            "seed": self.seed,
        }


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


@dataclass(frozen=True)
class RouterFit:
    """One model per fold and the record of what was fitted.

    ``models`` is keyed by the fold it did NOT see, so scoring a row of fold ``f`` with
    ``models[f]`` is out of fold by construction and cannot be got wrong by indexing. Those
    models exist to make the out-of-fold image a threshold can be declared on, and nothing else.

    ``full`` is the model over every fitting row, and it is the one an apply reads: a window the
    fit never saw has no fold, so none of the out-of-fold models is the right one for its rows,
    and holding a fifth of the fitting rows out of a deployed model would spend rows for no
    reading.
    """

    members: tuple[str, ...]
    shape: RouterShape
    models: dict[int, Any] = field(repr=False, default_factory=dict)
    rows_trained_per_fold: dict[int, int] = field(default_factory=dict)
    full: Any = field(repr=False, default=None)
    rows_in_full: int = 0

    def scores(self, probabilities: np.ndarray) -> np.ndarray:
        """Every row scored by the model over every fitting row: what an apply reads."""
        if self.full is None:
            raise RouterUnfittable("this fit carries no model over every row")
        return np.asarray(self.full.predict(features(probabilities)), dtype=np.float64)

    def out_of_fold(self, probabilities: np.ndarray, folds: np.ndarray) -> np.ndarray:
        """Every row scored by the model that did not see its fold.

        A row whose fold carries no model is REFUSED, not scored 0. The fit builds a model for
        every fold its rows fall in, so a fold without one means the rows asked about are not the
        rows fitted; filling it with a constant would put a fabricated fifth of the image into the
        registered out-of-fold artifact and into the threshold declared from it.
        """
        columns = features(probabilities)
        scores = np.full(len(folds), np.nan, dtype=np.float64)
        for fold, model in self.models.items():
            mine = folds == fold
            if mine.any():
                scores[mine] = model.predict(columns[mine])
        missing = np.isnan(scores)
        if missing.any():
            absent = sorted({int(f) for f in np.asarray(folds)[missing]})
            raise RouterUnfittable(
                f"folds {absent} carry no model, so {int(missing.sum())} row(s) have no "
                f"out-of-fold score; this fit holds models for {sorted(self.models)}"
            )
        return scores

    def record(self) -> dict[str, Any]:
        return {
            "members": list(self.members),
            "columns": list(column_names(self.members)),
            "folds": sorted(self.models),
            "rows_trained_per_fold": {
                str(k): v for k, v in sorted(self.rows_trained_per_fold.items())
            },
            "rows_in_full": self.rows_in_full,
            "shape": {
                "rounds": self.shape.rounds,
                "learning_rate": self.shape.learning_rate,
                "leaves": self.shape.leaves,
                "minimum_rows_per_leaf": self.shape.minimum_rows_per_leaf,
                "feature_fraction": self.shape.feature_fraction,
                "bagging_fraction": self.shape.bagging_fraction,
                "seed": self.shape.seed,
            },
        }


def fit_router(
    members: tuple[str, ...],
    probabilities: np.ndarray,
    labels: np.ndarray,
    mass: np.ndarray,
    folds: np.ndarray,
    *,
    shape: RouterShape | None = None,
) -> RouterFit:
    """A model per fold, each fitted on the other folds' rows.

    The target is the LABEL, weighted by the row's information accretion, and not which
    member happens to be best on the row. That is a measurement and not a preference: of the
    rules read on 2026-12-26, the one that identified the best member most often (24.5 % of
    rows against the best single member's 8.4 %) scored the worst of all, 0.2140 against
    0.4189, because a wrong pick toward a member that emits almost nothing destroys recall
    while a wrong pick toward the strongest member is usually only slightly wrong. A router
    aimed at the member is aimed at the wrong thing.

    Rows of no mass are dropped: the evaluator's estimator reads nothing of them, so they can
    only teach the router to spend effort where no score follows.
    """
    shape = shape or RouterShape()
    rows = _rows_that_can_teach(members, probabilities, labels, mass, folds)
    # The columns are named in the model itself, so a stored model describes what it reads and
    # an apply can refuse one whose columns are not this fit's members in this fit's order.
    named = list(column_names(tuple(members)))
    models: dict[int, Any] = {}
    counts: dict[int, int] = {}
    for fold in sorted(int(x) for x in np.unique(rows.folds)):
        elsewhere = rows.folds != fold
        if not elsewhere.any():
            raise RouterUnfittable(f"fold {fold} is the only fold, so nothing is out of fold")
        if len(np.unique(rows.labels[elsewhere])) < 2:
            raise RouterUnfittable(f"the rows outside fold {fold} are of one class only")
        models[fold] = _trained(shape, named, rows, elsewhere)
        counts[fold] = int(elsewhere.sum())  # the rows it TRAINED on, not the fold's own
    full = _trained(shape, named, rows, None)
    return RouterFit(tuple(members), shape, models, counts, full, int(len(rows.labels)))


@dataclass(frozen=True)
class _Teaching:
    """The rows a router can learn from: those carrying information accretion, and nothing else."""

    columns: np.ndarray
    labels: np.ndarray
    mass: np.ndarray
    folds: np.ndarray


def _rows_that_can_teach(
    members: tuple[str, ...],
    probabilities: np.ndarray,
    labels: np.ndarray,
    mass: np.ndarray,
    folds: np.ndarray,
) -> _Teaching:
    """The fit's rows, checked, with the massless ones dropped."""
    if len(members) != probabilities.shape[1]:
        raise RouterUnfittable(
            f"{len(members)} members against {probabilities.shape[1]} probability columns"
        )
    carries = np.asarray(mass, dtype=np.float64) > 0
    if not carries.any():
        raise RouterUnfittable("no row carries information accretion")
    kept = _Teaching(
        features(probabilities)[carries],
        np.asarray(labels)[carries],
        np.asarray(mass, dtype=np.float64)[carries],
        np.asarray(folds)[carries],
    )
    if len(np.unique(kept.labels)) < 2:
        raise RouterUnfittable("the rows carrying mass are of one class only")
    return kept


def _trained(
    shape: RouterShape, named: list[str], rows: _Teaching, taken: np.ndarray | None
) -> Any:
    """One booster over ``taken`` rows, or over every row when ``taken`` is None."""
    import lightgbm as lgb

    pick = slice(None) if taken is None else taken
    return lgb.train(
        shape.parameters(),
        lgb.Dataset(
            rows.columns[pick],
            label=rows.labels[pick],
            weight=rows.mass[pick],
            feature_name=named,
        ),
        num_boost_round=shape.rounds,
    )
