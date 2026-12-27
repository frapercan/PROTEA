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

from protea.core.stratum_router.columns import column_names, features
from protea.core.stratum_router.refusal import RouterUnfittable


@dataclass(frozen=True)
class RouterShape:
    """What the router is trained on and how hard it is allowed to try.

    The defaults of the fitting parameters are the values the measurement of 2026-12-26
    used, and they are here as named fields rather than constants in the code so a fit can
    state what it chose and a later fit can choose otherwise without an edit. The two
    reproducibility flags are fields for the same reason, and they are the one exception to
    that sentence: the measurement was read before they were set, as the package's own
    docstring says.
    """

    rounds: int = 200
    learning_rate: float = 0.08
    leaves: int = 63
    minimum_rows_per_leaf: int = 200
    feature_fraction: float = 0.9
    bagging_fraction: float = 0.8
    seed: int = 20261226
    threads: int = 8
    deterministic: bool = True
    force_col_wise: bool = True

    def parameters(self) -> dict[str, Any]:
        """What LightGBM is told, including the two flags that keep the fit reproducible.

        ``deterministic`` and ``force_col_wise`` are set because the fit runs on several
        threads, and without them LightGBM's histogram construction varies with the order
        the threads finish, so two fits of the same rows with the same seed need not give
        the same booster. The weights document names every booster by its sha256 and a
        routed row's explanation is read through the booster that digest names, so a fit
        that cannot be reproduced from the same rows leaves an explanation nothing can
        reproduce either.

        Both flags and ``threads`` are reported by ``record`` beside the fitting parameters,
        because LightGBM writes its whole parameter block into the model text and a stored
        booster is named by that text's own sha256: were the three of them left out of the
        document, two fits whose shape blocks read alike would name boosters of different
        digests with nothing recorded to say what moved them.
        """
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
            "deterministic": self.deterministic,
            "force_col_wise": self.force_col_wise,
        }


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
                "threads": self.shape.threads,
                "deterministic": self.shape.deterministic,
                "force_col_wise": self.shape.force_col_wise,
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
