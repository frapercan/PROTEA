"""Fit the stratum mixture: weights on the simplex per stratum, shrunk and pruned in inner folds.

The score of a (protein, term) is ``s = sum_m w[S, m] * c_m``: ``c_m`` member ``m``'s
calibrated, restored probability (0 when the member wrote no row) and ``w[S]`` the
weights of the row's stratum ``S`` (:mod:`protea.core.stratum_mixture.table`), on the
simplex. The weights minimise the information-accretion weighted cross-entropy of the
mixed score over the stratum's fitting rows, ``-sum_i a_i (y_i log p_i + (1 - y_i)
log(1 - p_i))`` with ``a_i`` the information accretion of the row's term on its window and
``p_i`` the mixed score kept off 0 and 1 by :data:`EPSILON`: smooth and proper, while the
weighted F is read on the image and never fitted.

A stratum's weights are pulled toward its parent's: the loss plus ``k |w - w_parent|^2``,
the strength ``k`` one of :data:`STRENGTHS`, from inheriting the parent's weights to no
pull at all. A child is kept only when it lowers the inner-fold loss against inheriting
its parent's weights; the strata are decided top down, so a child is pulled toward, and
compared with, the weights its parent ends with. No row count, number of strata or top-k
is set by hand: the inner folds set the depth.

Nested in the outer folds of the shared assignment
(:mod:`protea.core.calibration.nested`'s layout): for each outer fold ``f``, every
strength is fitted on the folds other than ``f`` and its inner fold ``g(f) = (f + 1) mod
count`` with the children decided on ``g(f)``, and ``S_f`` is the strength of least
``g(f)`` loss with the children it kept (ties to the stronger pull, the declared order);
the fold model is the tree refitted on every fold but ``f`` with ``S_f``. The full table
takes the strength of least loss pooled over the five ``g(f)``, and keeps a child when its
gain pooled over them at that strength is positive. A row of fold ``f`` is scored by the
fold model of ``f``, so its out-of-fold score reads no label of its fold. Other proteins'
inputs come from member models that saw this one, the second-order dependence of
stacking that the ladder records as its approximation.

The one-member-per-stratum selector is the same fit with one-hot weights: each stratum
takes the member of least loss alone, with the same pruning; it has no strength. It is a
diagnostic read on the fitting windows only.

Pure: numpy and scipy only, so a cluster stage or the image runs it from the same file.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy.optimize import minimize

from protea.core.calibration.nested import FoldLayout
from protea.core.stratum_mixture.table import (
    MixtureTable,
    StratumTree,
    TableNode,
    render_strength,
)

#: The weightings: weights on the simplex, or one member per stratum (the selector).
SIMPLEX = "simplex"
ONE_MEMBER_PER_STRATUM = "one_member_per_stratum"
WEIGHTINGS: tuple[str, ...] = (SIMPLEX, ONE_MEMBER_PER_STRATUM)
#: The strengths of the pull toward the parent, strongest first so a tie keeps the
#: simpler table: inheriting the parent's weights, then decades down to no pull.
STRENGTHS: tuple[float, ...] = (math.inf, *(10.0**e for e in range(8, -1, -1)), 0.0)
#: How far the mixed score is kept from 0 and 1 inside the loss.
EPSILON = 1e-6
#: The solver's tolerance on the loss per unit of mass, and its iteration bound.
_TOLERANCE = 1e-12
_ITERATIONS = 500


class MixtureUnfittable(ValueError):
    """Inputs a mixture cannot be fitted on."""


def mix(probabilities: np.ndarray, weights: np.ndarray) -> np.ndarray:
    """``sum_m w_m c_m`` per row, ``weights`` one vector or one row per row, in [0, 1].

    The members are added in their column order, so the sum is the same wherever it runs.
    """
    c = np.asarray(probabilities, dtype=np.float64)
    w = np.asarray(weights, dtype=np.float64)
    out = np.zeros(c.shape[0], dtype=np.float64)
    for m in range(c.shape[1]):
        out += c[:, m] * (w[m] if w.ndim == 1 else w[:, m])
    return np.clip(out, 0.0, 1.0)


def _probability(mixed: np.ndarray) -> np.ndarray:
    return EPSILON + (1.0 - 2.0 * EPSILON) * mixed


def loss(c: np.ndarray, y: np.ndarray, a: np.ndarray, weights: np.ndarray) -> float:
    """The information-accretion weighted cross-entropy of the mixed score over the rows."""
    if c.shape[0] == 0:
        return 0.0
    p = _probability(mix(c, weights))
    return float(-np.sum(a * (y * np.log(p) + (1.0 - y) * np.log1p(-p))))


def _objective(
    w: np.ndarray,
    rows: tuple[np.ndarray, np.ndarray, np.ndarray],
    total: float,
    target: np.ndarray,
    strength: float,
) -> tuple[float, np.ndarray]:
    """The penalised loss per unit of mass and its gradient."""
    c, y, a = rows
    p = _probability(mix(c, w))
    value = -np.sum(a * (y * np.log(p) + (1.0 - y) * np.log1p(-p)))
    residual = -a * (y / p - (1.0 - y) / (1.0 - p)) * (1.0 - 2.0 * EPSILON)
    gradient = np.array([np.sum(c[:, m] * residual) for m in range(c.shape[1])])
    if strength > 0.0:
        gap = w - target
        value += strength * float(np.sum(gap * gap))
        gradient = gradient + 2.0 * strength * gap
    return float(value) / total, gradient / total


def one_hot(index: int, width: int) -> np.ndarray:
    out = np.zeros(width, dtype=np.float64)
    out[index] = 1.0
    return out


def solve_weights(
    rows: tuple[np.ndarray, np.ndarray, np.ndarray],
    target: np.ndarray,
    strength: float,
    weighting: str,
) -> np.ndarray:
    """One stratum's weights over its training rows ``(c, y, a)``, pulled toward ``target``.

    Rows of no mass, or an infinite pull, leave the target's weights. The selector takes
    the member of least loss alone (the first in column order on a tie).
    """
    c, y, a = rows
    width = int(target.shape[0])
    total = float(np.sum(a))
    if total <= 0.0 or math.isinf(strength):
        return target.copy()
    if weighting == ONE_MEMBER_PER_STRATUM:
        losses = [loss(c, y, a, one_hot(m, width)) for m in range(width)]
        return one_hot(int(np.argmin(losses)), width)
    if width == 1:
        return np.ones(1, dtype=np.float64)
    found = minimize(
        _objective,
        target.copy(),
        args=(rows, total, target, strength),
        jac=True,
        method="SLSQP",
        bounds=[(0.0, 1.0)] * width,
        constraints=(
            {
                "type": "eq",
                "fun": lambda w: float(np.sum(w) - 1.0),
                "jac": lambda w: np.ones_like(w),
            },
        ),
        options={"ftol": _TOLERANCE, "maxiter": _ITERATIONS},
    )
    weights = np.clip(np.asarray(found.x, dtype=np.float64), 0.0, None)
    norm = float(np.sum(weights))
    return weights / norm if norm > 0.0 else target.copy()


@dataclass(frozen=True)
class FitRows:
    """The fitting rows merged: one per distinct (leaf, fold, label, probabilities).

    Sorted by leaf, then fold, so a node's rows are one span (``starts`` holds each
    leaf's first merged row and the end); ``mass`` sums the merged rows' information
    accretion. Rows of no mass are left out: the loss reads nothing of them.
    """

    leaves: np.ndarray
    folds: np.ndarray
    labels: np.ndarray
    probabilities: np.ndarray
    mass: np.ndarray
    starts: np.ndarray

    def span(self, tree: StratumTree, node: int) -> slice:
        return slice(
            int(self.starts[tree.first_leaf[node]]), int(self.starts[tree.last_leaf[node]])
        )

    def take(self, where: slice, folds: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """The rows of a span whose fold is one of ``folds``, as ``(c, y, a)``."""
        mine = np.isin(self.folds[where], folds)
        return (
            self.probabilities[where][mine],
            self.labels[where][mine],
            self.mass[where][mine],
        )


def merged_rows(
    leaves: np.ndarray,
    folds: np.ndarray,
    labels: np.ndarray,
    probabilities: np.ndarray,
    mass: np.ndarray,
    leaf_count: int,
) -> FitRows:
    """The fitting rows of positive mass, merged per distinct (leaf, fold, label, probabilities)."""
    keep = np.asarray(mass, dtype=np.float64) > 0.0
    c = np.asarray(probabilities, dtype=np.float64)[keep]
    keys = np.column_stack(
        (
            np.asarray(leaves, dtype=np.float64)[keep],
            np.asarray(folds, dtype=np.float64)[keep],
            np.asarray(labels, dtype=np.float64)[keep],
            c,
        )
    )
    if keys.shape[0] == 0:
        width = c.shape[1] if c.ndim == 2 else 0
        empty = np.zeros(0, dtype=np.float64)
        return FitRows(
            empty.astype(np.int64),
            empty.astype(np.int64),
            empty,
            np.zeros((0, width)),
            empty,
            np.zeros(leaf_count + 1, dtype=np.int64),
        )
    distinct, inverse = np.unique(keys, axis=0, return_inverse=True)
    inverse = np.asarray(inverse).reshape(-1)
    merged = np.bincount(
        inverse, weights=np.asarray(mass, np.float64)[keep], minlength=len(distinct)
    )
    leaf = distinct[:, 0].astype(np.int64)
    return FitRows(
        leaves=leaf,
        folds=distinct[:, 1].astype(np.int64),
        labels=distinct[:, 2].copy(),
        probabilities=np.ascontiguousarray(distinct[:, 3:]),
        mass=merged,
        starts=np.searchsorted(leaf, np.arange(leaf_count + 1), side="left").astype(np.int64),
    )


@dataclass(frozen=True)
class TreeWeights:
    """One pass over the tree: each node's weights, whether it was kept, and its gain.

    ``gain`` is the parent's loss minus the node's own on the validation fold (0 where
    the pass had none, or the node has no validation row).
    """

    effective: np.ndarray
    kept: np.ndarray
    gain: np.ndarray


@dataclass(frozen=True)
class Pull:
    """How a pass fits each stratum: the strength of the pull toward the parent, the weighting."""

    strength: float
    weighting: str


def tree_pass(
    rows: FitRows,
    tree: StratumTree,
    training: Sequence[int],
    pull: Pull,
    *,
    validation: int | None = None,
    keep: np.ndarray | None = None,
) -> TreeWeights:
    """The tree fitted top down on the ``training`` folds under ``pull``.

    A child is kept when ``keep`` says so, or, with a ``validation`` fold instead, when
    its own weights lower that fold's loss against its parent's. The root is always kept.
    """
    width = rows.probabilities.shape[1]
    effective = np.zeros((tree.size, width), dtype=np.float64)
    kept = np.zeros(tree.size, dtype=bool)
    gain = np.zeros(tree.size, dtype=np.float64)
    train = np.asarray(list(training), dtype=np.int64)
    valid = None if validation is None else np.asarray([validation], dtype=np.int64)
    for node in range(tree.size):
        span = rows.span(tree, node)
        parent = int(tree.parents[node])
        target = effective[parent] if parent >= 0 else np.full(width, 1.0 / width)
        strength = pull.strength if parent >= 0 else 0.0
        own = solve_weights(rows.take(span, train), target, strength, pull.weighting)
        if parent < 0:
            kept[node] = True
        elif keep is not None:
            kept[node] = bool(keep[node])
        elif valid is not None:
            c, y, a = rows.take(span, valid)
            if c.shape[0]:
                gain[node] = loss(c, y, a, target) - loss(c, y, a, own)
                kept[node] = gain[node] > 0.0
        effective[node] = own if kept[node] else target
    return TreeWeights(effective, kept, gain)


def fold_loss(rows: FitRows, tree: StratumTree, effective: np.ndarray, fold: int) -> float:
    """The loss of a tree's leaves' weights on one fold's rows."""
    mine = rows.folds == fold
    if not mine.any():
        return 0.0
    weights = effective[tree.leaves[rows.leaves[mine]]]
    p = _probability(mix(rows.probabilities[mine], weights))
    y, a = rows.labels[mine], rows.mass[mine]
    return float(-np.sum(a * (y * np.log(p) + (1.0 - y) * np.log1p(-p))))


@dataclass(frozen=True)
class FoldChoice:
    """One outer fold: its strength, the children it kept, and the curve it was chosen on."""

    fold: int
    strength: float
    kept: np.ndarray
    curve: tuple[float, ...]
    model: np.ndarray
    training_folds: tuple[int, ...]


@dataclass(frozen=True)
class MixtureInputs:
    """Every scoring row of the fitting windows: the members' probabilities and the targets.

    ``paths`` are the distinct leaf paths and ``path_of_row`` each row's; ``fitting`` marks
    the rows the loss reads, ``mass`` the information accretion of each row's term.
    """

    members: tuple[str, ...]
    probabilities: np.ndarray
    paths: Sequence[Sequence[str]]
    path_of_row: np.ndarray
    labels: np.ndarray
    fitting: np.ndarray
    mass: np.ndarray
    folds: np.ndarray


@dataclass(frozen=True)
class MixtureFit:
    """The fold models, the full table, and the record of every choice."""

    members: tuple[str, ...]
    weighting: str
    tree: StratumTree
    leaf_of_path: np.ndarray
    folds: tuple[FoldChoice, ...]
    strength: float
    pooled_curve: tuple[float, ...]
    pooled_gain: np.ndarray
    kept: np.ndarray
    weights: np.ndarray
    node_rows: np.ndarray
    node_mass: np.ndarray

    def out_of_fold(
        self, path_of_row: np.ndarray, folds: np.ndarray, probabilities: np.ndarray
    ) -> np.ndarray:
        """Each row mixed by the fold model of its own fold."""
        leaves = self.tree.leaves[self.leaf_of_path[np.asarray(path_of_row)]]
        folds = np.asarray(folds)
        out = np.full(folds.shape[0], np.nan, dtype=np.float64)
        for choice in self.folds:
            mine = np.flatnonzero(folds == choice.fold)
            if mine.size:
                out[mine] = mix(probabilities[mine], choice.model[leaves[mine]])
        if np.isnan(out).any():
            raise MixtureUnfittable("a row's fold is outside the assignment's folds")
        return out

    def weights_levels(self) -> np.ndarray:
        """The level each node's weights come from: its own when kept, else its parent's."""
        out = np.zeros(self.tree.size, dtype=np.int64)
        for node in range(self.tree.size):
            parent = int(self.tree.parents[node])
            out[node] = self.tree.levels[node] if self.kept[node] or parent < 0 else out[parent]
        return out

    def table(self) -> MixtureTable:
        """The full table, every node with its weights, decision and record."""
        levels = self.weights_levels()
        nodes = tuple(
            TableNode(
                key=self.tree.keys[node],
                kept=bool(self.kept[node]),
                weights_level=int(levels[node]),
                weights=tuple(float(w) for w in self.weights[node]),
                rows=int(self.node_rows[node]),
                mass=float(self.node_mass[node]),
                inner_loss_gain=None
                if self.tree.parents[node] < 0
                else float(self.pooled_gain[node]),
            )
            for node in range(self.tree.size)
        )
        return MixtureTable(self.members, self.weighting, self.strength, nodes)

    def record(self) -> dict[str, Any]:
        """``S_f`` per fold, ``S*``, the curves and how many strata each choice kept."""
        children = self.tree.parents >= 0
        return {
            "strengths": [render_strength(s) for s in candidate_strengths(self.weighting)],
            "outer_folds": [
                {
                    "fold": choice.fold,
                    "strength": render_strength(choice.strength),
                    "kept_strata": int((choice.kept & children).sum()),
                    "training_folds": list(choice.training_folds),
                    "inner_curve": list(choice.curve),
                }
                for choice in self.folds
            ],
            "full": {
                "strength": render_strength(self.strength),
                "pooled_curve": list(self.pooled_curve),
                "kept_strata": int((self.kept & children).sum()),
                "strata": int(children.sum()),
            },
        }


def candidate_strengths(weighting: str) -> tuple[float, ...]:
    """The strengths a weighting chooses among: the selector has none to choose."""
    if weighting not in WEIGHTINGS:
        raise MixtureUnfittable(f"{weighting!r} is not a weighting {list(WEIGHTINGS)}")
    return STRENGTHS if weighting == SIMPLEX else (0.0,)


def _per_node(tree: StratumTree, per_leaf: np.ndarray) -> np.ndarray:
    """A per-leaf quantity summed over each node's leaves."""
    cumulative = np.concatenate(([0.0], np.cumsum(per_leaf, dtype=np.float64)))
    return cumulative[tree.last_leaf] - cumulative[tree.first_leaf]


def choose_for_fold(
    rows: FitRows, tree: StratumTree, layout: FoldLayout, outer: int, pulls: Sequence[Pull]
) -> tuple[FoldChoice, np.ndarray, list[np.ndarray]]:
    """``S_f`` of one outer fold, read on its inner fold, and the fold model refitted with it.

    Returns the choice, the inner curve over ``pulls`` and each pull's gains per node.
    """
    inner = layout.inner(outer)
    passes = [
        tree_pass(rows, tree, layout.inner_training(outer), pull, validation=inner)
        for pull in pulls
    ]
    curve = np.array([fold_loss(rows, tree, p.effective, inner) for p in passes])
    best = int(np.argmin(curve))
    training = layout.outer_training(outer)
    model = tree_pass(rows, tree, training, pulls[best], keep=passes[best].kept)
    choice = FoldChoice(
        fold=outer,
        strength=pulls[best].strength,
        kept=passes[best].kept,
        curve=tuple(float(v) for v in curve),
        model=model.effective,
        training_folds=training,
    )
    return choice, curve, [p.gain for p in passes]


def _fitting_rows(
    inputs: MixtureInputs, tree: StratumTree
) -> tuple[FitRows, np.ndarray, np.ndarray]:
    """The merged fitting rows, and each leaf's fitting rows and mass."""
    leaf_of_row = tree.leaf_index(inputs.paths)[np.asarray(inputs.path_of_row)]
    fitting = np.asarray(inputs.fitting, dtype=bool)
    mass = np.where(fitting, np.asarray(inputs.mass, dtype=np.float64), 0.0)
    leaves = len(tree.leaves)
    rows = merged_rows(leaf_of_row, inputs.folds, inputs.labels, inputs.probabilities, mass, leaves)
    if rows.mass.size == 0:
        raise MixtureUnfittable("no fitting row carries information accretion")
    per_leaf_rows = np.bincount(leaf_of_row[fitting], minlength=leaves).astype(np.float64)
    return rows, per_leaf_rows, np.bincount(leaf_of_row, weights=mass, minlength=leaves)


def fit_mixture(inputs: MixtureInputs, *, count: int, weighting: str = SIMPLEX) -> MixtureFit:
    """The mixture fitted nested in the outer folds, and its full table."""
    pulls = [Pull(strength, weighting) for strength in candidate_strengths(weighting)]
    if len(inputs.members) < 1 or inputs.probabilities.shape[1] != len(inputs.members):
        raise MixtureUnfittable("the probabilities hold one column per member")
    layout = FoldLayout(count)
    tree = StratumTree.over(inputs.paths)
    rows, per_leaf_rows, per_leaf_mass = _fitting_rows(inputs, tree)
    found = [choose_for_fold(rows, tree, layout, outer, pulls) for outer in layout.all]
    pooled = np.sum([curve for _, curve, _ in found], axis=0)
    best = int(np.argmin(pooled))
    pooled_gain = np.sum([gains[best] for _, _, gains in found], axis=0)
    keep = pooled_gain > 0.0
    keep[tree.parents < 0] = True
    full = tree_pass(rows, tree, layout.all, pulls[best], keep=keep)
    return MixtureFit(
        members=tuple(inputs.members),
        weighting=weighting,
        tree=tree,
        leaf_of_path=tree.leaf_index(inputs.paths),
        folds=tuple(choice for choice, _, _ in found),
        strength=pulls[best].strength,
        pooled_curve=tuple(float(v) for v in pooled),
        pooled_gain=pooled_gain,
        kept=full.kept,
        weights=full.effective,
        node_rows=_per_node(tree, per_leaf_rows).astype(np.int64),
        node_mass=_per_node(tree, per_leaf_mass),
    )


__all__ = [
    "EPSILON",
    "ONE_MEMBER_PER_STRATUM",
    "SIMPLEX",
    "STRENGTHS",
    "WEIGHTINGS",
    "FitRows",
    "FoldChoice",
    "MixtureFit",
    "MixtureInputs",
    "MixtureUnfittable",
    "Pull",
    "TreeWeights",
    "candidate_strengths",
    "choose_for_fold",
    "fit_mixture",
    "fold_loss",
    "loss",
    "merged_rows",
    "mix",
    "one_hot",
    "solve_weights",
    "tree_pass",
]
