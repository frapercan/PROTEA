"""The nested fit of a supervised head: the choice from labels nested in the shared folds.

A head's one choice from labels, 10a's penalty or 10b's epochs, is made by nested
selection (:func:`protea.core.calibration.nested.nested_grid_selection`, the module every
fit of the ladder reuses, run here from the same file on the cluster). For each outer
fold ``f``, with inner fold ``g(f) = (f + 1) mod count``:

1. ``S_f``: each candidate is trained on the folds other than ``f`` and ``g(f)`` and its
   loss read on ``g(f)`` (the per-label mean binary cross-entropy,
   :func:`selection_loss`); ``S_f`` is the candidate of least loss, ties to the declared
   order (the grid's order, fewer epochs first);
2. the fold model ``M_f``, trained on every fold but ``f`` with ``S_f`` (epochs are not
   rescaled);

and the full model, trained on every fold with ``S*``, the candidate of least pooled loss
(the sum over ``f`` of the inner losses).

**10a** trains one model per grid point and outer fold (:class:`LogisticProblem`). The
inner losses of the grid are grown first; when a pick (``S*`` or any ``S_f``) falls on an
edge of the grid, the grid gains one decade on that side, once, the new points' inner
losses are grown, and the selection runs on the extended grid (the record says which
sides were extended and whether a pick still lies on an edge).

**10b** trains one model per outer fold to the epoch bound on the inner training folds,
reading the loss of ``g(f)`` after every epoch: the inner curve
(:class:`PerceptronProblem`). A candidate is a number of epochs, and its inner loss is
the curve's value there, because a training of ``e`` epochs is the first ``e`` epochs of
that run (the same seed, the same order of minibatches).

Every model is trained from the same seed (:data:`~protea.core.heads.definitions.SEED`).
Only the five fold models and the full model are kept; the inner models are read for
their losses and dropped. torch and numpy.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import torch
import torch.nn.functional as functional
from torch import nn

from protea.core.calibration.nested import (
    FoldLayout,
    GridProblem,
    NestedFit,
    in_folds,
    nested_grid_selection,
)
from protea.core.heads import definitions as d
from protea.core.heads.files import TrainingSet
from protea.core.heads.networks import MultilayerPerceptron, PerTermLogistic


class HeadFitRefused(ValueError):
    """A fit that cannot be made from these rows, with the reason."""


@dataclass(frozen=True)
class HeadData:
    """A training set on the device: the vectors, the positives and the labelled aspects.

    ``positives`` is one row per member and one column per term; ``labelled`` one row per
    member and one column per aspect; ``term_aspect`` the aspect of each term, as a column
    of ``labelled``.
    """

    vectors: torch.Tensor
    positives: torch.Tensor
    labelled: torch.Tensor
    term_aspect: torch.Tensor
    folds: np.ndarray
    device: torch.device

    @classmethod
    def of(cls, training: TrainingSet, vectors: np.ndarray, device: str | torch.device) -> HeadData:
        """The training set and the members' vectors (in member order) on ``device``."""
        where = torch.device(device)
        if vectors.shape[0] != training.members:
            raise HeadFitRefused(f"{vectors.shape[0]} vectors for {training.members} members")
        positives = torch.zeros(
            (training.members, len(training.terms)), dtype=torch.bool, device=where
        )
        if training.positive_rows.size:
            positives[
                torch.from_numpy(training.positive_rows).to(where),
                torch.from_numpy(training.positive_columns).to(where),
            ] = True
        position = {aspect: k for k, aspect in enumerate(d.ASPECTS)}
        term_aspect = torch.tensor(
            [position[a] for a in training.aspects], dtype=torch.int64, device=where
        )
        return cls(
            vectors=torch.from_numpy(np.asarray(vectors, dtype=np.float32)).to(where),
            positives=positives,
            labelled=torch.from_numpy(training.labelled).to(where),
            term_aspect=term_aspect,
            folds=np.asarray(training.folds, dtype=np.int64),
            device=where,
        )

    @property
    def dimension(self) -> int:
        return int(self.vectors.shape[1])

    @property
    def terms(self) -> int:
        return int(self.positives.shape[1])

    def mask(self, rows: torch.Tensor) -> torch.Tensor:
        """Which (member, term) pairs of ``rows`` are labelled: the member's aspect is."""
        return self.labelled[rows][:, self.term_aspect]


def _chunks(rows: np.ndarray, size: int) -> list[np.ndarray]:
    return [rows[start : start + size] for start in range(0, rows.size, size)]


def label_counts(data: HeadData, rows: np.ndarray) -> torch.Tensor:
    """Per term, how many of ``rows`` are labelled in its aspect; refused when one is none."""
    index = torch.from_numpy(rows).to(data.device)
    per_aspect = data.labelled[index].sum(dim=0)
    used = set(data.term_aspect.unique().tolist())
    missing = [
        aspect
        for k, (aspect, n) in enumerate(zip(d.ASPECTS, per_aspect.tolist(), strict=True))
        if n == 0 and k in used
    ]
    if missing:
        raise HeadFitRefused(
            f"no member of these rows is labelled in aspect {missing}, whose terms the "
            "vocabulary holds: a term's mean loss would have no protein to average over"
        )
    return per_aspect[data.term_aspect]


def selection_loss(
    module: nn.Module, data: HeadData, rows: np.ndarray, dtype: torch.dtype
) -> float:
    """The per-label mean binary cross-entropy of ``rows``: per label, the mean over the rows
    labelled in its aspect, then the mean over the labels that have such a row."""
    sums = torch.zeros(data.terms, dtype=torch.float64, device=data.device)
    counts = torch.zeros(data.terms, dtype=torch.float64, device=data.device)
    module.eval()
    with torch.no_grad():
        for chunk in _chunks(rows, d.EVALUATION_ROWS):
            index = torch.from_numpy(chunk).to(data.device)
            logits = module(data.vectors[index].to(dtype))
            mask = data.mask(index)
            loss = functional.binary_cross_entropy_with_logits(
                logits, data.positives[index].to(dtype), reduction="none"
            )
            sums += (loss * mask).sum(dim=0).to(torch.float64)
            counts += mask.sum(dim=0).to(torch.float64)
    kept = counts > 0
    if not bool(kept.any()):
        raise HeadFitRefused("no labelled pair among the rows a loss is read on")
    return float((sums[kept] / counts[kept]).mean().item())


# 10a ------------------------------------------------------------------------------------


@dataclass(frozen=True)
class LogisticModel:
    """One fitted logistic head and how its L-BFGS run ended."""

    module: PerTermLogistic
    penalty: float
    iterations: int
    evaluations: int
    largest_gradient: float
    seconds: float

    @property
    def converged(self) -> bool:
        return self.largest_gradient <= d.GRADIENT_TOLERANCE

    def record(self) -> dict[str, Any]:
        return {
            "penalty": self.penalty,
            "iterations": self.iterations,
            "evaluations": self.evaluations,
            "largest_gradient": self.largest_gradient,
            "converged": self.converged,
            "seconds": round(self.seconds, 3),
        }


def fit_logistic(data: HeadData, rows: np.ndarray, penalty: float) -> LogisticModel:
    """10a on ``rows``: per term, the mean loss over its labelled rows plus the penalty, to
    convergence with L-BFGS in double precision (the weights start at zero and each bias at
    the logit of the term's share of positives among its labelled rows)."""
    started = time.monotonic()
    torch.manual_seed(d.SEED)
    counts = label_counts(data, rows).to(torch.float64)
    module = PerTermLogistic(data.dimension, data.terms).to(data.device, torch.float64)
    chunks = [torch.from_numpy(c).to(data.device) for c in _chunks(rows, d.EVALUATION_ROWS)]
    with torch.no_grad():
        module.linear.weight.zero_()
        held = torch.zeros(data.terms, dtype=torch.float64, device=data.device)
        for chunk in chunks:
            held += data.positives[chunk].sum(dim=0).to(torch.float64)
        share = (held / counts.clamp(min=1.0)).clamp(1e-6, 1.0 - 1e-6)
        module.linear.bias.copy_(torch.log(share / (1.0 - share)))
    optimizer = torch.optim.LBFGS(
        module.parameters(),
        lr=1.0,
        max_iter=d.MAXIMUM_ITERATIONS,
        tolerance_grad=d.GRADIENT_TOLERANCE,
        tolerance_change=d.CHANGE_TOLERANCE,
        history_size=d.HISTORY_SIZE,
        line_search_fn=d.LINE_SEARCH,
    )

    def objective() -> torch.Tensor:
        optimizer.zero_grad()
        total = 0.0
        for chunk in chunks:
            logits = module(data.vectors[chunk].to(torch.float64))
            loss = functional.binary_cross_entropy_with_logits(
                logits, data.positives[chunk].to(torch.float64), reduction="none"
            )
            part = (loss * data.mask(chunk) / counts).sum()
            part.backward()
            total += float(part.item())
        weights = module.linear.weight
        shrink = penalty * (weights * weights).sum()
        shrink.backward()
        return torch.tensor(total + float(shrink.item()), dtype=torch.float64)

    optimizer.step(objective)
    state = optimizer.state[module.linear.weight]
    objective()
    largest = max(
        float(p.grad.abs().max().item()) for p in module.parameters() if p.grad is not None
    )
    optimizer.zero_grad()
    return LogisticModel(
        module=module,
        penalty=penalty,
        iterations=int(state.get("n_iter", 0)),
        evaluations=int(state.get("func_evals", 0)),
        largest_gradient=largest,
        seconds=time.monotonic() - started,
    )


@dataclass(frozen=True)
class _InnerFit:
    """A candidate on an outer fold's inner rows: its loss is read from what was grown."""

    choice: Any
    fold: int


class LogisticProblem:
    """What the selection calls for 10a: the inner losses grown once, the outer models trained."""

    def __init__(self, data: HeadData, layout: FoldLayout) -> None:
        self.data, self.layout = data, layout
        self.inner_rows = {
            f: np.flatnonzero(in_folds(data.folds, layout.inner_training(f))) for f in layout.all
        }
        self.losses: dict[tuple[int, float], float] = {}
        self.inner_records: dict[tuple[int, float], dict[str, Any]] = {}

    def grow(self, grid: Sequence[float]) -> None:
        """Each grid point's inner loss on every outer fold not grown yet."""
        for fold in self.layout.all:
            held = np.flatnonzero(self.data.folds == self.layout.inner(fold))
            for penalty in grid:
                if (fold, penalty) in self.losses:
                    continue
                fitted = fit_logistic(self.data, self.inner_rows[fold], penalty)
                self.losses[(fold, penalty)] = selection_loss(
                    fitted.module, self.data, held, torch.float64
                )
                self.inner_records[(fold, penalty)] = fitted.record()

    def picks(self, grid: Sequence[float]) -> list[int]:
        """The index of each fold's pick and of the pooled pick in ``grid``."""
        curves = np.array([[self.losses[(f, c)] for c in grid] for f in self.layout.all])
        return [int(np.argmin(curve)) for curve in curves] + [int(np.argmin(curves.sum(0)))]

    def _inner_fold(self, rows: np.ndarray) -> int | None:
        return next((f for f, r in self.inner_rows.items() if np.array_equal(r, rows)), None)

    def fit(self, rows: np.ndarray, penalty: float) -> LogisticModel | _InnerFit:
        fold = self._inner_fold(rows)
        if fold is not None:
            return _InnerFit(penalty, fold)
        return fit_logistic(self.data, rows, penalty)

    def loss(self, model: LogisticModel | _InnerFit, rows: np.ndarray) -> float:
        if isinstance(model, _InnerFit):
            return self.losses[(model.fold, float(model.choice))]
        return selection_loss(model.module, self.data, rows, torch.float64)


# 10b ------------------------------------------------------------------------------------


@dataclass(frozen=True)
class PerceptronModel:
    """One trained perceptron, its epochs and its time."""

    module: MultilayerPerceptron
    epochs: int
    seconds: float

    def record(self) -> dict[str, Any]:
        return {"epochs": self.epochs, "seconds": round(self.seconds, 3)}


def train_perceptron(
    data: HeadData, rows: np.ndarray, epochs: int, held: np.ndarray | None = None
) -> tuple[PerceptronModel, list[float]]:
    """10b on ``rows`` for ``epochs`` epochs; with ``held``, its loss after every epoch."""
    started = time.monotonic()
    torch.manual_seed(d.SEED)
    order = np.random.default_rng(d.SEED)
    module = MultilayerPerceptron(data.dimension, data.terms).to(data.device)
    optimizer = torch.optim.AdamW(
        module.parameters(), lr=d.LEARNING_RATE, weight_decay=d.WEIGHT_DECAY
    )
    curve: list[float] = []
    for _ in range(epochs):
        module.train()
        for batch in _chunks(order.permutation(rows), d.BATCH_SIZE):
            index = torch.from_numpy(batch).to(data.device)
            mask = data.mask(index)
            labelled = mask.sum()
            if int(labelled.item()) == 0:
                continue
            logits = module(data.vectors[index])
            loss = functional.binary_cross_entropy_with_logits(
                logits, data.positives[index].to(logits.dtype), reduction="none"
            )
            optimizer.zero_grad(set_to_none=True)
            ((loss * mask).sum() / labelled).backward()
            optimizer.step()
        if held is not None:
            curve.append(selection_loss(module, data, held, torch.float32))
    module.eval()
    return PerceptronModel(module, epochs, time.monotonic() - started), curve


class PerceptronProblem:
    """What the selection calls for 10b: each outer fold's inner curve, the outer models trained."""

    def __init__(self, data: HeadData, layout: FoldLayout, bound: int) -> None:
        self.data, self.layout, self.bound = data, layout, bound
        self.inner_rows = {
            f: np.flatnonzero(in_folds(data.folds, layout.inner_training(f))) for f in layout.all
        }
        self.curves: dict[int, list[float]] = {}
        self.inner_seconds: dict[int, float] = {}

    def grow(self, folds: Sequence[int] | None = None) -> None:
        """The inner curve of each outer fold, to the bound."""
        for fold in self.layout.all if folds is None else folds:
            held = np.flatnonzero(self.data.folds == self.layout.inner(fold))
            fitted, curve = train_perceptron(self.data, self.inner_rows[fold], self.bound, held)
            self.curves[fold] = curve
            self.inner_seconds[fold] = fitted.seconds

    def _inner_fold(self, rows: np.ndarray) -> int | None:
        return next((f for f, r in self.inner_rows.items() if np.array_equal(r, rows)), None)

    def fit(self, rows: np.ndarray, epochs: int) -> PerceptronModel | _InnerFit:
        fold = self._inner_fold(rows)
        if fold is not None:
            return _InnerFit(epochs, fold)
        return train_perceptron(self.data, rows, epochs)[0]

    def loss(self, model: PerceptronModel | _InnerFit, rows: np.ndarray) -> float:
        if isinstance(model, _InnerFit):
            return self.curves[model.fold][int(model.choice) - 1]
        return selection_loss(model.module, self.data, rows, torch.float32)


# The fit ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class HeadFit:
    """A head's six models (``fold-<f>`` and ``full``) and the record of its nested fit."""

    kind: str
    models: dict[str, nn.Module]
    record: dict[str, Any]
    nested: NestedFit[Any] | None = field(default=None, repr=False)


def _refuse_empty_folds(data: HeadData, layout: FoldLayout) -> None:
    empty = [f for f in layout.all if not bool(np.any(data.folds == f))]
    if empty:
        raise HeadFitRefused(
            f"folds {empty} hold no member: their inner losses and fold models would be read "
            "on no protein"
        )


def _nested_record(nested: NestedFit[Any], describe: Callable[[Any], Any]) -> dict[str, Any]:
    record = nested.record(describe)
    record["outer_folds"] = [
        {**entry, "model": d.fold_model(entry["fold"])} for entry in record["outer_folds"]
    ]
    return record


def _trained[Model](model: Model | _InnerFit) -> Model:
    """A fold model or the full model: trained on its rows, never an inner candidate."""
    if isinstance(model, _InnerFit):
        raise HeadFitRefused("a fold model or the full model was read from the inner curves")
    return model


def _six_models[Model](nested: NestedFit[Model | _InnerFit]) -> list[tuple[str, Model]]:
    """The fold models by name, then the full model."""
    named = [(d.fold_model(entry.fold), _trained(entry.model)) for entry in nested.fold_fits]
    return [*named, (d.FULL_MODEL, _trained(nested.full_model))]


def fit_logistic_head(
    data: HeadData, count: int, grid: Sequence[float] = d.PENALTY_GRID
) -> HeadFit:
    """10a, nested: the grid's inner losses, the extension at an edge, the six models."""
    layout = FoldLayout(count)
    _refuse_empty_folds(data, layout)
    problem = LogisticProblem(data, layout)
    base = tuple(float(c) for c in grid)
    problem.grow(base)
    picks = problem.picks(base)
    low, high = 0 in picks, len(base) - 1 in picks
    final = d.extended_grid(base, low, high)
    problem.grow(final)
    after = problem.picks(final)
    nested = nested_grid_selection(
        data.folds, list(final), GridProblem(problem.fit, problem.loss), count=count
    )
    models: dict[str, nn.Module] = {}
    fits: dict[str, dict[str, Any]] = {}
    for name, fitted in _six_models(nested):
        models[name], fits[name] = fitted.module, fitted.record()
    record = {
        **_nested_record(nested, float),
        "grid": list(base),
        "extended": {"low": low, "high": high},
        "candidates": list(final),
        "at_an_edge_after_extension": 0 in after or len(final) - 1 in after,
        "inner_fits": [
            {"fold": f, **problem.inner_records[(f, c)], "inner_loss": problem.losses[(f, c)]}
            for f in layout.all
            for c in final
        ],
        "models": fits,
    }
    return HeadFit("per_term_logistic", models, record, nested)


def fit_perceptron_head(data: HeadData, count: int, bound: int = d.EPOCH_BOUND) -> HeadFit:
    """10b, nested: each outer fold's inner curve, the epochs chosen on it, the six models."""
    layout = FoldLayout(count)
    _refuse_empty_folds(data, layout)
    problem = PerceptronProblem(data, layout, bound)
    problem.grow()
    nested = nested_grid_selection(
        data.folds, list(range(1, bound + 1)), GridProblem(problem.fit, problem.loss), count=count
    )
    models: dict[str, nn.Module] = {}
    fits: dict[str, dict[str, Any]] = {}
    for name, fitted in _six_models(nested):
        models[name], fits[name] = fitted.module, fitted.record()
    chosen = [int(entry.choice) for entry in nested.fold_fits] + [int(nested.full_choice)]
    record = {
        **_nested_record(nested, int),
        "epoch_bound": bound,
        "argmin_at_the_bound": any(epochs >= bound for epochs in chosen),
        "next_epoch_bound": d.next_epoch_bound(bound, chosen),
        "inner_seconds": {str(f): round(s, 3) for f, s in problem.inner_seconds.items()},
        "models": fits,
    }
    return HeadFit("multilayer_perceptron", models, record, nested)


def fit_head(kind: str, data: HeadData, count: int, bound: int = d.EPOCH_BOUND) -> HeadFit:
    """The nested fit of the head ``kind``."""
    if kind == "per_term_logistic":
        return fit_logistic_head(data, count)
    if kind == "multilayer_perceptron":
        return fit_perceptron_head(data, count, bound)
    raise HeadFitRefused(f"unknown head {kind!r}; the heads are {d.HEAD_KINDS}")


def measure_head(
    kind: str, data: HeadData, count: int, outer_folds: int, bound: int = d.EPOCH_BOUND
) -> dict[str, Any]:
    """The first ``outer_folds`` outer folds only, timed: what a sample run measures.

    For each of those folds, the inner fits (10a: every grid point; 10b: the curve) and the
    fold model with that fold's choice; no full model. The record projects the full fit's
    time from the folds measured. Nothing it trains is kept.
    """
    layout = FoldLayout(count)
    _refuse_empty_folds(data, layout)
    if not 1 <= outer_folds <= count:
        raise HeadFitRefused(f"a sample measures 1 to {count} outer folds, not {outer_folds}")
    folds: list[dict[str, Any]] = []
    for fold in range(outer_folds):
        started = time.monotonic()
        outer = np.flatnonzero(in_folds(data.folds, layout.outer_training(fold)))
        held = np.flatnonzero(data.folds == layout.inner(fold))
        inner = np.flatnonzero(in_folds(data.folds, layout.inner_training(fold)))
        if kind == "per_term_logistic":
            curve = []
            for penalty in d.PENALTY_GRID:
                fitted = fit_logistic(data, inner, penalty)
                curve.append(selection_loss(fitted.module, data, held, torch.float64))
            choice: Any = d.PENALTY_GRID[int(np.argmin(curve))]
            model_record = fit_logistic(data, outer, float(choice)).record()
        else:
            _, curve = train_perceptron(data, inner, bound, held)
            choice = int(np.argmin(curve)) + 1
            model_record = train_perceptron(data, outer, int(choice))[0].record()
        folds.append(
            {
                "fold": fold,
                "inner_curve": curve,
                "choice": choice,
                "fold_model": model_record,
                "seconds": round(time.monotonic() - started, 3),
            }
        )
    per_fold = float(np.mean([f["seconds"] for f in folds]))
    per_model = float(np.mean([f["fold_model"]["seconds"] for f in folds]))
    return {
        "outer_folds_measured": outer_folds,
        "folds": folds,
        "projected_seconds": round(per_fold * count + per_model * count / (count - 1), 1),
        "projection": (
            "the mean measured fold (its inner fits and its fold model) times the fold count, "
            "plus a fold model scaled to every fold's rows for the full model; a grid "
            "extended at an edge adds one inner fit per fold for each side extended"
        ),
    }


__all__ = [
    "HeadData",
    "HeadFit",
    "HeadFitRefused",
    "LogisticModel",
    "LogisticProblem",
    "PerceptronModel",
    "PerceptronProblem",
    "fit_head",
    "fit_logistic",
    "fit_logistic_head",
    "fit_perceptron_head",
    "label_counts",
    "measure_head",
    "selection_loss",
    "train_perceptron",
]
