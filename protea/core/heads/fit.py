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

A choice whose pick on its own curve lies at an edge of the grid ranges past it, once
(the ``widen`` rule of the selection): ``S_f`` by its own inner curve, read on ``g(f)``
from models trained on the folds other than ``f`` and ``g(f)``, and ``S*`` by the pooled
curve. So, for the training set's term list, the candidates of ``S_f`` move with no
label of fold ``f``, and the record names, for every choice, the candidates it ranged
over.

The heads read raw, label-free embedding vectors, so their fit has no stacked inputs, and
its one dependence on the labels of fold ``f`` is the term list, recorded as an
approximation. The term list is every term a member holds, those held only in fold ``f``
included, and every model scores the whole list. A term whose only positives lie in fold
``f`` therefore enters the inner fits behind ``S_f``, and ``M_f``, as a term with no
positive. Its negatives are part of their training loss: in 10b they send gradient
through the term's output row into the shared layers and add to the labelled pairs each
batch's loss is divided by (:func:`train_perceptron`); in 10a the term is part of the one
joint L-BFGS run, whose steps and stopping rule every term shares (:func:`fit_logistic`).
Its loss on ``g(f)`` is one more label in the per-label mean of :func:`selection_loss`.
For 10b it also widens the output layer, initialised on the processor, so that layer's
initialisation moves with the width, and on the processor the dropout masks drawn after
it move too (on a card, dropout draws from the card's own generator, so the masks do not
move and only the initialisation does: this follows from torch's generators and was not
measured on a card). So ``S_f`` and ``M_f``'s scores of fold ``f`` can move with the
labels of fold ``f``: noise-like, not optimistic, since ``M_f`` never sees a positive of
such a term. Two changes of the design remove it, both left to the author: a vocabulary
fixed without the training labels (for example the cut's ontology without its roots), at
the cost of a wider output layer and of an all-negative column in each fit's training
loss and selection mean for every term no member holds; or a term list per fit, each fit
training and selecting on the terms with a positive in its own training folds, at the
cost of fold models that score different vocabularies (a member of fold ``f`` gets no
cross-fitted score on a term whose positives all lie in fold ``f``) and of one vocabulary
per model in the weights file. Draws that do not depend on the output width, with a
selection loss over the terms with a training positive, would leave the term in the
training loss.

**10a** trains one model per grid point and outer fold (:class:`LogisticProblem`), each
grown when the selection first reads its loss. A choice picked at an edge of the grid
ranges over the grid extended by one decade on that side (:func:`widened_penalties`);
the extension's inner fits are grown for that choice's fold, or for every fold when the
pooled pick asks for it (the record says which sides each choice extended and whether a
pick still lies on an edge).

**10b** trains one model per outer fold to the epoch bound on the inner training folds,
reading the loss of ``g(f)`` after every epoch: the inner curve
(:class:`PerceptronProblem`). A candidate is a number of epochs, and its inner loss is
the curve's value there, because a training of ``e`` epochs is the first ``e`` epochs of
that run (the same seed, the same order of minibatches). A choice whose argmin is the
bound ranges up to twice the bound (:func:`widened_epochs`): its fold's curve, or every
fold's for the pooled choice, is grown again by one run to twice the bound, whose first
epochs must repeat the curve read, once (the record says which choices reached the
bound and whether a pick lies at the doubled bound).

Every model is trained from the same seed (:data:`~protea.core.heads.definitions.SEED`).
Only the five fold models and the full model are kept; the inner models are read for
their losses and dropped. torch and numpy.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from functools import partial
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
        max_eval=d.MAXIMUM_EVALUATIONS,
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


def widened_penalties(grid: Sequence[float], curve: np.ndarray) -> tuple[float, ...]:
    """10a's ``widen`` rule: the penalties one choice ranges over, from its own curve over
    the grid; the grid, extended by one decade on the side of an edge its pick lies on."""
    pick = int(np.argmin(np.asarray(curve, dtype=np.float64)))
    return d.extended_grid(grid, pick == 0, pick == len(grid) - 1)


class LogisticProblem:
    """What the selection calls for 10a: each inner loss grown once, the outer models trained."""

    def __init__(self, data: HeadData, layout: FoldLayout) -> None:
        self.data, self.layout = data, layout
        self.inner_rows = {
            f: np.flatnonzero(in_folds(data.folds, layout.inner_training(f))) for f in layout.all
        }
        self.losses: dict[tuple[int, float], float] = {}
        self.inner_records: dict[tuple[int, float], dict[str, Any]] = {}

    def inner_loss(self, fold: int, penalty: float) -> float:
        """A penalty's loss on ``fold``'s inner fold, from a model fitted on its inner
        training folds; fitted the first time it is read."""
        key = (fold, float(penalty))
        if key not in self.losses:
            held = np.flatnonzero(self.data.folds == self.layout.inner(fold))
            fitted = fit_logistic(self.data, self.inner_rows[fold], key[1])
            self.losses[key] = selection_loss(fitted.module, self.data, held, torch.float64)
            self.inner_records[key] = fitted.record()
        return self.losses[key]

    def _inner_fold(self, rows: np.ndarray) -> int | None:
        return next((f for f, r in self.inner_rows.items() if np.array_equal(r, rows)), None)

    def fit(self, rows: np.ndarray, penalty: float) -> LogisticModel | _InnerFit:
        fold = self._inner_fold(rows)
        if fold is not None:
            return _InnerFit(penalty, fold)
        return fit_logistic(self.data, rows, penalty)

    def loss(self, model: LogisticModel | _InnerFit, rows: np.ndarray) -> float:
        if isinstance(model, _InnerFit):
            return self.inner_loss(model.fold, float(model.choice))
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


def widened_epochs(epochs: Sequence[int], curve: np.ndarray) -> tuple[int, ...]:
    """10b's ``widen`` rule: the epochs one choice ranges over, from its own curve up to the
    bound; one to the bound, or one to twice the bound when its argmin is the bound."""
    bound = int(epochs[-1])
    reached = int(np.argmin(np.asarray(curve, dtype=np.float64))) == len(epochs) - 1
    return tuple(range(1, 2 * bound + 1)) if reached else tuple(int(e) for e in epochs)


class PerceptronProblem:
    """What the selection calls for 10b: each outer fold's inner curve, the outer models trained."""

    def __init__(self, data: HeadData, layout: FoldLayout, bound: int) -> None:
        self.data, self.layout, self.bound = data, layout, bound
        self.inner_rows = {
            f: np.flatnonzero(in_folds(data.folds, layout.inner_training(f))) for f in layout.all
        }
        self.curves: dict[int, list[float]] = {}
        self.inner_seconds: dict[int, float] = {}

    def grow(self, folds: Sequence[int] | None = None, epochs: int | None = None) -> None:
        """The inner curve of each outer fold, by one run of ``epochs`` (the bound when not
        given). A curve grown again keeps the epochs already read and gains the rest; the
        longer run must repeat the epochs read (the same seed, the same order of
        minibatches) within the parity tolerance, or the fit is refused."""
        to = self.bound if epochs is None else epochs
        for fold in self.layout.all if folds is None else folds:
            held = np.flatnonzero(self.data.folds == self.layout.inner(fold))
            fitted, curve = train_perceptron(self.data, self.inner_rows[fold], to, held)
            read = self.curves.get(fold, [])
            repeated = np.asarray(curve[: len(read)], dtype=np.float64)
            apart = np.abs(repeated - np.asarray(read[: repeated.size], dtype=np.float64))
            if repeated.size < len(read) or bool((apart > d.PARITY_TOLERANCE).any()):
                raise HeadFitRefused(
                    f"the run of {to} epochs on fold {fold}'s inner folds does not repeat the "
                    f"{len(read)} epochs read before (largest difference "
                    f"{float(apart.max(initial=0.0)):.3g}): a training of e epochs must be the "
                    "first e epochs of a longer one"
                )
            self.curves[fold] = [*read, *curve[len(read) :]]
            self.inner_seconds[fold] = self.inner_seconds.get(fold, 0.0) + fitted.seconds

    def inner_loss(self, fold: int, epochs: int) -> float:
        """The inner curve of ``fold`` after ``epochs``: grown to the bound the first time it
        is read, and again to twice the bound when a choice ranges past the bound."""
        if fold not in self.curves:
            self.grow([fold])
        if epochs > len(self.curves[fold]):
            if epochs > 2 * self.bound:
                raise HeadFitRefused(
                    f"{epochs} epochs lie past twice the bound of {self.bound}: a bound is "
                    "doubled once"
                )
            self.grow([fold], 2 * self.bound)
        return self.curves[fold][epochs - 1]

    def _inner_fold(self, rows: np.ndarray) -> int | None:
        return next((f for f, r in self.inner_rows.items() if np.array_equal(r, rows)), None)

    def fit(self, rows: np.ndarray, epochs: int) -> PerceptronModel | _InnerFit:
        fold = self._inner_fold(rows)
        if fold is not None:
            return _InnerFit(epochs, fold)
        return train_perceptron(self.data, rows, epochs)[0]

    def loss(self, model: PerceptronModel | _InnerFit, rows: np.ndarray) -> float:
        if isinstance(model, _InnerFit):
            return self.inner_loss(model.fold, int(model.choice))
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


def _choices(nested: NestedFit[Any]) -> list[tuple[tuple[Any, ...], Any]]:
    """Each choice's candidates and its pick: the fold choices in order, then the full one."""
    grid = nested.candidates
    folds = [(fit.candidates or grid, fit.choice) for fit in nested.fold_fits]
    return [*folds, (nested.full_candidates or grid, nested.full_choice)]


def _nested_record(
    nested: NestedFit[Any],
    describe: Callable[[Any], Any],
    widening: Callable[[tuple[Any, ...]], dict[str, Any]],
) -> dict[str, Any]:
    """The selection's record, each fold's model named, and what widened each choice."""
    record = nested.record(describe)
    *folds, (full, _) = _choices(nested)
    record["outer_folds"] = [
        {**entry, "model": d.fold_model(entry["fold"]), **widening(ranged)}
        for entry, (ranged, _) in zip(record["outer_folds"], folds, strict=True)
    ]
    record["full"] = {**record["full"], **widening(full)}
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
    """10a, nested: each choice on its own curve, extended at an edge it reached, and the
    six models."""
    layout = FoldLayout(count)
    _refuse_empty_folds(data, layout)
    problem = LogisticProblem(data, layout)
    base = tuple(float(c) for c in grid)
    nested = nested_grid_selection(
        data.folds,
        list(base),
        GridProblem(problem.fit, problem.loss),
        count=count,
        widen=widened_penalties,
    )
    models: dict[str, nn.Module] = {}
    fits: dict[str, dict[str, Any]] = {}
    for name, fitted in _six_models(nested):
        models[name], fits[name] = fitted.module, fitted.record()

    def sides(ranged: tuple[Any, ...]) -> dict[str, bool]:
        return {"low": ranged[0] != base[0], "high": ranged[-1] != base[-1]}

    choices = _choices(nested)
    low = any(sides(ranged)["low"] for ranged, _ in choices)
    high = any(sides(ranged)["high"] for ranged, _ in choices)
    candidates = d.extended_grid(base, low, high)
    record = {
        **_nested_record(nested, float, lambda ranged: {"extended": sides(ranged)}),
        "grid": list(base),
        "extended": {"low": low, "high": high},
        "candidates": list(candidates),
        "at_an_edge_after_extension": any(
            pick in (ranged[0], ranged[-1]) for ranged, pick in choices
        ),
        "inner_fits": [
            {"fold": f, **problem.inner_records[(f, c)], "inner_loss": problem.losses[(f, c)]}
            for f in layout.all
            for c in candidates
            if (f, c) in problem.losses
        ],
        "models": fits,
    }
    return HeadFit("per_term_logistic", models, record, nested)


def fit_perceptron_head(data: HeadData, count: int, bound: int = d.EPOCH_BOUND) -> HeadFit:
    """10b, nested: each outer fold's inner curve, the epochs each choice takes on its own
    curve (up to twice the bound when its argmin is the bound), the six models."""
    layout = FoldLayout(count)
    _refuse_empty_folds(data, layout)
    problem = PerceptronProblem(data, layout, bound)
    nested = nested_grid_selection(
        data.folds,
        list(range(1, bound + 1)),
        GridProblem(problem.fit, problem.loss),
        count=count,
        widen=widened_epochs,
    )
    models: dict[str, nn.Module] = {}
    fits: dict[str, dict[str, Any]] = {}
    for name, fitted in _six_models(nested):
        models[name], fits[name] = fitted.module, fitted.record()
    choices = _choices(nested)
    record = {
        **_nested_record(nested, int, lambda ranged: {"argmin_at_the_bound": len(ranged) > bound}),
        "epoch_bound": bound,
        "candidates": list(range(1, max(len(ranged) for ranged, _ in choices) + 1)),
        "argmin_at_the_bound": any(len(ranged) > bound for ranged, _ in choices),
        "at_the_bound_after_doubling": any(
            len(ranged) > bound and int(pick) == ranged[-1] for ranged, pick in choices
        ),
        "inner_seconds": {str(f): round(s, 3) for f, s in sorted(problem.inner_seconds.items())},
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


def _sampled(
    kind: str, data: HeadData, layout: FoldLayout, bound: int
) -> tuple[LogisticProblem | PerceptronProblem, tuple[Any, ...], Callable[..., tuple[Any, ...]]]:
    """What a sample of ``kind`` reads: its problem, its grid and its ``widen`` rule."""
    if kind == "per_term_logistic":
        return LogisticProblem(data, layout), tuple(map(float, d.PENALTY_GRID)), widened_penalties
    if kind == "multilayer_perceptron":
        return PerceptronProblem(data, layout, bound), tuple(range(1, bound + 1)), widened_epochs
    raise HeadFitRefused(f"unknown head {kind!r}; the heads are {d.HEAD_KINDS}")


def measure_head(
    kind: str, data: HeadData, count: int, outer_folds: int, bound: int = d.EPOCH_BOUND
) -> dict[str, Any]:
    """The first ``outer_folds`` outer folds only, timed: what a sample run measures.

    For each of those folds, its choice as the full fit makes it (10a: every grid point's
    inner fit, and the extension its own pick asks for; 10b: the curve to the bound, and to
    twice the bound when its argmin is the bound) and the fold model with that choice; no
    full model. The record names the epoch bound (10b) and projects the full fit's time
    from the folds measured. Nothing it trains is kept.
    """
    layout = FoldLayout(count)
    _refuse_empty_folds(data, layout)
    if not 1 <= outer_folds <= count:
        raise HeadFitRefused(f"a sample measures 1 to {count} outer folds, not {outer_folds}")
    problem, grid, widen = _sampled(kind, data, layout, bound)
    folds: list[dict[str, Any]] = []
    for fold in range(outer_folds):
        started = time.monotonic()
        loss = partial(problem.inner_loss, fold)
        ranged = widen(grid, np.array([loss(c) for c in grid], dtype=np.float64))
        curve = [float(loss(c)) for c in ranged]
        choice = ranged[int(np.argmin(curve))]
        outer = np.flatnonzero(in_folds(data.folds, layout.outer_training(fold)))
        model = problem.fit(outer, choice)
        if isinstance(model, _InnerFit):
            raise HeadFitRefused("a fold model was read from the inner curves")
        folds.append(
            {
                "fold": fold,
                "candidates": list(ranged),
                "inner_curve": curve,
                "choice": choice,
                "fold_model": model.record(),
                "seconds": round(time.monotonic() - started, 3),
            }
        )
    per_fold = float(np.mean([f["seconds"] for f in folds]))
    per_model = float(np.mean([f["fold_model"]["seconds"] for f in folds]))
    return {
        "outer_folds_measured": outer_folds,
        **({"epoch_bound": bound} if kind == "multilayer_perceptron" else {}),
        "folds": folds,
        "projected_seconds": round(per_fold * count + per_model * count / (count - 1), 1),
        "projection": (
            "the mean measured fold (its inner fits, with the extension its own choice asked "
            "for, and its fold model) times the fold count, plus a fold model scaled to every "
            "fold's rows for the full model; a full choice that reaches an edge adds one inner "
            "fit per fold not extended on that side (10a) or one run to twice the bound per "
            "fold not doubled (10b)"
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
    "widened_epochs",
    "widened_penalties",
]
