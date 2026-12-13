"""Nested selection: a choice never reads the labels of the fold its model scores.

That holds for a problem whose fits and losses read only the rows they are given, the
condition :mod:`protea.core.calibration.nested` names, and every problem here is one.
Held here: the layout (outer fold, its inner fold, the folds each step trains on), the
grid selection (inner curves, the pooled curve, the full choice, the rescaled rounds, a
grid widened past an edge by each choice's own curve alone, so, for these problems, the
labels of fold ``f`` move neither ``S_f`` nor the candidates it ranges over) and the
cross-validated selection, then the provenance test of the design: a synthetic
three-level stack in which one protein's labels are flipped enough to change the full
choice ``S*``. Its fold's choice ``S_f`` does not move, and neither does its own
out-of-fold score at any level as far as its own labels reach it: the first level is
scored by a model that never saw its fold, and the levels above, given the same inputs
of the other proteins, score it with models that never saw its fold either. What
other proteins' inputs owe to models that saw it is the second-order dependence of
stacked generalisation, the approximation the fit records.
"""

from __future__ import annotations

import numpy as np
import pytest

from protea.core.calibration.isotonic import fit_isotonic
from protea.core.calibration.nested import (
    EmptyFoldModel,
    FoldLayout,
    GridProblem,
    in_folds,
    nested_cross_validated,
    nested_grid_selection,
    rescaled_rounds,
)


def test_the_layout_names_each_steps_folds() -> None:
    layout = FoldLayout(5)
    assert [layout.inner(f) for f in range(5)] == [1, 2, 3, 4, 0]
    assert layout.outer_training(2) == (0, 1, 3, 4)
    assert layout.inner_training(4) == (1, 2, 3)
    with pytest.raises(ValueError, match="at least three folds"):
        FoldLayout(2)


def _mean_problem(labels: np.ndarray) -> GridProblem:
    """Each candidate is a shrinkage of the training mean toward zero; the loss squared error."""

    def fit(rows: np.ndarray, shrink: float) -> float:
        return (1.0 - shrink) * float(labels[rows].mean()) if rows.size else 0.0

    def loss(model: float, rows: np.ndarray) -> float:
        return float(((labels[rows] - model) ** 2).sum())

    return GridProblem(fit=fit, loss=loss)


def test_a_grid_selection_reads_inner_curves_and_pools_them() -> None:
    rng = np.random.default_rng(1)
    folds = np.repeat(np.arange(5), 40)
    labels = (rng.random(folds.size) < 0.4).astype(float)
    nested = nested_grid_selection(folds, [0.9, 0.5, 0.0], _mean_problem(labels), count=5)
    assert len(nested.fold_fits) == 5
    for fit in nested.fold_fits:
        assert fit.fold not in fit.training_folds
        assert fit.curve is not None and len(fit.curve) == 3
        assert fit.choice == [0.9, 0.5, 0.0][int(np.argmin(fit.curve))]
    pooled = np.sum([fit.curve for fit in nested.fold_fits], axis=0)
    assert np.allclose(nested.pooled_curve, pooled)
    assert nested.full_choice == [0.9, 0.5, 0.0][int(np.argmin(pooled))]
    record = nested.record()
    assert record["outer_folds"][0]["inner_fold"] == 1 and record["full"]["rows"] == 200


def test_a_choice_of_rounds_is_rescaled_to_the_rows_it_trains_on() -> None:
    folds = np.repeat(np.arange(5), 10)
    labels = np.zeros(folds.size)
    seen: list[int] = []

    def fit(rows: np.ndarray, rounds: int) -> int:
        seen.append(rounds)
        return rounds

    problem = GridProblem(
        fit=fit, loss=lambda model, rows: float(model), rescale=lambda r, k: rescaled_rounds(r, k)
    )
    nested = nested_grid_selection(folds, [30, 60], problem, count=5)
    assert all(f.rescale == pytest.approx(40 / 30) for f in nested.fold_fits)
    assert all(f.choice == rescaled_rounds(30, 40 / 30) == 40 for f in nested.fold_fits)
    assert nested.full_rescale == pytest.approx(50 / 30) and nested.full_choice == 50
    assert labels.sum() == 0 and seen


def test_every_candidate_of_an_outer_fold_is_handed_the_same_rows() -> None:
    """An outer fold's inner rows are found once: every candidate gets the same two
    read-only arrays, so a problem can recognise them by identity (the trees read a
    candidate's inner loss off a curve, and a curve holds a candidate per round)."""
    rng = np.random.default_rng(3)
    folds = rng.permutation(np.repeat(np.arange(5), 12))
    labels = (rng.random(folds.size) < 0.5).astype(float)
    mean = _mean_problem(labels)
    fitted: list[np.ndarray] = []
    scored: list[np.ndarray] = []

    def fit(rows: np.ndarray, shrink: float) -> float:
        fitted.append(rows)
        return mean.fit(rows, shrink)

    def loss(model: float, rows: np.ndarray) -> float:
        scored.append(rows)
        return mean.loss(model, rows)

    grid = [0.9, 0.7, 0.5, 0.3, 0.0]
    nested_grid_selection(folds, grid, GridProblem(fit=fit, loss=loss), count=5)
    layout = FoldLayout(5)
    for outer in layout.all:
        train = np.flatnonzero(in_folds(folds, layout.inner_training(outer)))
        held = np.flatnonzero(in_folds(folds, (layout.inner(outer),)))
        trains = [rows for rows in fitted if np.array_equal(rows, train)]
        helds = [rows for rows in scored if np.array_equal(rows, held)]
        assert len(trains) == len(helds) == len(grid)
        assert len({id(rows) for rows in trains}) == 1
        assert len({id(rows) for rows in helds}) == 1
        assert not trains[0].flags.writeable and not helds[0].flags.writeable


def test_each_outer_fold_is_reported_once_its_model_is_trained() -> None:
    """Fold ``f``'s report follows its fold model's fit (on four folds' rows) at once, and
    comes before fold ``f + 1``'s first inner fit (on three) or, last, the full model's."""
    folds = np.repeat(np.arange(5), 20)
    labels = (np.random.default_rng(4).random(folds.size) < 0.3).astype(float)
    mean = _mean_problem(labels)
    happened: list[object] = []

    def fit(rows: np.ndarray, shrink: float) -> float:
        happened.append(("fit", int(rows.size)))
        return mean.fit(rows, shrink)

    nested = nested_grid_selection(
        folds,
        [0.5, 0.0],
        GridProblem(fit=fit, loss=mean.loss),
        count=5,
        on_fold=happened.append,
    )
    at = [i for i, seen in enumerate(happened) if not isinstance(seen, tuple)]
    assert len(at) == len(nested.fold_fits) == 5
    assert all(happened[i] is fit for i, fit in zip(at, nested.fold_fits, strict=True))
    assert [happened[i - 1] for i in at] == [("fit", 80)] * 5
    assert [happened[i + 1] for i in at] == [("fit", 60)] * 4 + [("fit", 100)]


def test_a_cross_validated_choice_reads_only_the_other_folds() -> None:
    folds = np.repeat(np.arange(5), 3)
    asked: list[tuple[int, ...]] = []

    def choose(training: tuple[int, ...]) -> tuple[int, ...]:
        asked.append(training)
        return training

    nested = nested_cross_validated(folds, choose, lambda rows, c: (c, rows.size), count=5)
    assert asked[:5] == [tuple(f for f in range(5) if f != outer) for outer in range(5)]
    assert asked[5] == (0, 1, 2, 3, 4)
    assert all(fit.model == (fit.choice, 12) for fit in nested.fold_fits)
    scored = nested.out_of_fold(folds, lambda model, rows: np.full(rows.size, float(model[1])))
    assert np.all(scored == 12.0)


#: Each candidate's loss on a row of label 0 and on a row of label 1. ``near`` is the
#: grid's last point and ``past`` the one a pick there widens the grid to: the best on a
#: row of label 0, so a choice that ranged over it on such rows would take it.
TABLE = {"low": (1.0, 3.0), "near": (2.0, 1.0), "past": (0.0, 5.0)}
GRID = ("low", "near")


def _table_problem(labels: np.ndarray, asked: list[tuple[tuple[int, ...], str]]) -> GridProblem:
    """A candidate is its own model; its loss on rows is :data:`TABLE` summed over them."""

    def fit(rows: np.ndarray, choice: str) -> str:
        asked.append((tuple(int(r) for r in rows), choice))
        return choice

    def loss(model: str, rows: np.ndarray) -> float:
        return float(sum(TABLE[model][int(label)] for label in labels[rows]))

    return GridProblem(fit=fit, loss=loss)


def _past_the_last(grid: tuple[str, ...], curve: np.ndarray) -> tuple[str, ...]:
    """The grid, with ``past`` after it when the curve's pick is its last point."""
    return (*grid, "past") if int(np.argmin(curve)) == len(grid) - 1 else tuple(grid)


def _widened(labels: np.ndarray, folds: np.ndarray) -> tuple[object, list]:
    asked: list[tuple[tuple[int, ...], str]] = []
    problem = _table_problem(labels, asked)
    return (
        nested_grid_selection(folds, list(GRID), problem, count=5, widen=_past_the_last),
        asked,
    )


def test_a_choice_ranges_past_the_grid_by_its_own_curve_alone() -> None:
    folds = np.repeat(np.arange(5), 4)
    labels = np.where(folds == 2, 1.0, 0.0)  # fold 2 is the inner fold of outer fold 1
    nested, asked = _widened(labels, folds)
    record = nested.record(str)
    by_fold = {entry["fold"]: entry for entry in record["outer_folds"]}
    # Outer fold 1 reads fold 2 (label 1): its pick is the grid's last point, so it alone
    # ranges past it; the others read label-0 folds and pick the first point.
    assert by_fold[1]["candidates"] == ["low", "near", "past"]
    assert by_fold[1]["inner_curve"] == [12.0, 4.0, 20.0] and by_fold[1]["choice"] == "near"
    for fold in (0, 2, 3, 4):
        assert by_fold[fold]["candidates"] == ["low", "near"]
        assert by_fold[fold]["inner_curve"] == [4.0, 8.0] and by_fold[fold]["choice"] == "low"
    # The pooled curve, 28 against 36, picks the first point: the full choice is not widened.
    assert record["full"]["candidates"] == ["low", "near"] and nested.full_choice == "low"
    assert record["candidates"] == ["low", "near"]
    # ``past`` was fitted once, on outer fold 1's inner training rows, and nowhere else.
    inner_one = tuple(int(r) for r in np.flatnonzero(np.isin(folds, (0, 3, 4))))
    assert [rows for rows, choice in asked if choice == "past"] == [inner_one]


def test_the_labels_of_a_fold_never_widen_its_own_choice() -> None:
    # Fold 2 is large, so flipping its labels moves the pooled pick to the grid's edge and
    # widens the full choice; outer fold 2 reads neither fold 2 nor the pooled curve, so its
    # choice and the candidates it ranged over do not move. A grid extended for every choice
    # once any pick reached an edge would hand outer fold 2 ``past``, the best on its own
    # label-0 inner fold, from fold 2's labels.
    folds = np.concatenate([np.repeat(np.arange(5), 4), np.full(36, 2)])
    labels = np.zeros(folds.size)
    before, _ = _widened(labels, folds)
    after, _ = _widened(np.where(folds == 2, 1.0, 0.0), folds)
    own = [
        (fit.choice, fit.candidates, fit.curve) for fit in (before.fold_fits[2], after.fold_fits[2])
    ]
    assert own[0] == own[1] == ("low", ("low", "near"), (4.0, 8.0))
    assert after.full_candidates == ("low", "near", "past") and after.full_choice == "near"
    assert before.full_candidates == ("low", "near") and before.full_choice == "low"
    # The pooled ``past`` sums its loss on every outer fold's inner fold: 200 on fold 2.
    assert after.pooled_curve == (136.0, 72.0, 200.0)


def test_a_widened_choice_keeps_the_whole_grid() -> None:
    folds = np.repeat(np.arange(5), 4)
    problem = _table_problem(np.zeros(folds.size), [])
    with pytest.raises(ValueError, match="whole grid"):
        nested_grid_selection(
            folds, list(GRID), problem, count=5, widen=lambda grid, curve: grid[:1]
        )


# ---------------------------------------------------------------------------
# The provenance test: a three-level stack
# ---------------------------------------------------------------------------

PROTEINS = 60
ROWS = 6
#: The protein whose labels flip, in fold 2, with many rows so they move the pooled choice.
FLIPPED = 2
FLIPPED_ROWS = 400


def _stack_data() -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(7)
    protein = np.concatenate(
        [np.full(FLIPPED_ROWS if p == FLIPPED else ROWS, p) for p in range(PROTEINS)]
    )
    folds = protein % 5
    feature = rng.random(protein.size)
    labels = (rng.random(protein.size) < 0.25 + 0.5 * feature).astype(float)
    labels[protein == FLIPPED] = 1.0
    return protein, folds, feature, labels


def _level_one(folds: np.ndarray, labels: np.ndarray) -> tuple[object, np.ndarray]:
    """A grid choice between predicting the training mean and predicting zero."""
    candidates = ["mean", "zero"]

    def fit(rows: np.ndarray, choice: str) -> float:
        return float(labels[rows].mean()) if choice == "mean" and rows.size else 0.0

    def loss(model: float, rows: np.ndarray) -> float:
        return float(((labels[rows] - model) ** 2).sum())

    nested = nested_grid_selection(folds, candidates, GridProblem(fit, loss), count=5)
    return nested, nested.out_of_fold(folds, lambda model, rows: np.full(rows.size, model))


def _level_two(
    folds: np.ndarray, inputs: np.ndarray, feature: np.ndarray, labels: np.ndarray
) -> tuple[object, np.ndarray]:
    """A cross-validated choice of whether to split the rows by a feature, isotonic maps after."""
    split = feature > 0.5

    def sse(groups: list[np.ndarray], training: tuple[int, ...]) -> float:
        total = 0.0
        for held in training:
            for group in groups:
                train = group & in_folds(folds, training) & (folds != held)
                test = group & (folds == held)
                if train.any() and test.any():
                    m = fit_isotonic(inputs[train], labels[train])
                    total += float(((m(inputs[test]) - labels[test]) ** 2).sum())
        return total

    def choose(training: tuple[int, ...]) -> bool:
        every = np.ones(folds.size, bool)
        return sse([split, ~split], training) < sse([every], training)

    def fit(rows: np.ndarray, use_split: bool) -> dict[bool, object]:
        mask = np.zeros(folds.size, bool)
        mask[rows] = True
        if not use_split:
            return {False: fit_isotonic(inputs[mask], labels[mask])}
        return {
            s: fit_isotonic(inputs[mask & (split == s)], labels[mask & (split == s)])
            for s in (False, True)
        }

    def score(model: dict[bool, object], rows: np.ndarray) -> np.ndarray:
        keys = split[rows] if True in model else np.zeros(rows.size, bool)
        out = np.empty(rows.size)
        for s, m in model.items():
            out[keys == s] = m(inputs[rows][keys == s])  # type: ignore[operator]
        return out

    nested = nested_cross_validated(folds, choose, fit, count=5)
    return nested, nested.out_of_fold(folds, score)


def _level_three(folds: np.ndarray, inputs: np.ndarray, labels: np.ndarray) -> np.ndarray:
    """A map fitted per fold with no choice: an isotonic recalibration."""
    nested = nested_cross_validated(
        folds,
        lambda training: None,
        lambda rows, _: fit_isotonic(inputs[rows], labels[rows]),
        count=5,
    )
    return nested.out_of_fold(folds, lambda model, rows: model(inputs[rows]))


def test_a_fold_model_trained_on_no_row_is_refused() -> None:
    # Every row in fold 2: the model scoring fold 2 would be fitted on nothing.
    folds = np.full(6, 2)
    with pytest.raises(EmptyFoldModel, match="every training row is in fold 2"):
        nested_cross_validated(folds, lambda _training: None, lambda rows, _c: rows.size, count=5)


def test_every_level_scores_a_protein_with_models_that_excluded_its_fold() -> None:
    _, folds, feature, labels = _stack_data()
    one, first = _level_one(folds, labels)
    two, _ = _level_two(folds, first, feature, labels)
    for nested in (one, two):
        for fit in nested.fold_fits:  # type: ignore[attr-defined]
            assert fit.fold not in fit.training_folds


def test_flipping_one_proteins_labels_moves_the_full_choice_and_none_of_its_own_scores() -> None:
    protein, folds, feature, labels = _stack_data()
    flipped = labels.copy()
    flipped[protein == FLIPPED] = 0.0
    mine = protein == FLIPPED
    fold = int(folds[mine][0])

    one, first = _level_one(folds, labels)
    one_flipped, first_flipped = _level_one(folds, flipped)
    assert one.full_choice != one_flipped.full_choice  # type: ignore[attr-defined]
    assert one.fold_fits[fold].choice == one_flipped.fold_fits[fold].choice  # type: ignore[attr-defined]
    assert np.array_equal(first[mine], first_flipped[mine])
    assert not np.array_equal(first[~mine], first_flipped[~mine])

    # Above the first level: the same inputs for the other proteins, the flipped labels.
    _, second = _level_two(folds, first, feature, labels)
    _, second_flipped = _level_two(folds, first, feature, flipped)
    assert np.array_equal(second[mine], second_flipped[mine])
    # Its own second-level score is the same in both runs, so the third level's inputs are.
    third = _level_three(folds, second, labels)
    third_flipped = _level_three(folds, second, flipped)
    assert np.array_equal(third[mine], third_flipped[mine])
