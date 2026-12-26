"""The router's contract: its columns, its folds, and what it refuses."""

from __future__ import annotations

import numpy as np
import pytest

from protea.core.stratum_router import (
    RouterFit,
    SHAPE_COLUMNS,
    RouterShape,
    RouterUnfittable,
    column_names,
    features,
    fit_router,
)

MEMBERS = ("trees", "maximum", "neighbour", "homology")


def rows(n: int = 600, members: int = 4, seed: int = 7):
    rng = np.random.default_rng(seed)
    probabilities = rng.random((n, members)).astype(np.float32) * 0.6
    # One member is right about a recognisable slice of the rows and wrong elsewhere, which is
    # the only structure a router can find and a per-stratum weight cannot.
    recognisable = probabilities[:, 0] > 0.45
    labels = np.where(recognisable, probabilities[:, 1] > 0.3, probabilities[:, 2] > 0.3).astype(
        np.int8
    )
    mass = rng.random(n) + 0.1
    folds = (np.arange(n) % 5).astype(np.int16)
    return probabilities, labels, mass, folds


def test_the_columns_are_the_members_then_the_shape_of_their_vector():
    probabilities, _, _, _ = rows()
    got = features(probabilities)
    assert got.shape == (len(probabilities), len(MEMBERS) + len(SHAPE_COLUMNS))
    assert column_names(MEMBERS)[: len(MEMBERS)] == MEMBERS
    assert column_names(MEMBERS)[len(MEMBERS) :] == SHAPE_COLUMNS
    # The members come first and unchanged, so a column index is a member index.
    assert np.allclose(got[:, : len(MEMBERS)], probabilities)


def test_the_shape_columns_say_what_they_are_named():
    p = np.array([[0.0, 0.5, 0.25, 0.0]], dtype=np.float32)
    got = features(p)[0, len(MEMBERS) :]
    proposing, largest, second, gap, mean, spread = got
    assert proposing == 2
    assert largest == pytest.approx(0.5)
    assert second == pytest.approx(0.25)
    assert gap == pytest.approx(0.25)
    assert mean == pytest.approx(0.1875)
    assert spread == pytest.approx(float(np.std(p)))


def test_a_single_member_still_has_a_second_largest_of_zero():
    """One member is a degenerate vector, not an error: its second largest is nothing."""
    got = features(np.array([[0.4]], dtype=np.float32))[0]
    assert got[0] == pytest.approx(0.4)
    assert got[1 + SHAPE_COLUMNS.index("second_largest")] == pytest.approx(0.0)
    assert got[1 + SHAPE_COLUMNS.index("gap_between_the_two_largest")] == pytest.approx(0.4)


def test_every_row_is_scored_by_the_model_that_did_not_see_its_fold():
    probabilities, labels, mass, folds = rows()
    fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=RouterShape(rounds=20))
    assert sorted(fit.models) == [0, 1, 2, 3, 4]
    scored = fit.out_of_fold(probabilities, folds)
    assert scored.shape == labels.shape
    assert ((scored >= 0.0) & (scored <= 1.0)).all()
    # Each fold's model was trained on the rows of the other folds and on no row of its own.
    for fold, count in fit.rows_trained_per_fold.items():
        assert count == int((folds != fold).sum())


def test_the_record_names_the_columns_and_the_choices():
    probabilities, labels, mass, folds = rows()
    fit = fit_router(
        MEMBERS, probabilities, labels, mass, folds, shape=RouterShape(rounds=20, seed=11)
    )
    record = fit.record()
    assert record["members"] == list(MEMBERS)
    assert record["columns"] == list(column_names(MEMBERS))
    assert record["shape"]["seed"] == 11
    assert record["shape"]["rounds"] == 20


def test_rows_of_no_mass_are_dropped_rather_than_learned_from():
    """A row the evaluator reads nothing of can only teach where no score follows."""
    probabilities, labels, mass, folds = rows()
    mute = mass.copy()
    mute[labels == 1] = 0.0
    with pytest.raises(RouterUnfittable, match="one class only"):
        fit_router(MEMBERS, probabilities, labels, mute, folds, shape=RouterShape(rounds=5))


def test_it_refuses_rows_it_cannot_carry():
    probabilities, labels, mass, folds = rows()
    with pytest.raises(RouterUnfittable, match="probability columns"):
        fit_router(MEMBERS[:3], probabilities, labels, mass, folds)
    with pytest.raises(RouterUnfittable, match="information accretion"):
        fit_router(MEMBERS, probabilities, labels, np.zeros_like(mass), folds)
    with pytest.raises(RouterUnfittable, match="only fold"):
        fit_router(
            MEMBERS, probabilities, labels, mass, np.zeros_like(folds), shape=RouterShape(rounds=5)
        )
    with pytest.raises(RouterUnfittable, match="must be"):
        features(np.zeros((4, 0), dtype=np.float32))


def test_the_router_finds_structure_a_single_member_cannot():
    """The point of the mechanism, on rows built so one member is right about a slice."""
    probabilities, labels, mass, folds = rows(n=4000)
    fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=RouterShape(rounds=60))
    scored = fit.out_of_fold(probabilities, folds)

    def pooled(score: np.ndarray) -> float:
        truth = mass[labels == 1].sum()
        best = 0.0
        for tau in np.round(np.arange(0.05, 1.0, 0.05), 2):
            picked = score >= tau
            total = mass[picked].sum() + truth
            if total > 0:
                best = max(best, 2.0 * mass[picked & (labels == 1)].sum() / total)
        return best

    alone = max(pooled(probabilities[:, i].astype(np.float64)) for i in range(len(MEMBERS)))
    assert pooled(scored) > alone


def test_the_fit_also_carries_a_model_over_every_row_for_an_apply():
    """A window the fit never saw has no fold, so an apply reads the model over every row."""
    probabilities, labels, mass, folds = rows()
    fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=RouterShape(rounds=20))
    assert fit.full is not None
    assert fit.rows_in_full == int((mass > 0).sum())
    assert fit.record()["rows_in_full"] == fit.rows_in_full
    # Every fold's model saw fewer rows than the full one, which is the whole point of both.
    assert all(count < fit.rows_in_full for count in fit.rows_trained_per_fold.values())

    scored = fit.scores(probabilities)
    assert scored.shape == labels.shape
    assert ((scored >= 0.0) & (scored <= 1.0)).all()
    # It is NOT the out-of-fold image: the full model saw every row, so they must differ.
    assert not np.allclose(scored, fit.out_of_fold(probabilities, folds))


def test_a_fit_with_no_full_model_refuses_to_be_applied():
    probabilities, labels, mass, folds = rows()
    fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=RouterShape(rounds=5))
    bare = RouterFit(fit.members, fit.shape, fit.models, fit.rows_trained_per_fold)
    with pytest.raises(RouterUnfittable, match="no model over every row"):
        bare.scores(probabilities)


def test_a_fold_with_no_model_is_refused_rather_than_scored_zero():
    """A fabricated constant would enter the registered out-of-fold image and its threshold."""
    probabilities, labels, mass, folds = rows()
    quiet = mass.copy()
    quiet[folds == 4] = 0.0  # fold 4 carries no information accretion, so it gets no model
    fit = fit_router(MEMBERS, probabilities, labels, quiet, folds, shape=RouterShape(rounds=10))
    assert sorted(fit.models) == [0, 1, 2, 3]
    with pytest.raises(RouterUnfittable, match="folds \\[4\\] carry no model"):
        fit.out_of_fold(probabilities, folds)
    # The rows it was fitted on are still scored, which is the image a threshold may use.
    kept = folds != 4
    scored = fit.out_of_fold(probabilities[kept], folds[kept])
    assert scored.shape == labels[kept].shape
    assert not np.isnan(scored).any()


def test_a_member_named_like_a_shape_column_is_refused_by_name():
    """LightGBM refuses a repeated feature name, but does not say which member collided."""
    members = ("trees", "largest", "neighbour")
    with pytest.raises(RouterUnfittable, match="largest"):
        column_names(members)
    probabilities, labels, mass, folds = rows(members=3)
    with pytest.raises(RouterUnfittable, match="shape columns"):
        fit_router(members, probabilities, labels, mass, folds, shape=RouterShape(rounds=5))
