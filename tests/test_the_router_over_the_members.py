"""The router's contract: its columns, its folds, what a routed row says, and what it refuses."""

from __future__ import annotations

import numpy as np
import pytest

from protea.core.stratum_router import (
    SHAPE_COLUMNS,
    RouterFit,
    RouterShape,
    RouterUnfittable,
    answered_from,
    column_names,
    features,
    fit_router,
    leading_member,
    muted_explanation,
    muted_scores,
    routed_scores,
    row_explanation,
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
    # A stored booster is named by its model text's own sha256, and that text carries the whole
    # parameter block, so the three values of the block beyond the fitting parameters are
    # reported as well: without them two fits whose shape blocks read alike could name boosters
    # of different digests with nothing recorded to say what moved them.
    assert record["shape"]["threads"] == 8
    assert record["shape"]["deterministic"] is True
    assert record["shape"]["force_col_wise"] is True


def test_the_fit_is_told_to_be_reproducible_from_the_same_rows():
    """Without the two flags LightGBM builds its histograms in the order the threads finish, so
    two fits of the same rows with the same seed need not give the same booster and the digest
    the document names would name a booster nothing can rebuild. The thread count is pinned
    beside them because the model text carries it and the digest is that text's own."""
    parameters = RouterShape().parameters()
    assert parameters["deterministic"] is True
    assert parameters["force_col_wise"] is True
    assert parameters["num_threads"] == 8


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


# What a routed row says -----------------------------------------------------------------


def fitted(n: int = 600, members: int = 4, rounds: int = 20) -> tuple[RouterFit, np.ndarray]:
    """A router over :data:`MEMBERS` and the probabilities it was fitted on.

    ``minimum_rows_per_leaf`` is scaled to the rows given. At the shape block's own default of
    200 a fixture of 200 or 50 rows fits one tree of one leaf, a constant model, and every rule
    about muting below would then be asserted against a model no muting can move.
    """
    probabilities, labels, mass, folds = rows(n=n, members=members)
    shape = RouterShape(rounds=rounds, minimum_rows_per_leaf=max(5, n // 40))
    fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=shape)
    assert fit.full.num_trees() > 1, "the fixture must fit a model muting can move"
    return fit, probabilities


def test_an_apply_reads_the_fits_own_scores_through_the_booster_it_stored():
    """The apply builds the columns with the fit's function and reads them in batches."""
    fit, probabilities = fitted()
    assert np.array_equal(
        routed_scores(fit.full, features(probabilities)), fit.scores(probabilities)
    )


def test_a_row_says_the_vector_it_was_answered_from_and_the_score_it_was_given():
    fit, probabilities = fitted()
    columns = features(probabilities)
    routed = routed_scores(fit.full, columns)
    said = row_explanation(
        MEMBERS, [float(v) for v in columns[3]], float(routed[3]), float(routed[3])
    )
    assert set(said) == {"member_probabilities", "vector_shape", "leading_member", "routed_score"}
    assert list(said["member_probabilities"]) == list(MEMBERS)
    assert said["member_probabilities"] == {
        label: pytest.approx(float(v), abs=1e-9)
        for label, v in zip(MEMBERS, probabilities[3], strict=True)
    }
    assert list(said["vector_shape"]) == list(SHAPE_COLUMNS)
    assert said["routed_score"] == pytest.approx(float(routed[3]), abs=1e-9)
    # The leading member is a fact of the inputs: the largest probability on the row.
    assert said["leading_member"] == MEMBERS[int(np.argmax(probabilities[3]))]
    assert leading_member(MEMBERS, [0.0, 0.0, 0.0, 0.0]) is None


def test_a_row_whose_written_score_is_not_the_routers_own_names_no_member():
    """The restoration raised it or added it, so no member answered the score that was written."""
    fit, probabilities = fitted()
    columns = features(probabilities)
    routed = routed_scores(fit.full, columns)
    read = [float(v) for v in columns[0]]
    raised = row_explanation(MEMBERS, read, float(routed[0]), float(routed[0]) + 0.1)
    assert raised["leading_member"] is None
    assert raised["routed_score"] == pytest.approx(float(routed[0]), abs=1e-9)
    assert raised["member_probabilities"] is not None
    added = row_explanation(MEMBERS, None, None, 0.7)
    assert added == {
        "member_probabilities": None,
        "vector_shape": None,
        "leading_member": None,
        "routed_score": None,
    }
    with pytest.raises(ValueError, match="columns against members"):
        row_explanation(MEMBERS, read[:-1], float(routed[0]), float(routed[0]))


def test_muting_a_member_hands_the_model_a_row_features_would_have_made():
    """Muting changes the shape of the vector too, so the shape columns are rebuilt.

    This asserts on the ROW handed to the booster and not only on the score it gives. A score
    cannot see a stale shape column unless the booster happens to split on one, and these
    boosters split on the member columns alone: zeroing one entry of the already-built feature
    matrix and leaving the six summaries stale, which is the exact bug muted_scores exists to
    prevent, gives bit-identical predictions on this fixture.
    """
    fit, probabilities = fitted(n=200)
    muted = muted_scores(fit.full, probabilities)
    assert muted.shape == (len(probabilities), len(MEMBERS))
    seen = []
    for member in range(len(MEMBERS)):
        silenced = probabilities.astype(np.float64).copy()
        silenced[:, member] = 0.0
        rebuilt = features(silenced)
        assert np.array_equal(muted[:, member], routed_scores(fit.full, rebuilt))

        # The row the booster was handed must be the row features() makes of the silenced
        # vector, summaries and all, and NOT the original row with one entry set to zero.
        stale = features(probabilities).copy()
        stale[:, member] = 0.0
        differs = ~np.isclose(rebuilt[:, len(MEMBERS) :], stale[:, len(MEMBERS) :])
        seen.append(bool(differs.any()))
    assert all(seen), "muting must move the shape summaries, or there is nothing to rebuild"


def test_the_member_a_row_is_answered_from_is_the_one_whose_muting_lowers_it_most():
    fit, probabilities = fitted(n=200)
    routed = routed_scores(fit.full, features(probabilities))
    muted = muted_scores(fit.full, probabilities)
    lowered = routed[:, None] - muted
    answered = [answered_from(MEMBERS, float(routed[i]), muted[i]) for i in range(len(routed))]
    # Without this the loop below only ever takes its "no member is named" branch, and the rule
    # the function exists for is asserted by nothing: replacing its body with `return None` would
    # leave this test passing.
    assert sum(name is not None for name in answered) > len(routed) // 10
    for i, name in enumerate(answered):
        if lowered[i].max() > 0.0:
            assert name == MEMBERS[int(np.argmax(lowered[i]))]
        else:
            assert name is None  # no member's silence lowers the score, so none is named
    # Muting is not a decomposition: the deltas do not add up to the score.
    assert not np.allclose(lowered.sum(axis=1), routed)


def test_what_muting_says_of_a_row_follows_the_same_own_row_rule():
    fit, probabilities = fitted(n=50)
    routed = routed_scores(fit.full, features(probabilities))
    muted = muted_scores(fit.full, probabilities)
    own = muted_explanation(MEMBERS, float(routed[1]), muted[1], float(routed[1]))
    assert list(own["muted"]) == list(MEMBERS)
    assert own["answered_from"] in (*MEMBERS, None)
    raised = muted_explanation(MEMBERS, float(routed[1]), muted[1], float(routed[1]) + 0.1)
    assert raised["muted"] == own["muted"] and raised["answered_from"] is None
    assert muted_explanation(MEMBERS, None, None, 0.4) == {"muted": None, "answered_from": None}


# That the flags do what the record claims ------------------------------------------------


class _StoreThatKeepsWhatItIsGiven:
    """A calibration store that keeps the bodies put in it, and answers nothing else."""

    def __init__(self) -> None:
        self.bodies: dict[str, bytes] = {}

    def put(self, key: str, body: bytes) -> None:
        self.bodies[key] = body


def test_two_fits_of_the_same_rows_name_the_same_booster() -> None:
    """The flags are asserted elsewhere from the parameter block, which is what the fit is TOLD.
    This asserts what it DOES: the document names each booster by its model text's own sha256,
    so if two fits of identical rows under identical shape produced different text the digest
    would name a booster nothing can rebuild and the record's reproducibility claim would be
    empty. The digest is taken through the deployed call site rather than recomputed here.
    """
    from protea.core.operations._boosters import stored_booster

    probabilities, labels, mass, folds = rows()
    shape = RouterShape(rounds=20, seed=11, minimum_rows_per_leaf=15)
    digests = []
    for _ in range(2):
        fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=shape)
        store = _StoreThatKeepsWhatItIsGiven()
        digests.append(
            [
                stored_booster(store, "stratum_router", fit.models[f], {})["sha256"]
                for f in sorted(fit.models)
            ]
            + [stored_booster(store, "stratum_router", fit.full, {})["sha256"]]
        )
    assert digests[0] == digests[1], "the same rows under the same shape named other boosters"
    assert len(set(digests[0])) == len(digests[0]), "two of one fit's boosters share a digest"


def test_a_different_seed_names_a_different_booster() -> None:
    """The converse, so the test above cannot pass on a model too small to differ at all."""
    from protea.core.operations._boosters import stored_booster

    probabilities, labels, mass, folds = rows()
    named = []
    for seed in (11, 12):
        shape = RouterShape(rounds=20, seed=seed, minimum_rows_per_leaf=15)
        fit = fit_router(MEMBERS, probabilities, labels, mass, folds, shape=shape)
        named.append(stored_booster(_StoreThatKeepsWhatItIsGiven(), "k", fit.full, {})["sha256"])
    assert named[0] != named[1], "the seed moved nothing, so the fixture cannot show determinism"
