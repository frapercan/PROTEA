"""The own-annotation ranker's nested fit and its apply, on synthetic rows.

The fit's choices are nested in the shared folds: a fold's choice and its out-of-fold
scores never read its own labels (the provenance test of the ladder's design, 2.5),
the inner curves stop with the patience every curve and their sum share, the choices
are the curves' least values in the declared order, and a rerun gives the same trees.
The apply reads a table through the model's declared inputs and restores each
candidate within its target's candidates, which is the platform's hierarchy
restoration kept to the candidates. The boosters the operation stores are held
to the kind and the digest their entries in the weights document name.
"""

from __future__ import annotations

import hashlib

import numpy as np
import pyarrow as pa
import pytest
from pydantic import ValidationError

from protea.core.hierarchy_restoration import restore
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations.fit_own_annotation_ranker import (
    FitOwnAnnotationRankerPayload,
    booster_entries,
)
from protea.core.own_annotation_ranker.apply import (
    ModelInputs,
    booster_scores,
    candidate_ancestry,
    ranked_rows,
    restored_within_candidates,
)
from protea.core.own_annotation_ranker.fit import (
    GRID,
    Candidate,
    GridPoint,
    TrainingRows,
    feature_importance,
    fit_ranker,
    train_booster,
)

#: A small grid and patience, so a fit takes a second.
SMALL = (GridPoint(4, 10), GridPoint(8, 20))
PATIENCE, MAXIMUM = 5, 60


def _rows(labels_flip: int | None = None, seed: int = 7) -> TrainingRows:
    rng = np.random.default_rng(seed)
    n = 1000
    x = rng.normal(size=(n, 2))
    aspect = rng.integers(0, 3, size=n).astype(np.float64)
    folds = np.arange(n) % 5
    logits = 1.5 * x[:, 0] - x[:, 1] + 0.5 * (aspect == 1)
    labels = (rng.random(n) < 1 / (1 + np.exp(-logits))).astype(np.float64)
    if labels_flip is not None:
        labels = np.where(folds == labels_flip, 1.0 - labels, labels)
    return TrainingRows(
        matrix=np.column_stack([x, aspect]),
        labels=labels,
        folds=folds,
        feature_names=("x", "y", "aspect"),
        categorical=("aspect",),
    )


def _fit(data: TrainingRows):
    return fit_ranker(data, 5, grid=SMALL, patience=PATIENCE, maximum=MAXIMUM)


def _oof(fitted, data: TrainingRows) -> np.ndarray:
    return fitted.nested.out_of_fold(data.folds, lambda m, rows: m.predict(data.matrix[rows]))


def test_the_declared_grid_is_leaves_by_minimum_leaf() -> None:
    assert [(p.leaves, p.minimum_leaf) for p in GRID] == [(15, 50), (15, 200), (63, 50), (63, 200)]
    assert GRID[0].parameters()["deterministic"] is True


def test_a_rerun_gives_the_same_trees_and_scores() -> None:
    data = _rows()
    first, second = _fit(data), _fit(data)
    assert first.nested.full_model.model_to_string() == second.nested.full_model.model_to_string()
    assert np.array_equal(_oof(first, data), _oof(second, data))
    assert first.record() == second.record()


def test_the_curves_stop_with_one_patience_and_the_choices_are_their_least_values() -> None:
    data = _rows()
    fitted = _fit(data)
    record = fitted.record()
    for point, curves in fitted.curves.items():
        length = curves.shape[1]
        pooled = curves.sum(axis=0)
        assert length == MAXIMUM or (
            length - 1 - int(np.argmin(pooled)) >= PATIENCE
            and all(length - 1 - int(np.argmin(c)) >= PATIENCE for c in curves)
        ), point
    candidates = [
        Candidate(p, r)
        for p in sorted(fitted.curves)
        for r in range(1, fitted.curves[p].shape[1] + 1)
    ]
    for fold in record["outer_folds"]:
        inner = np.concatenate([fitted.curves[p][fold["fold"]] for p in sorted(fitted.curves)])
        chosen = candidates[int(np.argmin(inner))]
        assert fold["choice"]["leaves"] == SMALL[chosen.point].leaves
        # the rounds were chosen on three folds and rescaled to the four the model trains on
        assert fold["choice"]["rounds"] == max(1, round(chosen.rounds * fold["rescale"]))
    pooled = np.concatenate([fitted.curves[p].sum(axis=0) for p in sorted(fitted.curves)])
    best = candidates[int(np.argmin(pooled))]
    assert record["full"]["choice"]["leaves"] == SMALL[best.point].leaves


def test_a_folds_labels_move_neither_its_choice_nor_its_out_of_fold_scores() -> None:
    data, flipped = _rows(), _rows(labels_flip=0)
    before, after = _fit(data), _fit(flipped)
    in_zero = data.folds == 0
    assert np.array_equal(_oof(before, data)[in_zero], _oof(after, flipped)[in_zero])
    assert before.nested.fold_fits[0].choice == after.nested.fold_fits[0].choice
    # every other fold read fold 0's labels, so their scores do move
    assert not np.array_equal(_oof(before, data)[~in_zero], _oof(after, flipped)[~in_zero])


def test_a_fit_with_an_empty_fold_is_refused() -> None:
    data = _rows()
    keep = data.folds != 3
    sparse = TrainingRows(
        data.matrix[keep], data.labels[keep], data.folds[keep], data.feature_names, data.categorical
    )
    with pytest.raises(ValueError, match=r"folds \[3\] hold no row"):
        _fit(sparse)


def test_the_importance_is_a_share_of_the_gain() -> None:
    booster = train_booster(_rows(), np.arange(800), SMALL[0], 20)
    shares = feature_importance(booster)
    assert set(shares) == {"x", "y", "aspect"} and sum(shares.values()) == pytest.approx(1.0)
    assert next(iter(shares)) == "x"


class _StoreThatKeepsWhatItIsGiven:
    """A calibration store that keeps the bodies put in it, and answers nothing else."""

    def __init__(self) -> None:
        self.bodies: dict[str, bytes] = {}

    def put(self, key: str, body: bytes) -> None:
        self.bodies[key] = body


def test_the_boosters_are_stored_under_the_rankers_kind_and_their_own_digest() -> None:
    """What the fit's own call site writes, held to the bytes the store received.

    The apply resolves a booster through the uri its entry carries, so a booster written under
    another mechanism's kind still applies and only the store's key names lie: nothing
    downstream fails, and nothing warns. The entries are therefore held here to the ranker's
    own kind, to the digest of the body the store was given, and to naming the choice, and the
    fold, the fit made.
    """
    fitted = _fit(_rows())
    nested = fitted.nested
    store = _StoreThatKeepsWhatItIsGiven()
    entries = booster_entries(store, fitted)
    assert set(entries) == {"full", "folds"}
    assert set(entries["full"]) == {"choice", "uri", "sha256", "bytes"}
    assert all(set(e) == {"fold", "choice", "uri", "sha256", "bytes"} for e in entries["folds"])
    assert entries["full"]["choice"] == fitted.describe(nested.full_choice)
    assert [entry["fold"] for entry in entries["folds"]] == [
        fold_fit.fold for fold_fit in nested.fold_fits
    ]
    assert [entry["choice"] for entry in entries["folds"]] == [
        fitted.describe(fold_fit.choice) for fold_fit in nested.fold_fits
    ]
    models = [nested.full_model, *(fold_fit.model for fold_fit in nested.fold_fits)]
    for entry, model in zip([entries["full"], *entries["folds"]], models, strict=True):
        body = model.model_to_string().encode()
        digest = hashlib.sha256(body).hexdigest()
        assert entry["uri"] == f"model-weights/own_annotation_ranker/booster-{digest}.txt"
        assert store.bodies[entry["uri"]] == body
        assert entry["sha256"] == digest and entry["bytes"] == len(body)
    assert len(store.bodies) == len(models)


def _table() -> pa.Table:
    return pa.table(
        {
            "accession": ["P1", "P1", "P1", "P2"],
            "go_id": ["A", "B", "D", "A"],
            "aspect": ["P", "P", "P", "F"],
            "x": [0.1, -2.0, 3.0, 0.0],
            "y": [0.0, 1.0, -1.0, 0.0],
            "kind": ["F", "P", "P", "C"],
        }
    )


def test_the_inputs_encode_the_categories_and_refuse_another_booster() -> None:
    inputs = ModelInputs((("x", "x"), ("y", "y"), ("aspect", "kind")), {"kind": ("P", "F", "C")})
    matrix = inputs.matrix(_table())
    assert matrix[:, 2].tolist() == [1.0, 0.0, 0.0, 2.0]
    unknown = ModelInputs((("aspect", "kind"),), {"kind": ("P",)}).matrix(_table())
    assert np.isnan(unknown[0, 0]) and unknown[1, 0] == 0.0
    assert ModelInputs.from_document(inputs.document()) == inputs
    booster = train_booster(_rows(), np.arange(800), SMALL[0], 10)
    with pytest.raises(ValueError, match="read one column as another"):
        ModelInputs((("y", "y"), ("x", "x"), ("aspect", "kind")), {}).refuse_unless_booster(booster)
    assert booster_scores(booster, inputs, _table()).shape == (4,)


def test_the_restoration_is_the_platforms_kept_to_the_candidates() -> None:
    # B under A, D under B: a candidate takes the best of its candidates below it.
    ancestry = candidate_ancestry([("A", []), ("B", ["A"]), ("D", ["B", "A"]), ("R", [])])
    table = _table()
    scores = np.array([0.1, 0.4, 0.3, 0.2])
    restored = restored_within_candidates(table, scores, ancestry)
    assert restored.tolist() == [0.4, 0.4, 0.3, 0.2]
    raw = pa.table(
        {"protein_accession": table["accession"], "go_id": table["go_id"], "score": scores}
    )
    full = {
        (p, t): s
        for p, t, s in zip(
            *(restore(raw, ancestry)[c].to_pylist() for c in raw.column_names), strict=True
        )
    }
    assert restored.tolist() == [
        full[k]
        for k in zip(table["accession"].to_pylist(), table["go_id"].to_pylist(), strict=True)
    ]
    assert restore(raw, ancestry).equals(restore_with_counts(raw, ancestry)[0])


def test_the_ranked_rows_keep_the_tables_order_and_keys() -> None:
    inputs = ModelInputs((("x", "x"), ("y", "y"), ("aspect", "kind")), {"kind": ("P", "F", "C")})
    booster = train_booster(_rows(), np.arange(800), SMALL[0], 10)
    ancestry = candidate_ancestry([("A", []), ("B", ["A"]), ("D", ["B", "A"])])
    rows = list(ranked_rows(booster, inputs, _table(), ancestry))
    assert [(a, t, asp) for a, t, asp, _ in rows] == [
        ("P1", "A", "P"),
        ("P1", "B", "P"),
        ("P1", "D", "P"),
        ("P2", "A", "F"),
    ]
    assert rows[0][3] >= max(rows[1][3], rows[2][3]) and rows[1][3] >= rows[2][3]


WINDOW, OTHER = "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"
SET = "00000000-0000-0000-0000-0000000000aa"


def _payload(**changes: object) -> dict[str, object]:
    return {
        "name": "ranker-toy",
        "fitting_windows": [WINDOW],
        "candidate_sets": {WINDOW: SET},
        "folds": {"count": 5, "seed": "ladder-folds-1"},
        "information_accretion_set_ids": {WINDOW: SET},
        **changes,
    }


def test_the_payload_names_one_candidates_set_per_fitting_window() -> None:
    assert FitOwnAnnotationRankerPayload.model_validate(_payload()).evidence_channels is None
    with pytest.raises(ValidationError, match="one own annotations set per fitting window"):
        FitOwnAnnotationRankerPayload.model_validate(_payload(candidate_sets={OTHER: SET}))
    with pytest.raises(ValidationError, match="twice"):
        FitOwnAnnotationRankerPayload.model_validate(
            _payload(evidence_channels=["curated", "curated"])
        )
    with pytest.raises(ValidationError):
        FitOwnAnnotationRankerPayload.model_validate(_payload(evidence_channels=["truth"]))
    ordered = FitOwnAnnotationRankerPayload.model_validate(
        _payload(evidence_channels=["orthology_electronic", "curated"])
    )
    assert ordered.evidence_channels == ["curated", "orthology_electronic"]


def test_an_inner_curve_reads_the_boosters_own_scores() -> None:
    """The raw scores summed tree by tree are the booster's: its first tree holds the
    starting average, so the curve's last value is the log loss of its predictions."""
    from protea.core.calibration.nested import FoldLayout
    from protea.core.own_annotation_ranker.fit import inner_curves, log_loss

    data = _rows()
    layout = FoldLayout(5)
    curves = inner_curves(data, SMALL[0], layout, patience=1000, maximum=12)
    assert curves.shape == (5, 12)
    train = np.flatnonzero(np.isin(data.folds, layout.inner_training(0)))
    held = np.flatnonzero(data.folds == layout.inner(0))
    booster = train_booster(data, train, SMALL[0], 12)
    expected = log_loss(data.labels[held], booster.predict(data.matrix[held]))
    assert curves[0, -1] == pytest.approx(expected, rel=1e-12)
