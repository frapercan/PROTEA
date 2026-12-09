"""The stratum mixture's pure pieces: the strata tree, the nested fit, the table and the apply.

Two members on rows of two strata: in one stratum the labels follow member ``a``'s
probability and member ``b`` is noise, in the other the roles swap. The fit weighs the
member that is right in each stratum; an infinite pull, or two strata that behave
alike, leave every stratum with the root's weights; the selector takes one member per
stratum. A protein's labels flipped in fold ``f`` leave the out-of-fold scores of fold
``f`` and the choice ``S_f`` unchanged (the provenance test of the ladder's design 2.5),
and the table is the same bytes when it is fitted again.
"""

from __future__ import annotations

import math

import numpy as np
import pytest

from protea.core.stratum_mixture import (
    ONE_MEMBER_PER_STRATUM,
    SIMPLEX,
    MixtureInputs,
    MixtureTable,
    StratumTree,
    StratumUnreadable,
    fit_mixture,
    key_text,
    leaf_path,
    mixed_scores,
    path_outside_photo,
)
from protea.core.stratum_mixture.apply import explanation
from protea.core.stratum_mixture.fit import loss, merged_rows, solve_weights
from protea.core.stratum_mixture.table import (
    PARQUET_COLUMNS,
    read_parquet_header,
)
from protea.core.window_placement import TargetPlacement

CLOSE = ("NK", "MFO", ">90", "<=512")
DISTANT = ("NK", "MFO", "<=30", "<=512")
OTHER_ASPECT = ("LK", "BPO", "30-60", "512-1024")
MEMBERS = ("a", "b")


def _world(
    seed: int = 7, proteins: int = 400, terms: int = 12, alike: bool = False
) -> tuple[MixtureInputs, np.ndarray]:
    """Rows of two strata of one aspect; the labels follow ``a`` in one and ``b`` in the other.

    Returns the inputs and each row's protein. A protein's rows share its fold.
    """
    rng = np.random.default_rng(seed)
    protein = np.repeat(np.arange(proteins), terms)
    n = protein.size
    path_of_protein = (np.arange(proteins) % 2).astype(np.int64)
    path_of_row = path_of_protein[protein]
    right = rng.beta(0.6, 1.4, n)
    noise = rng.uniform(0.0, 1.0, n)
    labels = (rng.uniform(0.0, 1.0, n) < right).astype(np.float64)
    first = path_of_row == 0 if not alike else np.ones(n, dtype=bool)
    probabilities = np.column_stack((np.where(first, right, noise), np.where(first, noise, right)))
    folds = (np.arange(proteins) * 7 % 5)[protein].astype(np.int64)
    return (
        MixtureInputs(
            members=MEMBERS,
            probabilities=probabilities,
            paths=[CLOSE, DISTANT],
            path_of_row=path_of_row,
            labels=labels,
            fitting=np.ones(n, dtype=bool),
            mass=rng.uniform(0.5, 2.0, terms)[np.tile(np.arange(terms), proteins)],
            folds=folds,
        ),
        protein,
    )


def _node(table: MixtureTable, key: tuple[str, ...]) -> int:
    return next(i for i, node in enumerate(table.nodes) if node.key == key)


def test_a_leaf_path_reads_the_bands_every_reading_is_stratified_on() -> None:
    assert leaf_path("NK", "MFO", 45.0, 600) == ("NK", "MFO", "30-60", "512-1024")
    assert leaf_path("PK", "CCO", None, 3000) == ("PK", "CCO", "none", ">2048")
    assert leaf_path("LK", "BPO", 100.0, 10) == ("LK", "BPO", ">90", "<=512")
    with pytest.raises(StratumUnreadable):
        leaf_path("XX", "MFO", 10.0, 10)
    with pytest.raises(StratumUnreadable):
        leaf_path("NK", "F", 10.0, 10)


def test_the_tree_holds_every_prefix_parents_first_with_consecutive_leaves() -> None:
    tree = StratumTree.over([DISTANT, OTHER_ASPECT, CLOSE, CLOSE])
    assert tree.keys[0] == ()
    assert [key_text(k) for k in tree.keys] == [
        "all",
        "NK:MFO",
        "LK:BPO",
        "NK:MFO|<=30",
        "NK:MFO|>90",
        "LK:BPO|30-60",
        "NK:MFO|<=30|<=512",
        "NK:MFO|>90|<=512",
        "LK:BPO|30-60|512-1024",
    ]
    assert all(tree.parents[n] < n for n in range(1, tree.size))
    nk_mfo = tree.keys.index(("NK", "MFO"))
    assert (tree.first_leaf[nk_mfo], tree.last_leaf[nk_mfo]) == (0, 2)
    assert (tree.first_leaf[0], tree.last_leaf[0]) == (0, 3)
    assert tree.leaf_index([OTHER_ASPECT, CLOSE]).tolist() == [2, 1]


def test_each_stratum_weighs_the_member_that_is_right_in_it() -> None:
    inputs, _ = _world()
    table = fit_mixture(inputs, count=5).table()
    close = table.nodes[_node(table, CLOSE[:3])]
    distant = table.nodes[_node(table, DISTANT[:3])]
    assert close.kept and distant.kept
    assert close.weights[0] > 0.8 > close.weights[1]
    assert distant.weights[1] > 0.8 > distant.weights[0]
    assert all(math.isclose(sum(node.weights), 1.0, abs_tol=1e-9) for node in table.nodes)
    assert all(min(node.weights) >= 0.0 for node in table.nodes)


def test_strata_that_behave_alike_inherit_the_root_weights() -> None:
    inputs, _ = _world(alike=True)
    table = fit_mixture(inputs, count=5).table()
    root = np.array(table.nodes[0].weights)
    assert root[0] > 0.8
    for node in table.nodes[1:]:
        assert np.max(np.abs(np.array(node.weights) - root)) < 0.1
        if not node.kept:
            assert node.weights_level < node.level


def test_an_infinite_pull_leaves_the_parent_weights() -> None:
    rows = (np.array([[0.9, 0.1], [0.2, 0.8]]), np.array([1.0, 0.0]), np.array([1.0, 1.0]))
    target = np.array([0.3, 0.7])
    assert solve_weights(rows, target, math.inf, SIMPLEX).tolist() == [0.3, 0.7]
    free = solve_weights(rows, target, 0.0, SIMPLEX)
    pulled = solve_weights(rows, target, 1e6, SIMPLEX)
    assert free[0] > 0.9
    assert abs(pulled[0] - 0.3) < abs(free[0] - 0.3)
    assert loss(*rows, free) <= loss(*rows, pulled)


def test_the_selector_takes_one_member_per_stratum() -> None:
    inputs, _ = _world()
    table = fit_mixture(inputs, count=5, weighting=ONE_MEMBER_PER_STRATUM).table()
    assert table.weighting == ONE_MEMBER_PER_STRATUM
    assert table.nodes[_node(table, CLOSE[:3])].weights == (1.0, 0.0)
    assert table.nodes[_node(table, DISTANT[:3])].weights == (0.0, 1.0)
    assert all(sorted(node.weights) == [0.0, 1.0] for node in table.nodes)


def test_a_proteins_flipped_labels_leave_its_folds_scores_and_choice_unchanged() -> None:
    inputs, protein = _world()
    fitted = fit_mixture(inputs, count=5)
    scores = fitted.out_of_fold(inputs.path_of_row, inputs.folds, inputs.probabilities)
    flipped_protein = 3
    fold = int(inputs.folds[protein == flipped_protein][0])
    labels = inputs.labels.copy()
    mine = protein == flipped_protein
    labels[mine] = 1.0 - labels[mine]
    flipped_inputs = MixtureInputs(**{**inputs.__dict__, "labels": labels})
    flipped = fit_mixture(flipped_inputs, count=5)
    again = flipped.out_of_fold(inputs.path_of_row, inputs.folds, inputs.probabilities)
    in_fold = inputs.folds == fold
    assert np.array_equal(scores[in_fold], again[in_fold])
    before, after = fitted.folds[fold], flipped.folds[fold]
    assert before.strength == after.strength
    assert np.array_equal(before.kept, after.kept)
    assert before.curve == after.curve
    assert np.array_equal(before.model, after.model)
    changed = [f for f in range(5) if f != fold and fitted.folds[f].curve != flipped.folds[f].curve]
    assert changed, "the flip is read by the folds that may read it"


def test_the_table_is_the_same_bytes_when_fitted_again() -> None:
    inputs, _ = _world()
    first = fit_mixture(inputs, count=5).table()
    second = fit_mixture(inputs, count=5).table()
    assert first.sha256 == second.sha256
    assert MixtureTable.from_document(first.document()).sha256 == first.sha256
    blob = first.parquet({"members": list(MEMBERS)}, {"a": "m-a", "b": None})
    assert read_parquet_header(blob) == {"members": ["a", "b"]}
    import io

    import pyarrow.parquet as pq

    rendered = pq.read_table(io.BytesIO(blob))
    assert tuple(rendered.column_names) == PARQUET_COLUMNS
    assert rendered.num_rows == len(first.nodes) * len(MEMBERS)


def test_a_leaf_the_fitting_windows_never_held_reads_its_deepest_ancestor() -> None:
    inputs, _ = _world()
    table = fit_mixture(inputs, count=5).table()
    unseen_length = ("NK", "MFO", ">90", ">2048")
    assert table.nodes[table.node_for(unseen_length)].key == ("NK", "MFO", ">90")
    assert table.nodes[table.node_for(OTHER_ASPECT)].key == ()


def test_the_apply_mixes_by_the_tables_weights_and_names_the_top_member() -> None:
    inputs, _ = _world()
    table = fit_mixture(inputs, count=5).table()
    probabilities = np.array([[0.9, 0.1], [0.1, 0.9], [0.0, 0.0]])
    mixed = mixed_scores(table, probabilities, [CLOSE, DISTANT], np.array([0, 1, 0]))
    weights = table.weights_matrix()
    for row in range(3):
        node = int(mixed.nodes[row])
        expected = float(np.dot(probabilities[row], weights[node]))
        assert mixed.scores[row] == pytest.approx(expected, abs=1e-12)
    assert mixed.top_members.tolist() == [0, 1, -1]
    said = explanation(table, CLOSE, int(mixed.nodes[0]), int(mixed.top_members[0]))
    assert said["stratum"] == "NK:MFO|>90|<=512"
    assert said["top_member"] == "a"
    assert said["level"] == table.nodes[int(mixed.nodes[0])].weights_level
    assert set(said["weights"]) == set(MEMBERS)
    assert explanation(table, CLOSE, int(mixed.nodes[2]), -1)["top_member"] is None


def test_the_key_outside_a_photo_is_the_placements_key() -> None:
    placement = TargetPlacement(residues=700, identity=42.5, coverage=88.0)
    state = {"P1": {"F": {"GO:0003674"}, "P": set()}}
    from_placement = leaf_path("PK", "MFO", placement.identity, placement.residues)
    assert path_outside_photo("P1", "F", state, 42.5, 700) == from_placement
    assert path_outside_photo("P1", "P", state, 42.5, 700)[0] == "LK"
    assert path_outside_photo("NEW", "C", state, None, 80) == ("NK", "CCO", "none", "<=512")


def test_merged_rows_keep_folds_apart_and_drop_rows_of_no_mass() -> None:
    rows = merged_rows(
        np.array([0, 0, 0, 1]),
        np.array([1, 1, 2, 1]),
        np.array([1.0, 1.0, 1.0, 0.0]),
        np.array([[0.5, 0.5], [0.5, 0.5], [0.5, 0.5], [0.1, 0.2]]),
        np.array([1.0, 2.0, 4.0, 0.0]),
        leaf_count=2,
    )
    assert rows.mass.tolist() == [3.0, 4.0]
    assert rows.folds.tolist() == [1, 2]
    assert rows.starts.tolist() == [0, 2, 2]
