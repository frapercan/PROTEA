"""The gate through a reading: two readings compared through the arms they read.

The direct gate is the seal on the two sets. Through the reading, the two sets must
be readings of one input each under one label, each reading's weights fitted on the
sets of its input's own arm; their recipes must agree unless the
axis names ``reading`` (and must differ when it does); every other identity field but
their method and their inputs must agree; and the rest of the axis is then held
against the two inputs, so it names what moved between the arms. The applied sets'
new meta keys are classified: ``input_identities`` identity, ``input_sets`` execution.
"""

from __future__ import annotations

import pytest

from protea.core.method_seal import (
    EXECUTION_ONLY_FIELDS,
    METHOD_IDENTITY_FIELDS,
    CrossedMethodAxes,
    GateSide,
    assert_gate,
    identity_digest,
)
from protea.core.operating_point.window_fields import ArmAtWindow

RECIPE = {
    "calibrator": "isotonic",
    "strata": ["cell"],
    "identity": "local",
    "merge": "adjacent_out_of_fold_brier",
    "folds": {"count": 5, "seed": "ladder-folds-1", "digest": "d" * 64},
    "fitting_windows": ["w1", "w2", "w3"],
    "sources": [{"label": "arm", "kind": "nearest_neighbour"}],
}


def _row(name: str, **meta: object) -> dict:
    return {
        "id": name,
        "embedding_config_id": None,
        "annotation_set_id": "corpus-211",
        "ontology_snapshot_id": "onto-211",
        "query_set_id": "targets",
        "limit_per_entry": 10,
        "distance_threshold": None,
        "method_id": f"method-{name}",
        "meta": {
            "code_revision": "a" * 40,
            "dependency_revisions": {"protea-method": "abc"},
            "evaluation_set_id": "window-227",
            **meta,
        },
    }


def _input(name: str, scoring: str) -> dict:
    row = _row(name, scoring={"preset": scoring})
    row["method_id"] = None
    row["embedding_config_id"] = "ankh-base"
    return row


def _at_fitting_windows(arm: dict) -> dict[str, ArmAtWindow]:
    """The same arm's sets at the three fitting windows: what a reading's weights fit on."""
    return {
        window: ArmAtWindow(
            row={
                **arm,
                "id": f"{arm['id']}-{window}",
                "meta": {**arm["meta"], "evaluation_set_id": window},
            }
        )
        for window in RECIPE["fitting_windows"]
    }


def _reading(
    name: str, arm: dict, recipe: dict | None = None, fitted_on: dict | None = None
) -> GateSide:
    row = _row(
        name,
        input_identities={"arm": identity_digest(arm)},
        input_sets={"arm": arm["id"]},
    )
    return GateSide(
        row=row,
        name=name,
        label="arm",
        input_row=arm,
        recipe=recipe or RECIPE,
        fit_arms=_at_fitting_windows(fitted_on or arm),
        input_arm=ArmAtWindow(row=arm),
    )


def test_the_apply_keys_are_classified() -> None:
    assert "input_identities" in METHOD_IDENTITY_FIELDS
    assert "input_sets" in EXECUTION_ONLY_FIELDS


def test_the_information_accretion_table_of_an_apply_is_its_identity() -> None:
    """The trees over the sources weight their columns by a window's information-accretion
    table, so a set applied with another table is another method, and a comparison of two
    such sets names the difference rather than meeting a field nobody classified."""
    assert "information_accretion_set" in METHOD_IDENTITY_FIELDS
    table = {"id": "accretion-211", "sha256": "e" * 64}
    trees = _row("trees", information_accretion_set=table)
    other = _row("trees", information_accretion_set={**table, "id": "accretion-other"})
    assert identity_digest(trees) != identity_digest(other)


def test_the_identity_digest_is_the_canonical_identity() -> None:
    a = _input("a", "embedding_only")
    assert identity_digest(a) == identity_digest(dict(reversed(list(a.items()))))
    assert identity_digest(a) != identity_digest(_input("a", "vote_fraction"))


def test_through_the_reading_the_axis_is_what_moved_between_the_arms() -> None:
    first, second = _input("in-1", "embedding_only"), _input("in-2", "vote_fraction")
    axis = assert_gate(
        "through_reading", ["scoring"], _reading("r1", first), _reading("r2", second)
    )
    assert axis == ("scoring",)
    with pytest.raises(CrossedMethodAxes, match="scoring"):
        assert_gate("through_reading", [], _reading("r1", first), _reading("r2", second))
    with pytest.raises(CrossedMethodAxes):
        assert_gate("direct", ["scoring"], _reading("r1", first), _reading("r2", second))


def test_readings_with_different_recipes_declare_the_reading() -> None:
    arm = _input("in-1", "embedding_only")
    regime = {**RECIPE, "strata": ["cell", "source", "identity_band"]}
    per_stratum, per_cell = _reading("r7", arm, regime), _reading("r5", arm)
    with pytest.raises(CrossedMethodAxes, match="declare 'reading'"):
        assert_gate("through_reading", [], per_stratum, per_cell)
    assert assert_gate("through_reading", ["reading"], per_stratum, per_cell) == ("reading",)
    with pytest.raises(CrossedMethodAxes, match="their recipes agree"):
        assert_gate("through_reading", ["reading"], _reading("a", arm), _reading("b", arm))


def test_a_reading_that_keeps_the_raw_order_within_blocks_declares_the_reading() -> None:
    # A recipe without the key keeps no order: it is the recipe of every earlier fit.
    arm = _input("in-1", "embedding_only")
    keeping = _reading("kept", arm, {**RECIPE, "keep_raw_order_within_blocks": True})
    with pytest.raises(CrossedMethodAxes, match="keep_raw_order_within_blocks"):
        assert_gate("through_reading", [], keeping, _reading("plain", arm))
    assert assert_gate("through_reading", ["reading"], keeping, _reading("plain", arm)) == (
        "reading",
    )


def test_a_reading_differing_in_another_field_is_refused() -> None:
    arm = _input("in-1", "embedding_only")
    other = _reading("r2", arm)
    other.row["query_set_id"] = "another-population"
    with pytest.raises(CrossedMethodAxes, match="query_set_id"):
        assert_gate("through_reading", [], _reading("r1", arm), other)


def test_a_reading_whose_weights_were_fitted_on_another_arm_is_refused() -> None:
    first, second = _input("in-1", "embedding_only"), _input("in-2", "vote_fraction")
    transposed = _reading("r2", second, fitted_on=first)
    with pytest.raises(CrossedMethodAxes, match="fitted on another arm.*scoring"):
        assert_gate("through_reading", ["scoring"], _reading("r1", first), transposed)
    unfitted = _reading("r3", second)
    unfitted = GateSide(row=unfitted.row, name="r3", label="arm", input_row=second, recipe=RECIPE)
    with pytest.raises(CrossedMethodAxes, match="weights fitted on raw sets"):
        assert_gate("through_reading", ["scoring"], _reading("r1", first), unfitted)


def test_a_set_that_is_not_a_reading_of_one_input_is_refused_through_the_reading() -> None:
    arm = _input("in-1", "embedding_only")
    with pytest.raises(CrossedMethodAxes, match="not a reading of one input"):
        assert_gate("through_reading", [], GateSide(row=arm, name="raw"), _reading("r", arm))
    other_label = _reading("r2", arm)
    other_label = GateSide(
        row=other_label.row,
        name="r2",
        label="other",
        input_row=arm,
        recipe=RECIPE,
        fit_arms=other_label.fit_arms,
        input_arm=other_label.input_arm,
    )
    with pytest.raises(CrossedMethodAxes, match="one label"):
        assert_gate("through_reading", [], _reading("r1", arm), other_label)


def test_the_reading_axis_belongs_to_the_gate_through_the_reading() -> None:
    arm = _input("in-1", "embedding_only")
    with pytest.raises(CrossedMethodAxes, match="only the gate through the reading"):
        assert_gate("direct", ["reading"], _reading("a", arm), _reading("b", arm))
    with pytest.raises(CrossedMethodAxes, match="unknown method gate"):
        assert_gate("sideways", [], _reading("a", arm), _reading("b", arm))
