"""The observation mask and the member rules."""

from __future__ import annotations

from protea.core.knowledge_presence.observation import (
    PHOTO,
    TRUTH_ONLY,
    code_observed,
    group_observed,
    is_member,
)


def test_a_neighbour_is_a_member_of_the_photo_rule_only() -> None:
    neighbour = {"superset": False, "truth": False, "curated": False, "neighbour": True}
    assert not is_member(neighbour, TRUTH_ONLY)
    assert is_member(neighbour, PHOTO)
    assert not is_member(None, PHOTO)
    assert is_member({**neighbour, "curated": True}, TRUTH_ONLY)


def test_truth_and_curated_rows_are_always_observed() -> None:
    assert code_observed("IDA", member=False) and code_observed("ISS", member=False)
    assert not code_observed("IEA", member=False) and code_observed("IEA", member=True)
    assert group_observed("truth", member=False) and not group_observed(
        "phylogenetic", member=False
    )
