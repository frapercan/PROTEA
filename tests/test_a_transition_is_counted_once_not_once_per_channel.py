"""The joint counts hold a transition once, whatever the channels say about it.

``attribution_counts`` carries one row per channel verdict, so summing its pairs counts the
same (protein, term) movement once for every channel that holds the term. These tests pin
the joint counts beside it: one row per transition, carrying the committee its channels
formed, and no rollup rule applied to it.
"""

from __future__ import annotations

from typing import Any

import pyarrow as pa

from protea.core.observation_model.rules import FAMILIES, PRIMARY_CLASSES, Attribution
from protea.core.observation_model.tally import (
    AttributionTally,
    JOINT_SCHEMA,
    counts_rows,
    joint_rows,
)

STEP = (7, 8)


def _event(group: str, term: str = "GO:0000001", event: str = "gain", **over: Any) -> dict:
    """One channel's row for one (protein, term) movement."""
    row = {
        "accession": "P00001",
        "term": term,
        "earlier": STEP[0],
        "later": STEP[1],
        "group": group,
        "aspect": "MFO",
        "event": event,
        "origin": None,
        "cause": None,
        "at_risk": True,
        "swissprot_same_sequence": False,
    }
    row.update(over)
    return row


def _found(primary: str, first_rule: int = 8) -> Attribution:
    return Attribution(
        primary=primary, event_ids=(), flags=0, matching_rules=0, first_rule=first_rule
    )


def _tally(*events: tuple[dict, Attribution]) -> AttributionTally:
    tally = AttributionTally()
    tally.add_events("cut_axis", [(e, f, ("", "")) for e, f in events])
    return tally


class TestOneTransitionIsOneRow:
    def test_three_channels_give_three_counts_rows_and_one_joint_row(self) -> None:
        tally = _tally(
            (_event("curated"), _found("unattributed")),
            (_event("signature_electronic"), _found("instrument:signature_release")),
            (_event("truth"), _found("world:new_assertion")),
        )
        counts = counts_rows(tally, 211, {})
        joint = joint_rows(tally, 211)
        assert sum(r["pairs"] for r in counts) == 3
        assert len(joint) == 1
        assert joint[0]["transitions"] == 1
        assert joint[0]["proteins"] == 1

    def test_two_proteins_moving_the_same_term_are_two_transitions(self) -> None:
        tally = _tally(
            (_event("curated"), _found("unattributed")),
            (_event("curated", accession="P00002"), _found("unattributed")),
        )
        joint = joint_rows(tally, 211)
        assert len(joint) == 1
        assert joint[0]["transitions"] == 2
        assert joint[0]["proteins"] == 2

    def test_a_gain_and_a_loss_of_one_term_are_two_transitions(self) -> None:
        tally = _tally(
            (_event("curated", event="gain"), _found("world:new_assertion")),
            (_event("signature_electronic", event="loss"), _found("instrument:mapping")),
        )
        joint = joint_rows(tally, 211)
        assert {r["event"] for r in joint} == {"gain", "loss"}
        assert all(r["transitions"] == 1 for r in joint)


class TestTheRowCarriesTheCommittee:
    def test_the_mask_names_every_family_the_channels_gave(self) -> None:
        tally = _tally(
            (_event("curated"), _found("unattributed")),
            (_event("signature_electronic"), _found("instrument:signature_release")),
            (_event("truth"), _found("world:new_assertion")),
        )
        mask = joint_rows(tally, 211)[0]["families"]
        named = {FAMILIES[bit] for bit in range(len(FAMILIES)) if mask >> bit & 1}
        assert named == {"unattributed", "instrument", "world"}

    def test_the_truth_channel_is_recorded_on_its_own(self) -> None:
        tally = _tally(
            (_event("curated"), _found("unattributed")),
            (_event("truth"), _found("world:retraction")),
        )
        assert joint_rows(tally, 211)[0]["truth_family"] == "world"

    def test_no_truth_channel_leaves_it_empty(self) -> None:
        tally = _tally((_event("curated"), _found("unattributed")))
        assert joint_rows(tally, 211)[0]["truth_family"] == ""

    def test_the_channels_are_counted_and_the_lowest_rule_kept(self) -> None:
        tally = _tally(
            (_event("curated"), _found("unattributed", first_rule=15)),
            (_event("signature_electronic"), _found("instrument:mapping", first_rule=8)),
            (_event("phylogenetic"), _found("instrument:phylogenetic_release", first_rule=11)),
        )
        row = joint_rows(tally, 211)[0]
        assert row["channels"] == 3
        assert row["min_rule"] == 8


class TestNoRollupIsImplied:
    def test_a_unanimous_committee_and_a_split_one_are_different_rows(self) -> None:
        unanimous = _tally(
            (_event("signature_electronic"), _found("instrument:mapping")),
            (_event("phylogenetic"), _found("instrument:phylogenetic_release")),
        )
        split = _tally(
            (_event("signature_electronic"), _found("instrument:mapping")),
            (_event("truth"), _found("world:new_assertion")),
        )
        assert joint_rows(unanimous, 211)[0]["families"] != joint_rows(split, 211)[0]["families"]

    def test_each_population_is_grouped_on_its_own(self) -> None:
        tally = _tally(
            (_event("curated", swissprot_same_sequence=True), _found("unattributed")),
            (_event("truth"), _found("world:new_assertion")),
        )
        by = {r["population"]: r for r in joint_rows(tally, 211)}
        assert set(by) == {"at_risk", "swissprot_same_sequence"}
        assert by["swissprot_same_sequence"]["channels"] == 1
        assert by["at_risk"]["channels"] == 2


class TestTheVocabularyAndTheSchema:
    def test_every_class_has_its_family_in_the_mask(self) -> None:
        assert {name.split(":")[0] for name in PRIMARY_CLASSES} == set(FAMILIES)

    def test_the_rows_fit_the_declared_schema(self) -> None:
        tally = _tally((_event("truth"), _found("world:new_assertion")))
        table = pa.Table.from_pylist(joint_rows(tally, 211), schema=JOINT_SCHEMA)
        assert table.num_rows == 1
        assert table.schema == JOINT_SCHEMA


class TestTheLoaderAndTheBuilderNameTheSameFiles:
    def test_the_two_lists_agree(self) -> None:
        from protea.core.observation_model.files import CONTENT_FILES as built
        from protea.core.operations.load_observation_store import CONTENT_FILES as loaded

        assert tuple(sorted(built)) == tuple(sorted(loaded))
