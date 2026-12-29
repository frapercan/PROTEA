"""The reader refuses the three mistakes that produced three wrong readings in a row.

Summing the two populations of section 5.6, summing the channel and transition grains, and
reading a committee as a string rather than as its families. Each has a test that fails if
the guard is removed, and each is the shape of a mistake actually made.
"""

from __future__ import annotations

import pyarrow as pa
import pytest

from protea.core.observation_model.shares import (
    Reading,
    SharesRefused,
    channels_per_transition,
    classes_per_channel,
    families_per_transition,
    in_any_committee,
)

FAMILIES = ("censored", "instrument", "unattributed", "unresolved", "world")
CELL = {"instance": 211, "frame": "cut_axis", "earlier": 148, "later": 149, "aspect": "MFO"}


def _counts(*rows: dict) -> pa.Table:
    return pa.Table.from_pylist([{**CELL, **row} for row in rows])


def _reading(population: str = "at_risk", grain: str = "transition", **over: object) -> Reading:
    fields: dict[str, object] = {
        "population": population,
        "grain": grain,
        "event": "loss",
        "unit": "transitions",
        "total": 10,
        "by_name": {"instrument": 7, "world": 3},
    }
    fields.update(over)
    return Reading(**fields)  # type: ignore[arg-type]


class TestTheReadingNamesWhatItCounted:
    def test_it_carries_its_population_grain_and_unit(self) -> None:
        found = _reading()
        assert (found.population, found.grain, found.unit) == (
            "at_risk",
            "transition",
            "transitions",
        )

    def test_parts_that_do_not_add_to_the_total_are_refused(self) -> None:
        with pytest.raises(SharesRefused, match="sum to 10, not to its total 11"):
            _reading(total=11)

    def test_a_population_the_section_does_not_name_is_refused(self) -> None:
        with pytest.raises(SharesRefused, match="is not one of"):
            _reading(population="everything")

    def test_shares_and_order(self) -> None:
        found = _reading()
        assert found.share("instrument") == 0.7
        assert found.share("absent") == 0.0
        assert [name for name, _count, _share in found.ordered()] == ["instrument", "world"]


class TestItWillNotAddWhatCountsDifferentThings:
    def test_two_populations_are_refused(self) -> None:
        with pytest.raises(SharesRefused, match="population"):
            _reading() + _reading(population="swissprot_same_sequence")

    def test_two_grains_are_refused(self) -> None:
        with pytest.raises(SharesRefused, match="grain"):
            _reading() + _reading(grain="channel", unit="transitions")

    def test_two_units_are_refused(self) -> None:
        with pytest.raises(SharesRefused, match="unit"):
            _reading() + _reading(unit="pairs")

    def test_the_same_population_and_grain_add(self) -> None:
        found = _reading(event="gain") + _reading(event="loss")
        assert found.total == 20
        assert found.by_name == {"instrument": 14, "world": 6}
        assert found.event == "gain+loss"


class TestTheTablesAreReadAtTheirOwnGrain:
    def test_a_channel_reading_counts_pairs_of_its_population_alone(self) -> None:
        table = _counts(
            {"population": "at_risk", "event": "loss", "primary_class": "world:x", "pairs": 5},
            {"population": "at_risk", "event": "loss", "primary_class": "instrument:y", "pairs": 2},
            {"population": "at_risk", "event": "gain", "primary_class": "world:x", "pairs": 90},
            {
                "population": "swissprot_same_sequence",
                "event": "loss",
                "primary_class": "world:x",
                "pairs": 70,
            },
        )
        found = classes_per_channel(table, "at_risk", "loss")
        assert found.total == 7
        assert found.by_name == {"world:x": 5, "instrument:y": 2}

    def test_a_transition_reading_names_a_committee_by_its_families(self) -> None:
        both = (1 << FAMILIES.index("instrument")) | (1 << FAMILIES.index("world"))
        table = _counts(
            {
                "population": "at_risk",
                "event": "loss",
                "families": 1 << FAMILIES.index("instrument"),
                "channels": 1,
                "transitions": 8,
            },
            {
                "population": "at_risk",
                "event": "loss",
                "families": both,
                "channels": 2,
                "transitions": 2,
            },
        )
        found = families_per_transition(table, "at_risk", "loss", FAMILIES)
        assert found.by_name == {"instrument": 8, "instrument+world": 2}

    def test_a_population_the_table_does_not_hold_is_refused_not_zero(self) -> None:
        table = _counts(
            {"population": "at_risk", "event": "loss", "primary_class": "world:x", "pairs": 5}
        )
        with pytest.raises(SharesRefused, match="would be an empty one"):
            classes_per_channel(table, "swissprot_same_sequence", "loss")

    def test_the_wrong_table_for_the_grain_is_refused(self) -> None:
        table = _counts(
            {"population": "at_risk", "event": "loss", "primary_class": "world:x", "pairs": 5}
        )
        with pytest.raises(SharesRefused, match="attribution_joint_counts"):
            families_per_transition(table, "at_risk", "loss", FAMILIES)


class TestACommitteeIsReadApartNotMatched:
    def test_a_family_inside_a_disagreeing_committee_is_counted(self) -> None:
        found = _reading(by_name={"instrument": 8, "instrument+world": 2}, total=10)
        assert in_any_committee(found, "instrument") == 10
        assert in_any_committee(found, "world") == 2

    def test_a_family_is_not_matched_as_a_substring(self) -> None:
        """``world`` must not count ``worldly``, which a string match would."""
        found = _reading(by_name={"worldly": 4, "world": 6}, total=10)
        assert in_any_committee(found, "world") == 6

    def test_a_committee_has_no_meaning_at_the_channel_grain(self) -> None:
        with pytest.raises(SharesRefused, match="channel grain"):
            in_any_committee(_reading(grain="channel", unit="pairs"), "world")


class TestTheTwoGrainsAreHeldToEachOther:
    def test_agreeing_tables_report_no_mismatch(self) -> None:
        counts = _counts(
            {"population": "at_risk", "event": "loss", "primary_class": "world:x", "pairs": 6},
            {"population": "at_risk", "event": "loss", "primary_class": "instrument:y", "pairs": 4},
        )
        joint = _counts(
            {
                "population": "at_risk",
                "event": "loss",
                "families": 1 << FAMILIES.index("world"),
                "channels": 2,
                "transitions": 5,
            }
        )
        transitions, verdicts, mismatched = channels_per_transition(counts, joint, "at_risk")
        assert (transitions, verdicts, mismatched) == (5, 10, 0)

    def test_a_cell_whose_grains_disagree_is_counted(self) -> None:
        counts = _counts(
            {"population": "at_risk", "event": "loss", "primary_class": "world:x", "pairs": 9}
        )
        joint = _counts(
            {
                "population": "at_risk",
                "event": "loss",
                "families": 1 << FAMILIES.index("world"),
                "channels": 2,
                "transitions": 5,
            }
        )
        assert channels_per_transition(counts, joint, "at_risk")[2] == 1
