"""The reader refuses the three mistakes that produced three wrong readings in a row.

Summing the two populations of section 5.6, summing the channel and transition grains, and
reading a committee as a string rather than as its families. Each has a test that fails if
the guard is removed, and each is the shape of a mistake actually made.
"""

from __future__ import annotations

import pyarrow as pa
import pytest

from protea.core.observation_model.shares import (
    STATEMENT_GRAIN_EVENTS,
    Reading,
    SharesRefused,
    channels_per_transition,
    classes_per_channel,
    commensurable,
    families_per_transition,
    in_any_committee,
    tier_moves,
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
        transitions, verdicts, mismatched, trivial = channels_per_transition(
            counts, joint, "at_risk"
        )
        assert (transitions, verdicts, mismatched, trivial) == (5, 10, 0, 0)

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


class TestAStatementGrainEventIsNotReadAsAChannelOne:
    """``attribution_counts`` holds the tier moves at one row per (protein, term) and
    everything else at one row per channel verdict (ADR-D78). One file, two grains, and no
    column distinguishes them, so the reader is told them by name and refuses each at the
    other's door."""

    def test_the_two_tier_events_are_the_statement_grain_set(self) -> None:
        assert STATEMENT_GRAIN_EVENTS == {"evidence_upgrade", "evidence_downgrade"}

    def test_a_channel_share_of_a_tier_move_is_refused_and_points_at_the_reader(self) -> None:
        counts = _counts(
            {
                "population": "at_risk",
                "event": "evidence_upgrade",
                "primary_class": "statement:tier_move",
                "pairs": 7,
            }
        )
        for event in sorted(STATEMENT_GRAIN_EVENTS):
            with pytest.raises(SharesRefused, match="tier_moves"):
                classes_per_channel(counts, "at_risk", event)

    def test_a_tier_reading_of_a_channel_event_is_refused_the_other_way(self) -> None:
        counts = _counts(
            {"population": "at_risk", "event": "loss", "primary_class": "world:x", "pairs": 7}
        )
        with pytest.raises(SharesRefused, match="classes_per_channel"):
            tier_moves(counts, "at_risk", "loss")

    def test_a_tier_move_is_read_at_its_own_grain_in_its_own_unit(self) -> None:
        counts = _counts(
            {
                "population": "at_risk",
                "event": "evidence_downgrade",
                "primary_class": "statement:tier_move",
                "pairs": 9,
            },
            {
                "population": "swissprot_same_sequence",
                "event": "evidence_downgrade",
                "primary_class": "statement:tier_move",
                "pairs": 4,
            },
        )
        found = tier_moves(counts, "at_risk", "evidence_downgrade")
        assert (found.grain, found.unit, found.total) == ("statement", "statements", 9)
        assert found.by_name == {"statement:tier_move": 9}

    def test_statements_cannot_be_added_to_channel_verdicts(self) -> None:
        statements = _reading(grain="statement", unit="statements")
        with pytest.raises(SharesRefused, match="they count different things"):
            statements + _reading(grain="channel", unit="pairs")

    def test_a_cell_that_agrees_only_trivially_is_reported_as_such(self) -> None:
        """Every transition of the cell drew one channel, so ``pairs == transitions`` is
        all the agreement says. Counting it as a check passed overstates the check."""
        counts = _counts(
            {
                "population": "at_risk",
                "event": "evidence_upgrade",
                "primary_class": "statement:tier_move",
                "pairs": 5,
            }
        )
        joint = _counts(
            {
                "population": "at_risk",
                "event": "evidence_upgrade",
                "families": 1 << FAMILIES.index("unattributed"),
                "channels": 1,
                "transitions": 5,
            }
        )
        assert channels_per_transition(counts, joint, "at_risk") == (5, 5, 0, 1)

    def test_a_store_that_recorded_the_new_family_is_read_with_its_own_words(self) -> None:
        """The families come from the manifest, so a store built after ADR-D78 is read
        with six and one built before it with five, and neither is read with the other's."""
        six = ("censored", "instrument", "statement", "unattributed", "unresolved", "world")
        joint = _counts(
            {
                "population": "at_risk",
                "event": "evidence_upgrade",
                "families": 1 << six.index("statement"),
                "channels": 1,
                "transitions": 11,
            }
        )
        found = families_per_transition(joint, "at_risk", "evidence_upgrade", six)
        assert found.by_name == {"statement": 11}
        stale = families_per_transition(joint, "at_risk", "evidence_upgrade", FAMILIES)
        assert stale.by_name == {"unattributed": 11}


class TestAComparisonCannotCrossAGrainEither:
    """ADR-D77 compared a channel-grain share with a transition-grain one.

    ``__add__`` would have refused the sum. Nothing refused the product, so the record
    published a 0.22-point gap that was 0.13 points once both shares were read on one
    denominator. These pin the refusal the product case needed.
    """

    def test_it_refuses_two_readings_of_different_grains(self) -> None:
        with pytest.raises(SharesRefused, match="different denominators"):
            commensurable(_reading(grain="channel"), _reading(grain="transition"))

    def test_it_refuses_two_readings_of_different_populations(self) -> None:
        with pytest.raises(SharesRefused, match="different denominators"):
            commensurable(_reading(), _reading(population="swissprot_same_sequence"))

    def test_it_refuses_two_readings_of_different_units(self) -> None:
        with pytest.raises(SharesRefused, match="different denominators"):
            commensurable(_reading(), _reading(unit="pairs"))

    def test_it_refuses_one_population_and_grain_whose_totals_differ(self) -> None:
        """The same grain is not enough: one of the two may be a filtered reading."""
        with pytest.raises(SharesRefused, match="one of them is filtered"):
            commensurable(_reading(), _reading(total=7, by_name={"instrument": 7}))

    def test_it_returns_nothing_when_the_comparison_is_sound(self) -> None:
        assert commensurable(_reading(), _reading(by_name={"world": 10})) is None

    def test_it_refuses_the_pair_the_decision_record_compared(self) -> None:
        """The figures of ADR-D77, at the grains and totals the store actually holds."""
        withdrawals = Reading(
            population="at_risk",
            grain="channel",
            event="loss",
            unit="pairs",
            total=89_970_088,
            by_name={"withdrawn": 17_565_553, "the rest": 89_970_088 - 17_565_553},
        )
        committees = Reading(
            population="at_risk",
            grain="transition",
            event="loss",
            unit="transitions",
            total=86_515_576,
            by_name={
                "unattributed+world": 1_979_099,
                "the rest": 86_515_576 - 1_979_099,
            },
        )
        assert round(100 * withdrawals.share("withdrawn"), 2) == 19.52
        assert round(100 * committees.share("unattributed+world"), 2) == 2.29
        with pytest.raises(SharesRefused, match="different denominators"):
            commensurable(withdrawals, committees)
