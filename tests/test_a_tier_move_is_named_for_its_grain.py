"""A tier move is named for its grain, and the rule table keeps its numbers.

``evidence_upgrade`` and ``evidence_downgrade`` are written once per (protein, term),
carrying the statement's best channel at the later end rather than the channel that
observed the change, which is why the joint table gives every one of them exactly one
channel where a gain draws up to six. Measured on the built store, 99.97 % of them have a
gain or a loss of the same pair at the same step on the very channel whose tier moved, and
99.95 % have one the rules explain: the cause is on another row, so this row is not a
verdict and the class says so.

The pins that matter are the ones that cost something. Rule 1 gives the class, so no rule
is renumbered and ``otherwise`` is still rule 15, which every past reading of the review
list refers to by that number. And the class is confined to the two tier events: a gain, a
loss, a flicker and a recoding are untouched whatever their group.
"""

from __future__ import annotations

import pytest

from protea.core.knowledge_presence.events import TIER
from protea.core.observation_model.rules import (
    EVENTS,
    FAMILIES,
    PRIMARY_CLASSES,
    RULES,
    EventInputs,
    attribute,
)

MOVE = "statement:tier_move"
TIER_EVENTS = ("evidence_upgrade", "evidence_downgrade")


def _move(event: str = "evidence_upgrade", **over: object) -> EventInputs:
    fields: dict[str, object] = {"event": event, "group": "curated"}
    fields.update(over)
    return EventInputs(**fields)  # type: ignore[arg-type]


class TestTheGrainIsNamed:
    def test_both_directions_are_named(self) -> None:
        for event in TIER_EVENTS:
            assert attribute(_move(event)).primary == MOVE, event

    def test_rule_one_is_the_one_that_names_it(self) -> None:
        found = attribute(_move())
        assert found.first_rule == 1
        assert found.matching_rules & 1

    def test_the_class_is_in_the_vocabulary_and_its_rule_declares_it(self) -> None:
        assert MOVE in PRIMARY_CLASSES
        row = next(r for r in RULES if r.order == 1)
        assert MOVE in row.classes

    def test_it_brings_a_family_of_its_own_derived_from_the_classes(self) -> None:
        """The family is the point: a reading that splits instrument from world gets a
        third bucket that is neither, instead of a cause it was never entitled to."""
        assert MOVE.split(":")[0] == "statement"
        assert "statement" in FAMILIES
        assert FAMILIES == tuple(sorted({name.split(":")[0] for name in PRIMARY_CLASSES}))

    def test_the_channel_it_carries_does_not_change_the_class(self) -> None:
        """The group on one of these rows is the statement's best channel, not the
        observer of the change, so no rule may read a cause out of it."""
        for group in sorted(TIER):
            assert attribute(_move(group=group)).primary == MOVE, group


class TestTheRuleTableKeepsItsNumbers:
    def test_otherwise_is_still_rule_fifteen(self) -> None:
        last = RULES[-1]
        assert (last.order, last.name, last.classes) == (15, "otherwise", ("unattributed",))
        assert len(RULES) == 15

    def test_every_rule_keeps_its_order_and_its_declared_classes_hold(self) -> None:
        assert [row.order for row in RULES] == list(range(1, 16))
        for row in RULES:
            assert row.classes, row.name
            assert all(name in PRIMARY_CLASSES for name in row.classes), row.name

    def test_rule_one_still_names_a_censored_event(self) -> None:
        """Rule 1 took the tier moves because it already held the other event kind whose
        row carries no verdict; it did not give that one up."""
        assert attribute(EventInputs(event="censored", group="truth")).primary == "censored"


class TestNothingElseMoves:
    @pytest.mark.parametrize("event", [e for e in EVENTS if e not in TIER_EVENTS])
    def test_no_other_event_is_given_the_class(self, event: str) -> None:
        for group in sorted(TIER):
            found = attribute(EventInputs(event=event, group=group))
            assert found.primary != MOVE, (event, group)

    def test_a_gain_and_a_loss_keep_the_classes_they_had(self) -> None:
        gain = attribute(EventInputs(event="gain", group="curated"))
        loss = attribute(EventInputs(event="loss", group="truth", cause="retraction"))
        assert (gain.primary, loss.primary) == ("world:new_assertion", "world:retraction")

    def test_the_tier_events_are_in_the_event_vocabulary(self) -> None:
        assert all(event in EVENTS for event in TIER_EVENTS)
