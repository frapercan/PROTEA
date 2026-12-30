"""ADR-D79: the channel that reports an absence of data is a world event of its own.

``no_data`` was the one evidence channel with no rule of its own, so 100 % of its gains and
losses fell to ``otherwise`` and made 90.3 % of what the failure review list held on the
reading population once ADR-D77 and ADR-D78 had named the rest. The values a rule needs
were already on the rows: ``origin`` is ``new_assertion`` on every one of those gains and
``cause`` is ``retraction`` on every one of those losses.

What this record pins:

* THE TWO CLASSES exist, are in the ``world`` family, and add no family of their own.
* THE RULE IS 13, which already read the channel that records a measurement and now also
  reads the channel that records that there is none. It is not a sixteenth rule, so
  ``otherwise`` keeps the number 15 that every reading of the review list so far cites.
* NOTHING ELSE MOVES: the truth and curated channels keep their classes and their rules, a
  tier move on the ND channel is still named for its grain, and an ND gain whose origin no
  rule explains still falls to the review list rather than being hidden as world knowledge.
"""

from __future__ import annotations

import pytest

from protea.core.observation_model.rules import (
    FAMILIES,
    PRIMARY_CLASSES,
    RULES,
    EventInputs,
    attribute,
)

DECLARED = "world:no_data_declared"
WITHDRAWN = "world:no_data_withdrawn"
#: Every channel the model holds, so the parametrised tests cannot silently miss one.
OTHER_CHANNELS = (
    "truth",
    "curated",
    "phylogenetic",
    "orthology_electronic",
    "reviewed_field_electronic",
    "signature_electronic",
)


def _found(**kwargs: object) -> tuple[str, int]:
    found = attribute(EventInputs(**kwargs))  # type: ignore[arg-type]
    return found.primary, found.first_rule


class TestTheAbsenceIsNamed:
    def test_both_directions_are_classes(self) -> None:
        assert {DECLARED, WITHDRAWN} <= set(PRIMARY_CLASSES)

    def test_they_join_the_world_family_and_add_none(self) -> None:
        """Stated as the invariant and not as the tuple, so the claim is this record's own:
        these two classes added no family."""
        assert {DECLARED.split(":")[0], WITHDRAWN.split(":")[0]} == {"world"}
        assert set(FAMILIES) == {
            name.split(":")[0] for name in PRIMARY_CLASSES if name not in (DECLARED, WITHDRAWN)
        }

    def test_a_declared_absence_is_named(self) -> None:
        assert _found(event="gain", group="no_data", origin="new_assertion") == (DECLARED, 13)

    def test_a_withdrawn_absence_is_named(self) -> None:
        assert _found(event="loss", group="no_data", cause="retraction") == (WITHDRAWN, 13)

    def test_the_class_does_not_claim_the_knowledge_did_not_change(self) -> None:
        """In 18.1 % of these events the aspect root's presence does change, and the rules
        cannot tell which: ``EventInputs`` never holds what the pair's other channels hold.
        So the same inputs give the same class whatever else the step carried, and that is
        the point of naming the row rather than the cause."""
        plain = _found(event="loss", group="no_data", cause="retraction")
        flagged = _found(
            event="loss",
            group="no_data",
            cause="retraction",
            step_flags=frozenset({"campaign_block"}),
            event_flags=frozenset({"bulk_retraction"}),
        )
        assert plain == flagged == (WITHDRAWN, 13)


class TestTheRuleTableKeepsItsNumbers:
    def test_rule_thirteen_declares_both_classes(self) -> None:
        (row,) = [r for r in RULES if r.order == 13]
        assert {DECLARED, WITHDRAWN} <= set(row.classes)

    def test_rule_thirteen_still_declares_what_it_declared(self) -> None:
        """The rename widens the rule and takes nothing from it: a reading of an older
        store that cites rule 13 cites a rule whose classes are a subset of these."""
        (row,) = [r for r in RULES if r.order == 13]
        assert {
            "world:new_assertion",
            "world:negation",
            "world:retraction",
            "world:sequence_change",
        } <= set(row.classes)

    def test_otherwise_is_still_the_fifteenth_rule(self) -> None:
        last = RULES[-1]
        assert (last.order, last.name, last.classes) == (15, "otherwise", ("unattributed",))
        assert len(RULES) == 15

    def test_every_rule_order_is_unchanged_and_unique(self) -> None:
        assert [r.order for r in RULES] == list(range(1, 16))


class TestNothingElseMoves:
    def test_the_truth_channel_keeps_its_classes(self) -> None:
        assert _found(event="gain", group="truth", origin="new_assertion") == (
            "world:new_assertion",
            13,
        )
        assert _found(event="loss", group="truth", cause="retraction") == ("world:retraction", 13)

    def test_the_curated_channel_keeps_its_rule(self) -> None:
        assert _found(event="gain", group="curated", origin="new_assertion") == (
            "world:new_assertion",
            12,
        )

    def test_a_tier_move_on_this_channel_is_still_named_for_its_grain(self) -> None:
        """The grain decides before the channel does: a tier move carrying ``no_data`` as
        the statement's best channel is one row per (protein, term), not a verdict on this
        channel, and ADR-D78's rule 1 reaches it first."""
        assert _found(event="evidence_downgrade", group="no_data") == ("statement:tier_move", 1)

    def test_a_censored_no_data_event_is_still_censored(self) -> None:
        assert _found(event="censored", group="no_data") == ("censored", 1)

    def test_a_gain_no_origin_explains_is_still_listed_for_review(self) -> None:
        """The same guard the truth channel has: a gain the model cannot explain is never
        hidden as world knowledge, it is listed."""
        assert _found(event="gain", group="no_data", origin="unexplained") == ("unattributed", 15)

    @pytest.mark.parametrize("channel", OTHER_CHANNELS)
    def test_no_other_channel_is_given_these_classes(self, channel: str) -> None:
        for event, field in (
            ("gain", {"origin": "new_assertion"}),
            ("loss", {"cause": "retraction"}),
        ):
            primary, _rule = _found(event=event, group=channel, **field)  # type: ignore[arg-type]
            assert primary not in (DECLARED, WITHDRAWN)

    @pytest.mark.parametrize(
        "event", ("flicker", "recoded", "relation_class_changed", "evidence_upgrade", "censored")
    )
    def test_no_other_event_on_this_channel_is_given_these_classes(self, event: str) -> None:
        primary, _rule = _found(event=event, group="no_data", origin="new_assertion")
        assert primary not in (DECLARED, WITHDRAWN)
