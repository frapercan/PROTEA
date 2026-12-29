"""A curated retraction is named, and naming it disturbs nothing else.

Rule 12 already gives a curated GAIN a world class (``world:new_assertion``), so its
retraction having fallen to rule 15 was an omission in the table rather than a position.
These tests pin the new class, the family it joins, and above all the three guards that
keep the change confined to what rule 15 used to catch: the earlier rules still win, a
loss whose merges are unknown is still ``unresolved``, and no other group or cause moves.
"""

from __future__ import annotations

from protea.core.observation_model.rules import (
    FAMILIES,
    PRIMARY_CLASSES,
    RULES,
    EventInputs,
    attribute,
)

WITHDRAWN = "world:withdrawn_inference"


def _loss(**over: object) -> EventInputs:
    """A curated retraction, the event the new class is for."""
    fields: dict[str, object] = {"event": "loss", "group": "curated", "cause": "retraction"}
    fields.update(over)
    return EventInputs(**fields)  # type: ignore[arg-type]


class TestTheClassIsNamed:
    def test_a_curated_retraction_is_a_withdrawn_inference(self) -> None:
        assert attribute(_loss()).primary == WITHDRAWN

    def test_rule_twelve_is_the_one_that_names_it(self) -> None:
        found = attribute(_loss())
        assert found.first_rule == 12
        assert found.matching_rules & (1 << 11)

    def test_the_class_is_in_the_vocabulary_and_its_rule_declares_it(self) -> None:
        assert WITHDRAWN in PRIMARY_CLASSES
        row = next(r for r in RULES if r.order == 12)
        assert WITHDRAWN in row.classes

    def test_it_joins_the_world_family_and_adds_no_new_one(self) -> None:
        """Stated as the invariant and not as the tuple: ADR-D78 adds a family of its own,
        and this record's claim is that THIS class added none."""
        assert WITHDRAWN.split(":")[0] == "world"
        assert set(FAMILIES) == {
            name.split(":")[0] for name in PRIMARY_CLASSES if name != WITHDRAWN
        }


class TestTheChangeIsConfinedToWhatRuleFifteenCaught:
    def test_an_unknown_merge_is_still_unresolved(self) -> None:
        """Rule 14 comes later, so the guard has to live in rule 12 itself."""
        assert attribute(_loss(merges_known=False)).primary == "unresolved"

    def test_a_coarse_step_holding_a_seam_is_still_left_to_the_review(self) -> None:
        """Rules 4 and 5 stand down at such a step because its changes cannot be told
        apart from the seam's, so a withdrawal cannot be claimed there either. The
        end-to-end scenario's one unattributed event is exactly this case."""
        assert attribute(_loss(event_flags=frozenset({"seam_inside_step"}))).primary == (
            "unattributed"
        )
        assert attribute(_loss(step_flags=frozenset({"seam_inside_step"}))).primary == (
            "unattributed"
        )

    def test_an_ontology_loss_still_belongs_to_rule_two(self) -> None:
        found = attribute(_loss(cause="ontology"))
        assert found.primary == "instrument:ontology"
        assert found.first_rule == 2

    def test_a_merged_protein_still_belongs_to_rule_three(self) -> None:
        found = attribute(_loss(cause="protein_merged"))
        assert found.primary == "instrument:identity"
        assert found.first_rule == 3

    def test_a_scope_step_still_belongs_to_rule_four(self) -> None:
        """Rule 4 wants the membership to have gone too, which my first test forgot."""
        found = attribute(_loss(scope_step=True, left_membership=True))
        assert found.primary == "instrument:scope"
        assert found.first_rule == 4

    def test_an_annotation_rule_loss_still_belongs_to_rule_seven(self) -> None:
        found = attribute(_loss(ontology_rule_event_ids=(3,)))
        assert found.primary == "instrument:ontology_rule"
        assert found.first_rule == 7


class TestNothingElseMoves:
    def test_a_truth_retraction_is_still_a_retraction(self) -> None:
        found = attribute(EventInputs(event="loss", group="truth", cause="retraction"))
        assert found.primary == "world:retraction"

    def test_a_curated_negation_is_still_unattributed(self) -> None:
        """A negation is an assertion added, not a statement taken back; it is left listed."""
        assert attribute(_loss(cause="negation")).primary == "unattributed"

    def test_a_curated_gain_keeps_its_class(self) -> None:
        found = attribute(EventInputs(event="gain", group="curated"))
        assert found.primary == "world:new_assertion"

    def test_another_group_retracting_is_untouched(self) -> None:
        for group in ("phylogenetic", "orthology_electronic", "signature_electronic"):
            found = attribute(EventInputs(event="loss", group=group, cause="retraction"))
            assert found.primary != WITHDRAWN, group

    def test_a_curated_tier_change_is_not_this_class(self) -> None:
        """The ``_CHANGES`` gate is a separate gap, closed by ADR-D78 and not by this
        record: a tier move is named for its grain, never for a withdrawal."""
        for event in ("evidence_upgrade", "evidence_downgrade"):
            found = attribute(EventInputs(event=event, group="curated"))
            assert found.primary == "statement:tier_move", event
