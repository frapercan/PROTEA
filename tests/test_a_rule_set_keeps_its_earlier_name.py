"""A rule set renamed by what it is keeps its earlier name as an alias.

``october-headline-frame`` named the t0-graph frame until 2026-11-30, when the
author asked that names say what a thing is and never when it was made. Job
records and payloads written before then cite the earlier name, so it stays an
alias of ``t0-graph-frame``:

* BOTH NAMES resolve to one declaration, with one digest, and that digest is
  pinned to the one develop declared under the earlier name, so the rename
  moves no stored window: a window stores its rules, never their name.
* A PAYLOAD that names either asks for the same window: the same rule fields,
  the same identity, and the current name downstream.
* ONLY THE EXACT SPELLING of either name resolves; a near miss is refused.
"""

from __future__ import annotations

import hashlib
import json
import uuid

import pytest

from protea.core.operations.generate_evaluation_set import GenerateEvaluationSetPayload
from protea.core.window_declarations import (
    NAMED_TRUTH_RULES,
    OWN_GRAPH_FRAME,
    RULE_SET_ALIASES,
    T0_GRAPH_FRAME,
    named_truth_rules,
    payload_with_named_rules,
    refuse_unless_named_rules_apply,
    rule_set_name,
)

EARLIER = "october-headline-frame"
CURRENT = "t0-graph-frame"

#: The sha256 of the t0-graph rules as an evaluation set stores them
#: (``truth_rules``, sorted keys, no spaces), computed on develop at 595752b1,
#: where the set was registered as ``october-headline-frame``.
DIGEST_DECLARED_UNDER_THE_EARLIER_NAME = (
    "afc8167d60df799f26f012a96b373243bc6aaecebebc16e2ce5e2762c29a6197"
)


def _digest(stored: dict[str, str]) -> str:
    text = json.dumps(stored, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


def _ids() -> dict[str, str]:
    return {
        "old_annotation_set_id": str(uuid.uuid4()),
        "new_annotation_set_id": str(uuid.uuid4()),
    }


class TestBothNamesResolveToOneDeclaration:
    def test_the_earlier_name_is_an_alias_of_the_current_one(self) -> None:
        # Beside the own-graph frame's earlier name (tests/test_earlier_names_still_read.py).
        assert RULE_SET_ALIASES == {EARLIER: CURRENT, "lafa-frame": "own-graph-frame"}
        assert rule_set_name(EARLIER) == CURRENT
        assert rule_set_name(CURRENT) == CURRENT

    def test_both_resolve_to_the_same_declaration(self) -> None:
        assert named_truth_rules(EARLIER) is named_truth_rules(CURRENT) is T0_GRAPH_FRAME

    def test_both_carry_the_digest_develop_declared_under_the_earlier_name(self) -> None:
        for name in (EARLIER, CURRENT):
            assert _digest(named_truth_rules(name).as_json()) == (
                DIGEST_DECLARED_UNDER_THE_EARLIER_NAME
            )

    def test_an_alias_names_a_registered_set_and_shadows_none(self) -> None:
        for alias, current in RULE_SET_ALIASES.items():
            assert current in NAMED_TRUTH_RULES
            assert alias not in NAMED_TRUTH_RULES

    @pytest.mark.parametrize(
        "name", ["OCTOBER-HEADLINE-FRAME", "october-headline", "T0-GRAPH-FRAME", None]
    )
    def test_a_near_miss_is_refused(self, name: object) -> None:
        with pytest.raises(ValueError, match="unknown truth_rule_set"):
            rule_set_name(name)


class TestAPayloadNamingEitherAsksForTheSameWindow:
    def test_the_filled_payloads_agree_and_carry_the_current_name(self) -> None:
        ids = _ids()
        earlier = payload_with_named_rules({**ids, "truth_rule_set": EARLIER})
        current = payload_with_named_rules({**ids, "truth_rule_set": CURRENT})
        assert earlier == current
        assert earlier["truth_rule_set"] == CURRENT

    def test_the_validated_payloads_agree_field_for_field(self) -> None:
        ids = _ids()
        earlier = GenerateEvaluationSetPayload(**ids, truth_rule_set=EARLIER)
        current = GenerateEvaluationSetPayload(**ids, truth_rule_set=CURRENT)
        assert earlier.model_dump() == current.model_dump()
        assert earlier.truth_rule_set == CURRENT

    def test_the_build_check_accepts_either_for_the_rules_and_refuses_either_for_others(
        self,
    ) -> None:
        for name in (EARLIER, CURRENT):
            refuse_unless_named_rules_apply(name, T0_GRAPH_FRAME)
            with pytest.raises(ValueError, match="declares"):
                refuse_unless_named_rules_apply(name, OWN_GRAPH_FRAME)
