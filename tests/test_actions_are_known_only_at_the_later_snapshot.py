"""Invariant 15 (the store's half): actions are later facts.

Every event carries ``known_at``, its later snapshot; the action columns are set on the
gains whose origin is a new assertion, and on nothing else.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import A0, O3, P1, P4, P5, Q2, R6, scenario_store

ACTIONS = ("action_group", "action_code", "action_assigner", "action_electronic_kind")


def test_actions_are_known_only_at_the_later_snapshot(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    seen = 0
    for pair in ((160, 172), (172, 183), (183, 194)):
        for event in read.transition(store, *pair, [P1, Q2, A0, O3, P4, P5, R6], axis).events:
            assert event["known_at"] == pair[1]
            acted = event["event"] == "gain" and event["origin"] == "new_assertion"
            assert all((event[name] is not None) == acted for name in ACTIONS), event
            seen += acted
    assert seen
    vocabulary = read.action_vocabulary(store, 194, [P1, R6], axis)
    assert {(row["code"], row["assigner"]) for row in vocabulary} == {
        ("IMP", "UniProt"),
        ("IDA", "UniProt"),
    }
