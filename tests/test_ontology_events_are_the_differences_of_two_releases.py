"""Invariant 32: events are differences.

The fact-level events of step ``r -> r'`` are exactly the facts whose bits differ, each
classified once (``<kind>_added`` or ``<kind>_removed``); the term-level events created,
obsoleted, reinstated and merged are exclusive per (term, step), and the composites
(renamed, redefined, moved, re-parented) are a live term's only; the plus layer is
differenced whole between two releases read by one go-plus reader, on the kinds both
readers produce across a change of reader, and not at all when either holds none.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pytest

from protea.core.ontology_history import read
from protea.core.ontology_history.events import (
    EVERY_KIND,
    EXCLUSIVE,
    FACT_LEVEL,
    TERM_LEVEL,
    TermState,
    step_events,
    term_state,
)
from protea.core.ontology_history.facts import PLUS_KINDS, Fact, Kind, Layer, kind_name
from tests.helpers.ontology_history import scenario_store


def _differences(store: read.Store, before: int, after: int, plus_kinds: set[int]) -> set[tuple]:
    old, new = read.facts_at(store, before), read.facts_at(store, after)

    def compared(fact: Fact) -> bool:
        return fact.layer == Layer.GO or fact.kind in plus_kinds

    found = {(f"{kind_name(f.kind)}_removed", *f[1:]) for f in old - new if compared(f)}
    found |= {(f"{kind_name(f.kind)}_added", *f[1:]) for f in new - old if compared(f)}
    return found


def test_ontology_events_are_the_differences_of_two_releases(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    for after in (1, 2, 3):
        events = read.events_of_step(store, after - 1, after)
        facts = [e for e in events if e["level"] == FACT_LEVEL]
        keyed = [(e["event"], e["subject"], e["predicate"], e["object"], e["layer"]) for e in facts]
        assert len(keyed) == len(set(keyed)), "a difference classified twice"
        # Step 0 -> 1: no go-plus at 0; 1 -> 2: go-plus.obo at both; 2 -> 3: the obo, then
        # the JSON, a change of reader.
        plus_kinds = {0: set(), 1: set(EVERY_KIND), 2: {int(k) for k in PLUS_KINDS}}
        assert set(keyed) == _differences(store, after - 1, after, plus_kinds[after - 1])
        for event in facts:
            assert event["event"].startswith(kind_name(event["fact_kind"]) + "_")
        terms = Counter(
            (e["subject"], e["layer"])
            for e in events
            if e["level"] == TERM_LEVEL and e["event"] in EXCLUSIVE
        )
        assert all(count == 1 for count in terms.values())
    steps = store.manifest["steps"]
    assert [s["plus_comparison"] for s in steps] == ["none", "one_reader", "reader_switch"]
    assert steps[0]["masked_plus_differences"] > 0
    assert steps[1]["masked_plus_differences"] == 0


def test_each_term_event_is_where_the_scenario_put_it(tmp_path: Path) -> None:
    _, folder = scenario_store(tmp_path)
    assert folder is not None
    store = read.open_store(folder)

    def term_events(after: int) -> set[tuple[str, str, str]]:
        return {
            (e["event"], e["subject"], e["object"])
            for e in read.events_of_step(store, after - 1, after)
            if e["level"] == TERM_LEVEL and e["layer"] == Layer.GO
        }

    assert term_events(1) == {
        ("created", "GO:0000006", ""),
        ("merged", "GO:0000004", "GO:0000002"),
        ("renamed", "GO:0000008", ""),
        ("re_parented", "GO:0000009", ""),
    }
    # An obsoletion is one event: its "obsolete" name, definition and dropped is_a lines
    # make no rename, redefinition or re-parenting.
    assert term_events(2) == {
        ("obsoleted", "GO:0000007", ""),
        ("split", "GO:0000007", "GO:0000001|GO:0000003"),
        ("reinstated", "GO:0000005", ""),
        ("redefined", "GO:0000008", ""),
    }
    assert ("moved", "GO:0000010", "") in term_events(3)


def test_event_ids_follow_the_steps(tmp_path: Path) -> None:
    _, folder = scenario_store(tmp_path)
    assert folder is not None
    store = read.open_store(folder)
    ids = [
        (e["to_ordinal"], e["event_id"])
        for after in (1, 2, 3)
        for e in read.events_of_step(store, after - 1, after)
    ]
    assert [i for _, i in ids] == list(range(len(ids)))
    assert [t for t, _ in ids] == sorted(t for t, _ in ids)


def test_a_step_with_no_change_has_no_event() -> None:
    facts = {Fact(1, "GO:0000001", "", "", 0), Fact(3, "GO:0000001", "", "alpha", 0)}
    states = {layer: term_state(facts, layer) for layer in (0, 1)}
    found = step_events(facts, set(facts), (states, states), EVERY_KIND)
    assert found.events == () and found.masked_plus_differences == 0


def _states(
    before: set[Fact], after: set[Fact]
) -> tuple[dict[int, TermState], dict[int, TermState]]:
    return (
        {layer: term_state(before, layer) for layer in (0, 1)},
        {layer: term_state(after, layer) for layer in (0, 1)},
    )


def test_an_obsoletion_is_not_also_a_rename_or_a_re_parenting() -> None:
    def release(obsolete: bool) -> set[Fact]:
        name = "obsolete alpha" if obsolete else "alpha"
        facts = {
            Fact(int(Kind.TERM), "GO:0000002", "", "", 0),
            Fact(int(Kind.NAME), "GO:0000002", "", name, 0),
        }
        if obsolete:
            return facts | {Fact(int(Kind.OBSOLETE), "GO:0000002", "", "", 0)}
        return facts | {Fact(int(Kind.EDGE), "GO:0000002", "is_a", "GO:0000001", 0)}

    before, after = release(False), release(True)
    found = step_events(before, after, _states(before, after), EVERY_KIND).events
    assert {e.event for e in found if e.level == TERM_LEVEL} == {"obsoleted"}
    # The fact-level differences are all kept.
    assert {e.event for e in found if e.level == FACT_LEVEL} == {
        "name_added",
        "name_removed",
        "obsolete_added",
        "edge_removed",
    }


def test_a_change_of_go_plus_reader_masks_the_kinds_one_reader_alone_gives() -> None:
    plus = int(Layer.PLUS)
    before = {
        Fact(int(Kind.TERM), "UBERON:1", "", "", plus),
        Fact(int(Kind.PROPERTY_VALUE), "UBERON:1", "seeAlso", "x", plus),
    }
    after = {
        Fact(int(Kind.TERM), "UBERON:1", "", "", plus),
        Fact(int(Kind.NAME), "UBERON:1", "", "limb", plus),
    }
    states = _states(before, after)
    switch = step_events(before, after, states, frozenset(int(k) for k in PLUS_KINDS))
    assert [e.event for e in switch.events] == ["name_added"]
    assert switch.masked_plus_differences == 1
    same = step_events(before, after, states, EVERY_KIND)
    assert {e.event for e in same.events} == {"name_added", "property_value_removed"}
    assert same.masked_plus_differences == 0


def test_a_read_of_a_step_joins_two_consecutive_ordinals(tmp_path: Path) -> None:
    _, folder = scenario_store(tmp_path)
    assert folder is not None
    store = read.open_store(folder)
    for before, after in ((3, 1), (0, 2), (1, 1), (-1, 0)):
        with pytest.raises(ValueError, match="is not a step"):
            read.events_of_step(store, before, after)
    rows = read.events_of_step(store, 1, 2)
    assert rows and {(r["from_ordinal"], r["to_ordinal"]) for r in rows} == {(1, 2)}
