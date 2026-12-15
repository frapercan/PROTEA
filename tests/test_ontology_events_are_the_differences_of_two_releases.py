"""Invariant 32: events are differences.

The fact-level events of step ``r -> r'`` are exactly the facts whose bits differ, each
classified once (``<kind>_added`` or ``<kind>_removed``); the term-level events created,
obsoleted, reinstated and merged are exclusive per (term, step); the plus layer is
differenced only between two releases that both hold it.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from protea.core.ontology_history import read
from protea.core.ontology_history.events import EXCLUSIVE, FACT_LEVEL, TERM_LEVEL
from protea.core.ontology_history.facts import Fact, Layer, kind_name
from tests.helpers.ontology_history import scenario_store


def _differences(store: read.Store, before: int, after: int, layers: set[int]) -> set[tuple]:
    old, new = read.facts_at(store, before), read.facts_at(store, after)
    found = {(f"{kind_name(f.kind)}_removed", *f[1:]) for f in old - new if f.layer in layers}
    found |= {(f"{kind_name(f.kind)}_added", *f[1:]) for f in new - old if f.layer in layers}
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
        # The plus layer is compared only when both releases hold a go-plus file.
        layers = {int(Layer.GO)} if after == 1 else {int(Layer.GO), int(Layer.PLUS)}
        assert set(keyed) == _differences(store, after - 1, after, layers)
        for event in facts:
            assert event["event"].startswith(kind_name(event["fact_kind"]) + "_")
        terms = Counter(
            (e["subject"], e["layer"])
            for e in events
            if e["level"] == TERM_LEVEL and e["event"] in EXCLUSIVE
        )
        assert all(count == 1 for count in terms.values())
    step = store.manifest["steps"][0]
    assert step["masked_plus_differences"] > 0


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
    assert {
        ("obsoleted", "GO:0000007", ""),
        ("split", "GO:0000007", "GO:0000001|GO:0000003"),
        ("reinstated", "GO:0000005", ""),
        ("redefined", "GO:0000008", ""),
    } <= term_events(2)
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
    from protea.core.ontology_history.events import step_events, term_state

    facts = {Fact(1, "GO:0000001", "", "", 0), Fact(3, "GO:0000001", "", "alpha", 0)}
    states = {layer: term_state(facts, layer) for layer in (0, 1)}
    found = step_events(facts, set(facts), (states, states), plus_comparable=True)
    assert found.events == () and found.masked_plus_differences == 0
