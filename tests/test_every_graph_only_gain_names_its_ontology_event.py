"""Invariant 33: every graph-only gain names its cause, or is counted unexplained.

Fixtures (the addendum, 2.6 and 2.9): one added ``is_a`` edge; a merge; a
``replaced_by``; invariant 10's fixture, identical annotations under two ontologies, where
every gain the second ontology alone makes names an ontology event; two identical
ontologies give no graph-only gain; an edge removed between a negated term and a held
term, and a negated term obsoleted or merged, each judged with a direct term's newness
before and after NOT removal. The events are the store's own, derived from the two
releases' facts; a window's many gains are served by one index built once, which reads
the events of layer ``go`` only.
"""

from __future__ import annotations

from typing import Any

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.ontology_files import end_ontology
from protea.core.ontology_history.causes import WindowCauses, ancestors, graph_only_causes
from protea.core.ontology_history.events import EVERY_KIND, step_events, term_state
from protea.core.ontology_history.obo import obo_facts

ROOT = "GO:0008150"
T, D, OLD, N, M = "GO:0000001", "GO:0000002", "GO:0000003", "GO:0000005", "GO:0000006"


def obo(*stanzas: str) -> str:
    head = "format-version: 1.2\ndata-version: releases/2016-01-01\n"
    root = f"\n[Term]\nid: {ROOT}\nname: biological_process\nnamespace: biological_process\n"
    return head + root + "".join(stanzas)


def stanza(identifier: str, *lines: str) -> str:
    body = "\n".join(lines)
    return f"\n[Term]\nid: {identifier}\nname: n{identifier[-2:]}\nnamespace: biological_process\n{body}\n"


def _step(old: str, new: str) -> tuple[tuple[EndOntology, EndOntology], list[dict[str, Any]]]:
    before = obo_facts(old.splitlines(), 0).facts
    after = obo_facts(new.splitlines(), 0).facts
    states = (
        {layer: term_state(before, layer) for layer in (0, 1)},
        {layer: term_state(after, layer) for layer in (0, 1)},
    )
    events = [
        {"event_id": index, "from_ordinal": 0, "to_ordinal": 1, **event._asdict()}
        for index, event in enumerate(step_events(before, after, states, EVERY_KIND).events)
    ]
    return (end_ontology(old.splitlines()), end_ontology(new.splitlines())), events


def _kinds(causes: list[Any], events: list[dict[str, Any]]) -> set[tuple[str, str]]:
    by_id = {e["event_id"]: e["event"] for e in events}
    return {(c.kind, by_id.get(c.event_id, "")) for c in causes}


def test_every_graph_only_gain_names_its_ontology_event() -> None:
    old = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {ROOT}"))
    new = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {T}"))
    ends, events = _step(old, new)
    causes = graph_only_causes(T, {D: D}, {}, ends, events)
    assert _kinds(causes, events) == {("edge", "edge_added")}
    (cause,) = causes
    assert cause.detail == f"{D} {T}" and (cause.from_ordinal, cause.to_ordinal) == (0, 1)


def test_a_merge_names_its_event() -> None:
    old = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {T}"), stanza(OLD, f"is_a: {ROOT}"))
    new = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"alt_id: {OLD}", f"is_a: {T}"))
    ends, events = _step(old, new)
    causes = graph_only_causes(T, {D: OLD}, {}, ends, events)
    assert ("naming", "merged") in _kinds(causes, events)


def test_a_replaced_by_names_its_event() -> None:
    old = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {T}"), stanza(OLD, f"is_a: {ROOT}"))
    new = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {T}"),
        stanza(OLD, "is_obsolete: true", f"replaced_by: {D}"),
    )
    ends, events = _step(old, new)
    assert ("naming", "replaced_by_added") in _kinds(
        graph_only_causes(T, {D: OLD}, {}, ends, events), events
    )


def _gains(ends: tuple[EndOntology, EndOntology], held: dict[str, str]) -> set[str]:
    old, new = ends
    then = set().union(*(ancestors(old, o) for o in held.values() if o in old.live))
    now = set().union(*(ancestors(new, d) for d in held))
    return now - then


def test_identical_annotations_under_two_ontologies_name_every_difference() -> None:
    # Invariant 10's fixture: one protein, the same annotations at both ends; the only
    # differences are the ontology's: an added edge, a merge and a replaced_by at once.
    third = "GO:0000004"
    old = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {ROOT}"),
        stanza(OLD, f"is_a: {ROOT}"),
        stanza(third, f"is_a: {ROOT}"),
        stanza(M, f"is_a: {ROOT}"),
    )
    new = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {T}", f"alt_id: {OLD}"),
        stanza(third, "is_obsolete: true", f"replaced_by: {M}"),
        stanza(M, f"is_a: {D}"),
    )
    ends, events = _step(old, new)
    held = {D: D, M: third}
    gains = _gains(ends, held)
    assert gains == {T, M}
    for term in sorted(gains):
        causes = graph_only_causes(term, held, {}, ends, events)
        assert all(c.kind != "unexplained" and c.event_id is not None for c in causes), term


def test_two_identical_ontologies_give_no_graph_only_gain() -> None:
    text = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {T}"))
    ends, events = _step(text, text)
    assert events == [] and _gains(ends, {D: D}) == set()
    assert [c.kind for c in graph_only_causes(T, {D: D}, {}, ends, events)] == ["unexplained"]


def test_an_edge_removed_under_a_negated_term_names_the_negation() -> None:
    # At t0 the protein holds D and NOT N; D is under N, so NOT removes D (and T through
    # it). At t1 the edge D -> N is gone and D, with T, is back.
    old = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(N, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {T}", f"is_a: {N}"),
    )
    new = obo(stanza(T, f"is_a: {ROOT}"), stanza(N, f"is_a: {ROOT}"), stanza(D, f"is_a: {T}"))
    ends, events = _step(old, new)
    # Newness judged before NOT removal: D is held at both ends, T is graph-only.
    causes = graph_only_causes(T, {D: D}, {N: N}, ends, events)
    assert _kinds(causes, events) == {("negation", "edge_removed")}
    # Judged after NOT removal: D is a new direct term at t1, so T is explained and no
    # graph-only gain is left to name a cause for.
    assert T in ancestors(ends[1], D)


def test_a_negated_term_obsoleted_or_merged_names_the_negation() -> None:
    old = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(N, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {T}", f"is_a: {N}"),
    )
    obsoleted = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(N, "is_obsolete: true"),
        stanza(D, f"is_a: {T}", f"is_a: {N}"),
    )
    ends, events = _step(old, obsoleted)
    assert ("negation", "obsoleted") in _kinds(
        graph_only_causes(T, {D: D}, {N: N}, ends, events), events
    )
    # N merged into M, which D is not under: the NOT key, named M at t1, removes D no more.
    merged = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(M, f"is_a: {ROOT}", f"alt_id: {N}"),
        stanza(D, f"is_a: {T}"),
    )
    ends, events = _step(old, merged)
    found = _kinds(graph_only_causes(T, {D: D}, {M: N}, ends, events), events)
    assert {("negation", "merged"), ("negation", "edge_removed")} <= found


def test_one_window_serves_many_gains_as_one_gain_at_a_time() -> None:
    third = "GO:0000004"
    old = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {ROOT}"),
        stanza(OLD, f"is_a: {ROOT}"),
        stanza(third, f"is_a: {ROOT}"),
        stanza(M, f"is_a: {ROOT}"),
        stanza(N, f"is_a: {ROOT}"),
    )
    new = obo(
        stanza(T, f"is_a: {ROOT}"),
        stanza(D, f"is_a: {T}", f"alt_id: {OLD}"),
        stanza(third, "is_obsolete: true", f"replaced_by: {M}"),
        stanza(M, f"is_a: {D}"),
        stanza(N, f"is_a: {M}"),
    )
    ends, events = _step(old, new)
    window = WindowCauses(ends, events)
    gains = [
        (T, {D: D}, {}),
        (M, {D: D, M: third}, {}),
        (T, {N: N}, {}),
        (D, {N: N, M: third}, {}),
        (ROOT, {D: OLD}, {}),
    ]
    for term, held, negated in gains * 2:
        assert window.graph_only_causes(term, held, negated) == graph_only_causes(
            term, held, negated, ends, events
        ), term


def test_a_plus_layer_edge_names_no_cause() -> None:
    old = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {ROOT}"))
    new = obo(stanza(T, f"is_a: {ROOT}"), stanza(D, f"is_a: {T}"))
    ends, events = _step(old, new)
    plus = [{**e, "layer": 1, "event_id": 100 + e["event_id"]} for e in events]
    causes = graph_only_causes(T, {D: D}, {}, ends, plus)
    assert [c.kind for c in causes] == ["unexplained"]
    causes = graph_only_causes(T, {D: D}, {}, ends, events + plus)
    assert {c.event_id for c in causes} <= {e["event_id"] for e in events}
