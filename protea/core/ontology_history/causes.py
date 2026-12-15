"""Graph-only gains linked to the ontology events that caused them (addendum 2.6).

A graph-only gain (protein ``p``, term ``T``) between ends whose ontologies are ``O0`` and
``O1`` is a gain no new direct term explains (the knowledge-state design, 4.7). Let ``D``
be ``p``'s direct terms held at both ends, each named under ``O1`` with its name under
``O0`` recorded. For every ``d`` in ``D`` with ``T`` an ancestor of ``d`` in ``O1`` but not
of ``d``'s ``O0`` name in ``O0``, the causes are:

1. **edge**: every ``is_a`` or ``part_of`` pair inside the aspect, in ``O1`` and not in
   ``O0``, from ``d`` or an ``O1`` ancestor of ``d`` up to ``T`` or a descendant of ``T``:
   each an ``edge_added`` event of a GO step between the ends (or, when the pair came with
   a term, the term's event);
2. **naming**: ``d``'s ``O0`` name differs from ``d``: its merge or its ``replaced_by``;
3. **term**: ``T``, or a term on the path, created or reinstated;
4. **negation**: a NOT key of ``p`` on a term ``N`` removed ``d`` at ``t0`` because ``d``
   was a descendant of ``N`` in ``O0``, and at ``t1`` it is not: an ``edge_removed`` event
   on the ``O0`` path from ``d`` to ``N``, or ``N`` merged or obsoleted.

A gain with none is ``unexplained``, a failure to review (expected zero; invariant 33).
Causes are computed on the fly from the store's events; only counts per event are stored,
by the observation store (landing L6).

Standard library only.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.ontology_history.truth import pairs

CAUSE_KINDS: Final[tuple[str, ...]] = ("edge", "naming", "term", "negation", "unexplained")
_PROPAGATED: Final[frozenset[str]] = frozenset({"is_a", "part_of"})


@dataclass(frozen=True)
class Cause:
    """One cause of one graph-only gain, linked to an event by id where it has one."""

    kind: str
    event_id: int | None
    from_ordinal: int | None
    to_ordinal: int | None
    detail: str


def ancestors(ontology: EndOntology, term: str) -> set[str]:
    """``term`` and every term above it through the view's pairs."""
    found, todo = {term}, [term]
    while todo:
        for parent in ontology.parents.get(todo.pop(), ()):
            if parent not in found:
                found.add(parent)
                todo.append(parent)
    return found


class _Events:
    """The events of the steps between two ends, indexed by what a cause looks up."""

    def __init__(self, events: Iterable[Mapping[str, Any]]) -> None:
        self.by_key: dict[tuple[str, str, str, str], list[Mapping[str, Any]]] = {}
        self.by_subject: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
        for event in events:
            key = (event["event"], event["subject"], event["predicate"], event["object"])
            self.by_key.setdefault(key, []).append(event)
            self.by_subject.setdefault((event["event"], event["subject"]), []).append(event)

    def edge(self, change: str, child: str, parent: str) -> list[Mapping[str, Any]]:
        return [
            e
            for predicate in sorted(_PROPAGATED)
            for e in self.by_key.get((f"edge_{change}", child, predicate, parent), [])
        ]

    def of(self, names: Iterable[str], subject: str) -> list[Mapping[str, Any]]:
        return [e for name in names for e in self.by_subject.get((name, subject), [])]


def _cause(kind: str, event: Mapping[str, Any], detail: str) -> Cause:
    return Cause(
        kind, int(event["event_id"]), int(event["from_ordinal"]), int(event["to_ordinal"]), detail
    )


def _edge_causes(
    term: str, direct: str, ends: tuple[EndOntology, EndOntology], events: _Events
) -> list[Cause]:
    old, new = ends
    above = ancestors(new, direct)
    found: list[Cause] = []
    for child, parent in sorted(pairs(new) - pairs(old)):
        if child not in above or term not in ancestors(new, parent):
            continue
        linked = events.edge("added", child, parent) or events.of(
            ("created", "reinstated", "moved"), child
        ) + events.of(("created", "reinstated", "moved"), parent)
        found.extend(_cause("edge", e, f"{child} {parent}") for e in linked)
    return found


def _naming_causes(direct: str, old_name: str, events: _Events) -> list[Cause]:
    if old_name == direct:
        return []
    linked = [e for e in events.of(("merged",), old_name) if direct in e["object"].split("|")]
    linked += events.by_key.get(("replaced_by_added", old_name, "", direct), [])
    linked += events.by_key.get(("alt_id_added", old_name, "", direct), [])
    return [_cause("naming", e, f"{old_name} {direct}") for e in linked]


def _term_causes(term: str, direct: str, new: EndOntology, events: _Events) -> list[Cause]:
    path = {t for t in ancestors(new, direct) if term in ancestors(new, t)}
    return [
        _cause("term", e, node)
        for node in sorted(path | {term})
        for e in events.of(("created", "reinstated"), node)
    ]


def _negation_causes(
    node: tuple[str, str],
    negated: Mapping[str, str],
    ends: tuple[EndOntology, EndOntology],
    events: _Events,
) -> list[Cause]:
    """The NOT keys that removed ``node`` (its ``O1`` and ``O0`` names) at ``t0`` only."""
    old, new = ends
    new_node, old_node = node
    if old_node not in old.live:
        return []
    old_above = ancestors(old, old_node)
    found: list[Cause] = []
    for new_n, old_n in sorted(negated.items()):
        if old_n not in old_above or new_n in ancestors(new, new_node):
            continue
        for child, parent in sorted(pairs(old) - pairs(new)):
            if child in old_above and old_n in ancestors(old, parent):
                found.extend(
                    _cause("negation", e, f"{child} {parent}")
                    for e in events.edge("removed", child, parent)
                )
        found.extend(
            _cause("negation", e, old_n)
            for e in events.of(("merged", "obsoleted", "replaced_by_added"), old_n)
        )
    return found


def graph_only_causes(
    term: str,
    held: Mapping[str, str],
    negated: Mapping[str, str],
    ends: tuple[EndOntology, EndOntology],
    events: Sequence[Mapping[str, Any]],
) -> list[Cause]:
    """Every cause of the graph-only gain of ``term``; ``unexplained`` when there is none.

    ``held`` maps each direct term held at both ends, named under ``O1``, to its name under
    ``O0``; ``negated`` likewise for the protein's NOT terms at ``t0``; ``events`` are the
    store's event rows of the steps between the two ends. A direct term reaching ``term``
    in ``O1`` but not in ``O0`` names the ontology's causes; a direct term (or ``term``
    itself) a NOT key removed at ``t0`` only names the negation's.
    """
    old, new = ends
    index = _Events(events)
    found: list[Cause] = []
    for direct, old_name in sorted(held.items()):
        if term not in ancestors(new, direct):
            continue
        if not (old_name in old.live and term in ancestors(old, old_name)):
            found.extend(_edge_causes(term, direct, ends, index))
            found.extend(_naming_causes(direct, old_name, index))
            found.extend(_term_causes(term, direct, new, index))
        found.extend(_negation_causes((direct, old_name), negated, ends, index))
    found.extend(_negation_causes((term, term), negated, ends, index))
    if not found:
        return [Cause("unexplained", None, None, None, term)]
    return sorted(set(found), key=lambda c: (c.kind, c.event_id or -1, c.detail))


__all__ = ["CAUSE_KINDS", "Cause", "ancestors", "graph_only_causes"]
