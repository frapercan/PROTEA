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

**One window, many gains.** A window holds about 76-156 thousand graph-only gains (2.6), so
:class:`WindowCauses` is built once per window: the events of layer ``go`` indexed (the
truth view is read from go and go-basic, so a plus-layer edge never names a cause), the
pairs added and removed between the two views indexed by child, and each term's ancestors
under either view memoised. Each gain then walks only its direct terms' ancestors.
:func:`graph_only_causes` serves one gain by building a window for it.

Standard library only.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.ontology_history.facts import Layer
from protea.core.ontology_history.truth import pairs

CAUSE_KINDS: Final[tuple[str, ...]] = ("edge", "naming", "term", "negation", "unexplained")
_PROPAGATED: Final[frozenset[str]] = frozenset({"is_a", "part_of"})
_TERM_EVENTS: Final[tuple[str, ...]] = ("created", "reinstated", "moved")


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
    """The layer-``go`` events of the steps between two ends, indexed for the lookups."""

    def __init__(self, events: Iterable[Mapping[str, Any]]) -> None:
        self.by_key: dict[tuple[str, str, str, str], list[Mapping[str, Any]]] = {}
        self.by_subject: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
        for event in events:
            if int(event["layer"]) != Layer.GO:
                continue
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


class _Ancestors:
    """One view's ancestor sets, each computed once."""

    def __init__(self, view: EndOntology) -> None:
        self.view = view
        self._found: dict[str, frozenset[str]] = {}

    def __call__(self, term: str) -> frozenset[str]:
        found = self._found.get(term)
        if found is None:
            found = frozenset(ancestors(self.view, term))
            self._found[term] = found
        return found


def _by_child(found: set[tuple[str, str]]) -> dict[str, list[str]]:
    index: dict[str, list[str]] = defaultdict(list)
    for child, parent in sorted(found):
        index[child].append(parent)
    return dict(index)


class WindowCauses:
    """The causes of the graph-only gains of one window, from one index built once.

    ``ends`` are the two ends' truth views (``O0``, ``O1``); ``events`` are the store's event
    rows of the GO steps between them (of either layer; only layer ``go`` is read).
    """

    def __init__(
        self, ends: tuple[EndOntology, EndOntology], events: Iterable[Mapping[str, Any]]
    ) -> None:
        self.old, self.new = ends
        self.events = _Events(events)
        old_pairs, new_pairs = pairs(self.old), pairs(self.new)
        self.added = _by_child(new_pairs - old_pairs)
        self.removed = _by_child(old_pairs - new_pairs)
        self.above_old = _Ancestors(self.old)
        self.above_new = _Ancestors(self.new)

    def _edge_causes(self, term: str, direct: str) -> list[Cause]:
        events = self.events
        found: list[Cause] = []
        for child in sorted(self.above_new(direct)):
            for parent in self.added.get(child, ()):
                if term not in self.above_new(parent):
                    continue
                linked = events.edge("added", child, parent) or events.of(
                    _TERM_EVENTS, child
                ) + events.of(_TERM_EVENTS, parent)
                found.extend(_cause("edge", e, f"{child} {parent}") for e in linked)
        return found

    def _naming_causes(self, direct: str, old_name: str) -> list[Cause]:
        if old_name == direct:
            return []
        events = self.events
        linked = [e for e in events.of(("merged",), old_name) if direct in e["object"].split("|")]
        linked += events.by_key.get(("replaced_by_added", old_name, "", direct), [])
        linked += events.by_key.get(("alt_id_added", old_name, "", direct), [])
        return [_cause("naming", e, f"{old_name} {direct}") for e in linked]

    def _term_causes(self, term: str, direct: str) -> list[Cause]:
        path = {t for t in self.above_new(direct) if term in self.above_new(t)}
        return [
            _cause("term", e, node)
            for node in sorted(path | {term})
            for e in self.events.of(("created", "reinstated"), node)
        ]

    def _negation_causes(self, node: tuple[str, str], negated: Mapping[str, str]) -> list[Cause]:
        """The NOT keys that removed ``node`` (its ``O1`` and ``O0`` names) at ``t0`` only."""
        new_node, old_node = node
        if old_node not in self.old.live:
            return []
        old_above = self.above_old(old_node)
        found: list[Cause] = []
        for new_n, old_n in sorted(negated.items()):
            if old_n not in old_above or new_n in self.above_new(new_node):
                continue
            for child in sorted(old_above):
                for parent in self.removed.get(child, ()):
                    if old_n in self.above_old(parent):
                        found.extend(
                            _cause("negation", e, f"{child} {parent}")
                            for e in self.events.edge("removed", child, parent)
                        )
            found.extend(
                _cause("negation", e, old_n)
                for e in self.events.of(("merged", "obsoleted", "replaced_by_added"), old_n)
            )
        return found

    def graph_only_causes(
        self, term: str, held: Mapping[str, str], negated: Mapping[str, str]
    ) -> list[Cause]:
        """Every cause of the graph-only gain of ``term``; ``unexplained`` when there is none.

        ``held`` maps each direct term held at both ends, named under ``O1``, to its name
        under ``O0``; ``negated`` likewise for the protein's NOT terms at ``t0``. A direct
        term reaching ``term`` in ``O1`` but not in ``O0`` names the ontology's causes; a
        direct term (or ``term`` itself) a NOT key removed at ``t0`` only names the
        negation's.
        """
        found: list[Cause] = []
        for direct, old_name in sorted(held.items()):
            if term not in self.above_new(direct):
                continue
            if not (old_name in self.old.live and term in self.above_old(old_name)):
                found.extend(self._edge_causes(term, direct))
                found.extend(self._naming_causes(direct, old_name))
                found.extend(self._term_causes(term, direct))
            found.extend(self._negation_causes((direct, old_name), negated))
        found.extend(self._negation_causes((term, term), negated))
        if not found:
            return [Cause("unexplained", None, None, None, term)]
        return sorted(set(found), key=lambda c: (c.kind, c.event_id or -1, c.detail))


def graph_only_causes(
    term: str,
    held: Mapping[str, str],
    negated: Mapping[str, str],
    ends: tuple[EndOntology, EndOntology],
    events: Sequence[Mapping[str, Any]],
) -> list[Cause]:
    """The causes of one graph-only gain, from a window built for it alone.

    A reader of a window's many gains builds :class:`WindowCauses` once instead.
    """
    return WindowCauses(ends, events).graph_only_causes(term, held, negated)


__all__ = ["CAUSE_KINDS", "Cause", "WindowCauses", "ancestors", "graph_only_causes"]
