"""The ontology events of one GO step, derived from the facts of its two releases only.

Events are differences (invariant 32): the fact-level events of step ``r -> r'`` are
exactly the facts whose presence bits differ between ``r`` and ``r'``, each classified once,
as ``<kind>_added`` or ``<kind>_removed`` (``edge_added`` keeps its relation in its own
form, and its target names the ontology an edge into go-plus reaches). Nothing else is
read.

Term-level events summarise them per term (addendum 2.5):

* ``created``, ``obsoleted``, ``reinstated`` and ``merged`` are exclusive per (term, step):
  created when the id holds a stanza at ``r'`` and was neither a term nor an ``alt_id`` at
  ``r``; obsoleted when live at ``r`` and obsolete at ``r'``; reinstated when obsolete at
  ``r`` and live at ``r'``; merged when live at ``r`` and an ``alt_id`` of another term at
  ``r'`` (the target recorded; a merge that also leaves an obsolete stanza is a merge);
* ``split`` (flagged): obsoleted or merged with two or more successors among
  ``replaced_by``, ``consider`` and the terms listing it as ``alt_id``;
* ``renamed``, ``redefined``, ``moved`` (the namespace changes), ``re_parented`` (no
  ``is_a`` parent of ``r`` survives at ``r'``), ``logical_definition_changed``: composites,
  only for a term live at both releases, so an obsoletion (its ``obsolete`` name and
  definition, its dropped ``is_a`` lines) is one ``obsoleted`` event, never also a rename,
  a redefinition and a re-parenting. Its fact-level events are kept as they are.

The plus layer is compared whole when both releases read it with one go-plus reader; across
a change of reader (go-plus.obo at ``r``, go-plus.json at ``r'``) only the kinds both readers
produce alike (:data:`.facts.PLUS_KINDS`); not at all when either release holds no go-plus
file (:func:`plus_comparison`). The differences left out are counted as masked, never read
as events.

Standard library only.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Final, NamedTuple

from protea.core.ontology_history.facts import PLUS_KINDS, Fact, Kind, Layer, kind_name

FACT_LEVEL: Final[str] = "fact"
TERM_LEVEL: Final[str] = "term"
#: The fact kind a term-level event row records: none.
NO_FACT_KIND: Final[int] = 255
#: The four exclusive term-level events.
EXCLUSIVE: Final[tuple[str, ...]] = ("created", "obsoleted", "reinstated", "merged")
#: Every fact kind: the plus layer's kinds compared between two releases of one reader.
EVERY_KIND: Final[frozenset[int]] = frozenset(int(kind) for kind in Kind)


class Event(NamedTuple):
    """One event of one step, before its id is given."""

    level: str
    event: str
    subject: str
    predicate: str
    object: str
    layer: int
    fact_kind: int


@dataclass
class TermState:
    """One layer of one release, read per term."""

    terms: set[str] = field(default_factory=set)
    obsolete: set[str] = field(default_factory=set)
    alt_of: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    single: dict[tuple[int, str], set[str]] = field(default_factory=lambda: defaultdict(set))
    is_a: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    live: set[str] = field(default_factory=set)

    def values(self, kind: Kind, term: str) -> set[str]:
        return self.single.get((int(kind), term), set())


_PER_TERM: Final[frozenset[int]] = frozenset(
    int(kind)
    for kind in (
        Kind.NAME,
        Kind.DEFINITION,
        Kind.NAMESPACE,
        Kind.REPLACED_BY,
        Kind.CONSIDER,
        Kind.LOGICAL_DEFINITION,
    )
)


def term_state(facts: Iterable[Fact], layer: int) -> TermState:
    """The per-term reading of ``layer``'s facts."""
    state = TermState()
    for fact in facts:
        if fact.layer != layer:
            continue
        if fact.kind == Kind.TERM:
            state.terms.add(fact.subject)
        elif fact.kind == Kind.OBSOLETE:
            state.obsolete.add(fact.subject)
        elif fact.kind == Kind.ALT_ID:
            state.alt_of[fact.subject].add(fact.object)
        elif fact.kind == Kind.EDGE and fact.predicate == "is_a":
            state.is_a[fact.subject].add(fact.object)
        elif fact.kind in _PER_TERM:
            state.single[(fact.kind, fact.subject)].add(fact.object)
    state.live = state.terms - state.obsolete
    return state


def _successors(after: TermState, term: str) -> set[str]:
    return (
        after.values(Kind.REPLACED_BY, term)
        | after.values(Kind.CONSIDER, term)
        | after.alt_of.get(term, set())
    )


def _exclusive(before: TermState, after: TermState, term: str) -> tuple[str, str] | None:
    """The one exclusive event of ``term`` at this step, with its object, if any."""
    if term in after.terms and term not in before.terms and term not in before.alt_of:
        return "created", ""
    if term in before.live and after.alt_of.get(term):
        return "merged", "|".join(sorted(after.alt_of[term]))
    if term in before.live and term in after.obsolete:
        return "obsoleted", ""
    if term in before.obsolete and term in after.live:
        return "reinstated", ""
    return None


def _changed(before: TermState, after: TermState, term: str) -> list[str]:
    """The composite changes of a term live at both releases."""
    found = []
    for kind, event in (
        (Kind.NAME, "renamed"),
        (Kind.DEFINITION, "redefined"),
        (Kind.NAMESPACE, "moved"),
    ):
        old, new = before.values(kind, term), after.values(kind, term)
        if old and new and old != new:
            found.append(event)
    old, new = (
        before.values(Kind.LOGICAL_DEFINITION, term),
        after.values(Kind.LOGICAL_DEFINITION, term),
    )
    if old and new and old != new:
        found.append("logical_definition_changed")
    parents = before.is_a.get(term, set())
    if parents and not parents & after.is_a.get(term, set()):
        found.append("re_parented")
    return found


def term_events(before: TermState, after: TermState, layer: int) -> list[Event]:
    """The term-level events of one layer at one step."""
    found: list[Event] = []
    for term in sorted(before.terms | after.terms | set(after.alt_of)):
        exclusive = _exclusive(before, after, term)
        if exclusive is not None:
            event, target = exclusive
            found.append(Event(TERM_LEVEL, event, term, "", target, layer, NO_FACT_KIND))
            if event in ("obsoleted", "merged"):
                successors = _successors(after, term)
                if len(successors) >= 2:
                    joined = "|".join(sorted(successors))
                    found.append(Event(TERM_LEVEL, "split", term, "", joined, layer, NO_FACT_KIND))
        if term in before.live and term in after.live:
            found.extend(
                Event(TERM_LEVEL, event, term, "", "", layer, NO_FACT_KIND)
                for event in _changed(before, after, term)
            )
    return found


def fact_events(before: set[Fact], after: set[Fact], layers: Iterable[int]) -> list[Event]:
    """Every fact of ``layers`` whose presence differs, classified once."""
    wanted = set(layers)
    found = [
        Event(FACT_LEVEL, f"{kind_name(f.kind)}_removed", *f[1:4], f.layer, f.kind)
        for f in before - after
        if f.layer in wanted
    ]
    found.extend(
        Event(FACT_LEVEL, f"{kind_name(f.kind)}_added", *f[1:4], f.layer, f.kind)
        for f in after - before
        if f.layer in wanted
    )
    return found


@dataclass(frozen=True)
class StepEvents:
    """The events of one step and the plus-layer differences left masked."""

    events: tuple[Event, ...]
    masked_plus_differences: int


def plus_comparison(before: str, after: str) -> tuple[str, frozenset[int]]:
    """How a step compares the plus layer, from its two releases' plus sources.

    ``one_reader`` (every kind) when both read go-plus with one reader, ``reader_switch``
    (the kinds both readers produce alike) when the readers differ, ``none`` (no kind) when
    either release holds no go-plus file.
    """
    if "none" in (before, after):
        return "none", frozenset()
    if before == after:
        return "one_reader", EVERY_KIND
    return "reader_switch", frozenset(int(kind) for kind in PLUS_KINDS)


def step_events(
    before: set[Fact],
    after: set[Fact],
    states: tuple[dict[int, TermState], dict[int, TermState]],
    plus_kinds: frozenset[int],
) -> StepEvents:
    """The events of one GO step, sorted; the plus layer's only of ``plus_kinds``.

    The plus layer's differences of any other kind are counted as masked.
    """
    found = fact_events(before, after, [int(Layer.GO)])
    plus = fact_events(before, after, [int(Layer.PLUS)])
    found.extend(event for event in plus if event.fact_kind in plus_kinds)
    layers = [int(Layer.GO), int(Layer.PLUS)] if plus_kinds else [int(Layer.GO)]
    for layer in layers:
        found.extend(term_events(states[0][layer], states[1][layer], layer))
    masked = sum(1 for event in plus if event.fact_kind not in plus_kinds)
    return StepEvents(tuple(sorted(found)), masked)


__all__ = [
    "EVERY_KIND",
    "EXCLUSIVE",
    "FACT_LEVEL",
    "NO_FACT_KIND",
    "TERM_LEVEL",
    "Event",
    "StepEvents",
    "TermState",
    "fact_events",
    "plus_comparison",
    "step_events",
    "term_events",
    "term_state",
]
