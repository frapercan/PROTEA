"""Knowledge states on one axis: each protein's closed terms per evidence group (section 4.3).

The cut-axis frame names every snapshot under one ontology (the opening cut's), removes
what each ``NOT`` key denies, and closes the rest upwards over ``is_a`` and ``part_of``
inside each aspect, every evidence group apart from the others: the evidence code is a
signal, never a filter. A ``NOT`` key denies within its own evidence group, so the truth
group reads the experimental ``NOT`` rows, as the window frame does.

The steps are the platform truth's, in its order (:mod:`protea.core.own_graph_frame`):
name (:mod:`.naming`), take each denied term and everything under it out of the direct
terms, close the rest. A parity test holds this module's closure equal to
:func:`protea.core.own_graph_frame.end_state` on the same rows.

**The binding rule, on target states only (decision 21).** :func:`target_state` applies the
platform truth's rule (``binding_and_ancestors_t1``) through the shared function
:func:`protea.core._binding_rule.drop_propagated_binding_only_mfo`: a protein whose closed
function side holds nothing but protein binding and its ancestors loses that side. Input
states are never passed through it; they carry the flag instead (:func:`binding_only`).

Standard library only, with the platform's naming and binding functions.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final

from protea.core._binding_rule import binding_step, drop_propagated_binding_only_mfo
from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.naming import Namer

#: The platform truth's binding rule, the one the window frame applies at t1
#: (``protea.core.own_graph_frame.BINDING_RULE``; a test holds the two equal).
BINDING_RULE: Final[str] = "binding_and_ancestors_t1"
PROTEIN_BINDING: Final[str] = "GO:0005515"
FUNCTION: Final[str] = "F"
_TARGET_STEP = binding_step(BINDING_RULE, t1_side=True)


class Graph:
    """Ancestors and descendants in one ontology, each term walked once.

    A visited set, not recursion: a GO release can hold a cycle.
    """

    def __init__(self, ontology: EndOntology) -> None:
        self.ontology = ontology
        self._up: Mapping[str, Iterable[str]] = ontology.parents
        down: dict[str, set[str]] = defaultdict(set)
        for child, parents in ontology.parents.items():
            for parent in parents:
                down[parent].add(child)
        self._down: Mapping[str, Iterable[str]] = down
        self._cache: dict[tuple[bool, str], frozenset[str]] = {}

    def ancestors(self, term: str) -> frozenset[str]:
        """``term`` and every term above it."""
        return self._walk(term, upward=True)

    def descendants(self, term: str) -> frozenset[str]:
        """``term`` and every term under it."""
        return self._walk(term, upward=False)

    def _walk(self, start: str, *, upward: bool) -> frozenset[str]:
        found = self._cache.get((upward, start))
        if found is None:
            edges = self._up if upward else self._down
            seen = {start}
            stack = [start]
            while stack:
                for step in edges.get(stack.pop(), ()):
                    if step not in seen:
                        seen.add(step)
                        stack.append(step)
            found = self._cache[(upward, start)] = frozenset(seen)
        return found

    def binding_terms(self) -> frozenset[str]:
        """Protein binding and its ancestors; empty when the ontology does not hold it."""
        if PROTEIN_BINDING not in self.ontology.live:
            return frozenset()
        return self.ancestors(PROTEIN_BINDING)


@dataclass(frozen=True)
class GroupState:
    """One protein's state in one evidence group at one snapshot, on one axis.

    ``closed`` holds the direct terms left after the denials and their ancestors;
    ``unnegated`` the closure before the denials (what a lifted negation would restore);
    ``denied`` every denied term and everything under it; ``support`` each closed term's
    supporting keys (indices into the caller's key list) and ``direct`` the keys that
    name it themselves.
    """

    closed: frozenset[str] = frozenset()
    unnegated: frozenset[str] = frozenset()
    denied: frozenset[str] = frozenset()
    support: Mapping[str, frozenset[int]] = field(default_factory=dict)
    direct: Mapping[str, frozenset[int]] = field(default_factory=dict)


EMPTY: Final[GroupState] = GroupState()


def group_state(
    graph: Graph, namer: Namer, positives: Sequence[tuple[int, str]], negations: Iterable[str]
) -> GroupState:
    """A state from its keys: ``positives`` as (key index, GO id as written), the denied ids.

    Name, then take each denied term and everything under it out, then close.
    """
    denied: set[str] = set()
    for go_id in negations:
        term = namer(go_id)
        if term is not None:
            denied |= graph.descendants(term)
    support: dict[str, set[int]] = defaultdict(set)
    direct: dict[str, set[int]] = defaultdict(set)
    unnegated: set[str] = set()
    for index, go_id in positives:
        term = namer(go_id)
        if term is None:
            continue
        above = graph.ancestors(term)
        unnegated |= above
        if term not in denied:
            direct[term].add(index)
            for ancestor in above:
                support[ancestor].add(index)
    return GroupState(
        closed=frozenset(support),
        unnegated=frozenset(unnegated),
        denied=frozenset(denied),
        support={term: frozenset(found) for term, found in support.items()},
        direct={term: frozenset(found) for term, found in direct.items()},
    )


def by_aspect(terms: Iterable[str], namer: Namer) -> dict[str, set[str]]:
    """Terms split by aspect."""
    split: dict[str, set[str]] = defaultdict(set)
    for term in terms:
        split[namer.aspect(term)].add(term)
    return dict(split)


def binding_only(closed: Iterable[str], namer: Namer, binding: frozenset[str]) -> bool:
    """Whether a state's function side holds nothing but the binding terms (the input flag)."""
    function = by_aspect(closed, namer).get(FUNCTION, set())
    return bool(function) and function <= binding


def target_state(closed: frozenset[str], namer: Namer, binding: frozenset[str]) -> frozenset[str]:
    """A later state as a target: the platform truth's binding rule applied (decision 21)."""
    shaped = {"protein": by_aspect(closed, namer)}
    drop_propagated_binding_only_mfo(shaped, _TARGET_STEP, binding)
    return frozenset(term for terms in shaped.get("protein", {}).values() for term in terms)


__all__ = [
    "BINDING_RULE",
    "EMPTY",
    "FUNCTION",
    "PROTEIN_BINDING",
    "Graph",
    "GroupState",
    "binding_only",
    "by_aspect",
    "group_state",
    "target_state",
]
