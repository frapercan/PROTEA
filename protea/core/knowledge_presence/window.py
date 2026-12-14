"""The window frame read from a store: a pair's gains as the platform truth draws them.

The window frame is the platform truth's (:mod:`protea.core.own_graph_frame`): the
experimental group at each end, named and closed under that end's own ontology, the
``NOT`` ids of both ends taken out at both, both ends trimmed to the terms live in both
ontologies, and the binding rule on the later end with the earlier ontology's binding
terms. Each (protein, aspect) is no, limited or partial knowledge at t0 as the platform
classifies it; a test holds these gains equal to :func:`protea.core.own_graph_frame.own_graph_truth`
on the same rows.

A gain's origin, first match: ``merged_in`` (a secondary of the protein at t1 held it at
t0), ``new_assertion`` (an ancestor at t1 of a direct term the protein did not hold at
t0, the frame's own rule), ``graph_only`` (the rest: the ontology alone made it; a test
holds the aspects whose gains are all ``graph_only`` equal to the frame's
:func:`protea.core.own_graph_frame.graph_only_aspects`). Losses are read on the cut axis
(:mod:`.events`); the platform reports the window's removals and never scores them.

Standard library only, with this package's states.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.events import CATEGORIES
from protea.core.knowledge_presence.keys import evidence_group
from protea.core.knowledge_presence.naming import Namer
from protea.core.knowledge_presence.states import Graph, by_aspect, group_state, target_state
from protea.core.knowledge_presence.store import Slice, Store, present, read_slice, secondaries_of

WINDOW_ORIGINS: Final[tuple[str, ...]] = ("merged_in", "new_assertion", "graph_only")
TRUTH: Final[str] = "truth"


@dataclass(frozen=True)
class End:
    """One end of a window: its ontology and, per protein, the direct and trimmed closed terms."""

    graph: Graph
    namer: Namer
    direct: Mapping[str, frozenset[str]]
    closed: Mapping[str, Mapping[str, set[str]]]


def _truth_keys(piece: Slice, accession: str, ordinal: int) -> tuple[list[str], list[str]]:
    positives: list[str] = []
    negations: list[str] = []
    run = piece.run_at(accession, ordinal)
    for key in piece.keys_of(accession):
        if not present(key, ordinal):
            continue
        if evidence_group(key.code, key.electronic_kind, bool(run and run.superset)) != TRUTH:
            continue
        (negations if key.negated else positives).append(key.go_id)
    return positives, negations


def negations_of_both(piece: Slice, ordinals: tuple[int, int]) -> dict[str, list[str]]:
    """Each protein's experimental ``NOT`` ids at either end, as the frame unions them."""
    found: dict[str, list[str]] = defaultdict(list)
    for accession in piece.keys:
        for ordinal in ordinals:
            found[accession].extend(_truth_keys(piece, accession, ordinal)[1])
    return dict(found)


def window_end(
    piece: Slice,
    ordinal: int,
    ontology: EndOntology,
    negations: Mapping[str, list[str]],
    keep: frozenset[str],
) -> End:
    """One end: every protein's experimental terms named, denied, closed and trimmed."""
    graph = Graph(ontology)
    namer = Namer(ontology)
    direct: dict[str, frozenset[str]] = {}
    closed: dict[str, Mapping[str, set[str]]] = {}
    for accession in piece.keys:
        positives = _truth_keys(piece, accession, ordinal)[0]
        state = group_state(graph, namer, list(enumerate(positives)), negations.get(accession, ()))
        direct[accession] = frozenset(state.direct)
        trimmed = by_aspect(state.closed & keep, namer)
        if any(trimmed.values()):
            closed[accession] = trimmed
    return End(graph=graph, namer=namer, direct=direct, closed=closed)


def _explained(early: End, late: End, accession: str) -> set[str]:
    found: set[str] = set()
    for term in late.direct.get(accession, frozenset()) - early.direct.get(accession, frozenset()):
        found |= late.graph.ancestors(term)
    return found


def _category(old: Mapping[str, set[str]], aspect: str) -> str:
    if not any(old.values()):
        return CATEGORIES[0]
    return CATEGORIES[2] if old.get(aspect) else CATEGORIES[1]


def window_events(
    store: Store,
    earlier: int,
    later: int,
    accessions: Iterable[str],
    ontologies: tuple[EndOntology, EndOntology],
    cut: int | None = None,
) -> list[dict[str, Any]]:
    """The window frame's gains of ``accessions`` between two snapshots, with origins."""
    if cut is not None and later > cut:
        raise ValueError(f"the pair {earlier}->{later} ends after the instance's cut {cut}")
    ordinals = (store.ordinal(earlier), store.ordinal(later))
    wanted = sorted(set(accessions))
    merged = secondaries_of(store, wanted, ordinals[1])
    piece = read_slice(store, [*wanted, *(s for found in merged.values() for s in found)])
    keep = frozenset(ontologies[0].live.keys() & ontologies[1].live.keys())
    negations = negations_of_both(piece, ordinals)
    early = window_end(piece, ordinals[0], ontologies[0], negations, keep)
    late = window_end(piece, ordinals[1], ontologies[1], negations, keep)
    binding = early.graph.binding_terms()
    events = []
    for accession in wanted:
        old = early.closed.get(accession, {})
        held = frozenset(t for terms in late.closed.get(accession, {}).values() for t in terms)
        new = by_aspect(target_state(held, late.namer, binding), late.namer)
        explained = _explained(early, late, accession)
        from_secondaries = {
            term
            for secondary in merged.get(accession, ())
            for terms in early.closed.get(secondary, {}).values()
            for term in terms
        }
        for aspect in sorted(new):
            for term in sorted(new[aspect] - old.get(aspect, set())):
                if term in from_secondaries:
                    origin = "merged_in"
                elif term in explained:
                    origin = "new_assertion"
                else:
                    origin = "graph_only"
                events.append(
                    {
                        "accession": accession,
                        "earlier": earlier,
                        "later": later,
                        "known_at": later,
                        "aspect": aspect,
                        "term": term,
                        "event": "gain",
                        "origin": origin,
                        "category_t0": _category(old, aspect),
                    }
                )
    return events


__all__ = [
    "TRUTH",
    "WINDOW_ORIGINS",
    "End",
    "negations_of_both",
    "window_end",
    "window_events",
]
