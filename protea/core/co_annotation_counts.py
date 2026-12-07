"""The counts a co-annotation from known terms scores from, at t0: the targets' knowledge, the pairs.

The native writer (:mod:`protea.core.operations.run_co_annotation`) reads a window's t0
side and hands it here; the apply that scores from what this module counts is
:mod:`protea.core.method_runtime.co_annotation`, the one the runtime image calls too.
Pure: numpy and scipy's sparse matrices, no database. (The own-annotation ranker's
co-annotation features, :mod:`protea.core.own_annotation_ranker.coannotation`, are another
reading of term pairs, not this one.)

- :func:`target_knowledge`: each target's closed state at t0 by aspect, its known leaves
  (the known terms no other known term lies under, a cycle of the ontology read as one
  term), its denied terms, and whether it is a member of the population counted, which
  the apply leaves out of its own evidence.
- :func:`count_population`: over the population's closed states, every held term with
  the members holding it, the members holding a term of each aspect, and the leaves the
  targets read: for each aspect a leaf is read in, every such leaf (one no member holds
  included), the members holding it and a term of that aspect, and the members holding
  both the leaf and each term of that aspect. The pairs of an aspect are one sparse
  product, the population's incidence on the leaves' columns by its incidence on the
  aspect's columns, so the memory grows with the pairs that exist between the leaves read
  and the terms, never with the square of the vocabulary.
"""

from __future__ import annotations

from array import array
from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import numpy as np
import scipy.sparse as sp

from protea.core.ia import strongly_connected_components
from protea.core.method_runtime.co_annotation import (
    ASPECTS,
    ROOTS,
    AspectPairs,
    Counts,
    Knowledge,
    evidence_leaves,
)

#: A protein's closed state at t0: its terms by aspect.
State = Mapping[str, Collection[str]]


def cycle_components(parents: Mapping[str, Iterable[str]]) -> dict[str, str]:
    """Each term on a cycle of ``parents`` to its cycle's least GO id; a term on none is absent.

    One GO release (2024-06-10) has cycles, and the terms of one lie under each other.
    """
    found: dict[str, str] = {}
    for component in strongly_connected_components({c: set(p) for c, p in parents.items()}):
        found.update(dict.fromkeys(component, min(component)))
    return found


def known_leaves(
    known: Iterable[str], parents: Mapping[str, Iterable[str]], cycles: Mapping[str, str]
) -> frozenset[str]:
    """The terms of a closed state no other of its terms lies under.

    A cycle of the ontology is read as one term: its terms are leaves together, when no
    known term outside the cycle lies under it.
    """
    held = frozenset(known)
    under = {
        cycles.get(parent, parent)
        for child in held
        for parent in parents.get(child, ())
        if parent in held and cycles.get(parent, parent) != cycles.get(child, child)
    }
    return frozenset(term for term in held if cycles.get(term, term) not in under)


def target_knowledge(
    targets: Iterable[str],
    positives: Mapping[str, State],
    negatives: Mapping[str, Iterable[str]],
    parents: Mapping[str, Iterable[str]],
    members: Collection[str] = frozenset(),
) -> dict[str, Knowledge]:
    """What each target that holds a term at t0 knows: its state, its leaves and its denials.

    ``positives`` and ``negatives`` are the window's t0 state as the frame states it
    (:func:`protea.core._cut_state.own_graph_cut_state`), ``parents`` t0's ontology and
    ``members`` the population :func:`count_population` counts, so a target among them is
    marked a member. A target that holds nothing knows nothing and is left out.
    """
    cycles = cycle_components(parents)
    found: dict[str, Knowledge] = {}
    for target in targets:
        known = {a: frozenset(t) for a, t in (positives.get(target) or {}).items() if t}
        if not known:
            continue
        found[target] = Knowledge(
            known=known,
            leaves={a: known_leaves(t, parents, cycles) for a, t in known.items()},
            denied=frozenset(negatives.get(target, ())),
            member=target in members,
        )
    return found


def needed_leaves(knowledge: Mapping[str, Knowledge]) -> dict[str, frozenset[str]]:
    """For each aspect, the known leaves the targets read there."""
    needed: dict[str, set[str]] = {aspect: set() for aspect in ASPECTS}
    for state in knowledge.values():
        for aspect in ASPECTS:
            needed[aspect] |= evidence_leaves(state, aspect)
    return {aspect: frozenset(leaves) for aspect, leaves in needed.items() if leaves}


@dataclass(frozen=True)
class Counted:
    """The counts, the members counted (those holding a term) and what was counted."""

    counts: Counts
    members: frozenset[str]
    record: dict[str, Any]


@dataclass(frozen=True)
class _Incidence:
    """The members holding a term, by the terms they hold, and the members per aspect."""

    members: frozenset[str]
    matrix: sp.csr_matrix
    with_terms: dict[str, int]


def _vocabulary(states: Mapping[str, State]) -> tuple[list[str], list[str]]:
    """Every held term in aspect then GO id order, and its aspect."""
    held: dict[str, set[str]] = {aspect: set() for aspect in ASPECTS}
    for by_aspect in states.values():
        for aspect, terms in by_aspect.items():
            held[aspect].update(terms)
    return (
        [term for aspect in ASPECTS for term in sorted(held[aspect])],
        [aspect for aspect in ASPECTS for _ in held[aspect]],
    )


def _incidence(states: Mapping[str, State], column: Mapping[str, int]) -> _Incidence:
    """The member-by-term matrix of the members holding a term, built without a list per member."""
    indptr = array("q", [0])
    indices = array("i")
    with_terms: Counter[str] = Counter()
    members: list[str] = []
    for member in sorted(states):
        before = len(indices)
        for aspect in ASPECTS:
            found = states[member].get(aspect)
            if found:
                with_terms[aspect] += 1
                indices.extend(sorted({column[term] for term in found}))
        if len(indices) > before:
            indptr.append(len(indices))
            members.append(member)
    matrix = sp.csr_matrix(
        (
            np.ones(len(indices), dtype=np.int32),
            np.frombuffer(indices, dtype=np.int32),
            np.frombuffer(indptr, dtype=np.int64),
        ),
        shape=(len(members), len(column)),
    )
    return _Incidence(frozenset(members), matrix, dict(with_terms))


def _pairs_read_in(
    aspect: str,
    leaves: Iterable[str],
    incidence: _Incidence,
    by_column: sp.csc_matrix,
    vocabulary: tuple[dict[str, int], tuple[int, int]],
) -> AspectPairs:
    """Every leaf read in ``aspect`` with n(k, aspect) and n(k, t), roots and itself out.

    A leaf no member holds is listed with no member and no pair, so the counts name every
    leaf they were counted for.
    """
    column, (lo, hi) = vocabulary
    ordered = sorted(leaves)
    at = np.asarray([column.get(leaf, -1) for leaf in ordered], dtype=np.int64)
    held = np.flatnonzero(at >= 0)
    terms = incidence.matrix[:, lo:hi]
    picked = by_column[:, at[held]].T.tocsr()
    block = (picked @ terms).tocsr()
    # n(k, aspect): the members holding the leaf that hold a term of the aspect.
    annotated = (np.diff(terms.tocsr().indptr) > 0).astype(np.int64)
    in_aspect = np.zeros(len(ordered), dtype=np.int64)
    in_aspect[held] = picked @ annotated
    # A leaf of another aspect (read for limited knowledge) has no column of its own here.
    own = np.where((at[held] >= lo) & (at[held] < hi), at[held] - lo, -1)
    leaf_of = np.repeat(np.arange(len(held), dtype=np.int64), np.diff(block.indptr))
    drop = block.indices == own[leaf_of]
    roots = [column[root] - lo for root in ROOTS if lo <= column.get(root, -1) < hi]
    drop |= np.isin(block.indices, roots)
    block.data[drop] = 0
    block.eliminate_zeros()
    # Spread over every leaf: a leaf no member holds keeps an empty row.
    lengths = np.zeros(len(ordered), dtype=np.int64)
    lengths[held] = np.diff(block.indptr)
    indptr = np.concatenate([np.zeros(1, np.int64), np.cumsum(lengths)])
    counts = sp.csr_matrix((block.data, block.indices, indptr), shape=(len(ordered), hi - lo))
    counts.sort_indices()
    return AspectPairs(tuple(ordered), in_aspect, counts)


def count_population(states: Mapping[str, State], knowledge: Mapping[str, Knowledge]) -> Counted:
    """The counts a co-annotation of ``knowledge``'s targets scores from, over ``states``.

    ``states`` holds each member's closed state at t0; a member holding nothing is not
    counted, as the term frequency counts none (:func:`protea.core.term_frequency.propagated`).
    """
    terms, aspects = _vocabulary(states)
    column = {term: i for i, term in enumerate(terms)}
    incidence = _incidence(states, column)
    holders = np.bincount(incidence.matrix.indices, minlength=len(terms)).astype(np.int64)
    denominators = {a: incidence.with_terms[a] for a in ASPECTS if incidence.with_terms.get(a)}
    shell = Counts(tuple(terms), tuple(aspects), holders, denominators, {})
    by_column = incidence.matrix.tocsc()
    pairs = {
        aspect: _pairs_read_in(aspect, leaves, incidence, by_column, (column, shell.span(aspect)))
        for aspect, leaves in needed_leaves(knowledge).items()
    }
    del by_column
    counts = Counts(shell.terms, shell.aspects, holders, denominators, pairs)
    record = {
        "proteins_with_a_term": len(incidence.members),
        "terms_counted": len(terms),
        "denominators": denominators,
        "leaves_read": {aspect: len(block.leaves) for aspect, block in pairs.items()},
        "leaves_with_pairs": {
            aspect: int((np.diff(block.counts.indptr) > 0).sum()) for aspect, block in pairs.items()
        },
        "pairs": {aspect: int(block.counts.nnz) for aspect, block in pairs.items()},
    }
    return Counted(counts, incidence.members, record)


__all__ = [
    "Counted",
    "State",
    "count_population",
    "cycle_components",
    "known_leaves",
    "needed_leaves",
    "target_knowledge",
]
