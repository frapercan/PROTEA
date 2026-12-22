"""The window frame read from a store: a pair as the platform truth draws it.

The window frame is the platform truth's (:mod:`protea.core.own_graph_frame`), and so is
its code: this module only adapts the store to the frame's inputs. :func:`frame_inputs`
reads each end's experimental keys (the truth group) of a slice, the positive ids by
protein and the ``NOT`` ids of both ends unioned, as
:class:`protea.core.own_graph_frame.OwnGraphInputs`; the naming, closure, negation,
trimming, binding rule and knowledge classification are
:func:`protea.core.own_graph_frame.own_graph_truth`'s, and the gains the ontology alone
made are :func:`protea.core.own_graph_frame.made_by_the_ontology_alone`'s. A test holds the
result equal to the frame's on the same rows.

What is new here is the origin of each gain, first match: ``merged_in`` (a secondary of
the protein at t1 held the term at t0, trimmed), ``graph_only`` (no new direct annotation
explains it, the frame's own rule) and ``new_assertion`` (the rest). Beside the gains,
:func:`window_events` returns every bucket the frame builds (the known terms at t0, the
partial-knowledge known terms and the removals), so a check of the window (invariant 9)
reads one function. Losses are read on the cut axis (:mod:`.events`); the platform reports
the window's removals and never scores them.

Standard library only, with the platform's frame.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any, Final

from protea.core import _own_graph_truth as own_graph_frame
from protea.core._end_ontology import EndOntology
from protea.core._evaluation_delta import EvaluationData
from protea.core.knowledge_presence.keys import evidence_group
from protea.core.knowledge_presence.store import Slice, Store, present, read_slice, secondaries_of

WINDOW_ORIGINS: Final[tuple[str, ...]] = ("merged_in", "new_assertion", "graph_only")
TRUTH: Final[str] = "truth"
#: The frame's knowledge buckets, each with its category name.
CATEGORY_BUCKETS: Final[tuple[tuple[str, str], ...]] = (
    ("no_knowledge", "nk"),
    ("limited_knowledge", "lk"),
    ("partial_knowledge", "pk"),
)


def _truth_keys(piece: Slice, accession: str, ordinal: int) -> tuple[set[str], set[str]]:
    positives: set[str] = set()
    negations: set[str] = set()
    run = piece.run_at(accession, ordinal)
    for key in piece.keys_of(accession):
        if not present(key, ordinal):
            continue
        if evidence_group(key.code, key.electronic_kind, bool(run and run.superset)) != TRUTH:
            continue
        (negations if key.negated else positives).add(key.go_id)
    return positives, negations


def frame_inputs(
    piece: Slice, ordinals: tuple[int, int], ontologies: tuple[EndOntology, EndOntology]
) -> own_graph_frame.OwnGraphInputs:
    """The frame's inputs from a slice: each end's experimental ids, ``NOT`` ids of both ends."""
    positives: tuple[dict[str, set[str]], dict[str, set[str]]] = ({}, {})
    negations: dict[str, set[str]] = defaultdict(set)
    for accession in piece.keys:
        for end, ordinal in enumerate(ordinals):
            held, denied = _truth_keys(piece, accession, ordinal)
            if held:
                positives[end][accession] = held
            negations[accession] |= denied
    return own_graph_frame.OwnGraphInputs(
        ontologies[0],
        ontologies[1],
        positives[0],
        positives[1],
        {accession: ids for accession, ids in negations.items() if ids},
    )


def _rows(
    bucket: Mapping[str, set[str]], wanted: Iterable[str], aspect_of: Mapping[str, str]
) -> list[dict[str, Any]]:
    return [
        {"accession": accession, "aspect": aspect_of.get(term), "term": term}
        for accession in wanted
        for term in sorted(bucket.get(accession, ()))
    ]


def _gains(
    inputs: own_graph_frame.OwnGraphInputs,
    data: EvaluationData,
    merged: Mapping[str, list[str]],
    wanted: list[str],
    pair: tuple[int, int],
) -> list[dict[str, Any]]:
    """One event per gained term of the frame's buckets, each with its origin."""
    earlier, later = pair
    buckets = {"nk": data.nk, "lk": data.lk, "pk": data.pk}
    gained = {
        accession: set().union(*(bucket.get(accession, set()) for bucket in buckets.values()))
        for accession in wanted
    }
    alone = own_graph_frame.made_by_the_ontology_alone(inputs, gained)
    aspect_of = inputs.t1.live
    events = []
    for accession in wanted:
        from_secondaries = {
            term
            for secondary in merged.get(accession, ())
            for term in data.known.get(secondary, ())
        }
        for category, name in CATEGORY_BUCKETS:
            for term in sorted(buckets[name].get(accession, ())):
                if term in from_secondaries:
                    origin = "merged_in"
                elif term in alone[accession]:
                    origin = "graph_only"
                else:
                    origin = "new_assertion"
                events.append(
                    {
                        "accession": accession,
                        "earlier": earlier,
                        "later": later,
                        "known_at": later,
                        "aspect": aspect_of.get(term),
                        "term": term,
                        "event": "gain",
                        "origin": origin,
                        "category_t0": category,
                    }
                )
    return events


def window_events(
    store: Store,
    earlier: int,
    later: int,
    accessions: Iterable[str],
    ontologies: tuple[EndOntology, EndOntology],
    cut: int | None = None,
) -> dict[str, Any]:
    """The window frame between two snapshots for ``accessions``.

    ``gains``: one event per gained term, with its knowledge category at t0 and its
    origin; ``known``, ``partial_known`` and ``removed``: the frame's other buckets, one row
    per (accession, term); ``stats``: the frame's own counts.
    """
    if cut is not None and later > cut:
        raise ValueError(f"the pair {earlier}->{later} ends after the instance's cut {cut}")
    ordinals = (store.ordinal(earlier), store.ordinal(later))
    wanted = sorted(set(accessions))
    merged = secondaries_of(store, wanted, ordinals[1])
    piece = read_slice(store, [*wanted, *(s for found in merged.values() for s in found)])
    inputs = frame_inputs(piece, ordinals, ontologies)
    data, stats = own_graph_frame.own_graph_truth(inputs)
    events = _gains(inputs, data, merged, wanted, (earlier, later))
    events.sort(key=lambda event: (event["accession"], event["aspect"] or "", event["term"]))
    return {
        "gains": events,
        "known": _rows(data.known, wanted, ontologies[0].live),
        "partial_known": _rows(data.pk_known, wanted, ontologies[0].live),
        "removed": _rows(data.removed, wanted, ontologies[0].live),
        "stats": stats,
    }


__all__ = [
    "CATEGORY_BUCKETS",
    "TRUTH",
    "WINDOW_ORIGINS",
    "frame_inputs",
    "window_events",
]
