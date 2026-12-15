"""The attribution pass: every event of every atomic step of an instance, attributed.

One instance (an opening cut) is read on its cut axis, the ontology of its photo, as the
counts of the knowledge-state design read it (:mod:`protea.core.knowledge_presence.counts`):
the proteins ever at risk before the cut, in slices, each slice's view serving every step
up to the cut, every step's events those of
:func:`protea.core.knowledge_presence.events.transition`. Each event's inputs are assembled
(:mod:`.inputs`) from the step's context (:func:`step_contexts`) and the slice's side reads,
and attributed (:func:`.rules.attribute`); the tally adds the attributed events per cell
and the block counts the instance's named blocks come from (:mod:`.tally`).

Slices are independent and their tallies add up exactly, so they can be attributed in
processes of their own (``processes``), each rebuilding the axis graph and the ontology
history reader once.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import multiprocessing
from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.events import SliceView, transition
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import Key, Store, read_slice
from protea.core.observation_model.declared import FORMAT_SPANS, SCOPE_SPANS
from protea.core.observation_model.inputs import (
    EventSupport,
    StepContext,
    event_inputs,
    slice_sides,
)
from protea.core.observation_model.instruments import (
    CensusHistory,
    Instance,
    census_history,
    new_values_at,
)
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.rules import FLAGS, Attribution, attribute
from protea.core.observation_model.tally import AttributionTally

#: The proteins one reader view holds, as the counts read them.
SLICE_SIZE: Final[int] = counts.SLICE_SIZE
_UNPUBLISHED: Final[int] = 1 << FLAGS.index("unpublished_at_step")


def overlaps(spans: Sequence[tuple[int, int]], earlier: int, later: int) -> bool:
    """Whether the step ``earlier -> later`` holds part of a span ``(first, last)``."""
    return any(earlier < last and later > first for first, last in spans)


def instance_of(store: Store, cut: int) -> Instance:
    """The instance of ``cut``: its ordinal in the store and the releases up to it."""
    last = store.ordinal(cut)
    return Instance(cut, last, tuple(s.release for s in store.snapshots[: last + 1]))


def step_flags(store: Store, ontology: OntologySteps | None, ordinal: int) -> frozenset[str]:
    """The flags of the atomic step ``ordinal -> ordinal + 1`` every event of it carries."""
    s0, s1 = store.snapshots[ordinal], store.snapshots[ordinal + 1]
    flags = set()
    if 0 in (s0.uniprot_gap_days, s1.uniprot_gap_days):
        flags.add("same_day_pairing")
    if ontology is None:
        flags.add("ontology_history_unread")
    elif ontology.step(s0.release, s1.release).archive_gap:
        flags.add("archive_gap")
    return frozenset(flags)


def step_contexts(
    store: Store, instance: Instance, census: CensusHistory, ontology: OntologySteps | None
) -> list[StepContext]:
    """Each atomic step's context, up to the instance's cut, read at or before its later end."""
    found = []
    for ordinal in range(instance.last):
        s0, s1 = store.snapshots[ordinal], store.snapshots[ordinal + 1]
        found.append(
            StepContext(
                earlier=s0.release,
                later=s1.release,
                scope_step=overlaps(SCOPE_SPANS, s0.release, s1.release),
                format_seam=overlaps(FORMAT_SPANS, s0.release, s1.release),
                step_flags=step_flags(store, ontology, ordinal),
                new_codes=frozenset(new_values_at(census, ordinal + 1).get("code", [])),
                ontology=None if ontology is None else ontology.step(s0.release, s1.release),
            )
        )
    return found


def block_of(event: Mapping[str, Any], keys: Sequence[Key]) -> tuple[str, str]:
    """The (assigner, code) block of an event: a gain's action key, a loss's first key."""
    if event["event"] == "gain" and event["action_code"]:
        return str(event["action_assigner"]), str(event["action_code"])
    if event["event"] == "loss" and keys:
        first = min(keys, key=lambda k: (k.code, k.assigner))
        return first.assigner, first.code
    return "", ""


@dataclass(frozen=True)
class Pass:
    """What every slice of one instance's pass reads."""

    store: Store
    graph: Graph
    links: Mapping[int, Mapping[str, list[str]]]
    instance: Instance
    contexts: Sequence[StepContext]
    ontology: OntologySteps | None


def _published(
    tally: AttributionTally,
    found: Attribution,
    read: EventSupport,
    context: StepContext,
    ontology: OntologySteps | None,
) -> Attribution:
    """The published lag of a mapping event's changed facts; ``unpublished_at_step`` when
    no GO release at or before ``go(s')`` publishes one of them."""
    if found.primary != "instrument:mapping" or ontology is None or context.ontology is None:
        return found
    upto = context.ontology.go_later
    unpublished = False
    for item, go_id in read.changed_items:
        first = ontology.first_published(item, go_id, upto)
        tally.mapping_lag[(item.split(":", 1)[0], None if first is None else upto - first)] += 1
        unpublished = unpublished or first is None
    return replace(found, flags=found.flags | _UNPUBLISHED) if unpublished else found


def _secondaries(run: Pass, piece: Sequence[str]) -> list[str]:
    return sorted(
        {
            s
            for o in range(run.instance.last + 1)
            for a in piece
            for s in run.links.get(o, {}).get(a, ())
        }
    )


def attribute_slice(run: Pass, piece: Sequence[str]) -> AttributionTally:
    """Every atomic step of the instance over one slice's proteins at risk."""
    tally = AttributionTally()
    view = SliceView(
        run.store, read_slice(run.store, [*piece, *_secondaries(run, piece)]), run.graph, TRUTH_ONLY
    )
    sides = slice_sides(run.store, view, run.instance.last)
    for ordinal in range(run.instance.last):
        at_risk = [a for a in piece if view.member(a, ordinal)]
        if not at_risk:
            continue
        later = run.links.get(ordinal + 1, {})
        merged = {a: later[a] for a in at_risk if a in later}
        result = transition(view, at_risk, (ordinal, ordinal + 1), merged)
        tally.blocks.at_risk[(result.earlier, result.later)] += len(at_risk)
        tally.blocks.add(result)
        context = run.contexts[ordinal]
        attributed = []
        for event in result.events:
            inputs, read = event_inputs(view, sides, event, context, (ordinal, ordinal + 1))
            found = _published(tally, attribute(inputs), read, context, run.ontology)
            attributed.append((event, found, block_of(event, read.keys)))
        tally.add_events("cut_axis", attributed)
        view.forget_before(ordinal + 1)
    return tally


_PROCESS: dict[str, Any] = {}


def _start(store: Store, axis: EndOntology, instance: Instance, ontology: Path | None) -> None:
    steps = OntologySteps(ontology) if ontology is not None else None
    census = _census(store, instance)
    contexts = step_contexts(store, instance, census, steps)
    links = counts.secondary_links(store)
    _PROCESS["run"] = Pass(store, Graph(axis), links, instance, contexts, steps)


def _census(store: Store, instance: Instance) -> CensusHistory:
    return census_history(store, instance.last)


def _slice(piece: Sequence[str]) -> AttributionTally:
    return attribute_slice(_PROCESS["run"], piece)


@dataclass(frozen=True)
class Request:
    """One instance's attribution: the store, its cut axis, the ontology history store."""

    store: Store
    axis: EndOntology
    cut: int
    ontology: OntologySteps | None = None
    processes: int = 1
    slice_size: int = SLICE_SIZE


def attribute_instance(request: Request) -> tuple[Instance, AttributionTally]:
    """Every event of every atomic step up to the cut, attributed and tallied."""
    store = request.store
    instance = instance_of(store, request.cut)
    candidates = counts.ever_at_risk(store, instance.last)
    size = request.slice_size
    pieces = [candidates[s : s + size] for s in range(0, len(candidates), size)]
    tally = AttributionTally()
    if request.processes <= 1 or len(pieces) <= 1:
        census = _census(store, instance)
        contexts = step_contexts(store, instance, census, request.ontology)
        run = Pass(
            store,
            Graph(request.axis),
            counts.secondary_links(store),
            instance,
            contexts,
            request.ontology,
        )
        for piece in pieces:
            tally.add_tally(attribute_slice(run, piece))
        return instance, tally
    folder = request.ontology.store.folder if request.ontology is not None else None
    with ProcessPoolExecutor(
        max_workers=request.processes,
        mp_context=multiprocessing.get_context("spawn"),
        initializer=_start,
        initargs=(store, request.axis, instance, folder),
    ) as pool:
        for part in pool.map(_slice, pieces):
            tally.add_tally(part)
    return instance, tally


__all__ = [
    "SLICE_SIZE",
    "Pass",
    "Request",
    "attribute_instance",
    "attribute_slice",
    "block_of",
    "instance_of",
    "overlaps",
    "step_contexts",
]
