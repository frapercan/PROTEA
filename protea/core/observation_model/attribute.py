"""The attribution pass: every event of every atomic step of an instance, attributed.

One instance (an opening cut) is read on its cut axis, the ontology of its photo, as the
counts of the knowledge-state design read it (:mod:`protea.core.knowledge_presence.counts`):
the proteins ever at risk before the cut, in slices, each slice's view serving every step
up to the cut, every step's events those of
:func:`protea.core.knowledge_presence.events.transition`, with the relation-class changes
of its keys beside them (:mod:`.relation_events`). Each event's inputs are assembled
(:mod:`.inputs`) from the step's context (:func:`step_contexts`) and the slice's side
reads, and attributed (:func:`.rules.attribute`); the tally adds the attributed events per
cell and the block counts the instance's named blocks come from (:mod:`.tally`).

**Declared spans.** Rules 4 and 5 hold at a declared scope step or format seam itself
(:func:`at_declared_step`). A coarser step of a store that contains one (a lattice step
such as 194 -> 205 around 201 -> 203) carries the flag ``seam_inside_step`` and its events
are left to the later rules, since the step's other changes are not the seam's.

**The published lag** of an ``instrument:mapping`` event's changed applied facts is
recorded per with/from source and direction: for a gain from the first GO release of the
fact's latest publication at or before ``go(s')``, for a loss from the first release at or
before ``go(s')`` that no longer publishes it; ``unpublished_at_step`` when there is none.

Slices are independent and their tallies add up exactly, so they are attributed in
processes of their own, sized from a probe of the heaviest slices as the counts are
(:mod:`protea.core.knowledge_presence.sized_work`): each process builds the axis graph, the
ontology history reader, the applied mappings it looks up and the member histories once.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import functools
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Final

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.events import SliceView, transition
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.sized_work import Report, SizedWork, run_piece, start_process
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import Key, Store, read_slice
from protea.core.observation_model.declared import FORMAT_SPANS, SCOPE_SPANS
from protea.core.observation_model.inputs import (
    AppliedIndex,
    EventSupport,
    MemberHistory,
    ProcessReads,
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
from protea.core.observation_model.relation_events import relation_events, relation_rows
from protea.core.observation_model.rules import FLAGS, Attribution, attribute
from protea.core.observation_model.tally import AttributionTally

#: The proteins one reader view holds, as the counts read them.
SLICE_SIZE: Final[int] = counts.SLICE_SIZE
_UNPUBLISHED: Final[int] = 1 << FLAGS.index("unpublished_at_step")

#: One step's attributed events: the event, its attribution, its block.
Attributed = list[tuple[Mapping[str, Any], Attribution, tuple[str, str]]]


def at_declared_step(spans: Sequence[tuple[int, int]], earlier: int, later: int) -> bool:
    """Whether the step ``earlier -> later`` is one of the declared ``spans`` itself."""
    return (earlier, later) in spans


def holds_a_span(spans: Sequence[tuple[int, int]], earlier: int, later: int) -> bool:
    """Whether the step ``earlier -> later`` contains a declared span without being it."""
    return any(
        earlier <= first and last <= later and (earlier, later) != (first, last)
        for first, last in spans
    )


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
    if holds_a_span((*SCOPE_SPANS, *FORMAT_SPANS), s0.release, s1.release):
        flags.add("seam_inside_step")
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
                scope_step=at_declared_step(SCOPE_SPANS, s0.release, s1.release),
                format_seam=at_declared_step(FORMAT_SPANS, s0.release, s1.release),
                step_flags=step_flags(store, ontology, ordinal),
                new_codes=frozenset(new_values_at(census, ordinal + 1).get("code", [])),
                ontology=None if ontology is None else ontology.step(s0.release, s1.release),
            )
        )
    return found


def block_of(event: Mapping[str, Any], keys: Sequence[Key]) -> tuple[str, str]:
    """The (assigner, code) block of an event: a gain's or a relation change's own key, a
    loss's first key."""
    if event["event"] != "loss" and event.get("action_code"):
        return str(event["action_assigner"]), str(event["action_code"])
    if event["event"] == "loss" and keys:
        first = min(keys, key=lambda k: (k.code, k.assigner))
        return first.assigner, first.code
    return "", ""


@dataclass(frozen=True)
class Pass:
    """What every slice of one instance's pass reads, built once per process."""

    store: Store
    graph: Graph
    links: Mapping[int, Mapping[str, list[str]]]
    instance: Instance
    contexts: Sequence[StepContext]
    ontology: OntologySteps | None
    reads: ProcessReads


def make_pass(
    store: Store, axis: EndOntology, instance: Instance, ontology: OntologySteps | None
) -> Pass:
    """One instance's pass: the axis graph, the links, every step's context and the reads a
    process makes once."""
    graph = Graph(axis)
    contexts = step_contexts(store, instance, census_history(store, instance.last), ontology)
    reads = ProcessReads(
        AppliedIndex(store, instance.last), MemberHistory(store, graph, instance.last)
    )
    return Pass(store, graph, counts.secondary_links(store), instance, contexts, ontology, reads)


def _published(
    tally: AttributionTally,
    found: Attribution,
    read: EventSupport,
    context: StepContext,
    gain: bool,
    ontology: OntologySteps | None,
) -> Attribution:
    """The published lag of a mapping event's changed facts, per direction;
    ``unpublished_at_step`` when no GO release at or before ``go(s')`` gives one of them."""
    if found.primary != "instrument:mapping" or ontology is None or context.ontology is None:
        return found
    upto = context.ontology.go_later
    unpublished = False
    direction = "gain" if gain else "loss"
    evidence = ontology.published_at if gain else ontology.withdrawn_at
    for item, go_id in read.changed_items:
        first = evidence(item, go_id, upto)
        source = item.split(":", 1)[0]
        tally.mapping_lag[(source, direction, None if first is None else upto - first)] += 1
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


def attributed_steps(
    run: Pass, piece: Sequence[str], tally: AttributionTally
) -> Iterator[Attributed]:
    """Every atomic step of the instance over one slice's proteins at risk, attributed,
    one step at a time; the step's block counts and published lags go to ``tally``."""
    view = SliceView(
        run.store, read_slice(run.store, [*piece, *_secondaries(run, piece)]), run.graph, TRUTH_ONLY
    )
    sides = slice_sides(run.store, view, run.instance.last, run.reads)
    relations = relation_rows(run.store, sorted(piece))
    for ordinal in range(run.instance.last):
        at_risk = [a for a in piece if view.member(a, ordinal)]
        if not at_risk:
            continue
        later = run.links.get(ordinal + 1, {})
        merged = {a: later[a] for a in at_risk if a in later}
        pair = (ordinal, ordinal + 1)
        result = transition(view, at_risk, pair, merged)
        tally.blocks.at_risk[(result.earlier, result.later)] += len(at_risk)
        tally.blocks.add(result)
        context = run.contexts[ordinal]
        attributed: Attributed = []
        for event in [*result.events, *relation_events(view, relations, at_risk, pair, merged)]:
            inputs, read = event_inputs(view, sides, event, context, pair)
            gain = event["event"] == "gain"
            found = _published(tally, attribute(inputs), read, context, gain, run.ontology)
            attributed.append((event, found, block_of(event, read.keys)))
        yield attributed
        view.forget_before(ordinal + 1)


def attribute_slice(run: Pass, piece: Sequence[str]) -> AttributionTally:
    """Every atomic step of the instance over one slice's proteins at risk, tallied."""
    tally = AttributionTally()
    for attributed in attributed_steps(run, piece, tally):
        tally.add_events("cut_axis", attributed)
    return tally


def _setup(store: Store, axis: EndOntology, instance: Instance, folder: Path | None) -> Pass:
    """A process's pass, its ontology history reader opened from ``folder``."""
    return make_pass(store, axis, instance, OntologySteps(folder) if folder is not None else None)


@dataclass(frozen=True)
class Request:
    """One instance's attribution: the store, its cut axis, the ontology history store, and
    the processes (1: this one; a number: that many; None: sized from a probe)."""

    store: Store
    axis: EndOntology
    cut: int
    ontology: OntologySteps | None = None
    processes: int | None = 1
    slice_size: int = SLICE_SIZE


def attribute_instance(
    request: Request, report: Report | None = None
) -> tuple[Instance, AttributionTally]:
    """Every event of every atomic step up to the cut, attributed and tallied; ``report``
    is told how the processes were sized, then each slice."""
    store = request.store
    instance = instance_of(store, request.cut)
    candidates = counts.ever_at_risk(store, instance.last)
    size = request.slice_size
    pieces = [candidates[s : s + size] for s in range(0, len(candidates), size)]
    tally = AttributionTally()
    folder = request.ontology.store.folder if request.ontology is not None else None

    def local(indices: Sequence[int]) -> Iterator[AttributionTally]:
        run = make_pass(store, request.axis, instance, request.ontology)
        for i in indices:
            yield attribute_slice(run, pieces[i])

    work = SizedWork(
        pieces,
        start_process,
        lambda threads: (_setup, (store, request.axis, instance, folder), threads),
        functools.partial(run_piece, attribute_slice),
        local,
        tally.add_tally,
        report or Report(),
    )
    work.run(request.processes, lambda: counts.slice_weights(store, candidates, size))
    return instance, tally


__all__ = [
    "SLICE_SIZE",
    "Attributed",
    "Pass",
    "Request",
    "at_declared_step",
    "attribute_instance",
    "attribute_slice",
    "attributed_steps",
    "block_of",
    "holds_a_span",
    "instance_of",
    "make_pass",
    "step_contexts",
]
