"""The graph-only gains of the own-axis steps, each counted by the ontology event that caused it.

A graph-only gain exists only where each end is named under its own ontology (addendum 2.6;
the knowledge-state design, 4.3 and 4.7): the window frame, and the own-axis reads of the
atomic steps. For every atomic step ``(s, s')`` of an instance whose GO releases differ,
the window frame of :mod:`protea.core.knowledge_presence.window` reads the step with each
end's truth view, and every gain of origin ``graph_only`` is given its causes by
:class:`protea.core.ontology_history.causes.WindowCauses` (the events of the GO steps
inside the step). Each cause adds one to its ontology event's count; a gain with none is
counted ``unexplained`` (invariant 33). Each gain is also attributed (rule 2,
``instrument:ontology``, naming its events) in the ``own_axis`` frame of the counts.

**Each end's truth view** is projected from the ontology history store's ``go`` layer
(:func:`projected_view`, the projection the platform makes of a go.obo) and served only
where it hashes to the view the store checked for that release (go-basic's where one
exists); a release whose two builds differ (2.7) is not served, and its steps are listed.

**Steps outer, slices inner.** One step's two views, its events and its
:class:`WindowCauses` are built once, then every slice of the proteins at risk at its
earlier end is read against them; the view facts are read from the store once per
:class:`TruthViews` and each step's events with a filter on its GO ordinals. The steps are
independent and their tallies add up exactly, so they run in processes of their own, sized
from a probe of the steps with the most proteins at risk
(:mod:`protea.core.knowledge_presence.sized_work`).

**Where it runs.** The window frame's rules are the platform truth's own
(:mod:`protea.core._own_graph_truth`, re-exported by :mod:`protea.core.own_graph_frame`),
kept apart from the database layer, so this module runs in the cluster's observation
attribution job (:mod:`.build`) as in the platform's ``attribute_knowledge_transitions``.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import functools
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology, named
from protea.core.knowledge_presence.keys import evidence_group
from protea.core.knowledge_presence.observation import MEMBER_RULES, TRUTH_ONLY
from protea.core.knowledge_presence.ontology_files import ASPECTS
from protea.core.knowledge_presence.sized_work import Report, SizedWork, run_piece, start_process
from protea.core.knowledge_presence.store import Slice, Store, present, read_slice
from protea.core.knowledge_presence.window import window_events
from protea.core.observation_model.attribute import SLICE_SIZE, step_flags
from protea.core.observation_model.instruments import Instance
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.rules import Attribution, EventInputs, attribute
from protea.core.observation_model.tally import AttributionTally
from protea.core.ontology_history.causes import Cause, WindowCauses
from protea.core.ontology_history.facts import Fact, Kind, Layer
from protea.core.ontology_history.truth import view_sha256
from protea.core.ontology_history.view import NO_WORD

#: The fact kinds a truth view is projected from (``facts.Kind``).
_VIEW_KINDS: Final[tuple[Kind, ...]] = (
    Kind.TERM,
    Kind.NAMESPACE,
    Kind.OBSOLETE,
    Kind.ALT_ID,
    Kind.REPLACED_BY,
    Kind.EDGE,
)


def projected_view(facts: Iterable[Fact]) -> EndOntology:
    """The truth view of a release's ``go`` layer: the projection
    :func:`protea.core.knowledge_presence.ontology_files.end_ontology` makes of its go.obo."""
    aspect: dict[str, str] = {}
    obsolete: set[str] = set()
    edges: list[tuple[str, str]] = []
    alt_ids: dict[str, str] = {}
    replaced_by: dict[str, str] = {}
    for fact in facts:
        if fact.layer != Layer.GO:
            continue
        if fact.kind == Kind.NAMESPACE and fact.object in ASPECTS:
            aspect[fact.subject] = ASPECTS[fact.object]
        elif fact.kind == Kind.OBSOLETE:
            obsolete.add(fact.subject)
        elif fact.kind == Kind.EDGE and fact.predicate in ("is_a", "part_of"):
            edges.append((fact.subject, fact.object))
        elif fact.kind == Kind.ALT_ID:
            alt_ids[fact.subject] = fact.object
        elif fact.kind == Kind.REPLACED_BY:
            replaced_by[fact.subject] = fact.object
    live = {t: a for t, a in aspect.items() if t not in obsolete}
    parents: dict[str, set[str]] = {}
    for child, parent in edges:
        if live.get(child) is not None and live.get(child) == live.get(parent):
            parents.setdefault(child, set()).add(parent)
    return EndOntology(
        live=dict(sorted(live.items())),
        parents={c: frozenset(found) for c, found in sorted(parents.items())},
        alt_ids=dict(sorted(alt_ids.items())),
        replaced_by=dict(sorted(replaced_by.items())),
    )


def _present_at(table: pa.Table, ordinal: int) -> pa.Table:
    """The facts present at ``ordinal``, tested on the word that ordinal lives in.

    The zero is :data:`NO_WORD`, a uint64 scalar, never a bare ``0``. Arrow has no type
    holding both uint64 and int64, so a presence word compared against a signed zero is
    narrowed to int64, and a word with bit 63 set does not fit in one: the comparison
    raises rather than answering. Bit 63 is set for the first time by a store of 64
    snapshots or more, which is why this read passed on every store before the
    86-snapshot one.
    """
    column, at = ("presence_low", ordinal) if ordinal < 64 else ("presence_high", ordinal - 64)
    bits = pc.bit_wise_and(table.column(column), pa.scalar(1 << at, pa.uint64()))
    return table.filter(pc.not_equal(bits, NO_WORD))


class TruthViews:
    """Each GO release's truth view, projected from the ontology history store's facts.

    The projection of the ``go`` layer is the go.obo view; it is the truth view where the
    store's check says go-basic's view equals it (or no go-basic exists). Where they differ
    (two builds in one folder, 2.7) the release's view is not served: :meth:`__call__`
    returns ``None`` and the steps that need it are recorded as not read. The facts of the
    kinds a view needs are read from the store once; the two views last asked for are kept
    (steps in order read each release as a later end, then as an earlier one).
    """

    def __init__(self, ontology: OntologySteps) -> None:
        table = pq.read_table(
            ontology.store.folder / "truth_view_checks.parquet",
            columns=["ordinal", "view_sha256"],
        )
        self.expected = {int(r["ordinal"]): str(r["view_sha256"]) for r in table.to_pylist()}
        self.facts = pq.read_table(
            ontology.store.folder / "ontology_facts.parquet",
            columns=[
                "kind",
                "subject",
                "predicate",
                "object",
                "layer",
                "presence_low",
                "presence_high",
            ],
            filters=[("layer", "=", int(Layer.GO)), ("kind", "in", [int(k) for k in _VIEW_KINDS])],
        )
        self._views: dict[int, EndOntology | None] = {}

    def __call__(self, ordinal: int) -> EndOntology | None:
        if ordinal not in self._views:
            rows = _present_at(self.facts, ordinal).to_pylist()
            facts = (
                Fact(r["kind"], r["subject"], r["predicate"], r["object"], r["layer"]) for r in rows
            )
            view = projected_view(facts)
            found = view if view_sha256(view) == self.expected.get(ordinal) else None
            self._views = dict(list(self._views.items())[-1:])
            self._views[ordinal] = found
        return self._views[ordinal]


def _truth_ids(piece: Slice, accession: str, ordinal: int) -> tuple[set[str], set[str]]:
    positives: set[str] = set()
    negations: set[str] = set()
    run = piece.run_at(accession, ordinal)
    for key in piece.keys_of(accession):
        if not present(key, ordinal):
            continue
        if evidence_group(key.code, key.electronic_kind, bool(run and run.superset)) != "truth":
            continue
        (negations if key.negated else positives).add(key.go_id)
    return positives, negations


def _names(ends: tuple[EndOntology, EndOntology], raw: Iterable[str]) -> dict[str, str]:
    """Each raw id named under ``O1``, with its name under ``O0`` (or itself when ``O0``
    cannot name it, so it reaches nothing there)."""
    found = {}
    for go_id in sorted(raw):
        new = named(ends[1], [go_id], Counter(), "observation")
        old = named(ends[0], [go_id], Counter(), "observation")
        if new:
            found[next(iter(new))] = next(iter(old)) if old else go_id
    return found


def _key(gain: Mapping[str, Any], cause: Cause) -> tuple[Any, ...]:
    return (
        gain["earlier"],
        gain["later"],
        cause.kind,
        cause.event_id,
        cause.from_ordinal,
        cause.to_ordinal,
    )


def counted_gain(
    tally: AttributionTally,
    gain: Mapping[str, Any],
    found: Sequence[Cause],
    flags: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any], Attribution, tuple[str, str]]:
    """One graph-only gain: one count per cause (``unexplained`` when the ontology events
    explain none), and its attribution, rule 2 naming the events, with the step's ``flags``,
    ready for the own-axis frame of the counts."""
    for cause in found:
        tally.causes[_key(gain, cause)] += 1
    ids = tuple(sorted({c.event_id for c in found if c.event_id is not None}))
    inputs = EventInputs(
        event="gain", group="truth", origin="graph_only", graph_only_event_ids=ids, step_flags=flags
    )
    row = {**gain, "group": "truth", "cause": None, "at_risk": True}
    return row, attribute(inputs), ("", "")


def member_runs(store: Store, last: int) -> pa.Table:
    """The member runs under the truth-only rule that start before the ordinal ``last``."""
    flags = list(MEMBER_RULES[TRUTH_ONLY])
    table = pq.read_table(
        store.folder / "members.parquet",
        columns=["accession", "first", "last", *flags],
        filters=[("first", "<", last)],
    )
    member = functools.reduce(pc.or_, (table.column(flag) for flag in flags))
    return table.filter(member).select(["accession", "first", "last"])


def at_risk_at(runs: pa.Table, ordinal: int) -> list[str]:
    """The accessions a member run covers at ``ordinal``: those at risk at a step from it."""
    held = runs.filter(
        pc.and_(
            pc.less_equal(runs.column("first"), ordinal),
            pc.greater_equal(runs.column("last"), ordinal),
        )
    )
    return sorted(set(held.column("accession").to_pylist()))


def _slices(accessions: Sequence[str], size: int) -> Iterator[Sequence[str]]:
    for start in range(0, len(accessions), size):
        yield accessions[start : start + size]


class OwnAxis:
    """One store's own-axis graph-only gains, counted by cause and attributed, a step at a time."""

    def __init__(self, store: Store, ontology: OntologySteps) -> None:
        self.store, self.ontology = store, ontology
        self.views = TruthViews(ontology)

    def go_pair(self, ordinal: int) -> tuple[int, int]:
        """The GO ordinals the snapshots of the step ``ordinal -> ordinal + 1`` read."""
        s0, s1 = self.store.snapshots[ordinal], self.store.snapshots[ordinal + 1]
        return self.ontology.go_ordinal(s0.release), self.ontology.go_ordinal(s1.release)

    def step_events(self, go: tuple[int, int]) -> list[dict[str, Any]]:
        """The ``go`` layer's events of the GO steps inside ``go``, read by their ordinals."""
        table = pq.read_table(
            self.ontology.store.folder / "ontology_events.parquet",
            filters=[
                ("from_ordinal", ">=", go[0]),
                ("to_ordinal", "<=", go[1]),
                ("layer", "=", int(Layer.GO)),
            ],
        )
        rows: list[dict[str, Any]] = table.to_pylist()
        return rows

    def step(
        self, ordinal: int, at_risk: Sequence[str], tally: AttributionTally, size: int
    ) -> None:
        """The graph-only gains of the step ``ordinal -> ordinal + 1`` over ``at_risk``, in
        slices of ``size``; its views, events and causes built once."""
        s0, s1 = self.store.snapshots[ordinal], self.store.snapshots[ordinal + 1]
        go = self.go_pair(ordinal)
        if go[0] == go[1] or not at_risk:
            return
        views = (self.views(go[0]), self.views(go[1]))
        if views[0] is None or views[1] is None:
            tally.views_not_served.add((s0.release, s1.release))
            return
        ends = (views[0], views[1])
        flags = step_flags(self.store, self.ontology, ordinal)
        causes = WindowCauses(ends, self.step_events(go))
        for accessions in _slices(at_risk, size):
            frame = window_events(self.store, s0.release, s1.release, accessions, ends)
            piece = read_slice(self.store, accessions)
            attributed = []
            for gain in frame["gains"]:
                if gain["origin"] != "graph_only":
                    continue
                accession = gain["accession"]
                held0, denied0 = _truth_ids(piece, accession, ordinal)
                held1, _ = _truth_ids(piece, accession, ordinal + 1)
                found = causes.graph_only_causes(
                    gain["term"], _names(ends, held0 & held1), _names(ends, denied0)
                )
                attributed.append(counted_gain(tally, gain, found, flags))
            tally.add_events("own_axis", attributed)


@dataclass(frozen=True)
class _OwnProcess:
    """What a process reads once for the own-axis steps it is given."""

    axis: OwnAxis
    runs: pa.Table
    slice_size: int


def _own_setup(store: Store, folder: Path, last: int, slice_size: int) -> _OwnProcess:
    return _OwnProcess(OwnAxis(store, OntologySteps(folder)), member_runs(store, last), slice_size)


def _own_step(state: _OwnProcess, ordinal: int) -> AttributionTally:
    tally = AttributionTally()
    state.axis.step(ordinal, at_risk_at(state.runs, ordinal), tally, state.slice_size)
    return tally


@dataclass(frozen=True)
class OwnAxisRequest:
    """One instance's own-axis pass: the store, the ontology history store its steps are read
    against, the instance, the tally its gains are added to, and the processes (1: this one;
    a number: that many; None: sized from a probe)."""

    store: Store
    ontology: OntologySteps
    instance: Instance
    tally: AttributionTally
    processes: int | None = 1
    slice_size: int = SLICE_SIZE


def own_axis(request: OwnAxisRequest, report: Report | None = None) -> None:
    """Every own-axis step of the instance whose GO releases differ, added to the request's
    tally; ``report`` is told how the processes were sized, then each step."""
    store = request.store
    ontology = request.ontology
    instance = request.instance
    slice_size = request.slice_size
    runs = member_runs(store, instance.last)
    axis = OwnAxis(store, ontology)
    steps = [o for o in range(instance.last) if len(set(axis.go_pair(o))) == 2]

    def local(indices: Sequence[int]) -> Iterator[AttributionTally]:
        state = _OwnProcess(axis, runs, slice_size)
        for i in indices:
            yield _own_step(state, steps[i])

    work = SizedWork(
        steps,
        start_process,
        lambda threads: (
            _own_setup,
            (store, ontology.store.folder, instance.last, slice_size),
            threads,
        ),
        functools.partial(run_piece, _own_step),
        local,
        request.tally.add_tally,
        report or Report(),
    )
    work.run(request.processes, lambda: [len(at_risk_at(runs, o)) for o in steps])


__all__ = [
    "OwnAxis",
    "OwnAxisRequest",
    "TruthViews",
    "at_risk_at",
    "counted_gain",
    "member_runs",
    "own_axis",
    "projected_view",
]
