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

**Where it runs.** The window frame is the platform truth's own code
(:mod:`protea.core.own_graph_frame`), which imports the platform's database layer, so this
module runs on the platform (``attribute_knowledge_transitions``), not in the cluster job,
whose builder code holds the standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, Final

import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology, named
from protea.core.knowledge_presence.keys import evidence_group
from protea.core.knowledge_presence.observation import TRUTH_ONLY, is_member
from protea.core.knowledge_presence.ontology_files import ASPECTS
from protea.core.knowledge_presence.store import Slice, Store, present, read_slice
from protea.core.knowledge_presence.window import window_events
from protea.core.observation_model.attribute import step_flags
from protea.core.observation_model.instruments import Instance
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.rules import Attribution, EventInputs, attribute
from protea.core.observation_model.tally import AttributionTally
from protea.core.ontology_history.causes import Cause, WindowCauses
from protea.core.ontology_history.facts import Fact, Kind, Layer
from protea.core.ontology_history.read import facts_at
from protea.core.ontology_history.truth import view_sha256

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


class TruthViews:
    """Each GO release's truth view, projected from the ontology history store's facts.

    The projection of the ``go`` layer is the go.obo view; it is the truth view where the
    store's check says go-basic's view equals it (or no go-basic exists). Where they differ
    (two builds in one folder, 2.7) the release's view is not served: :meth:`__call__`
    returns ``None`` and the steps that need it are recorded as not read.
    """

    def __init__(self, ontology: OntologySteps) -> None:
        table = pq.read_table(
            ontology.store.folder / "truth_view_checks.parquet",
            columns=["ordinal", "view_sha256"],
        )
        self.expected = {int(r["ordinal"]): str(r["view_sha256"]) for r in table.to_pylist()}
        self.store = ontology.store
        self._views: dict[int, EndOntology | None] = {}

    def __call__(self, ordinal: int) -> EndOntology | None:
        if ordinal not in self._views:
            view = projected_view(facts_at(self.store, ordinal, _VIEW_KINDS))
            found = view if view_sha256(view) == self.expected.get(ordinal) else None
            # A run of steps reads each release as a later end, then as an earlier one.
            self._views = {k: v for k, v in self._views.items() if k >= ordinal - 1}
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


def _step_events(ontology: OntologySteps, go: tuple[int, int]) -> list[dict[str, Any]]:
    table = pq.read_table(ontology.store.folder / "ontology_events.parquet")
    keep = pc.and_(
        pc.greater_equal(table.column("from_ordinal"), go[0]),
        pc.less_equal(table.column("to_ordinal"), go[1]),
    )
    rows: list[dict[str, Any]] = table.filter(keep).to_pylist()
    return rows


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


class OwnAxis:
    """One instance's own-axis graph-only gains, counted by cause and attributed."""

    def __init__(self, store: Store, ontology: OntologySteps) -> None:
        self.store, self.ontology = store, ontology
        self.views = TruthViews(ontology)
        self.not_served: set[tuple[int, int]] = set()

    def step(self, ordinal: int, accessions: Sequence[str], tally: AttributionTally) -> None:
        """The graph-only gains of the step ``ordinal -> ordinal + 1`` over ``accessions``."""
        s0, s1 = self.store.snapshots[ordinal], self.store.snapshots[ordinal + 1]
        go = (self.ontology.go_ordinal(s0.release), self.ontology.go_ordinal(s1.release))
        if go[0] == go[1] or not accessions:
            return
        views = (self.views(go[0]), self.views(go[1]))
        if views[0] is None or views[1] is None:
            self.not_served.add((s0.release, s1.release))
            return
        ends = (views[0], views[1])
        flags = step_flags(self.store, self.ontology, ordinal)
        causes = WindowCauses(ends, _step_events(self.ontology, go))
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

    def instance(
        self, instance: Instance, slices: Iterable[Sequence[str]], tally: AttributionTally
    ) -> None:
        """Every step of the instance over the slices, each at risk at the step's start."""
        for piece in slices:
            members = read_slice(self.store, piece)
            for ordinal in range(instance.last):
                at_risk = [a for a in piece if _member(members, a, ordinal)]
                self.step(ordinal, at_risk, tally)


def _member(piece: Slice, accession: str, ordinal: int) -> bool:
    run = piece.run_at(accession, ordinal)
    return is_member(run.flags() if run else None, TRUTH_ONLY)


__all__ = ["OwnAxis", "TruthViews", "counted_gain", "projected_view"]
