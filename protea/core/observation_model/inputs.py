"""The inputs of each event's attribution, assembled from the stores at or before its step.

For one slice of proteins (a :class:`protea.core.knowledge_presence.events.SliceView`) and
one atomic step ``(s, s')`` of a store, :func:`event_inputs` fills the
:class:`.rules.EventInputs` of every event of the step:

- the event's own fields (event, group, origin, cause, ``left_membership``,
  ``merges_known_t1``);
- the step's context (:class:`StepContext`): whether the step is a declared scope step or
  format seam itself (rules 4 and 5), the ontology history's rule events and archive gaps
  (rule 7, flags), the codes the census first holds at ``s'`` (flag ``new_code``),
  same-day pairings, a seam inside a coarser step;
- the supporting keys' sides (:class:`SliceSides`, a store of format 2 only): each
  supporting ``IEA`` or ``IBA`` key's with/from items at the end that holds it, whether
  their applied fact ``(code, item, GO id, NOT)`` is new, gone or stable over the step
  (3.3 rules 1 and 2), the protein's md5 at both ends, and for phylogenetic and curated
  keys whether a resolved member or source accession held the term experimentally
  (3.3 rule 5, 6.2 rule 12; :class:`MemberHistory`).

**Rule 7 reads the supporting keys' direct ids.** A loss is attributed to an annotation
rule of the ontology when a key that supported it is on a term the rule changed at the
step; an ancestor lost with a retracted leaf is not, when only the ancestor entered a
subset or got a constraint. The gain half of a migration is never read on the cut axis,
where a migration's old and new ids name one term and make no gain.

**What a process reads once.** The applied mappings the rules look up (``IEA`` with/from
items and PANTHER nodes, :class:`AppliedIndex`) are read once per process and looked up
per slice; each with/from field is parsed once; the member and source accessions' first
experimental terms are kept across the slices of a process (:class:`MemberHistory`).

Every lookup tests bits at ``s`` and ``s'`` only, or the first ordinal at or before ``s'``,
so flipping any later bit leaves the inputs unchanged (invariant 46). Member ids that are
not UniProtKB accessions the store holds are not resolved here (the paired Swiss-Prot
release's cross-references are not read by any landed store, a departure named in the
addendum's 6.5): such members are flagged ``members_unresolved``.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import OrderedDict, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.cut_photo.channels import CURATED_CODES
from protea.core.knowledge_presence.events import SliceView
from protea.core.knowledge_presence.keys import CODES
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.side_values import with_from_items
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import Key, Store, present, read_slice, rows_of_accessions
from protea.core.observation_model.ontology_steps import StepOntology
from protea.core.observation_model.rules import ELECTRONIC_GROUPS, EventInputs, Support

#: The codes whose with/from items are applied mappings (the companion's ``MAPPING_CODES``).
MAPPING_CODES: Final[frozenset[str]] = frozenset({"IEA", "IBA"})
#: The with/from prefix of an accession the store keys knowledge by.
ACCESSION_PREFIX: Final[str] = "UniProtKB"
#: The with/from prefix of a PANTHER node (the 125-era IBA form names it alone).
NODE_PREFIX: Final[str] = "PANTHER"
#: The with/from prefix of a GO term (GO_REF:0000108, inter-ontology inference).
TERM_PREFIX: Final[str] = "GO"
#: The frame the attribution pass reads every event on.
CUT_AXIS: Final[str] = "cut_axis"
#: The member and source accessions a process keeps the first terms of between slices:
#: the most recently read, so a process's memory stays bounded.
MEMBER_CACHE: Final[int] = 50_000
#: The codes whose with/from accessions are members or sources (rules 11 and 12).
_SOURCE_CODES: Final[frozenset[str]] = CURATED_CODES | {"IBA"}

#: A with/from field's items, parsed once: ``(prefix, item as written)``.
Items = tuple[tuple[str, str], ...]


def bit(presence: int, ordinal: int) -> bool:
    """Whether bit ``ordinal`` of a presence integer is set: the one test of a bit here."""
    return bool(presence >> ordinal & 1)


def upto(ordinal: int) -> int:
    """The mask of the bits at or before ``ordinal``."""
    return (1 << (ordinal + 1)) - 1


def stored_key(key: Key) -> tuple[Any, ...]:
    """A key as the side tables store it: the GO id as an integer, the code as an index."""
    return (
        key.accession,
        int(key.go_id[3:]),
        CODES.index(key.code),
        key.negated,
        key.assigner,
        key.electronic_kind,
    )


def row_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
    """A side table row's key, as :func:`stored_key` writes it."""
    return (
        row["accession"],
        int(row["go_id"]),
        int(row["code"]),
        bool(row["negated"]),
        row["assigner"],
        int(row["electronic_kind"]),
    )


def words(row: Mapping[str, Any]) -> int:
    """A side table row's presence integer."""
    return int(row["presence_low"]) | int(row["presence_high"]) << 64


@dataclass(frozen=True)
class StepContext:
    """What one atomic step of the store says, the same for every event of it."""

    earlier: int
    later: int
    scope_step: bool
    format_seam: bool
    step_flags: frozenset[str]
    new_codes: frozenset[str] = frozenset()
    ontology: StepOntology | None = None
    frame: str = CUT_AXIS


class MemberHistory:
    """Per member or source accession, the first ordinal it held each term experimentally.

    Read from a view of those accessions on the pass's axis, the truth group's closed terms
    at every snapshot up to ``last``: a term is held when the accession holds it or a
    descendant. Only the first ordinal is kept, and a reader compares it with ``s'``. An
    accession's history is its own (no other accession's keys enter it), so it is read
    once per process and kept for the next slices, the :data:`MEMBER_CACHE` most recently
    read; an accession the store holds no key of is kept as not known.
    """

    def __init__(self, store: Store, graph: Graph, last: int, capacity: int = MEMBER_CACHE):
        self.store, self.graph, self.last, self.capacity = store, graph, last, capacity
        self._held: OrderedDict[str, tuple[bool, dict[str, int]]] = OrderedDict()

    def read(self, accessions: Iterable[str]) -> None:
        """Every accession of ``accessions`` held, the missing ones read in one view."""
        wanted = sorted(set(accessions))
        missing = [a for a in wanted if a not in self._held]
        if missing:
            members = SliceView(self.store, read_slice(self.store, missing), self.graph, TRUTH_ONLY)
            known = frozenset(members.piece.keys)
            firsts: dict[str, dict[str, int]] = defaultdict(dict)
            for ordinal in range(self.last + 1):
                for accession, groups in members.states(ordinal).items():
                    held = firsts[accession]
                    for term in groups["truth"].closed if "truth" in groups else ():
                        held.setdefault(term, ordinal)
                members.forget_before(ordinal + 1)
            for accession in missing:
                self._held[accession] = (accession in known, dict(firsts.get(accession, {})))
        for accession in wanted:
            self._held.move_to_end(accession)
        keep = max(self.capacity, len(wanted))
        while len(self._held) > keep:
            self._held.popitem(last=False)

    def known(self, accession: str) -> bool:
        """Whether the store holds a key of ``accession`` (read by :meth:`read` first)."""
        return self._held.get(accession, (False, {}))[0]

    def first(self, accession: str, term: str) -> int | None:
        return self._held.get(accession, (False, {}))[1].get(term)


class AppliedIndex:
    """The applied mappings the rules look up, read once per process.

    ``applied_mappings.parquet`` holds every applied fact ``(code, reference, with/from
    item, GO id, NOT)`` with its presence; the rules look up only ``IEA`` items and the
    PANTHER nodes of ``IBA`` keys (an ``IBA`` member is a source of knowledge, read through
    :class:`MemberHistory`), with their presence masked to the bits at or before ``last``.
    A store of format 1 holds none.
    """

    def __init__(self, store: Store, last: int) -> None:
        self.mask = upto(last)
        self.table: pa.Table | None = None
        if store.format < 2:
            return
        table = pq.read_table(
            store.folder / "applied_mappings.parquet",
            columns=["code", "with_from_item", "go_id", "negated", "presence_low", "presence_high"],
            filters=[("code", "in", sorted(MAPPING_CODES))],
        )
        node = pc.starts_with(table.column("with_from_item"), f"{NODE_PREFIX}:")
        electronic = pc.equal(table.column("code"), "IEA")
        self.table = table.filter(pc.or_(electronic, node))

    def presence(self, items: set[str]) -> dict[tuple[str, str, str, str], int]:
        """Each applied fact of ``items`` as ``(code, item, GO id, NOT)``, its presence."""
        if self.table is None or not items:
            return {}
        wanted = pa.array(sorted(items), pa.string())
        held = self.table.filter(pc.is_in(self.table.column("with_from_item"), value_set=wanted))
        found: dict[tuple[str, str, str, str], int] = defaultdict(int)
        for row in held.to_pylist():
            key = (row["code"], row["with_from_item"], row["go_id"], row["negated"])
            found[key] |= words(row) & self.mask
        return dict(found)


@dataclass
class SliceSides:
    """The side reads of one slice: with/from per key, applied facts, member histories."""

    with_from: dict[tuple[Any, ...], list[tuple[Items, int]]] = field(default_factory=dict)
    applied: dict[tuple[str, str, str, str], int] = field(default_factory=dict)
    members: MemberHistory | None = None
    readable: bool = False

    def items(self, key: Key, ordinal: int) -> list[tuple[str, str]]:
        """The with/from items ``(prefix, item as written)`` of ``key`` at ``ordinal``."""
        found: list[tuple[str, str]] = []
        for items, presence in self.with_from.get(stored_key(key), ()):
            if bit(presence, ordinal):
                found.extend(items)
        return found

    def applied_presence(self, key: Key, item: str) -> int:
        negated = "NOT" if key.negated else ""
        return self.applied.get((key.code, item, key.go_id, negated), 0)


def _parsed(text: str) -> Items:
    return tuple((prefix, f"{prefix}:{item}") for _g, prefix, item in with_from_items(text))


def _with_from(store: Store, accessions: Sequence[str]) -> dict[tuple[Any, ...], list]:
    """Each key's with/from fields of the slice, each parsed once, with its presence."""
    found: dict[tuple[Any, ...], list[tuple[Items, int]]] = defaultdict(list)
    for row in rows_of_accessions(store.folder / "with_from.parquet", accessions):
        found[row_key(row)].append((_parsed(str(row["with_from"])), words(row)))
    return dict(found)


@dataclass(frozen=True)
class ProcessReads:
    """What a process reads once and every slice of it looks up."""

    applied: AppliedIndex
    members: MemberHistory


def slice_sides(store: Store, view: SliceView, last: int, reads: ProcessReads) -> SliceSides:
    """The side reads of a slice of a store of format 2; nothing for a store of format 1."""
    if store.format < 2:
        return SliceSides()
    accessions = sorted(view.piece.keys)
    with_from = _with_from(store, accessions)
    mask = upto(last)
    items: set[str] = set()
    sources: set[str] = set()
    for accession in accessions:
        for key in view.piece.keys_of(accession):
            for parsed, presence in with_from.get(stored_key(key), ()):
                if not presence & mask:
                    continue
                for prefix, item in parsed:
                    if key.code == "IEA" or (key.code == "IBA" and prefix == NODE_PREFIX):
                        items.add(item)
                    if key.code in _SOURCE_CODES and prefix == ACCESSION_PREFIX:
                        sources.add(item.split(":", 1)[1])
    reads.members.read(sources)
    return SliceSides(with_from, reads.applied.presence(items), reads.members, True)


def _supporting(view: SliceView, event: Mapping[str, Any], ordinal: int) -> list[Key]:
    state = view.state(event["accession"], event["group"], ordinal)
    keys = view.piece.keys_of(event["accession"])
    return [keys[i] for i in sorted(state.support.get(event["term"], ()))]


def _sequence(view: SliceView, accession: str, ordinals: tuple[int, int]) -> str:
    runs = [view.run(accession, o) for o in ordinals]
    md5 = [run.sequence_md5 if run else None for run in runs]
    if None in md5:
        return "unknown"
    return "same" if md5[0] == md5[1] else "changed"


def applied_state(presence: int, ordinals: tuple[int, int], gain: bool) -> str:
    """How an applied fact moved over the step: ``changed`` (new for a gain, gone for a
    loss), ``stable`` (held at both ends) or ``unknown``."""
    at0, at1 = bit(presence, ordinals[0]), bit(presence, ordinals[1])
    if at0 and at1:
        return "stable"
    if (gain and at1 and not at0) or (not gain and at0 and not at1):
        return "changed"
    return "unknown"


def previous_change(presence: int, before: int) -> int:
    """The last ordinal at or before ``before`` where the applied fact's presence flipped."""
    for ordinal in range(before, 0, -1):
        if bit(presence, ordinal) != bit(presence, ordinal - 1):
            return ordinal
    return -1


@dataclass
class _SupportReading:
    applied: list[str] = field(default_factory=list)
    changed_items: list[tuple[str, str]] = field(default_factory=list)
    node_changes: list[int] = field(default_factory=list)
    member_firsts: list[int] = field(default_factory=list)
    member_items: int = 0
    inter_ontology: bool = False
    source_term_new: bool = False
    members_unresolved: bool = False
    source_gained: bool = False


class _EventReader:
    """Reads one event's supporting keys against the slice's sides and the step."""

    def __init__(
        self,
        view: SliceView,
        sides: SliceSides,
        event: Mapping[str, Any],
        ordinals: tuple[int, int],
    ) -> None:
        self.view, self.sides, self.event, self.ordinals = view, sides, event, ordinals
        self.gain = event["event"] == "gain"

    def read(self, keys: list[Key]) -> _SupportReading:
        found = _SupportReading()
        end = self.ordinals[1] if self.gain else self.ordinals[0]
        for key in keys:
            items = self.sides.items(key, end)
            if key.code in MAPPING_CODES and not items:
                found.applied.append("unknown")
            for prefix, item in items:
                if key.code == "IEA":
                    self._electronic(found, key, prefix, item)
                elif key.code == "IBA" and prefix == NODE_PREFIX:
                    presence = self.sides.applied_presence(key, item)
                    found.applied.append(applied_state(presence, self.ordinals, self.gain))
                    found.node_changes.append(previous_change(presence, self.ordinals[0]))
                elif key.code == "IBA" or prefix == ACCESSION_PREFIX:
                    self._member(found, key, prefix, item)
        return found

    def _electronic(self, found: _SupportReading, key: Key, prefix: str, item: str) -> None:
        state = applied_state(self.sides.applied_presence(key, item), self.ordinals, self.gain)
        found.applied.append(state)
        if state == "changed":
            found.changed_items.append((item, key.go_id))
        if prefix == TERM_PREFIX:
            found.inter_ontology = True
            found.source_term_new = found.source_term_new or self._own_new(item)

    def _member(self, found: _SupportReading, key: Key, prefix: str, item: str) -> None:
        members = self.sides.members
        accession = item.split(":", 1)[1]
        resolved = prefix == ACCESSION_PREFIX and members is not None
        if key.code == "IBA":
            found.member_items += 1
            if not (resolved and members is not None and members.known(accession)):
                found.members_unresolved = True
        first = members.first(accession, self.event["term"]) if resolved and members else None
        if first is not None and first <= self.ordinals[1]:
            found.source_gained = True
            found.member_firsts.append(first)

    def _own_new(self, go_id: str) -> bool:
        earlier, later = self.ordinals
        return any(
            k.go_id == go_id and present(k, later) and not present(k, earlier)
            for k in self.view.piece.keys_of(self.event["accession"])
        )


def _phylogenetic(found: _SupportReading) -> bool:
    """Whether a resolved member first held the term after the node's previous change."""
    previous = max(found.node_changes, default=-1)
    return any(first > previous for first in found.member_firsts)


@dataclass(frozen=True)
class EventSupport:
    """What one event's supporting keys say: the rules' support, the keys, the changed
    applied facts of an electronic event (for the published lag)."""

    support: Support | None
    keys: tuple[Key, ...] = ()
    changed_items: tuple[tuple[str, str], ...] = ()


def support_of(
    view: SliceView, sides: SliceSides, event: Mapping[str, Any], ordinals: tuple[int, int]
) -> EventSupport:
    """The support rules 8 to 12 read of a gain or loss, and the keys it read."""
    if event["event"] not in ("gain", "loss"):
        return EventSupport(None)
    end = ordinals[1] if event["event"] == "gain" else ordinals[0]
    keys = _supporting(view, event, end)
    if not sides.readable:
        return EventSupport(Support(), tuple(keys))
    found = _EventReader(view, sides, event, ordinals).read(keys)
    group = event["group"]
    phylogenetic = group == "phylogenetic"
    support = Support(
        applied=tuple(found.applied),
        inter_ontology=found.inter_ontology,
        source_term_new=found.source_term_new,
        sequence=_sequence(view, event["accession"], ordinals),
        member_propagated=phylogenetic and _phylogenetic(found),
        members_unresolved=phylogenetic and (found.members_unresolved or not found.member_items),
        source_gained=group == "curated" and found.source_gained,
    )
    return EventSupport(support, tuple(keys), tuple(found.changed_items))


def lost_ids(view: SliceView, accession: str, ordinals: tuple[int, int]) -> set[str]:
    """The direct ids of the keys ``accession`` held at ``s`` and not at ``s'``."""
    earlier, later = ordinals
    return {
        k.go_id
        for k in view.piece.keys_of(accession)
        if present(k, earlier) and not present(k, later)
    }


def rule_events(
    context: StepContext, event: Mapping[str, Any], keys: Sequence[Key], lost: set[str]
) -> tuple[tuple[int, ...], bool]:
    """The ontology events rule 7 names for an event, and whether a lineage is wanted.

    Only the supporting keys' direct ids are tested. A gain is the gain half of a migration
    only off the cut axis, and only paired with a key the protein lost on the term merged
    away or replaced (``lost``).
    """
    ontology = context.ontology
    if ontology is None or event["event"] not in ("gain", "loss"):
        return (), False
    direct = {k.go_id for k in keys}
    if event["event"] == "gain":
        if context.frame == CUT_AXIS:
            return (), False
        return ontology.gain_events(direct, lost), False
    return ontology.loss_events(direct, event["group"] in ELECTRONIC_GROUPS)


def event_inputs(
    view: SliceView,
    sides: SliceSides,
    event: Mapping[str, Any],
    context: StepContext,
    ordinals: tuple[int, int],
) -> tuple[EventInputs, EventSupport]:
    """The inputs of one event of the step ``ordinals``, and what its support read."""
    read = support_of(view, sides, event, ordinals)
    lost: set[str] = set()
    if event["event"] == "gain" and context.frame != CUT_AXIS:
        lost = lost_ids(view, event["accession"], ordinals)
    rule_ids, lineage = rule_events(context, event, read.keys, lost)
    own: set[str] = set()
    codes = {k.code for k in read.keys}
    if event.get("action_code"):
        codes.add(event["action_code"])
    if codes & context.new_codes:
        own.add("new_code")
    inputs = EventInputs(
        event=event["event"],
        group=event["group"],
        origin=event.get("origin"),
        cause=event.get("cause"),
        left_membership=bool(event.get("left_membership")),
        merges_known=bool(event["merges_known_t1"]),
        scope_step=context.scope_step,
        format_seam=context.format_seam,
        ontology_rule_event_ids=rule_ids,
        lineage_unknown=lineage,
        support=read.support,
        step_flags=context.step_flags,
        event_flags=frozenset(own),
    )
    return inputs, read


__all__ = [
    "ACCESSION_PREFIX",
    "CUT_AXIS",
    "MAPPING_CODES",
    "MEMBER_CACHE",
    "NODE_PREFIX",
    "TERM_PREFIX",
    "AppliedIndex",
    "EventSupport",
    "MemberHistory",
    "ProcessReads",
    "SliceSides",
    "StepContext",
    "applied_state",
    "bit",
    "event_inputs",
    "lost_ids",
    "previous_change",
    "row_key",
    "rule_events",
    "slice_sides",
    "stored_key",
    "support_of",
    "upto",
    "words",
]
