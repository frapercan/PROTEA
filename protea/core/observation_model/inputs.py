"""The inputs of each event's attribution, assembled from the stores at or before its step.

For one slice of proteins (a :class:`protea.core.knowledge_presence.events.SliceView`) and
one atomic step ``(s, s')`` of a store, :func:`event_inputs` fills the
:class:`.rules.EventInputs` of every event of the step:

- the event's own fields (event, group, origin, cause, ``left_membership``,
  ``merges_known_t1``);
- the step's context (:class:`StepContext`): the declared scope steps and format seams
  (rules 4 and 5), the ontology history's rule events and archive gaps (rule 7, flags),
  the codes the census first holds at ``s'`` (flag ``new_code``), same-day pairings;
- the supporting keys' sides (:class:`SliceSides`, a store of format 2 only): each
  supporting ``IEA`` or ``IBA`` key's with/from items at the end that holds it, whether
  their applied fact ``(code, item, GO id, NOT)`` is new, gone or stable over the step
  (3.3 rules 1 and 2), the protein's md5 at both ends, and for phylogenetic and curated
  keys whether a resolved member or source accession held the term experimentally
  (3.3 rule 5, 6.2 rule 12; :class:`MemberHistory`).

Every lookup tests bits at ``s`` and ``s'`` only, or the first ordinal at or before ``s'``,
so flipping any later bit leaves the inputs unchanged (invariant 46). Member ids that are
not UniProtKB accessions the store holds are not resolved here (the paired Swiss-Prot
release's cross-references come with the protein facts store, the critique's issue 4): such
members are flagged ``members_unresolved``.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow.parquet as pq

from protea.core.cut_photo.channels import CURATED_CODES
from protea.core.knowledge_presence.events import SliceView
from protea.core.knowledge_presence.keys import CODES
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.side_values import with_from_items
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
#: The codes whose with/from accessions are members or sources (rules 11 and 12).
_SOURCE_CODES: Final[frozenset[str]] = CURATED_CODES | {"IBA"}


def bit(presence: int, ordinal: int) -> bool:
    """Whether bit ``ordinal`` of a presence integer is set: the one test of a bit here."""
    return bool(presence >> ordinal & 1)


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


def _words(row: Mapping[str, Any]) -> int:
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


class MemberHistory:
    """Per member or source accession, the first ordinal it held each term experimentally.

    Read from a view of those accessions on the slice's axis, the truth group's closed
    terms at every snapshot up to ``last``: a term is held when the accession holds it or a
    descendant. Only the first ordinal is kept, and a reader compares it with ``s'``.
    """

    def __init__(self, store: Store, view: SliceView, accessions: Iterable[str], last: int):
        wanted = sorted(set(accessions))
        self.held: dict[str, dict[str, int]] = defaultdict(dict)
        self.known: frozenset[str] = frozenset()
        if not wanted:
            return
        members = SliceView(store, read_slice(store, wanted), view.graph, TRUTH_ONLY)
        self.known = frozenset(members.piece.keys)
        for ordinal in range(last + 1):
            for accession, groups in members.states(ordinal).items():
                firsts = self.held[accession]
                for term in groups["truth"].closed if "truth" in groups else ():
                    firsts.setdefault(term, ordinal)
            members.forget_before(ordinal + 1)

    def first(self, accession: str, term: str) -> int | None:
        return self.held.get(accession, {}).get(term)


@dataclass
class SliceSides:
    """The side reads of one slice: with/from per key, applied facts, member histories."""

    with_from: dict[tuple[Any, ...], list[tuple[str, int]]] = field(default_factory=dict)
    applied: dict[tuple[str, str, str, str], int] = field(default_factory=dict)
    members: MemberHistory | None = None
    readable: bool = False

    def items(self, key: Key, ordinal: int) -> list[tuple[str, str]]:
        """The with/from items ``(prefix, item as written)`` of ``key`` at ``ordinal``."""
        found: list[tuple[str, str]] = []
        for text, presence in self.with_from.get(stored_key(key), ()):
            if bit(presence, ordinal):
                found.extend((p, f"{p}:{i}") for _g, p, i in with_from_items(text))
        return found

    def applied_presence(self, key: Key, item: str) -> int:
        negated = "NOT" if key.negated else ""
        return self.applied.get((key.code, item, key.go_id, negated), 0)


def _with_from(store: Store, accessions: Sequence[str]) -> dict[tuple[Any, ...], list]:
    found: dict[tuple[Any, ...], list[tuple[str, int]]] = defaultdict(list)
    for row in rows_of_accessions(store.folder / "with_from.parquet", accessions):
        key = (
            row["accession"],
            int(row["go_id"]),
            int(row["code"]),
            bool(row["negated"]),
            row["assigner"],
            int(row["electronic_kind"]),
        )
        found[key].append((str(row["with_from"]), _words(row)))
    return dict(found)


def _applied(store: Store, items: set[str], last: int) -> dict[tuple[str, str, str, str], int]:
    if not items:
        return {}
    table = pq.read_table(
        store.folder / "applied_mapping_counts.parquet",
        columns=["code", "with_from_item", "go_id", "negated", "snapshot"],
        filters=[
            ("with_from_item", "in", sorted(items)),
            ("code", "in", sorted(MAPPING_CODES)),
            ("snapshot", "<=", last),
        ],
    )
    found: dict[tuple[str, str, str, str], int] = defaultdict(int)
    for row in table.to_pylist():
        key = (row["code"], row["with_from_item"], row["go_id"], row["negated"])
        found[key] |= 1 << int(row["snapshot"])
    return dict(found)


def slice_sides(store: Store, view: SliceView, last: int) -> SliceSides:
    """The side reads of a slice of a store of format 2; nothing for a store of format 1."""
    if store.format < 2:
        return SliceSides()
    accessions = sorted(view.piece.keys)
    with_from = _with_from(store, accessions)
    sides = SliceSides(with_from=with_from, readable=True)
    items: set[str] = set()
    sources: set[str] = set()
    for accession in accessions:
        for key in view.piece.keys_of(accession):
            for _p, item in (it for o in range(last + 1) for it in sides.items(key, o)):
                if key.code in MAPPING_CODES:
                    items.add(item)
                if key.code in _SOURCE_CODES and item.startswith(f"{ACCESSION_PREFIX}:"):
                    sources.add(item.split(":", 1)[1])
    sides.applied = _applied(store, items, last)
    sides.members = MemberHistory(store, view, sources, last)
    return sides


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


def _applied_state(presence: int, ordinals: tuple[int, int], gain: bool) -> str:
    at0, at1 = bit(presence, ordinals[0]), bit(presence, ordinals[1])
    if at0 and at1:
        return "stable"
    if (gain and at1 and not at0) or (not gain and at0 and not at1):
        return "changed"
    return "unknown"


def _previous_change(presence: int, before: int) -> int:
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
                    found.applied.append(_applied_state(presence, self.ordinals, self.gain))
                    found.node_changes.append(_previous_change(presence, self.ordinals[0]))
                elif key.code == "IBA" or prefix == ACCESSION_PREFIX:
                    self._member(found, key, prefix, item)
        return found

    def _electronic(self, found: _SupportReading, key: Key, prefix: str, item: str) -> None:
        state = _applied_state(self.sides.applied_presence(key, item), self.ordinals, self.gain)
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
            if not (resolved and members is not None and accession in members.known):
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


def _rule_events(
    context: StepContext, event: Mapping[str, Any], keys: Sequence[Key]
) -> tuple[tuple[int, ...], bool]:
    ontology = context.ontology
    if ontology is None or event["event"] not in ("gain", "loss"):
        return (), False
    terms = {event["term"], *(k.go_id for k in keys)}
    if event["event"] == "gain":
        return ontology.gain_events(terms), False
    return ontology.loss_events(terms, event["group"] in ELECTRONIC_GROUPS)


def event_inputs(
    view: SliceView,
    sides: SliceSides,
    event: Mapping[str, Any],
    context: StepContext,
    ordinals: tuple[int, int],
) -> tuple[EventInputs, EventSupport]:
    """The inputs of one event of the step ``ordinals``, and what its support read."""
    read = support_of(view, sides, event, ordinals)
    rule_ids, lineage = _rule_events(context, event, read.keys)
    own: set[str] = set()
    codes = {k.code for k in read.keys}
    if event["action_code"]:
        codes.add(event["action_code"])
    if codes & context.new_codes:
        own.add("new_code")
    inputs = EventInputs(
        event=event["event"],
        group=event["group"],
        origin=event["origin"],
        cause=event["cause"],
        left_membership=bool(event["left_membership"]),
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
    "MAPPING_CODES",
    "EventSupport",
    "NODE_PREFIX",
    "TERM_PREFIX",
    "MemberHistory",
    "SliceSides",
    "StepContext",
    "bit",
    "event_inputs",
    "slice_sides",
    "stored_key",
    "support_of",
]
