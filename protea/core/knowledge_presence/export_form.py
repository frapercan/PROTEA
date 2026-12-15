"""The presence form of a world model's training set: what a store says of one opening cut.

``export_world_model_training_set`` with the form ``presence`` (section 9.2 of the
knowledge-state data model) reads the past of an opening cut ``c`` from the store's real
snapshots instead of from annotation dates. This module computes, from an opened store
and the cut's ontology (the cut axis), the parts the form adds to the files the export
writes as before:

``states_by_group``
    every exported protein's state at ``c`` in every evidence group, the evidence code a
    signal, never a filter (decision 20, invariant 2): one row per closed term, per term a
    key names that a ``NOT`` key denies, and per id the cut's ontology cannot name, each
    with the codes of the keys behind it, one entry per key, so the file holds, per code,
    the store's key count at ``c`` for the exported proteins;
``earlier_states``
    each member's closed experimental state at the cut's farthest lattice snapshot (about
    three years back), on the cut axis, NOT intersected with the state at ``c``, with
    ``held_at_cut`` marking the pairs the like-for-like state at ``c`` also holds, the
    declared arm that separates the source of the past from the intersection (9.2);
``history``
    per exported protein and key named on the cut axis, its presence over the cut's
    lattice and the cut (the reader's :func:`.read.history`, invariant 25);
``transitions``
    the events of every pair among the lattice snapshots and ``c``, every evidence group,
    over the panel's proteins at risk at each pair's earlier end, chosen there alone
    (decision 10, invariant 16), each event known at the later snapshot, with the protein's
    sequence md5 at the earlier end or a mask flag where none is known (decision 17).

**The binding rule's moment (decision 21).** The states here are input states and are left
untouched; the transitions' gains are read against the later TARGET state, the platform
truth's rule applied there alone (:func:`.states.target_state`), and every event carries
``binding_only_function`` at both ends as an input flag.

**The panel.** A training set holds a declared sample of proteins, not a whole store, and
a transition's population must not be chosen by anything after its earlier end: chosen at
``c``, a protein that lost its truth membership before ``c`` would be missing from the
pairs that end at ``c``, a selection on the label. The panel is the store's proteins whose
salted hash falls below a declared share (:func:`in_panel`), a rule that reads the
accession alone, so the same protein is in or out at every snapshot; the share 1 is the
whole of at_risk(t0).

Nothing here reads the database or a snapshot after ``c``: every read asks the reader about
``c`` or earlier, and the reader refuses anything after the cut it is asked about.

Standard library and ``pyarrow`` only, with the reader of this package.
"""

from __future__ import annotations

import functools
import hashlib
import itertools
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.cut_photo.channels import CHANNELS
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.events import EVENT_FIELDS, SliceView
from protea.core.knowledge_presence.lattice import Lattice
from protea.core.knowledge_presence.observation import MEMBER_RULES, TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import Store, read_slice

#: The salt of the transition panel's hash, and the rule the manifest records.
PANEL_SALT: Final[str] = "knowledge-transition-panel"
PANEL_RULE: Final[str] = (
    "a protein is in the panel when the first 16 hexadecimal digits of sha256(salt + "
    "accession), read as an integer, are below share x 2^64; a pair reads the panel's "
    "proteins at risk at its earlier end (members under the truth-only rule there)"
)
#: The proteins one reader call holds.
SLICE_SIZE: Final[int] = 2000
#: The evidence group whose state is the like-for-like (experimental) one.
TRUTH: Final[str] = "truth"
#: The kinds of a ``states_by_group`` row.
STATE_KINDS: Final[tuple[str, ...]] = ("closed", "denied", "unnamed")

STATES_BY_GROUP_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("group", pa.string()),
        ("aspect", pa.string()),
        ("go_id", pa.string()),
        ("kind", pa.string()),
        ("codes", pa.list_(pa.string())),
        ("not_codes", pa.list_(pa.string())),
    ]
)
EARLIER_STATES_SCHEMA: Final[pa.Schema] = pa.schema(
    [("accession", pa.string()), ("go_id", pa.string()), ("held_at_cut", pa.bool_())]
)
HISTORY_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("go_id", pa.string()),
        ("code", pa.string()),
        ("negated", pa.bool_()),
        ("assigner", pa.string()),
        ("electronic_kind", pa.int8()),
        ("present", pa.list_(pa.bool_())),
        ("observed", pa.list_(pa.bool_())),
    ]
)
#: The event fields with their types; ``term`` is written as ``go_id``.
_EVENT_TYPES: Final[dict[str, pa.DataType]] = {
    "accession": pa.string(),
    "earlier": pa.int32(),
    "later": pa.int32(),
    "horizon_days": pa.int32(),
    "horizon_steps": pa.int16(),
    "horizon_band": pa.string(),
    "known_at": pa.int32(),
    "merges_known_t1": pa.bool_(),
    "group": pa.string(),
    "aspect": pa.string(),
    "term": pa.string(),
    "event": pa.string(),
    "origin": pa.string(),
    "cause": pa.string(),
    "kind": pa.string(),
    "history_depth": pa.int16(),
    "left_membership": pa.bool_(),
    "action_group": pa.string(),
    "action_code": pa.string(),
    "action_assigner": pa.string(),
    "action_electronic_kind": pa.int8(),
    "tier_from": pa.int8(),
    "tier_to": pa.int8(),
    "category_t0": pa.string(),
    "binding_only_function_t0": pa.bool_(),
    "binding_only_function_t1": pa.bool_(),
    "at_risk": pa.bool_(),
    "swissprot_same_sequence": pa.bool_(),
}
TRANSITIONS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        *(("go_id" if name == "term" else name, _EVENT_TYPES[name]) for name in EVENT_FIELDS),
        ("sequence_md5_t0", pa.string()),
        ("sequence_masked_t0", pa.bool_()),
    ]
)


class PresenceFormRefused(ValueError):
    """A presence form the store cannot give, with the reason."""


def in_panel(accession: str, share: float, salt: str = PANEL_SALT) -> bool:
    """:data:`PANEL_RULE`: whether ``accession`` is in the panel of ``share``."""
    if not 0.0 < share <= 1.0:
        raise ValueError(f"a panel share is in (0, 1], got {share}")
    digest = hashlib.sha256(f"{salt}{accession}".encode()).hexdigest()
    return int(digest[:16], 16) < share * 2**64


def slices(accessions: Iterable[str], size: int = SLICE_SIZE) -> Iterator[list[str]]:
    """``accessions`` sorted and distinct, in slices of ``size``."""
    ordered = sorted(set(accessions))
    for start in range(0, len(ordered), size):
        yield ordered[start : start + size]


def cut_lattice(store: Store, cut: int) -> Lattice:
    """The cut's lattice among the store's snapshots, refused unless every point is in band."""
    found = read.lattice(store, cut, cut)
    if not found.eligible:
        raise PresenceFormRefused(
            f"cut {cut}'s lattice {[p.release for p in found.points]} is not in the declared "
            f"bands (in band {list(found.in_band)}): the presence form reads its past there"
        )
    return found


def _group_rows(view: SliceView, accession: str, ordinal: int) -> list[dict[str, Any]]:
    """One protein's ``states_by_group`` rows at ``ordinal``: closed, denied, unnamed."""
    rows: dict[tuple[str, str, str], dict[str, list[str]]] = {}

    def entries(group: str, go_id: str, kind: str) -> dict[str, list[str]]:
        return rows.setdefault((group, go_id, kind), {"codes": [], "not_codes": []})

    states = view.states(ordinal).get(accession, {})
    for group, state in states.items():
        for term in state.closed:
            entries(group, term, "closed")
    for key in view.keys_at(accession, ordinal):
        group = view.group_of(key, ordinal)
        named = view.namer(key.go_id)
        kind, name = "unnamed", key.go_id
        if named is not None:
            denied = key.negated or named in states[group].denied
            kind, name = ("denied" if denied else "closed"), named
        entries(group, name, kind)["not_codes" if key.negated else "codes"].append(key.code)
    ordered = sorted(rows, key=lambda found: (CHANNELS.index(found[0]), found[1], found[2]))
    return [
        {
            "accession": accession,
            "group": group,
            "aspect": None if kind == "unnamed" else view.namer.aspect(go_id),
            "go_id": go_id,
            "kind": kind,
            "codes": sorted(rows[(group, go_id, kind)]["codes"]),
            "not_codes": sorted(rows[(group, go_id, kind)]["not_codes"]),
        }
        for group, go_id, kind in ordered
    ]


def states_by_group(
    store: Store, cut: int, accessions: Iterable[str], axis: EndOntology
) -> tuple[pa.Table, dict[str, int]]:
    """``states_by_group`` of ``accessions`` at ``cut``, and the store's keys there by code.

    The second is the invariant's record: per code, how many keys the store holds present
    at ``cut`` for these proteins, which the file's ``codes`` and ``not_codes`` entries sum to.
    """
    ordinal = store.ordinal(cut)
    graph = Graph(axis)
    batches: list[pa.Table] = []
    held: Counter[str] = Counter()
    for piece in slices(accessions):
        view = SliceView(store, read_slice(store, piece), graph, TRUTH_ONLY)
        rows = [row for accession in piece for row in _group_rows(view, accession, ordinal)]
        held.update(key.code for accession in piece for key in view.keys_at(accession, ordinal))
        batches.append(pa.Table.from_pylist(rows, schema=STATES_BY_GROUP_SCHEMA))
    table = pa.concat_tables(batches) if batches else STATES_BY_GROUP_SCHEMA.empty_table()
    return table, dict(sorted(held.items()))


def earlier_states(
    store: Store,
    earlier: int,
    members: Iterable[str],
    axis: EndOntology,
    held: Mapping[str, frozenset[str]],
) -> pa.Table:
    """Each member's closed experimental state at ``earlier`` on the cut axis, untouched by
    the binding rule and not intersected with ``held`` (the like-for-like state at the cut),
    which ``held_at_cut`` marks."""
    ordinal = store.ordinal(earlier)
    graph = Graph(axis)
    rows: list[tuple[str, str, bool]] = []
    for piece in slices(members):
        view = SliceView(store, read_slice(store, piece), graph, TRUTH_ONLY)
        for accession in piece:
            at_cut = held.get(accession, frozenset())
            closed = view.state(accession, TRUTH, ordinal).closed
            rows.extend((accession, term, term in at_cut) for term in sorted(closed))
    return pa.table(
        {
            "accession": [r[0] for r in rows],
            "go_id": [r[1] for r in rows],
            "held_at_cut": [r[2] for r in rows],
        },
        schema=EARLIER_STATES_SCHEMA,
    )


def history(
    store: Store, cut: int, accessions: Iterable[str], axis: EndOntology
) -> tuple[pa.Table, list[int]]:
    """Every exported protein's named keys with their presence over the cut's lattice and the
    cut (:func:`.read.history`), and the points they are read at."""
    batches: list[pa.Table] = []
    points: list[int] = []
    for piece in slices(accessions):
        found = read.history(store, cut, piece, axis)
        points = found["points"]
        batches.append(
            pa.Table.from_pylist(
                [
                    {**{k: v for k, v in row.items() if k != "term"}, "go_id": row["term"]}
                    for row in found["rows"]
                ],
                schema=HISTORY_SCHEMA,
            )
        )
    table = pa.concat_tables(batches) if batches else HISTORY_SCHEMA.empty_table()
    return table, points


def members_at(store: Store, release: int, rule: str = TRUTH_ONLY) -> list[str]:
    """The store's members at ``release`` under ``rule``, from the members file's runs."""
    ordinal = store.ordinal(release)
    flags = list(MEMBER_RULES[rule])
    table = pq.read_table(
        store.folder / "members.parquet",
        columns=["accession", *flags],
        filters=[("first", "<=", ordinal), ("last", ">=", ordinal)],
    )
    member = functools.reduce(pc.or_, (table.column(flag) for flag in flags))
    return sorted(set(table.filter(member).column("accession").to_pylist()))


def transition_pairs(lattice: Lattice, cut: int) -> list[tuple[int, int]]:
    """Every pair among the lattice snapshots and the cut, earlier end first."""
    points = sorted({*(p.release for p in lattice.points), cut})
    return list(itertools.combinations(points, 2))


def _event_rows(
    store: Store, pair: tuple[int, int], panel: Sequence[str], axis: EndOntology, cut: int
) -> list[dict[str, Any]]:
    """One pair's events of ``panel`` (members at the earlier end), with the t0 sequence."""
    earlier, later = pair
    ordinal = store.ordinal(earlier)
    found = read.transition(store, earlier, later, panel, axis, cut)
    piece = read_slice(store, panel)
    md5s = {a: (run.sequence_md5 if (run := piece.run_at(a, ordinal)) else None) for a in panel}
    return [
        {
            **{("go_id" if name == "term" else name): value for name, value in event.items()},
            "sequence_md5_t0": md5s.get(event["accession"]),
            "sequence_masked_t0": md5s.get(event["accession"]) is None,
        }
        for event in found.events
    ]


def transitions(
    store: Store, lattice: Lattice, cut: int, axis: EndOntology, share: float
) -> tuple[pa.Table, dict[str, Any]]:
    """The events of every pair among the lattice snapshots and ``cut`` over the panel's
    proteins at risk at each pair's earlier end, and per pair the panel's size."""
    batches: list[pa.Table] = []
    record: dict[str, Any] = {}
    for pair in transition_pairs(lattice, cut):
        panel = [a for a in members_at(store, pair[0]) if in_panel(a, share)]
        record[f"{pair[0]}->{pair[1]}"] = {"panel_at_risk": len(panel)}
        for piece in slices(panel):
            rows = _event_rows(store, pair, piece, axis, cut)
            batches.append(pa.Table.from_pylist(rows, schema=TRANSITIONS_SCHEMA))
    table = pa.concat_tables(batches) if batches else TRANSITIONS_SCHEMA.empty_table()
    return table, record


__all__ = [
    "EARLIER_STATES_SCHEMA",
    "HISTORY_SCHEMA",
    "PANEL_RULE",
    "PANEL_SALT",
    "SLICE_SIZE",
    "STATES_BY_GROUP_SCHEMA",
    "STATE_KINDS",
    "TRANSITIONS_SCHEMA",
    "PresenceFormRefused",
    "cut_lattice",
    "earlier_states",
    "history",
    "in_panel",
    "members_at",
    "slices",
    "states_by_group",
    "transition_pairs",
    "transitions",
]
