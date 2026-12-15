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
    sequence md5 at the earlier end, or ``sequence_unknown_t0`` where the store knows none
    (decision 17). The flag says only that the store holds no sequence there: whether a
    known sequence has a vector is the reader's to mask, against the bank it reads.

**The binding rule's moment (decision 21).** The states here are input states and are left
untouched; the transitions' gains are read against the later TARGET state, the platform
truth's rule applied there alone (:func:`.states.target_state`), and every event carries
``binding_only_function`` at both ends as an input flag.

**Memory.** ``states_by_group``, ``history`` and ``transitions`` are written to a parquet
file slice by slice (:data:`SLICE_SIZE` proteins at a time), so a reader holds one slice's
rows, never the file: the panel is drawn from the whole store at each pair's earlier end,
not from the export's sample. The members' ``earlier_states`` is the one table held whole,
bounded by the export's members.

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
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.cut_photo.channels import CHANNELS
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.events import EVENT_FIELDS, SliceView
from protea.core.knowledge_presence.events import transition as step_events
from protea.core.knowledge_presence.lattice import Lattice
from protea.core.knowledge_presence.observation import MEMBER_RULES, TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import Store, read_slice, secondaries_of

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
        ("sequence_unknown_t0", pa.bool_()),
    ]
)


class PresenceFormRefused(ValueError):
    """A presence form the store cannot give, with the reason."""


class _SliceWriter:
    """A parquet file written one slice at a time, with its row count; an empty file when no
    slice held a row."""

    def __init__(self, path: Path, schema: pa.Schema) -> None:
        self.path, self.schema, self.rows = path, schema, 0
        self._writer: pq.ParquetWriter | None = None

    def __enter__(self) -> _SliceWriter:
        return self

    def write(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        if self._writer is None:
            self._writer = pq.ParquetWriter(self.path, self.schema, compression="zstd")
        self._writer.write_table(pa.Table.from_pylist(rows, schema=self.schema))
        self.rows += len(rows)

    def __exit__(self, *exc: object) -> None:
        if self._writer is not None:
            self._writer.close()
        elif exc[0] is None:
            pq.write_table(self.schema.empty_table(), self.path, compression="zstd")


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
    store: Store, cut: int, accessions: Iterable[str], axis: EndOntology, path: Path
) -> dict[str, Any]:
    """Write ``states_by_group`` of ``accessions`` at ``cut`` to ``path``, slice by slice;
    returns its row count and the store's keys there by code.

    The keys by code are the invariant's record: per code, how many keys the store holds
    present at ``cut`` for these proteins, which the file's ``codes`` and ``not_codes``
    entries sum to.
    """
    ordinal = store.ordinal(cut)
    graph = Graph(axis)
    held: Counter[str] = Counter()
    with _SliceWriter(path, STATES_BY_GROUP_SCHEMA) as out:
        for piece in slices(accessions):
            view = SliceView(store, read_slice(store, piece), graph, TRUTH_ONLY)
            out.write([row for accession in piece for row in _group_rows(view, accession, ordinal)])
            held.update(key.code for accession in piece for key in view.keys_at(accession, ordinal))
    return {"rows": out.rows, "keys_by_code": dict(sorted(held.items()))}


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
    store: Store, cut: int, accessions: Iterable[str], axis: EndOntology, path: Path
) -> dict[str, Any]:
    """Write every exported protein's named keys with their presence over the cut's lattice
    and the cut (:func:`.read.history`) to ``path``, slice by slice; returns the row count and
    the points they are read at."""
    points: list[int] = []
    with _SliceWriter(path, HISTORY_SCHEMA) as out:
        for piece in slices(accessions):
            found = read.history(store, cut, piece, axis)
            points = found["points"]
            out.write(
                [
                    {**{k: v for k, v in row.items() if k != "term"}, "go_id": row["term"]}
                    for row in found["rows"]
                ]
            )
    return {"rows": out.rows, "points": points}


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
    store: Store, ordinals: tuple[int, int], panel: Sequence[str], graph: Graph
) -> list[dict[str, Any]]:
    """One pair's events of ``panel`` (members at the earlier end), each with the protein's
    sequence at t0 from the slice the events were read from."""
    merged = secondaries_of(store, panel, ordinals[1])
    extra = {secondary for found in merged.values() for secondary in found}
    piece = read_slice(store, [*panel, *extra])
    view = SliceView(store, piece, graph, TRUTH_ONLY)
    found = step_events(view, sorted(set(panel)), ordinals, merged)
    md5s = {a: (run.sequence_md5 if (run := piece.run_at(a, ordinals[0])) else None) for a in panel}
    return [
        {
            **{("go_id" if name == "term" else name): value for name, value in event.items()},
            "sequence_md5_t0": md5s.get(event["accession"]),
            "sequence_unknown_t0": md5s.get(event["accession"]) is None,
        }
        for event in found.events
    ]


def transitions(
    store: Store, lattice: Lattice, cut: int, axis: EndOntology, share: float, path: Path
) -> dict[str, Any]:
    """Write the events of every pair among the lattice snapshots and ``cut`` over the panel's
    proteins at risk at each pair's earlier end to ``path``, slice by slice; returns per pair
    the panel's size and its event count, and the file's row count."""
    graph = Graph(axis)
    pairs: dict[str, Any] = {}
    with _SliceWriter(path, TRANSITIONS_SCHEMA) as out:
        for earlier, later in transition_pairs(lattice, cut):
            if later > cut:
                raise PresenceFormRefused(f"the pair {earlier}->{later} ends after the cut {cut}")
            ordinals = (store.ordinal(earlier), store.ordinal(later))
            panel = [a for a in members_at(store, earlier) if in_panel(a, share)]
            before = out.rows
            for piece in slices(panel):
                out.write(_event_rows(store, ordinals, piece, graph))
            pairs[f"{earlier}->{later}"] = {
                "panel_at_risk": len(panel),
                "events": out.rows - before,
            }
    return {"rows": out.rows, "pairs": pairs}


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
