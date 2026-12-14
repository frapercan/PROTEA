"""One partition of a store build, reduced: its keys, member runs and counts.

**Keys.** The partition's spill holds one line per photo row (its key, channel, reference
and own taxon, and its snapshot's ordinal). The rows of one key at one snapshot are
counted first (the key's SUPPORT at that snapshot, decision 18); then each key's presence
words are the sum of ``1 << ordinal`` over its distinct snapshots, which is their OR
because the ordinals are distinct. Keys come out sorted by :data:`.keys.KEY_COLUMNS`.

**Counts beside the keys.** Per snapshot: rows and keys by code and channel (the collapse
count is rows minus keys), keys per GO id (for the naming report), the support of every
key held by more than one row, and the fan-out of every reference (rows and proteins per
snapshot, reference and code: a direct campaign marker, decision 18). Accessions never
cross partitions, so every count sums over partitions exactly.

**Member runs.** One row per accession and snapshot where it is a member (its four flags,
whether it is in the paired Swiss-Prot, its sequence md5, its own taxon from its rows, its
protein existence level), and one row with every flag false where a former member is a
secondary accession of another entry (the merge identity of decision 5: a run outside the
member rule that only carries ``secondary_of``). Consecutive snapshots with equal fields
are one run.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc

from protea.core.knowledge_presence.keys import KEY_COLUMNS

KEY_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("go_id", pa.int32()),
        ("code", pa.uint8()),
        ("negated", pa.bool_()),
        ("assigner", pa.string()),
        ("electronic_kind", pa.uint8()),
        ("channel", pa.uint8()),
        ("reference", pa.string()),
        ("taxon", pa.int32()),
        ("snapshot", pa.uint8()),
    ]
)

KEYS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("go_id", pa.int32()),
        ("code", pa.uint8()),
        ("negated", pa.bool_()),
        ("assigner", pa.string()),
        ("electronic_kind", pa.uint8()),
        ("presence_low", pa.uint64()),
        ("presence_high", pa.uint64()),
    ]
)

SUPPORT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        *(KEYS_SCHEMA.field(name) for name in KEY_COLUMNS),
        ("snapshot", pa.uint8()),
        ("rows", pa.int32()),
    ]
)

FANOUT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("snapshot", pa.uint8()),
        ("reference", pa.string()),
        ("code", pa.uint8()),
        ("rows", pa.int64()),
        ("proteins", pa.int64()),
    ]
)

MEMBER_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("snapshot", pa.uint8()),
        ("superset", pa.bool_()),
        ("truth", pa.bool_()),
        ("curated", pa.bool_()),
        ("neighbour", pa.bool_()),
        ("in_swissprot", pa.bool_()),
        ("sequence_md5", pa.string()),
        ("protein_existence", pa.int8()),
    ]
)

SECONDARY_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [("secondary", pa.string()), ("primary", pa.string()), ("snapshot", pa.uint8())]
)

#: The fields of a member run, after its accession and its first and last snapshot.
RUN_FIELDS: Final[tuple[str, ...]] = (
    "superset",
    "truth",
    "curated",
    "neighbour",
    "in_swissprot",
    "sequence_md5",
    "taxon_id",
    "secondary_of",
    "protein_existence",
)

MEMBERS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("first", pa.uint8()),
        ("last", pa.uint8()),
        ("superset", pa.bool_()),
        ("truth", pa.bool_()),
        ("curated", pa.bool_()),
        ("neighbour", pa.bool_()),
        ("in_swissprot", pa.bool_()),
        ("sequence_md5", pa.string()),
        ("taxon_id", pa.int32()),
        ("secondary_of", pa.list_(pa.string())),
        ("protein_existence", pa.int8()),
    ]
)

_SORT_KEYS = [(name, "ascending") for name in KEY_COLUMNS]
_SECONDARY_OF = RUN_FIELDS.index("secondary_of")


@dataclass(frozen=True)
class KeyReduction:
    """What one partition's keys reduce to."""

    keys: pa.Table
    support: pa.Table
    fanout: pa.Table
    counts: pa.Table
    go_ids: pa.Table
    taxa: pa.Table
    keys_with_two_channels: int


def presence_words(snapshot: pa.Array | pa.ChunkedArray) -> tuple[pa.Array, pa.Array]:
    """``1 << ordinal`` split over the low and the high 64-bit word."""
    ordinal = pc.cast(snapshot, pa.uint64())
    one = pa.scalar(1, pa.uint64())
    zero = pa.scalar(0, pa.uint64())
    low_shift = pc.min_element_wise(ordinal, pa.scalar(63, pa.uint64()))
    high_shift = pc.subtract(pc.max_element_wise(ordinal, pa.scalar(64, pa.uint64())), 64)
    in_low = pc.less(ordinal, pa.scalar(64, pa.uint64()))
    low = pc.if_else(in_low, pc.shift_left(one, low_shift), zero)
    high = pc.if_else(in_low, zero, pc.shift_left(one, pc.cast(high_shift, pa.uint64())))
    return low, high


def _per_snapshot(spill: pa.Table) -> pa.Table:
    """One row per (key, snapshot): its channel (both ends of the range) and its rows."""
    grouped = spill.group_by([*KEY_COLUMNS, "snapshot"]).aggregate(
        [("channel", "min"), ("channel", "max"), ("snapshot", "count")]
    )
    return grouped.rename_columns([*KEY_COLUMNS, "snapshot", "channel", "channel_max", "rows"])


def _keys(per_snapshot: pa.Table) -> pa.Table:
    low, high = presence_words(per_snapshot.column("snapshot"))
    with_words = per_snapshot.select(list(KEY_COLUMNS)).append_column("low", low)
    with_words = with_words.append_column("high", high)
    keys = with_words.group_by(list(KEY_COLUMNS)).aggregate([("low", "sum"), ("high", "sum")])
    keys = keys.rename_columns([*KEY_COLUMNS, "presence_low", "presence_high"])
    return keys.sort_by(_SORT_KEYS).cast(KEYS_SCHEMA)


def _taxa(spill: pa.Table) -> pa.Table:
    """Each accession's own taxon per snapshot: null when its rows name two."""
    grouped = spill.group_by(["accession", "snapshot"]).aggregate(
        [("taxon", "min"), ("taxon", "max")]
    )
    agree = pc.equal(grouped.column("taxon_min"), grouped.column("taxon_max"))
    taxon = pc.if_else(
        pc.fill_null(agree, False), grouped.column("taxon_min"), pa.scalar(None, pa.int32())
    )
    return pa.table(
        {
            "accession": grouped.column("accession"),
            "snapshot": grouped.column("snapshot"),
            "taxon_id": pc.cast(taxon, pa.int32()),
        }
    )


def reduce_keys(spill: pa.Table) -> KeyReduction:
    """One partition's keys, support, fan-out, counts, GO ids and taxa."""
    per_snapshot = _per_snapshot(spill)
    two = pc.sum(
        pc.cast(
            pc.not_equal(per_snapshot.column("channel"), per_snapshot.column("channel_max")),
            pa.int64(),
        )
    ).as_py()
    support = per_snapshot.filter(pc.greater(per_snapshot.column("rows"), 1))
    support = support.select([*KEY_COLUMNS, "snapshot", "rows"]).sort_by(
        [*_SORT_KEYS, ("snapshot", "ascending")]
    )
    counts = (
        per_snapshot.group_by(["snapshot", "code", "channel"])
        .aggregate([("rows", "sum"), ("rows", "count")])
        .rename_columns(["snapshot", "code", "channel", "rows", "keys"])
    )
    go_ids = per_snapshot.group_by(["snapshot", "go_id"]).aggregate([("rows", "count")])
    fanout = (
        spill.group_by(["snapshot", "reference", "code"])
        .aggregate([("snapshot", "count"), ("accession", "count_distinct")])
        .rename_columns(["snapshot", "reference", "code", "rows", "proteins"])
    )
    return KeyReduction(
        keys=_keys(per_snapshot),
        support=support.cast(SUPPORT_SCHEMA),
        fanout=fanout.cast(FANOUT_SCHEMA),
        counts=counts,
        go_ids=go_ids.rename_columns(["snapshot", "go_id", "keys"]),
        taxa=_taxa(spill),
        keys_with_two_channels=int(two or 0),
    )


#: Joins carry a run's primaries as one string (no accession holds the separator); the runs
#: file holds them as a list.
_PRIMARIES_SEPARATOR = "|"


def _secondary_lists(secondaries: pa.Table) -> pa.Table:
    """Each (secondary, snapshot) with its primaries, sorted and joined by the separator."""
    grouped = secondaries.group_by(["secondary", "snapshot"]).aggregate([("primary", "distinct")])
    primaries = [
        _PRIMARIES_SEPARATOR.join(sorted(found))
        for found in grouped.column("primary_distinct").to_pylist()
    ]
    return pa.table(
        {
            "accession": grouped.column("secondary"),
            "snapshot": grouped.column("snapshot"),
            "secondary_of": pa.array(primaries, pa.string()),
        }
    )


def _former_members(members: pa.Table, secondary_lists: pa.Table) -> pa.Table:
    """Secondary accessions that are not members at the snapshot but were at or before it."""
    outside = secondary_lists.join(
        members.select(["accession", "snapshot"]), ["accession", "snapshot"], join_type="left anti"
    )
    first = members.group_by("accession").aggregate([("snapshot", "min")])
    joined = outside.join(first, "accession", join_type="inner")
    kept = joined.filter(pc.less_equal(joined.column("snapshot_min"), joined.column("snapshot")))
    count = kept.num_rows
    false = pa.array([False] * count, pa.bool_())
    return pa.table(
        {
            "accession": kept.column("accession"),
            "snapshot": kept.column("snapshot"),
            **{
                flag: false
                for flag in ("superset", "truth", "curated", "neighbour", "in_swissprot")
            },
            "sequence_md5": pa.nulls(count, pa.string()),
            "protein_existence": pa.nulls(count, pa.int8()),
            "taxon_id": pa.nulls(count, pa.int32()),
            "secondary_of": kept.column("secondary_of"),
        }
    )


def member_rows(members: pa.Table, taxa: pa.Table, secondaries: pa.Table) -> pa.Table:
    """Every (accession, snapshot) row of the runs, sorted, before run-length encoding."""
    lists = _secondary_lists(secondaries)
    rows = members.join(taxa, ["accession", "snapshot"], join_type="left outer")
    rows = rows.join(lists, ["accession", "snapshot"], join_type="left outer")
    former = _former_members(members, lists)
    columns = ["accession", "snapshot", *RUN_FIELDS]
    both = pa.concat_tables(
        [rows.select(columns), former.select(columns).cast(rows.select(columns).schema)]
    )
    return both.sort_by([("accession", "ascending"), ("snapshot", "ascending")])


def runs(rows: pa.Table) -> pa.Table:
    """Run-length encoded member rows: a new run when the accession or a field changes, or a
    snapshot is skipped."""
    columns: dict[str, list[Any]] = {
        name: rows.column(name).to_pylist() for name in rows.column_names
    }
    out: dict[str, list[Any]] = {name: [] for name in MEMBERS_SCHEMA.names}
    previous: tuple[Any, ...] | None = None
    for index, accession in enumerate(columns["accession"]):
        snapshot = columns["snapshot"][index]
        fields = tuple(columns[name][index] for name in RUN_FIELDS)
        primaries = fields[_SECONDARY_OF]
        if primaries is not None:
            fields = (
                *fields[:_SECONDARY_OF],
                primaries.split(_PRIMARIES_SEPARATOR),
                *fields[_SECONDARY_OF + 1 :],
            )
        same = (
            previous is not None
            and previous[0] == accession
            and previous[1] == snapshot - 1
            and previous[2] == fields
        )
        if same:
            out["last"][-1] = snapshot
        else:
            out["accession"].append(accession)
            out["first"].append(snapshot)
            out["last"].append(snapshot)
            for name, value in zip(RUN_FIELDS, fields, strict=True):
                out[name].append(value)
        previous = (accession, snapshot, fields)
    return pa.table(out, schema=MEMBERS_SCHEMA)


__all__ = [
    "FANOUT_SCHEMA",
    "KEYS_SCHEMA",
    "KEY_SPILL_SCHEMA",
    "MEMBERS_SCHEMA",
    "MEMBER_SPILL_SCHEMA",
    "RUN_FIELDS",
    "SECONDARY_SPILL_SCHEMA",
    "SUPPORT_SCHEMA",
    "KeyReduction",
    "member_rows",
    "presence_words",
    "reduce_keys",
    "runs",
]
