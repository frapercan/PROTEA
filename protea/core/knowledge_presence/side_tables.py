"""The side tables of a store of format 2 and the reduction of one partition into them
(ontology and annotation history, sections 4.1, 4.2 and 4.4; decisions B7 (c) and B8).

Every side table holds a value with its own presence words on the annotation axis (bit
``i`` set when the value is held at the snapshot of ordinal ``i``), so a read at a snapshot
asks only its own bit (invariant 6) and a view at a cut masks the later bits as it masks the
keys' (invariant 7). The tables keyed by the annotation key (the six fields of
:data:`.keys.KEY_COLUMNS`, unchanged under B7 (c)):

``relations.parquet`` and ``relation_defaults.parquet``
    The relation of every key at every snapshot: its class and its written relation
    (:mod:`.side_values`). A key at a snapshot holds one or more (class, written relation)
    pairs. Each snapshot has a default written relation per GO id, the one most rows of that
    GO id and of class ``unqualified`` write at that snapshot (ties to the first in sorted
    order; none, the empty relation, before GAF 2.2): ``relation_defaults.parquet`` holds it
    with its presence. ``relations.parquet`` holds every other pair a key holds, and a
    ``default_absent`` row whose bits are the snapshots where the key is present without the
    default pair. Decoded exactly (:func:`.side_read.relations_at`); the default is
    compression only and carries no meaning. A change of relation is a change of this table,
    never a gain or a loss of the key (invariant 40). Section 4.2 declares the default per
    aspect; this one is chosen from each snapshot's own rows per GO id instead (a departure
    named in the landing, awaiting the author's word), and neither moves a statement.
    Under B7 (c) the written relation is not an input at instances 160 to 211 until the GPAD
    pilot (B13) has been read: :data:`NOT_YET_INPUTS` names it for the exports to refuse.
``with_from.parquet``
    Every non-empty with/from field as written, electronic rows included (B8).
``references.parquet``
    The reference as written of every key that is not ``IEA``, and of every ``IEA`` key whose
    electronic kind and with/from prefixes do not determine its reference at that snapshot
    (section 4.5's assumption, checked per snapshot by :mod:`.electronic_references`).
``interacting_taxa.parquet``
    The second taxon of a multi-organism row, as written.
``extensions.parquet`` with ``extension_sets.parquet``
    The canonical alternative sets of GAF column 16, read from the photo's companion, and
    each set's members as (relation, target prefix, target id), with the presence of the
    keys that hold the set.
``isoforms.parquet``
    GAF column 17 as written, from the companion.

Keyed by accession: ``entries.parquet`` (symbol, object name, synonyms, object type as each
snapshot's GAF writes them) and ``gaf_presence.parquet`` (the any-row set of the store's own
declared list: ``set`` bits when the accession is in the set chosen at the snapshot,
``any_row`` bits when the GAF holds a row of it). Every side row is held only where its key
(or, for an entry, its accession's membership) is (invariant 41).

The set's own check reads the release each accession was declared by, which the companion
writes beside it: the release AFTER the snapshot refuses the store, and so does a release the
store holds whose members do not name the accession by then. A declaring list may be longer
than the list the store is built from, so a release the store does not hold is ordinary and is
counted per snapshot rather than refused. An any-row file written before that column existed
is refused by name, and ``protea.core.cut_photo.declaring_release`` writes the column into it
from the photos' own members, without its GAF.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc

from protea.core.knowledge_presence.electronic_references import kept_references
from protea.core.knowledge_presence.keys import KEY_COLUMNS
from protea.core.knowledge_presence.reduce import KEY_SPILL_SCHEMA, KEYS_SCHEMA, presence_words

WORDS: Final[tuple[pa.Field, pa.Field]] = (
    pa.field("presence_low", pa.uint64()),
    pa.field("presence_high", pa.uint64()),
)
_KEY_FIELDS = [KEYS_SCHEMA.field(name) for name in KEY_COLUMNS]
#: The side fields held but not yet read as inputs: under B7 (c) the written relation stays
#: refused at instances 160 to 211 until the GPAD pilot (B13) is read. An export checks it.
NOT_YET_INPUTS: Final[tuple[str, ...]] = ("written_relation",)

#: The key spill of a store of format 2: the side values of every row beside its key.
KEY_SPILL_SCHEMA_SIDES: Final[pa.Schema] = pa.schema(
    [
        *KEY_SPILL_SCHEMA,
        ("relation_class", pa.uint8()),
        ("written_relation", pa.string()),
        ("with_from", pa.string()),
        ("interacting_taxon", pa.string()),
    ]
)

RELATIONS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        *_KEY_FIELDS,
        ("default_absent", pa.bool_()),
        ("relation_class", pa.uint8()),
        ("written_relation", pa.string()),
        *WORDS,
    ]
)
RELATION_DEFAULTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [("go_id", pa.int32()), ("written_relation", pa.string()), *WORDS]
)
#: The defaults a partition reads: one row per (snapshot, GO id) with a non-empty default.
DEFAULTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [("snapshot", pa.uint8()), ("go_id", pa.int32()), ("default_written", pa.string())]
)


def keyed_schema(value: str) -> pa.Schema:
    """A side table of one string value per key."""
    return pa.schema([*_KEY_FIELDS, (value, pa.string()), *WORDS])


#: The keyed tables of one string value: file name and value column.
KEYED_VALUES: Final[dict[str, str]] = {
    "with_from.parquet": "with_from",
    "references.parquet": "reference",
    "interacting_taxa.parquet": "interacting_taxon",
    "extensions.parquet": "extension_set",
    "isoforms.parquet": "isoform",
}
EXTENSION_SETS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("extension_set", pa.string()),
        ("member", pa.uint16()),
        ("relation", pa.string()),
        ("target_prefix", pa.string()),
        ("target_id", pa.string()),
        *WORDS,
    ]
)
ENTRY_FIELDS: Final[tuple[str, ...]] = ("symbol", "name", "synonyms", "object_type")
ENTRIES_SCHEMA: Final[pa.Schema] = pa.schema(
    [("accession", pa.string()), *((name, pa.string()) for name in ENTRY_FIELDS), *WORDS]
)
GAF_PRESENCE_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("accession", pa.string()),
        ("set_low", pa.uint64()),
        ("set_high", pa.uint64()),
        ("any_row_low", pa.uint64()),
        ("any_row_high", pa.uint64()),
    ]
)

#: The rows of the side spill, by what they carry: a companion's row extras (keyed), its
#: entries and its any-row set (by accession).
EXTENSION, ISOFORM, ENTRY, GAF_SET = 0, 1, 2, 3
SIDE_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        *_KEY_FIELDS,
        ("kind", pa.uint8()),
        ("value", pa.string()),
        ("flag", pa.bool_()),
        ("snapshot", pa.uint8()),
    ]
)
#: An entry's four fields travel as one value, joined by a tab (no GAF field holds one).
ENTRY_SEPARATOR: Final[str] = "\t"


def presence_of(table: pa.Table, columns: Sequence[str]) -> pa.Table:
    """One row per distinct ``columns`` with the presence words of its snapshots, sorted."""
    names = list(columns)
    distinct = table.select([*names, "snapshot"]).group_by([*names, "snapshot"]).aggregate([])
    low, high = presence_words(distinct.column("snapshot"))
    held = distinct.select(names).append_column("low", low).append_column("high", high)
    summed = held.group_by(names).aggregate([("low", "sum"), ("high", "sum")])
    summed = summed.rename_columns([*names, "presence_low", "presence_high"])
    return summed.sort_by([(name, "ascending") for name in names])


def per_snapshot(table: pa.Table, columns: Sequence[str]) -> Counter[int]:
    """The distinct ``columns`` per snapshot: the reduction's side of the reproduction check."""
    distinct = table.select([*columns, "snapshot"]).group_by([*columns, "snapshot"]).aggregate([])
    counted = distinct.group_by("snapshot").aggregate([("snapshot", "count")])
    return Counter(
        {int(row["snapshot"]): int(row["snapshot_count"]) for row in counted.to_pylist()}
    )


def words_outside(side: pa.Table, holder: pa.Table, columns: Sequence[str]) -> int:
    """The rows of ``side`` holding a bit that ``holder`` (one row per ``columns``) does not."""
    if side.num_rows == 0:
        return 0
    held = holder.select([*columns, "presence_low", "presence_high"]).rename_columns(
        [*columns, "holder_low", "holder_high"]
    )
    joined = side.select([*columns, "presence_low", "presence_high"]).join(
        held, list(columns), join_type="left outer"
    )
    zero = pa.scalar(0, pa.uint64())
    outside = pa.scalar(False)
    for word in ("low", "high"):
        mine = joined.column(f"presence_{word}")
        theirs = pc.fill_null(joined.column(f"holder_{word}"), zero)
        extra = pc.bit_wise_and(mine, pc.bit_wise_not(theirs))
        outside = pc.or_(outside, pc.not_equal(extra, zero))
    return int(pc.sum(pc.cast(outside, pa.int64())).as_py() or 0)


@dataclass
class SideReduction:
    """What one partition's side values reduce to."""

    tables: dict[str, pa.Table] = field(default_factory=dict)
    distinct: dict[str, Counter[int]] = field(default_factory=dict)
    outside: Counter[str] = field(default_factory=Counter)
    #: (snapshot ordinal, channel, classes before, classes after) -> keys.
    class_changes: Counter[tuple[int, int, int, int]] = field(default_factory=Counter)
    #: The distinct (extension set, snapshot) of the partition.
    extension_sets: pa.Table | None = None
    chosen_after: Counter[int] = field(default_factory=Counter)
    without_member_row: Counter[int] = field(default_factory=Counter)
    declared_by_a_release_not_held: Counter[int] = field(default_factory=Counter)


def _relations(spill: pa.Table, defaults: pa.Table, found: SideReduction) -> pa.Table:
    """``relations.parquet``'s rows of one partition (the module docstring), and their
    reproduction counts."""
    columns = [*KEY_COLUMNS, "channel", "snapshot", "relation_class", "written_relation"]
    pairs = spill.select(columns).group_by(columns).aggregate([])
    found.distinct["relations.parquet"] = per_snapshot(
        pairs, [*KEY_COLUMNS, "relation_class", "written_relation"]
    )
    pairs = pairs.join(defaults, ["snapshot", "go_id"], join_type="left outer")
    default = pc.fill_null(pairs.column("default_written"), "")
    is_default = pc.and_(
        pc.equal(pairs.column("relation_class"), pa.scalar(0, pa.uint8())),
        pc.equal(pairs.column("written_relation"), default),
    )
    exceptions = presence_of(
        pairs.filter(pc.invert(is_default)), [*KEY_COLUMNS, "relation_class", "written_relation"]
    )
    held = pairs.select([*KEY_COLUMNS, "snapshot"]).append_column("is_default", is_default)
    held = held.group_by([*KEY_COLUMNS, "snapshot"]).aggregate([("is_default", "any")])
    absent = presence_of(held.filter(pc.invert(held.column("is_default_any"))), KEY_COLUMNS)
    count = absent.num_rows
    absent = pa.table(
        {
            **{name: absent.column(name) for name in KEY_COLUMNS},
            "default_absent": pa.array([True] * count, pa.bool_()),
            "relation_class": pa.array([0] * count, pa.uint8()),
            "written_relation": pa.array([""] * count, pa.string()),
            "presence_low": absent.column("presence_low"),
            "presence_high": absent.column("presence_high"),
        }
    )
    exceptions = exceptions.append_column(
        "default_absent", pa.array([False] * exceptions.num_rows, pa.bool_())
    )
    both = pa.concat_tables(
        [
            exceptions.select(RELATIONS_SCHEMA.names).cast(RELATIONS_SCHEMA),
            absent.cast(RELATIONS_SCHEMA),
        ]
    )
    order = [*KEY_COLUMNS, "default_absent", "relation_class", "written_relation"]
    _class_changes(pairs, found)
    return both.sort_by([(name, "ascending") for name in order])


def _class_changes(pairs: pa.Table, found: SideReduction) -> None:
    """Per consecutive pair of snapshots and per channel, the keys present at both whose
    classes differ (the format seams of section 4.1; the split by aspect is the seam checks'
    of the observation model, section 6.3).

    Only a key whose class is not the same over its whole life can change: its class
    presence differs from its key presence. Those few are read one by one.
    """
    keyed = [*KEY_COLUMNS, "channel"]
    classes = presence_of(pairs, [*keyed, "relation_class"])
    life = presence_of(pairs, keyed).rename_columns([*keyed, "life_low", "life_high"])
    joined = classes.join(life, keyed, join_type="inner")
    differs = pc.or_(
        pc.not_equal(joined.column("presence_low"), joined.column("life_low")),
        pc.not_equal(joined.column("presence_high"), joined.column("life_high")),
    )
    moving = joined.filter(differs).select(keyed).group_by(keyed).aggregate([])
    if moving.num_rows == 0:
        return
    rows = joined.join(moving, keyed, join_type="inner").to_pylist()
    by_key: dict[tuple[tuple[object, ...], int], dict[str, int]] = {}
    for row in rows:
        key = (tuple(row[name] for name in KEY_COLUMNS), int(row["channel"]))
        held = by_key.setdefault(key, {"life": row["life_low"] | (row["life_high"] << 64)})
        held[str(row["relation_class"])] = row["presence_low"] | (row["presence_high"] << 64)
    for (_, channel), held in by_key.items():
        life = held.pop("life")
        masks = {
            ordinal: sum(1 << int(c) for c, bits in held.items() if (bits >> ordinal) & 1)
            for ordinal in range(life.bit_length())
            if (life >> ordinal) & 1
        }
        for ordinal, mask in masks.items():
            after = masks.get(ordinal + 1)
            if after is not None and after != mask:
                found.class_changes[(ordinal, channel, mask, after)] += 1


def _keyed(
    spill: pa.Table, value: str, keep: pa.Array | None, found: SideReduction, name: str
) -> pa.Table:
    rows = spill if keep is None else spill.filter(keep)
    rows = rows.filter(pc.not_equal(rows.column(value), ""))
    found.distinct[name] = per_snapshot(rows, [*KEY_COLUMNS, value])
    return presence_of(rows, [*KEY_COLUMNS, value]).cast(keyed_schema(value))


def reduce_key_sides(
    spill: pa.Table, keys: pa.Table, defaults: pa.Table, ambiguous: pa.Array, found: SideReduction
) -> None:
    """The keyed side tables of one partition's key spill (format 2); ``ambiguous`` names
    the (snapshot, kind, prefixes) whose ``IEA`` references are kept
    (:mod:`.electronic_references`)."""
    found.tables["relations.parquet"] = _relations(spill, defaults, found)
    found.tables["with_from.parquet"] = _keyed(spill, "with_from", None, found, "with_from.parquet")
    found.tables["references.parquet"] = _keyed(
        spill, "reference", kept_references(spill, ambiguous), found, "references.parquet"
    )
    found.tables["interacting_taxa.parquet"] = _keyed(
        spill, "interacting_taxon", None, found, "interacting_taxa.parquet"
    )
    for name in (
        "relations.parquet",
        "with_from.parquet",
        "references.parquet",
        "interacting_taxa.parquet",
    ):
        found.outside[name] += words_outside(found.tables[name], keys, KEY_COLUMNS)


def _of_kind(sides: pa.Table, kind: int) -> pa.Table:
    return sides.filter(pc.equal(sides.column("kind"), pa.scalar(kind, pa.uint8())))


def reduce_spilled_sides(
    sides: pa.Table,
    keys: pa.Table,
    members: pa.Table,
    releases: Sequence[int],
    found: SideReduction,
) -> None:
    """The side tables a partition's side spill holds: the companion's extensions, isoforms,
    entries and any-row set (format 2); ``releases`` are the store's own, in snapshot order."""
    for kind, name, value in (
        (EXTENSION, "extensions.parquet", "extension_set"),
        (ISOFORM, "isoforms.parquet", "isoform"),
    ):
        rows = _of_kind(sides, kind).rename_columns(
            [value if column == "value" else column for column in SIDE_SPILL_SCHEMA.names]
        )
        found.tables[name] = _keyed(rows, value, None, found, name)
        found.outside[name] += words_outside(found.tables[name], keys, KEY_COLUMNS)
        if kind == EXTENSION:
            sets = rows.select(["extension_set", "snapshot"])
            found.extension_sets = sets.group_by(["extension_set", "snapshot"]).aggregate([])
    membership = presence_of(members, ["accession"])
    entries = _of_kind(sides, ENTRY)
    found.distinct["entries.parquet"] = per_snapshot(entries, ["accession", "value"])
    reduced = presence_of(entries, ["accession", "value"])
    split = pc.split_pattern(reduced.column("value"), ENTRY_SEPARATOR)
    found.tables["entries.parquet"] = pa.table(
        {
            "accession": reduced.column("accession"),
            **{name: pc.list_element(split, index) for index, name in enumerate(ENTRY_FIELDS)},
            "presence_low": reduced.column("presence_low"),
            "presence_high": reduced.column("presence_high"),
        }
    ).cast(ENTRIES_SCHEMA)
    found.outside["entries.parquet"] += words_outside(reduced, membership, ["accession"])
    found.tables["gaf_presence.parquet"] = _gaf_presence(
        _of_kind(sides, GAF_SET), members, releases, found
    )


def _count_by_snapshot(
    snapshots: pa.ChunkedArray | pa.Array, kept: Any, found: Counter[int]
) -> None:
    """Each kept row counted against the snapshot it is held at."""
    mine = pc.filter(snapshots, kept)
    if not len(mine):
        return
    counted = pa.table({"snapshot": mine}).group_by("snapshot").aggregate([("snapshot", "count")])
    for ordinal, n in zip(
        counted.column("snapshot").to_pylist(),
        counted.column("snapshot_count").to_pylist(),
        strict=True,
    ):
        found[int(ordinal)] += int(n)


def _gaf_presence(
    rows: pa.Table, members: pa.Table, releases: Sequence[int], found: SideReduction
) -> pa.Table:
    """The any-row set and its rows; invariant 41's choice at the snapshot checked.

    An accession is in the set at ``s`` because ``s``'s own paired Swiss-Prot holds it, which
    the companion checked against the photo, or because a declared release put it there.
    ``flag`` is the any-row bit; ``value`` is ``paired`` or the release that declared it. The
    reduction counts three things, the first two of which refuse the store:

    - ``chosen_after``: a release AFTER the snapshot declared it, which the companion builds
      so that it cannot happen, so a count here means the set file is not the snapshot's;
    - ``without_member_row``: the declaring release is one this store holds, so the store's
      own members must name the accession at or before the snapshot, and do not;
    - ``declared_by_a_release_not_held``: the declaring release is one this store does not
      hold, which a declaring list longer than the store's list makes ordinary (the back
      extension). The store cannot check these against its own rows and records how many
      there are, release by release, rather than refusing them.
    """
    found.distinct["gaf_presence.parquet"] = per_snapshot(rows, ["accession"])
    chosen = presence_of(rows, ["accession"])
    seen = presence_of(rows.filter(rows.column("flag")), ["accession"]).rename_columns(
        ["accession", "any_row_low", "any_row_high"]
    )
    table = chosen.rename_columns(["accession", "set_low", "set_high"]).join(
        seen, "accession", join_type="left outer"
    )
    zero = pa.scalar(0, pa.uint64())
    table = pa.table(
        {
            "accession": table.column("accession"),
            "set_low": table.column("set_low"),
            "set_high": table.column("set_high"),
            "any_row_low": pc.fill_null(table.column("any_row_low"), zero),
            "any_row_high": pc.fill_null(table.column("any_row_high"), zero),
        }
    ).sort_by([("accession", "ascending")])
    unpaired = rows.filter(pc.not_equal(rows.column("value"), "paired")).select(
        ["accession", "snapshot", "value"]
    )
    held = pa.array(releases, pa.int32())
    declared = pc.cast(unpaired.column("value"), pa.int32())
    at = pc.take(held, pc.cast(unpaired.column("snapshot"), pa.int32()))
    after = pc.greater(declared, at)
    _count_by_snapshot(unpaired.column("snapshot"), after, found.chosen_after)
    ours = pc.and_(pc.is_in(declared, value_set=held), pc.invert(after))
    _count_by_snapshot(
        unpaired.column("snapshot"),
        pc.invert(pc.or_(ours, after)),
        found.declared_by_a_release_not_held,
    )
    first = members.group_by("accession").aggregate([("snapshot", "min")])
    mine = unpaired.filter(ours).select(["accession", "snapshot"])
    joined = mine.join(first, "accession", join_type="left outer")
    missing = pc.or_kleene(
        pc.is_null(joined.column("snapshot_min")),
        pc.greater(joined.column("snapshot_min"), joined.column("snapshot")),
    )
    _count_by_snapshot(joined.column("snapshot"), missing, found.without_member_row)
    return table.cast(GAF_PRESENCE_SCHEMA)


__all__ = [
    "DEFAULTS_SCHEMA",
    "ENTRIES_SCHEMA",
    "ENTRY",
    "ENTRY_FIELDS",
    "ENTRY_SEPARATOR",
    "EXTENSION",
    "EXTENSION_SETS_SCHEMA",
    "GAF_PRESENCE_SCHEMA",
    "GAF_SET",
    "ISOFORM",
    "KEYED_VALUES",
    "KEY_SPILL_SCHEMA_SIDES",
    "NOT_YET_INPUTS",
    "RELATIONS_SCHEMA",
    "RELATION_DEFAULTS_SCHEMA",
    "SIDE_SPILL_SCHEMA",
    "SideReduction",
    "keyed_schema",
    "per_snapshot",
    "presence_of",
    "reduce_key_sides",
    "reduce_spilled_sides",
    "words_outside",
]
