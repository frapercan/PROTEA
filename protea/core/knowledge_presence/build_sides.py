"""The passes a store of format 2 adds to a build (ontology and annotation history, section
4.4): the side values spilled beside the keys, the companions read, every partition's side
tables reduced and written, and the checks the manifest records.

``spill``
    Every photo row's key with its relation class, written relation, with/from and
    interacting taxon (:mod:`.side_values`), in its accession's partition; per snapshot, the
    rows per (GO id, relation class, written relation), from which each snapshot's default
    written relation per GO id is chosen (:data:`.side_tables.RELATION_DEFAULTS_SCHEMA`),
    and the ``IEA`` rows per (electronic kind, with/from prefixes, reference)
    (:mod:`.electronic_references`).
``companions``
    Each snapshot's companion verified and spilled (:mod:`.companions`): row extras, entries
    and the any-row set by accession partition; other objects and applied mappings by hash
    partitions sized from the companions' rows; the census and the applied mappings' sums
    per snapshot (invariant 36).
``reduce``
    Each accession partition's side tables (:mod:`.side_tables`), appended in partition
    order to files that are therefore sorted by key, its extension sets spilled by a hash of
    their text; each hash partition's other objects, applied mappings and extension sets,
    appended in partition order, which is the order of (hash, key) whatever the count.
``checks``
    Every side row within its key's presence (invariant 41), every side file decoded per
    snapshot equal to the reduction's distinct values (invariant 1 extended), no any-row set
    chosen after its snapshot (invariant 41), the applied mappings against the census (36),
    and the relation classes per channel across every consecutive pair of snapshots
    (invariant 40's seam report).

Memory holds one partition at a time and the per-snapshot counts; nothing grows with the
keys. Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.cut_photo.channels import CHANNELS
from protea.core.cut_photo.companion_tables import APPLIED_KEY
from protea.core.knowledge_presence import spill
from protea.core.knowledge_presence.companions import (
    APPLIED_COUNTS_SCHEMA,
    APPLIED_SPILL_SCHEMA,
    CENSUS_SCHEMA,
    OTHER_KEY,
    OTHER_SPILL_SCHEMA,
    Companion,
    CompanionSpills,
    companion_rows,
    hash_partition,
    hashed_partitions,
    key_hashes,
    spill_companion,
)
from protea.core.knowledge_presence.electronic_references import ElectronicReferences
from protea.core.knowledge_presence.keys import ROW_COLUMNS, key_table
from protea.core.knowledge_presence.side_tables import (
    DEFAULTS_SCHEMA,
    ENTRIES_SCHEMA,
    EXTENSION_SETS_SCHEMA,
    GAF_PRESENCE_SCHEMA,
    KEY_SPILL_SCHEMA_SIDES,
    KEYED_VALUES,
    RELATION_DEFAULTS_SCHEMA,
    RELATIONS_SCHEMA,
    SIDE_SPILL_SCHEMA,
    WORDS,
    SideReduction,
    keyed_schema,
    per_snapshot,
    presence_of,
    reduce_key_sides,
    reduce_spilled_sides,
)
from protea.core.knowledge_presence.side_values import (
    RELATION_CLASSES,
    extension_members,
    interacting_taxa,
    relations,
)
from protea.core.knowledge_presence.snapshots import Snapshot

#: Rows read from a photo at a time (as the key spill reads them).
BATCH_ROWS = 2_000_000

OTHER_OBJECTS_SCHEMA = pa.schema([*(OTHER_SPILL_SCHEMA.field(n) for n in OTHER_KEY), *WORDS])
APPLIED_MAPPINGS_SCHEMA = pa.schema(
    [*(pa.field(name, pa.string()) for name in APPLIED_KEY), *WORDS]
)
#: Each accession partition's distinct (extension set, snapshot), spilled by a hash of the set.
EXTENSION_SPILL_SCHEMA = pa.schema(
    [("extension_set", pa.string()), ("snapshot", pa.uint8()), ("key_hash", pa.uint32())]
)
#: The schema each side file is written with (the view writes its files with the same).
SIDE_SCHEMAS: dict[str, pa.Schema] = {
    "relations.parquet": RELATIONS_SCHEMA,
    "relation_defaults.parquet": RELATION_DEFAULTS_SCHEMA,
    **{name: keyed_schema(value) for name, value in KEYED_VALUES.items()},
    "extension_sets.parquet": EXTENSION_SETS_SCHEMA,
    "entries.parquet": ENTRIES_SCHEMA,
    "gaf_presence.parquet": GAF_PRESENCE_SCHEMA,
    "other_objects.parquet": OTHER_OBJECTS_SCHEMA,
    "applied_mappings.parquet": APPLIED_MAPPINGS_SCHEMA,
    "applied_mapping_counts.parquet": APPLIED_COUNTS_SCHEMA,
    "census.parquet": CENSUS_SCHEMA,
}
#: The side files written partition by partition, by accession.
_BY_ACCESSION = (
    "relations.parquet",
    "with_from.parquet",
    "references.parquet",
    "interacting_taxa.parquet",
    "extensions.parquet",
    "isoforms.parquet",
    "entries.parquet",
    "gaf_presence.parquet",
)


@dataclass
class RelationCounts:
    """Per snapshot, the rows per relation, and each snapshot's default per GO id."""

    rows: list[dict[str, int]] = field(default_factory=list)
    defaults: dict[tuple[int, str], int] = field(default_factory=dict)
    lookup: list[pa.Table] = field(default_factory=list)

    def add(self, ordinal: int, counted: pa.Table) -> None:
        """One snapshot's (go_id, relation_class, written_relation, rows)."""
        by_relation: Counter[str] = Counter()
        best: dict[int, tuple[int, str]] = {}
        for row in counted.to_pylist():
            name = f"{RELATION_CLASSES[row['relation_class']]}:{row['written_relation']}"
            by_relation[name] += int(row["rows"])
            if row["relation_class"] != 0:
                continue
            go_id, written, rows = int(row["go_id"]), str(row["written_relation"]), int(row["rows"])
            held = best.get(go_id)
            if held is None or (-rows, written) < (-held[0], held[1]):
                best[go_id] = (rows, written)
        self.rows.append(dict(sorted(by_relation.items())))
        chosen = sorted((go_id, written) for go_id, (_, written) in best.items() if written)
        for go_id, written in chosen:
            self.defaults[(go_id, written)] = self.defaults.get((go_id, written), 0) | (
                1 << ordinal
            )
        self.lookup.append(
            pa.table(
                {
                    "snapshot": pa.array([ordinal] * len(chosen), pa.uint8()),
                    "go_id": pa.array([g for g, _ in chosen], pa.int32()),
                    "default_written": pa.array([w for _, w in chosen], pa.string()),
                },
                schema=DEFAULTS_SCHEMA,
            )
        )

    def defaults_table(self) -> pa.Table:
        """``relation_defaults.parquet``: each GO id's default with its presence."""
        ordered = sorted(self.defaults.items())
        bits = [b for _, b in ordered]
        return pa.table(
            {
                "go_id": pa.array([g for (g, _), _ in ordered], pa.int32()),
                "written_relation": pa.array([w for (_, w), _ in ordered], pa.string()),
                "presence_low": pa.array([b & ((1 << 64) - 1) for b in bits], pa.uint64()),
                "presence_high": pa.array([b >> 64 for b in bits], pa.uint64()),
            },
            schema=RELATION_DEFAULTS_SCHEMA,
        )

    def lookup_table(self) -> pa.Table:
        return pa.concat_tables(self.lookup) if self.lookup else DEFAULTS_SCHEMA.empty_table()


def spill_keys_with_sides(
    snapshots: Sequence[Snapshot], canonical: dict[str, str], bounds: list[str], out: spill.Spill
) -> tuple[RelationCounts, ElectronicReferences]:
    """Every photo row as its key and side values, in its accession's partition."""
    counts = RelationCounts()
    electronic = ElectronicReferences()
    for snapshot in snapshots:
        partial: list[pa.Table] = []
        rows = pq.ParquetFile(snapshot.photo / "rows.parquet")
        for batch in rows.iter_batches(BATCH_ROWS, columns=list(ROW_COLUMNS)):
            keys = key_table(batch, canonical)
            relation_class, written = relations(batch.column("qualifier"))
            keys = keys.append_column(
                "snapshot", pa.array([snapshot.ordinal] * keys.num_rows, pa.uint8())
            )
            keys = keys.append_column("relation_class", relation_class)
            keys = keys.append_column("written_relation", written)
            keys = keys.append_column("with_from", pc.fill_null(batch.column("with_from"), ""))
            keys = keys.append_column("interacting_taxon", interacting_taxa(batch.column("taxon")))
            out.append(keys, spill.partition_of(keys.column("accession"), bounds))
            electronic.add(snapshot.ordinal, keys)
            partial.append(
                keys.select(["go_id", "relation_class", "written_relation"])
                .group_by(["go_id", "relation_class", "written_relation"])
                .aggregate([("go_id", "count")])
                .rename_columns(["go_id", "relation_class", "written_relation", "rows"])
            )
        summed = (
            pa.concat_tables(partial)
            .group_by(["go_id", "relation_class", "written_relation"])
            .aggregate([("rows", "sum")])
            .rename_columns(["go_id", "relation_class", "written_relation", "rows"])
            if partial
            else pa.table({"go_id": [], "relation_class": [], "written_relation": [], "rows": []})
        )
        counts.add(snapshot.ordinal, summed)
    return counts, electronic


@dataclass(frozen=True)
class HashedCounts:
    """The partitions of the hashed spills, sized from the companions' rows (the extension
    sets from the row extras, at most one set per extra and snapshot in most rows)."""

    others: int
    applied: int
    sets: int

    @classmethod
    def of(cls, companions: Sequence[Companion], rows_per_partition: int) -> HashedCounts:
        held = list(companions)
        return cls(
            *(
                hashed_partitions(companion_rows(held, name), rows_per_partition)
                for name in (
                    "other_objects_rows.parquet",
                    "applied_mappings.parquet",
                    "row_extras.parquet",
                )
            )
        )

    def files(self) -> int:
        return self.others + self.applied + self.sets


@dataclass
class SideTotals:
    """What every partition adds to the manifest of a store of format 2."""

    distinct: dict[str, Counter[int]] = field(default_factory=dict)
    outside: Counter[str] = field(default_factory=Counter)
    class_changes: Counter[tuple[int, int, int, int]] = field(default_factory=Counter)
    chosen_after: Counter[int] = field(default_factory=Counter)
    without_member_row: Counter[int] = field(default_factory=Counter)
    declared_by_a_release_not_held: Counter[int] = field(default_factory=Counter)
    census: list[pa.Table] = field(default_factory=list)
    mapping_census: list[dict[str, Any]] = field(default_factory=list)
    relations: RelationCounts = field(default_factory=RelationCounts)
    electronic: ElectronicReferences = field(default_factory=ElectronicReferences)

    def add(self, found: SideReduction) -> None:
        for name, counted in found.distinct.items():
            self.distinct.setdefault(name, Counter()).update(counted)
        self.outside.update(found.outside)
        self.class_changes.update(found.class_changes)
        self.chosen_after.update(found.chosen_after)
        self.without_member_row.update(found.without_member_row)
        self.declared_by_a_release_not_held.update(found.declared_by_a_release_not_held)


class SideWriter:
    """The side files of one build, written partition by partition."""

    def __init__(
        self,
        folder: Path,
        work: Path,
        partitions: int,
        hashed: HashedCounts,
        releases: Sequence[int] = (),
    ) -> None:
        self.folder = folder
        self.releases = tuple(releases)
        self.totals = SideTotals()
        self.spills = CompanionSpills(
            sides=spill.Spill(work, "sides", SIDE_SPILL_SCHEMA, partitions),
            others=spill.Spill(work, "others", OTHER_SPILL_SCHEMA, hashed.others),
            applied=spill.Spill(work, "applied", APPLIED_SPILL_SCHEMA, hashed.applied),
        )
        self.sets = spill.Spill(work, "extension-sets", EXTENSION_SPILL_SCHEMA, hashed.sets)
        self._writers = {
            name: spill.RowGroups(folder / name, SIDE_SCHEMAS[name]) for name in _BY_ACCESSION
        }
        self._defaults: pa.Table | None = None
        self._ambiguous: pa.Array | None = None

    def spill(
        self,
        snapshots: Sequence[Snapshot],
        companions: Sequence[Companion],
        canonical: dict[str, str],
        bounds: list[str],
        keys: spill.Spill,
    ) -> None:
        """Every photo row with its side values into ``keys``, then every companion."""
        found = spill_keys_with_sides(snapshots, canonical, bounds, keys)
        self.totals.relations, self.totals.electronic = found
        self.spill_companions(snapshots, companions, canonical, bounds)

    def spill_companions(
        self,
        snapshots: Sequence[Snapshot],
        companions: Sequence[Companion],
        canonical: dict[str, str],
        bounds: list[str],
    ) -> None:
        for snapshot, companion in zip(snapshots, companions, strict=True):
            census, record = spill_companion(snapshot, companion, canonical, bounds, self.spills)
            self.totals.census.append(census)
            self.totals.mapping_census.append(record)
        for written in self.spills.all():
            written.close()

    def partition(
        self, index: int, keys_spill: pa.Table, keys: pa.Table, members: pa.Table
    ) -> None:
        """One accession partition's side tables; its extension sets into their spill."""
        if self._defaults is None or self._ambiguous is None:
            self._defaults = self.totals.relations.lookup_table()
            self._ambiguous = self.totals.electronic.ambiguous_probe()
        found = SideReduction()
        reduce_key_sides(keys_spill, keys, self._defaults, self._ambiguous, found)
        reduce_spilled_sides(self.spills.sides.read(index), keys, members, self.releases, found)
        for name in _BY_ACCESSION:
            self._writers[name].write(found.tables[name])
        self.totals.add(found)
        sets = found.extension_sets
        if sets is not None and sets.num_rows:
            sets = sets.append_column("key_hash", key_hashes([sets.column("extension_set")]))
            self.sets.append(sets, hash_partition(sets.column("key_hash"), len(self.sets.paths)))

    def finish(self) -> None:
        """The hash partitions and the whole-store files; every spill removed."""
        try:
            for writer in self._writers.values():
                writer.close()
            self.sets.close()
            self._hashed()
            self._whole()
        finally:
            self.remove_spills()

    def remove_spills(self) -> None:
        for written in (*self.spills.all(), self.sets):
            written.remove()

    def _hashed(self) -> None:
        """Other objects, applied mappings and their counts, in (hash, key) order."""
        others = spill.RowGroups(self.folder / "other_objects.parquet", OTHER_OBJECTS_SCHEMA)
        applied = spill.RowGroups(self.folder / "applied_mappings.parquet", APPLIED_MAPPINGS_SCHEMA)
        counts = spill.RowGroups(
            self.folder / "applied_mapping_counts.parquet", APPLIED_COUNTS_SCHEMA
        )
        distinct: dict[str, Counter[int]] = {
            "other_objects.parquet": Counter(),
            "applied_mappings.parquet": Counter(),
        }
        hashed = ["key_hash"]
        for index in range(len(self.spills.others.paths)):
            rows = self.spills.others.read(index)
            distinct["other_objects.parquet"].update(per_snapshot(rows, list(OTHER_KEY)))
            others.write(presence_of(rows, [*hashed, *OTHER_KEY]).drop_columns(hashed))
        for index in range(len(self.spills.applied.paths)):
            mapped = self.spills.applied.read(index)
            distinct["applied_mappings.parquet"].update(per_snapshot(mapped, list(APPLIED_KEY)))
            applied.write(presence_of(mapped, [*hashed, *APPLIED_KEY]).drop_columns(hashed))
            order = [(name, "ascending") for name in (*hashed, *APPLIED_KEY, "snapshot")]
            counts.write(mapped.sort_by(order).drop_columns(hashed))
        for writer in (others, applied, counts):
            writer.close()
        for name, counted in distinct.items():
            self.totals.distinct[name] = counted

    def _whole(self) -> None:
        defaults = spill.RowGroups(
            self.folder / "relation_defaults.parquet", RELATION_DEFAULTS_SCHEMA
        )
        defaults.write(self.totals.relations.defaults_table())
        defaults.close()
        sets = spill.RowGroups(self.folder / "extension_sets.parquet", EXTENSION_SETS_SCHEMA)
        for index in range(len(self.sets.paths)):
            reduced = presence_of(self.sets.read(index), ["key_hash", "extension_set"])
            sets.write(_set_members(reduced))
        sets.close()
        census = spill.RowGroups(self.folder / "census.parquet", CENSUS_SCHEMA)
        for table in self.totals.census:
            census.write(table)
        census.close()


def _set_members(reduced: pa.Table) -> pa.Table:
    """``extension_sets.parquet``'s rows of one hash partition: each set's members decoded,
    with the set's presence."""
    rows: dict[str, list[Any]] = {name: [] for name in EXTENSION_SETS_SCHEMA.names}
    for row in reduced.to_pylist():
        text = row["extension_set"]
        for member, (relation, prefix, identifier) in enumerate(extension_members(text)):
            for name, value in zip(
                EXTENSION_SETS_SCHEMA.names,
                (
                    text,
                    member,
                    relation,
                    prefix,
                    identifier,
                    row["presence_low"],
                    row["presence_high"],
                ),
                strict=True,
            ):
                rows[name].append(value)
    return pa.table(rows, schema=EXTENSION_SETS_SCHEMA)


_ZERO = pa.scalar(0, pa.uint64())
_WORDS = ("presence_low", "presence_high")


def _held(table: pa.Table | pa.RecordBatch, ordinal: int, words: tuple[str, str]) -> pa.Array:
    word = table.column(words[0] if ordinal < 64 else words[1])
    return pc.not_equal(pc.bit_wise_and(word, pa.scalar(1 << (ordinal % 64), pa.uint64())), _ZERO)


def _count(held: pa.Array) -> int:
    return int(pc.sum(pc.cast(held, pa.int64())).as_py() or 0)


def _bit_counts(
    path: Path, ordinals: int, words: tuple[str, str] = _WORDS, flag: bool | None = None
) -> Counter[int]:
    """Rows of a file holding each snapshot's bit, read in batches; only the rows whose
    ``default_absent`` is ``flag`` when one is given (``relations.parquet``)."""
    found: Counter[int] = Counter()
    columns = [*words, *(["default_absent"] if flag is not None else [])]
    for batch in pq.ParquetFile(path).iter_batches(BATCH_ROWS, columns=columns):
        table = pa.Table.from_batches([batch])
        if flag is not None:
            kept = table.column("default_absent")
            table = table.filter(kept if flag else pc.invert(kept))
        for ordinal in range(ordinals):
            found[ordinal] += _count(_held(table, ordinal, words))
    return found


def _relation_counts(folder: Path, ordinals: int) -> tuple[Counter[int], Counter[int]]:
    """Per snapshot, the relation pairs the files decode to (the stored pairs, plus each
    present key's default pair unless its ``default_absent`` bit is set), and the keys present
    at it and at the next snapshot."""
    keys: Counter[int] = Counter()
    both: Counter[int] = Counter()
    for batch in pq.ParquetFile(folder / "keys.parquet").iter_batches(
        BATCH_ROWS, columns=list(_WORDS)
    ):
        previous = None
        for ordinal in range(ordinals):
            held = _held(batch, ordinal, _WORDS)
            keys[ordinal] += _count(held)
            if previous is not None:
                both[ordinal - 1] += _count(pc.and_(previous, held))
            previous = held
    stored = _bit_counts(folder / "relations.parquet", ordinals, flag=False)
    absent = _bit_counts(folder / "relations.parquet", ordinals, flag=True)
    decoded = Counter({o: stored[o] + keys[o] - absent[o] for o in range(ordinals)})
    return decoded, both


def side_checks(folder: Path, snapshots: Sequence[Snapshot], totals: SideTotals) -> dict[str, Any]:
    """The manifest's parts of a store of format 2 and its refusals."""
    count = len(snapshots)
    decoded: dict[str, Counter[int]] = {}
    both: Counter[int] = Counter()
    for name in totals.distinct:
        if name == "relations.parquet":
            decoded[name], both = _relation_counts(folder, count)
        elif name == "gaf_presence.parquet":
            decoded[name] = _bit_counts(folder / name, count, ("set_low", "set_high"))
        else:
            decoded[name] = _bit_counts(folder / name, count)
    differ = [
        {"file": name, "release": s.release}
        for name in sorted(decoded)
        for s in snapshots
        if decoded[name][s.ordinal] != totals.distinct[name][s.ordinal]
    ]
    release = [s.release for s in snapshots]
    seams = []
    for ordinal in range(count - 1):
        changes: dict[str, dict[str, int]] = {}
        for (o, channel, a, b), n in sorted(totals.class_changes.items()):
            if o == ordinal:
                changes.setdefault(CHANNELS[channel], {})[f"{_classes(a)}->{_classes(b)}"] = n
        seams.append(
            {
                "from": release[ordinal],
                "to": release[ordinal + 1],
                "keys_at_both": both[ordinal],
                "class_changes": changes,
            }
        )
    records = [
        {
            "relation_rows": totals.relations.rows[s.ordinal],
            "electronic_references": totals.electronic.record(s.ordinal),
            "applied_mappings_census": totals.mapping_census[s.ordinal],
            "set_declared_by_a_release_not_held": totals.declared_by_a_release_not_held[s.ordinal],
            "side_rows": {name: decoded[name][s.ordinal] for name in sorted(decoded)},
        }
        for s in snapshots
    ]
    return {
        "records": records,
        "relation_seams": seams,
        "electronic_references_kept": totals.electronic.kept(release),
        "refusals": _side_refusals(totals, release, differ),
    }


def _by_release(counted: Counter[int], release: Sequence[int]) -> dict[str, int]:
    """A count per snapshot ordinal, named by its release, with the empty ones left out."""
    return {str(release[o]): n for o, n in sorted(counted.items()) if n}


def _side_refusals(
    totals: SideTotals, release: Sequence[int], differ: list[dict[str, Any]]
) -> dict[str, Any]:
    """What refuses a store of format 2 over its side tables (invariants 36, 40, 41)."""
    return {
        "side_rows_outside_their_keys": {n: c for n, c in sorted(totals.outside.items()) if c},
        "side_tables_not_reproduced": differ,
        "gaf_presence_chosen_after_its_snapshot": _by_release(totals.chosen_after, release),
        "gaf_presence_without_its_member_row": _by_release(totals.without_member_row, release),
        "applied_mappings_disagree_with_the_census": [
            release[i] for i, record in enumerate(totals.mapping_census) if not record["agrees"]
        ],
    }


def _classes(mask: int) -> str:
    return "+".join(name for index, name in enumerate(RELATION_CLASSES) if mask >> index & 1)


__all__ = [
    "APPLIED_COUNTS_SCHEMA",
    "APPLIED_MAPPINGS_SCHEMA",
    "EXTENSION_SPILL_SCHEMA",
    "OTHER_OBJECTS_SCHEMA",
    "SIDE_SCHEMAS",
    "KEY_SPILL_SCHEMA_SIDES",
    "HashedCounts",
    "RelationCounts",
    "SideTotals",
    "SideWriter",
    "side_checks",
    "spill_keys_with_sides",
]
