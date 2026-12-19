"""A snapshot's photo companion, verified and read into a store of format 2 (ontology and
annotation history, sections 4.3 and 4.4; decisions B2 (a) and B8).

The companion (:mod:`protea.core.cut_photo.companion`) holds what the photo drops, read
from the same GAF. A store reads it only after it verifies (:func:`verified_companion`):
its manifest names the snapshot's GAF sha256 and photo manifest, its own checks passed
(the row identities equal the photo's, invariant 38; the census counts every line, 39),
and every file hashes as recorded; the any-row record is of the store's own declared list
(invariant 41: a store reads only its own list's files) and of the same GAF.

What each companion file becomes, never reading a date (invariant 42; the date column of
``other_objects_rows.parquet`` is not read):

- ``row_extras.parquet``: each row identity keyed as a photo row is (:func:`.keys.
  key_columns`), its extension's alternative sets and its isoform into the side spill;
- ``entries.parquet`` and ``gaf_presence.<list>.parquet``: per accession, into the side
  spill (an any-row row marked ``paired`` when its accession is in the snapshot's paired
  Swiss-Prot, checked against the photo's ``sequences.parquet``);
- ``other_objects_rows.parquet``: the key of every row of another database (database,
  object id, GO id and code as written, ``NOT``, relation class, assigner after the
  aliases), into a spill partitioned by a hash of the object;
- ``applied_mappings.parquet``: into a spill partitioned by a hash of the mapping, and
  summed per code against the census's lines and with/from items (invariant 36,
  :func:`mapping_census`);
- ``census.parquet``: kept whole, per snapshot.

The hashed spills order their rows by (the crc32 of the key, the key), and each partition
holds a contiguous range of that hash (:func:`hash_partition`), so the files they write are
in one global order whatever the partition count. The count is therefore sized from the
companions' own row counts (:func:`hashed_partitions`), as the accession partitions are
sized from the survey's weights, and a store and its views stay byte-identical (invariant
7): one partition's rows, not the snapshot count, bound the memory.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import json
import zlib
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.cut_photo.companion_records import MANIFEST as COMPANION_MANIFEST
from protea.core.cut_photo.companion_records import presence_file, presence_record
from protea.core.cut_photo.companion_tables import APPLIED_KEY, MAPPING_CODES
from protea.core.knowledge_presence import spill
from protea.core.knowledge_presence.keys import (
    KEY_COLUMNS,
    as_array,
    canonical_assigners,
    key_columns,
)
from protea.core.knowledge_presence.manifest import file_sha256
from protea.core.knowledge_presence.side_tables import (
    ENTRY,
    ENTRY_FIELDS,
    ENTRY_SEPARATOR,
    EXTENSION,
    GAF_SET,
    ISOFORM,
    SIDE_SPILL_SCHEMA,
)
from protea.core.knowledge_presence.side_values import extension_sets, relations
from protea.core.knowledge_presence.snapshots import Snapshot, StoreRefused

#: The companion files a store reads, each checked against the companion's manifest.
COMPANION_FILES: Final[tuple[str, ...]] = (
    "entries.parquet",
    "row_extras.parquet",
    "other_objects_rows.parquet",
    "census.parquet",
    "applied_mappings.parquet",
)
#: Rows read from a companion file at a time.
BATCH_ROWS: Final[int] = 1_000_000
#: The key of a row of another database, in the order ``other_objects.parquet`` is sorted by.
OTHER_KEY: Final[tuple[str, ...]] = (
    "database",
    "object_id",
    "go_id",
    "code",
    "negated",
    "relation_class",
    "assigner",
)
OTHER_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("database", pa.string()),
        ("object_id", pa.string()),
        ("go_id", pa.string()),
        ("code", pa.string()),
        ("negated", pa.bool_()),
        ("relation_class", pa.uint8()),
        ("assigner", pa.string()),
        ("snapshot", pa.uint8()),
        ("key_hash", pa.uint32()),
    ]
)
#: The rows and runs of every applied mapping per snapshot (``applied_mapping_counts.parquet``).
APPLIED_COUNTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        *((name, pa.string()) for name in APPLIED_KEY),
        ("snapshot", pa.uint8()),
        ("rows", pa.int64()),
        ("runs", pa.int64()),
    ]
)
APPLIED_SPILL_SCHEMA: Final[pa.Schema] = pa.schema(
    [*APPLIED_COUNTS_SCHEMA, ("key_hash", pa.uint32())]
)
CENSUS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("snapshot", pa.uint8()),
        ("table", pa.string()),
        *((f"key_{index}", pa.string()) for index in range(1, 5)),
        ("rows", pa.int64()),
    ]
)


@dataclass(frozen=True)
class Companion:
    """One snapshot's companion, verified: where it is and what its records hash to."""

    folder: Path
    record: dict[str, Any]
    companion_sha256: str
    presence_sha256: str
    presence_list: str

    def source(self) -> dict[str, Any]:
        """What the manifest's sources record of it (invariant 4 hashes them into the id)."""
        return {
            "companion_sha256": self.companion_sha256,
            "gaf_presence_sha256": self.presence_sha256,
            "companion_files": dict(sorted(self.record["files"].items())),
            "gaf_presence_file": file_sha256(self.folder / presence_file(self.presence_list)),
        }


def _record(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise StoreRefused(f"{path} does not exist")
    found: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return found


def verified_companion(snapshot: Snapshot, presence_list: str) -> Companion:
    """The companion of ``snapshot``, refused unless it is the one of its GAF and photo and
    every file and check holds (the module docstring)."""
    folder = snapshot.companion
    if folder is None:
        raise StoreRefused(f"snapshot {snapshot.release} names no companion")
    record = _record(folder / COMPANION_MANIFEST)
    where = f"the companion of {snapshot.release} ({folder})"
    if record.get("gaf_sha256") != snapshot.gaf_sha256:
        raise StoreRefused(f"{where} read the GAF {record.get('gaf_sha256')}")
    if record.get("photo", {}).get("manifest_sha256") != snapshot.photo_manifest_sha256:
        raise StoreRefused(f"{where} was written beside another photo")
    if not record.get("alignment", {}).get("equal"):
        raise StoreRefused(f"{where}: its row identities are not the photo's (invariant 38)")
    census = record.get("census", {})
    if not (
        census.get("every_table_sums_to_the_data_lines")
        and census.get("member_rows_equal_the_photo_rows")
    ):
        raise StoreRefused(f"{where}: its census does not count every line (invariant 39)")
    items = census.get("with_from_items_by_mapping_code")
    if not isinstance(items, dict) or sorted(items) != sorted(MAPPING_CODES):
        raise StoreRefused(
            f"{where}: its census does not count the with/from items of each mapping code "
            "(invariant 36 sums the applied mappings to them); a companion written before "
            "that count is rewritten from its GAF"
        )
    files = record.get("files", {})
    if sorted(files) != sorted(COMPANION_FILES):
        raise StoreRefused(f"{where} records the files {sorted(files)}")
    presence = _record(folder / presence_record(presence_list))
    if presence.get("gaf_sha256") != snapshot.gaf_sha256 or presence.get("list") != presence_list:
        raise StoreRefused(
            f"{where}: its any-row record is of list {presence.get('list')!r} and GAF "
            f"{presence.get('gaf_sha256')}, not of list {presence_list!r} and this GAF"
        )
    for name, recorded in {**files, **presence.get("files", {})}.items():
        if not (folder / name).is_file() or file_sha256(folder / name) != recorded:
            raise StoreRefused(f"{where}: {name} does not hash as its record says")
    return Companion(
        folder=folder,
        record=record,
        companion_sha256=file_sha256(folder / COMPANION_MANIFEST),
        presence_sha256=file_sha256(folder / presence_record(presence_list)),
        presence_list=presence_list,
    )


def _ordinal(snapshot: Snapshot, rows: int) -> pa.Array:
    return pa.array([snapshot.ordinal] * rows, pa.uint8())


def _side_rows(
    keys: Mapping[str, pa.Array],
    kind: int,
    value: pa.Array,
    flag: pa.Array | None,
    snapshot: Snapshot,
) -> pa.Table:
    rows = len(value)
    nulls = {f.name: pa.nulls(rows, f.type) for f in SIDE_SPILL_SCHEMA if f.name in KEY_COLUMNS}
    return pa.table(
        {
            **{name: keys.get(name, nulls[name]) for name in KEY_COLUMNS},
            "kind": pa.array([kind] * rows, pa.uint8()),
            "value": value,
            "flag": flag if flag is not None else pa.array([False] * rows, pa.bool_()),
            "snapshot": _ordinal(snapshot, rows),
        },
        schema=SIDE_SPILL_SCHEMA,
    )


def _extras(
    path: Path,
    snapshot: Snapshot,
    canonical: Mapping[str, str],
    bounds: list[str],
    out: spill.Spill,
) -> None:
    """Each row extra's key, with each alternative extension set and its isoform."""
    for batch in pq.ParquetFile(path).iter_batches(BATCH_ROWS):
        keys = key_columns(batch, canonical)
        extension = as_array(batch.column("extension")).to_pylist()
        index: list[int] = []
        sets: list[str] = []
        for row, text in enumerate(extension):
            for found in extension_sets(text or ""):
                index.append(row)
                sets.append(found)
        taken = pa.array(index, pa.int64())
        pieces = [
            _side_rows(
                {n: pc.take(a, taken) for n, a in keys.items()},
                EXTENSION,
                pa.array(sets, pa.string()),
                None,
                snapshot,
            ),
            _side_rows(
                keys, ISOFORM, pc.fill_null(as_array(batch.column("isoform")), ""), None, snapshot
            ),
        ]
        for table in pieces:
            out.append(table, spill.partition_of(table.column("accession"), bounds))


def _entries(path: Path, snapshot: Snapshot, bounds: list[str], out: spill.Spill) -> None:
    for batch in pq.ParquetFile(path).iter_batches(BATCH_ROWS):
        fields = [pc.fill_null(as_array(batch.column(n)), "") for n in ENTRY_FIELDS]
        value = pc.binary_join_element_wise(*fields, ENTRY_SEPARATOR)
        accession = as_array(batch.column("accession"))
        table = _side_rows({"accession": accession}, ENTRY, value, None, snapshot)
        out.append(table, spill.partition_of(accession, bounds))


def _gaf_presence(path: Path, snapshot: Snapshot, bounds: list[str], out: spill.Spill) -> None:
    """The any-row set of the snapshot, ``paired`` checked against the photo's Swiss-Prot.

    Every row travels with what justifies it in ``value``: ``paired`` when the snapshot's
    own Swiss-Prot holds the accession, and otherwise the release that declared it, written
    as a decimal, so the reduction can check the set against the store's own snapshots
    (:func:`protea.core.knowledge_presence.side_tables._gaf_presence`).
    """
    paired = pq.read_table(snapshot.photo / "sequences.parquet", columns=["accession"])
    in_release = paired.column("accession")
    file = pq.ParquetFile(path)
    if "declared_by" not in file.schema_arrow.names:
        raise StoreRefused(
            f"the any-row file of {snapshot.release} names no release beside its accessions: "
            "it was written before the set recorded what declared it. The column needs no "
            "GAF, so run protea.core.cut_photo.declaring_release over the list, which takes "
            "it from the photos' own members"
        )
    for batch in file.iter_batches(BATCH_ROWS):
        accession = as_array(batch.column("accession"))
        claimed = as_array(batch.column("paired_swissprot"))
        held = pc.is_in(accession, value_set=in_release)
        if not pc.all(pc.equal(claimed, held)).as_py():
            raise StoreRefused(
                f"the any-row file of {snapshot.release} marks accessions paired that its "
                "photo's Swiss-Prot does not hold, or the reverse"
            )
        declared = pc.cast(as_array(batch.column("declared_by")), pa.string())
        value = pc.if_else(held, "paired", declared)
        table = _side_rows(
            {"accession": accession}, GAF_SET, value, as_array(batch.column("any_row")), snapshot
        )
        out.append(table, spill.partition_of(accession, bounds))


def key_hashes(columns: list[pa.Array] | list[pa.ChunkedArray]) -> pa.Array:
    """The crc32 (uint32) of every row's key columns joined by a tab, one per distinct key."""
    joined = pc.binary_join_element_wise(*[pc.cast(c, pa.string()) for c in columns], "\t")
    encoded = pc.dictionary_encode(as_array(joined))
    found = [
        zlib.crc32(value.encode("utf-8", "surrogatepass"))
        for value in encoded.dictionary.to_pylist()
    ]
    return pc.take(pa.array(found, pa.uint32()), encoded.indices)


def hash_partition(hashes: pa.Array | pa.ChunkedArray, partitions: int) -> pa.Array:
    """The partition of every row: partition ``p`` holds the hashes in the contiguous range
    from ``p * 2**32 / partitions`` up to the next, so partitions in order are the rows in
    hash order whatever their count."""
    scaled = pc.multiply(pc.cast(hashes, pa.uint64()), pa.scalar(partitions, pa.uint64()))
    return pc.cast(pc.shift_right(scaled, pa.scalar(32, pa.uint64())), pa.uint32())


def hashed_partitions(rows: int, rows_per_partition: int) -> int:
    """The partitions a hashed spill of ``rows`` rows takes (at least one)."""
    return max(1, -(-int(rows) // max(1, int(rows_per_partition))))


def companion_rows(companions: list[Companion], name: str) -> int:
    """The rows of one companion file over every snapshot, from the files' own metadata (the
    files hash as their records say, :func:`verified_companion`)."""
    return sum(int(pq.ParquetFile(c.folder / name).metadata.num_rows) for c in companions)


def _other_objects(
    path: Path, snapshot: Snapshot, canonical: Mapping[str, str], out: spill.Spill
) -> None:
    columns = ["db", "object_id", "qualifier", "go_id", "evidence", "assigned_by"]
    for batch in pq.ParquetFile(path).iter_batches(BATCH_ROWS, columns=columns):
        qualifier = pc.fill_null(as_array(batch.column("qualifier")), "")
        relation_class, _ = relations(qualifier)
        table = pa.table(
            {
                "database": as_array(batch.column("db")),
                "object_id": as_array(batch.column("object_id")),
                "go_id": as_array(batch.column("go_id")),
                "code": as_array(batch.column("evidence")),
                "negated": pc.fill_null(
                    pc.match_substring_regex(qualifier, r"(^|\|)NOT(\||$)"), False
                ),
                "relation_class": relation_class,
                "assigner": canonical_assigners(as_array(batch.column("assigned_by")), canonical),
                "snapshot": _ordinal(snapshot, batch.num_rows),
                "key_hash": key_hashes([as_array(batch.column(n)) for n in ("db", "object_id")]),
            },
            schema=OTHER_SPILL_SCHEMA,
        )
        out.append(table, hash_partition(table.column("key_hash"), len(out.paths)))


def _applied(path: Path, snapshot: Snapshot, out: spill.Spill) -> Counter[tuple[str, bool]]:
    """The applied mappings into their spill; their rows per (code, item held)."""
    sums: Counter[tuple[str, bool]] = Counter()
    for batch in pq.ParquetFile(path).iter_batches(BATCH_ROWS):
        table = pa.table(
            {
                **{n: as_array(batch.column(n)) for n in APPLIED_KEY},
                "snapshot": _ordinal(snapshot, batch.num_rows),
                "rows": as_array(batch.column("rows")),
                "runs": as_array(batch.column("runs")),
                "key_hash": key_hashes([as_array(batch.column(n)) for n in APPLIED_KEY]),
            },
            schema=APPLIED_SPILL_SCHEMA,
        )
        held = pc.not_equal(table.column("with_from_item"), "")
        summed = (
            table.select(["code", "rows"])
            .append_column("held", held)
            .group_by(["code", "held"])
            .aggregate([("rows", "sum")])
        )
        for row in summed.to_pylist():
            sums[(str(row["code"]), bool(row["held"]))] += int(row["rows_sum"])
        out.append(table, hash_partition(table.column("key_hash"), len(out.paths)))
    return sums


def mapping_census(
    census: pa.Table, applied: Counter[tuple[str, bool]], items: Mapping[str, int]
) -> dict[str, Any]:
    """Invariant 36: the applied mappings sum to the census, per mapping code, exactly.

    A line of a mapping code without a with/from item is one applied row with an empty item,
    so those rows equal the census's lines of that code without a with/from prefix. A line
    with items is one applied row per item, so those rows equal the with/from items the
    companion counted on the lines of that code (``items``). No applied row is of a code
    that is not a mapping code.
    """
    lines: Counter[tuple[str, bool]] = Counter()
    rows = census.filter(pc.equal(census.column("table"), "code_by_with_from_prefixes"))
    for row in rows.select(["key_1", "key_2", "rows"]).to_pylist():
        if row["key_1"] in MAPPING_CODES:
            lines[(str(row["key_1"]), row["key_2"] != "")] += int(row["rows"])
    per_code = {}
    for code in sorted(MAPPING_CODES):
        found = {
            "census_lines_without_with_from": lines[(code, False)],
            "census_lines_with_with_from": lines[(code, True)],
            "census_with_from_items": int(items.get(code, 0)),
            "applied_rows_without_item": applied[(code, False)],
            "applied_rows_with_item": applied[(code, True)],
        }
        found["agrees"] = (
            found["applied_rows_without_item"] == found["census_lines_without_with_from"]
            and found["applied_rows_with_item"] == found["census_with_from_items"]
        )
        per_code[code] = found
    strays = sorted({code for code, _ in applied if code not in MAPPING_CODES})
    return {
        "codes": per_code,
        "other_codes": strays,
        "agrees": all(f["agrees"] for f in per_code.values()) and not strays,
    }


@dataclass
class CompanionSpills:
    """Where a store of format 2 spills what its companions hold."""

    sides: spill.Spill
    others: spill.Spill
    applied: spill.Spill

    def all(self) -> tuple[spill.Spill, ...]:
        return (self.sides, self.others, self.applied)


def spill_companion(
    snapshot: Snapshot,
    companion: Companion,
    canonical: Mapping[str, str],
    bounds: list[str],
    spills: CompanionSpills,
) -> tuple[pa.Table, dict[str, Any]]:
    """One snapshot's companion into the spills; its census (with the snapshot's ordinal)
    and its invariant 36 record."""
    folder = companion.folder
    _extras(folder / "row_extras.parquet", snapshot, canonical, bounds, spills.sides)
    _entries(folder / "entries.parquet", snapshot, bounds, spills.sides)
    _gaf_presence(folder / presence_file(companion.presence_list), snapshot, bounds, spills.sides)
    _other_objects(folder / "other_objects_rows.parquet", snapshot, canonical, spills.others)
    applied = _applied(folder / "applied_mappings.parquet", snapshot, spills.applied)
    census = pq.read_table(folder / "census.parquet")
    with_ordinal = pa.table(
        {
            "snapshot": _ordinal(snapshot, census.num_rows),
            **{name: census.column(name) for name in CENSUS_SCHEMA.names[1:]},
        },
        schema=CENSUS_SCHEMA,
    )
    items = companion.record["census"]["with_from_items_by_mapping_code"]
    return with_ordinal, mapping_census(census, applied, items)


__all__ = [
    "APPLIED_COUNTS_SCHEMA",
    "APPLIED_SPILL_SCHEMA",
    "CENSUS_SCHEMA",
    "COMPANION_FILES",
    "OTHER_KEY",
    "OTHER_SPILL_SCHEMA",
    "Companion",
    "CompanionSpills",
    "companion_rows",
    "hash_partition",
    "hashed_partitions",
    "key_hashes",
    "mapping_census",
    "spill_companion",
    "verified_companion",
]
