"""The tables of a photo companion, accumulated over one read of a GAF (ontology and
annotation history, section 4.3; decision B2 (a)).

- :class:`Census`: one joint count per distinct combination of a line's value classes,
  summed at the end into the census tables (every data line once in each table; never the
  date column).
- :class:`AppliedMappings`: every distinct (code, reference, with/from item, GO id, NOT)
  of the IEA and IBA rows of the whole file, members or not, with its rows and its
  ``runs``: the runs of one accession it appears in, an upper bound on the proteins it was
  applied to, exact when the pass's ``applied_mapping_order_breaks`` is 0 (the file is then
  sorted by accession, so each accession is one run; a file grouped but not sorted shows
  breaks even where the runs are exact). Bounded memory: the counts spill, partitioned by
  key, to Parquet and are reduced one partition at a time, and the reduced partitions are
  written one at a time.
- :class:`EntryRuns`: per member accession, its (symbol, name, synonyms, object type)
  variants with their rows, written per run of one accession: memory holds one run, not
  every member (1,530,992 at 211). A file whose accession order breaks is summed and
  sorted again at the end.
- :class:`IdentityDigest`: an order-independent digest of a multiset of row identities
  (the sum of 128-bit row hashes modulo 2^128, with the count): streamed, constant memory.

pyarrow and the standard library only.
"""

from __future__ import annotations

import hashlib
import re
import zlib
from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.cut_photo.measure import _ParquetBuffer

#: The GAF 2.x columns, 0-indexed, by name; a short line is padded with empty values.
GAF_NAMES: tuple[str, ...] = (
    "db",
    "object_id",
    "symbol",
    "qualifier",
    "go_id",
    "reference",
    "evidence",
    "with_from",
    "aspect",
    "name",
    "synonyms",
    "object_type",
    "taxon",
    "date",
    "assigned_by",
    "extension",
    "isoform",
)
GAF_WIDTH = len(GAF_NAMES)
#: The version 1 row identity: the columns of ``rows.parquet`` without the date and the
#: channel (the date is left out so that no companion output depends on it, invariant 3).
IDENTITY: tuple[str, ...] = (
    "accession",
    "go_id",
    "qualifier",
    "code",
    "reference",
    "with_from",
    "aspect",
    "taxon",
    "assigned_by",
)
#: The GAF column of each identity field.
IDENTITY_COLUMNS: tuple[int, ...] = (1, 4, 3, 6, 5, 7, 8, 12, 14)
#: The codes whose rows are mappings applied by a pipeline (electronic and phylogenetic).
MAPPING_CODES = frozenset({"IEA", "IBA"})
_MOD = 1 << 128
_RELATION = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\(")
#: A cache is cleared when it holds this many values (with/from and extension texts vary).
_CACHE_LIMIT = 1 << 20


def string_table(columns: Iterable[str], rows: Iterable[tuple[Any, ...]], counts: str) -> pa.Table:
    """A table of string columns and one int64 count column, from tuples ``(*strings, n)``."""
    names = list(columns)
    data: list[list[Any]] = [[] for _ in range(len(names) + 1)]
    for row in rows:
        for column, value in zip(data, row, strict=True):
            column.append(value)
    fields = [pa.field(n, pa.string()) for n in names] + [pa.field(counts, pa.int64())]
    return pa.table(data, schema=pa.schema(fields))


def write_table(path: Path, table: pa.Table) -> None:
    pq.write_table(table, path, compression="zstd")


def identity_hash(fields: Iterable[str]) -> int:
    """The 128-bit hash of one row identity."""
    blob = "\t".join(fields).encode("utf-8", "surrogatepass")
    return int.from_bytes(hashlib.blake2b(blob, digest_size=16).digest(), "little")


class IdentityDigest:
    """An order-independent digest of a multiset of row identities."""

    def __init__(self) -> None:
        self.total = 0
        self.rows = 0

    def add(self, fields: Iterable[str]) -> None:
        self.total = (self.total + identity_hash(fields)) % _MOD
        self.rows += 1

    def record(self) -> dict[str, Any]:
        return {"rows": self.rows, "digest": f"{self.total:032x}"}


def digest_of_rows(path: Path) -> IdentityDigest:
    """The identity digest of a photo's ``rows.parquet``, read in batches."""
    digest = IdentityDigest()
    for batch in pq.ParquetFile(path).iter_batches(batch_size=1 << 18, columns=list(IDENTITY)):
        columns = [batch.column(name).to_pylist() for name in IDENTITY]
        for fields in zip(*columns, strict=True):
            digest.add(fields)
    return digest


def _split_items(with_from: str) -> list[str]:
    return [item for part in with_from.split("|") for item in part.split(",") if item]


class ValueClasses:
    """Cached readings of the free-text columns a line's census key needs."""

    def __init__(self, reference_class: Any) -> None:
        self._reference_class = reference_class
        self._references: dict[str, str] = {}
        self._with_from: dict[str, tuple[str, tuple[str, ...]]] = {}
        self._extensions: dict[str, str] = {}

    def reference(self, reference: str, with_from: str) -> str:
        """The reference class (the GO_REF itself, ``publication`` or ``other``)."""
        if reference == "GO_REF:" or "|GO_REF:|" in f"|{reference}|":
            return str(self._reference_class(reference, with_from))
        found = self._references.get(reference)
        if found is None:
            if len(self._references) > _CACHE_LIMIT:
                self._references.clear()
            found = self._references[reference] = str(self._reference_class(reference, ""))
        return found

    def with_from(self, with_from: str) -> tuple[str, tuple[str, ...]]:
        """The sorted distinct item prefixes, joined by ``|``, and the items themselves."""
        found = self._with_from.get(with_from)
        if found is None:
            if len(self._with_from) > _CACHE_LIMIT:
                self._with_from.clear()
            items = tuple(_split_items(with_from))
            prefixes = sorted({item.split(":", 1)[0] for item in items})
            found = self._with_from[with_from] = ("|".join(prefixes), items)
        return found

    def extension(self, extension: str) -> str:
        """The sorted distinct relations of an annotation extension, joined by ``|``."""
        if not extension:
            return ""
        found = self._extensions.get(extension)
        if found is None:
            if len(self._extensions) > _CACHE_LIMIT:
                self._extensions.clear()
            found = self._extensions[extension] = "|".join(
                sorted(set(_RELATION.findall(extension)))
            )
        return found


#: The fields of a census key, in order: one per value class the census counts.
CENSUS_KEY: tuple[str, ...] = (
    "database",
    "code",
    "assigned_by",
    "reference_class",
    "with_from_prefixes",
    "qualifier",
    "aspect",
    "object_type",
    "extension_relations",
    "member",
    "columns",
)
#: The census tables: one per value class, and the joint tables the inventory read.
CENSUS_TABLES: dict[str, tuple[str, ...]] = {
    **{name: (name,) for name in CENSUS_KEY},
    "code_by_with_from_prefixes": ("code", "with_from_prefixes"),
    "code_by_assigner_by_reference_class_by_member": (
        "code",
        "assigned_by",
        "reference_class",
        "member",
    ),
}
CENSUS_COLUMNS: tuple[str, ...] = ("table", "key_1", "key_2", "key_3", "key_4")


class Census:
    """Every data line counted once by its joint key, summed into tables at the end."""

    def __init__(self) -> None:
        self.joint: Counter[tuple[str, ...]] = Counter()

    def add(self, key: tuple[str, ...]) -> None:
        self.joint[key] += 1

    def tables(self) -> dict[str, Counter[tuple[str, ...]]]:
        found: dict[str, Counter[tuple[str, ...]]] = {}
        for table, fields in CENSUS_TABLES.items():
            at = [CENSUS_KEY.index(f) for f in fields]
            counts: Counter[tuple[str, ...]] = Counter()
            for key, n in self.joint.items():
                counts[tuple(key[i] for i in at)] += n
            found[table] = counts
        return found

    def table(self) -> pa.Table:
        """The census as one long table: (table, key_1..key_4, rows), sorted."""
        return string_table(CENSUS_COLUMNS, long_rows(self.tables()), "rows")


def long_rows(tables: dict[str, Counter[tuple[str, ...]]]) -> list[tuple[Any, ...]]:
    """Counts as (table, key_1..key_4, rows), by table, then the most rows first."""
    entries = [(name, key, n) for name, counts in tables.items() for key, n in counts.items()]
    entries.sort(key=lambda e: (e[0], -e[2], e[1]))
    return [(name, *key, *([""] * (4 - len(key))), n) for name, key, n in entries]


APPLIED_KEY: tuple[str, ...] = ("code", "reference", "with_from_item", "go_id", "negated")
#: Applied-mapping keys held in memory before they spill.
APPLIED_SPILL_KEYS = 2_000_000
#: Partitions of the spill, each reduced alone.
APPLIED_PARTITIONS = 64


class AppliedMappings:
    """The applied mappings of a GAF, counted per run of one accession and spilled."""

    def __init__(self, spill: Path, limit: int = APPLIED_SPILL_KEYS) -> None:
        self.spill, self.limit = spill, limit
        self.counts: dict[tuple[str, ...], list[int]] = {}
        self.run: Counter[tuple[str, ...]] = Counter()
        self.run_owner: tuple[str, str] | None = None
        self.order_breaks = 0
        self.spilled = 0
        self._writers: dict[int, pq.ParquetWriter] = {}

    def add(self, owner: tuple[str, str], keys: Iterable[tuple[str, ...]]) -> None:
        if owner != self.run_owner:
            self.close_run()
            if self.run_owner is not None and owner < self.run_owner:
                self.order_breaks += 1
            self.run_owner = owner
        for key in keys:
            self.run[key] += 1

    def close_run(self) -> None:
        for key, n in self.run.items():
            held = self.counts.get(key)
            if held is None:
                self.counts[key] = [n, 1]
            else:
                held[0] += n
                held[1] += 1
        self.run.clear()
        if len(self.counts) >= self.limit:
            self._spill()

    @staticmethod
    def partition(key: tuple[str, ...]) -> int:
        return zlib.crc32("\t".join(key).encode("utf-8", "surrogatepass")) % APPLIED_PARTITIONS

    def schema(self) -> pa.Schema:
        fields = [pa.field(n, pa.string()) for n in APPLIED_KEY]
        return pa.schema([*fields, pa.field("rows", pa.int64()), pa.field("runs", pa.int64())])

    def _partitioned(self) -> dict[int, list[tuple[Any, ...]]]:
        parts: dict[int, list[tuple[Any, ...]]] = {}
        for key, (rows, runs) in self.counts.items():
            parts.setdefault(self.partition(key), []).append((*key, rows, runs))
        return parts

    def _spill(self) -> None:
        self.spill.mkdir(parents=True, exist_ok=True)
        for part, rows in self._partitioned().items():
            writer = self._writers.get(part)
            if writer is None:
                path = self.spill / f"part-{part:03d}.parquet"
                writer = self._writers[part] = pq.ParquetWriter(path, self.schema())
            writer.write_table(_rows_table(rows, self.schema()))
        self.spilled += len(self.counts)
        self.counts.clear()

    def finish(self) -> Iterator[pa.Table]:
        """The reduced mappings, one sorted table per partition, in partition order."""
        self.close_run()
        in_memory = self._partitioned()
        for writer in self._writers.values():
            writer.close()
        schema = self.schema()
        for part in range(APPLIED_PARTITIONS):
            pieces = [_rows_table(in_memory.get(part, []), schema)]
            path = self.spill / f"part-{part:03d}.parquet"
            if part in self._writers:
                pieces.append(pq.read_table(path, schema=schema))
            table = pa.concat_tables(pieces)
            if table.num_rows == 0:
                continue
            if part in self._writers:
                summed = table.group_by(list(APPLIED_KEY)).aggregate(
                    [("rows", "sum"), ("runs", "sum")]
                )
                table = (
                    summed.select([*APPLIED_KEY, "rows_sum", "runs_sum"])
                    .rename_columns([*APPLIED_KEY, "rows", "runs"])
                    .cast(schema)
                )
                path.unlink()
            yield table.sort_by([(name, "ascending") for name in APPLIED_KEY])


def _rows_table(rows: list[tuple[Any, ...]], schema: pa.Schema) -> pa.Table:
    columns: list[list[Any]] = [[] for _ in schema]
    for row in rows:
        for column, value in zip(columns, row, strict=True):
            column.append(value)
    return pa.table(columns, schema=schema)


#: Entry rows buffered before a write.
ENTRY_BATCH_ROWS = 200_000


class EntryRuns:
    """The entries of the member accessions, written per run of one accession.

    ``fields`` are the accession and its variant fields; each row is one variant with its
    rows. While the accession order never goes back, the file is written as it is read,
    already grouped and sorted; once it breaks, :meth:`finish` sums and sorts the file.
    """

    def __init__(self, path: Path, fields: tuple[str, ...]) -> None:
        self.path, self.fields = path, fields
        self.partial = path.with_name(f".{path.name}.partial")
        self.schema = pa.schema(
            [pa.field(n, pa.string()) for n in fields] + [pa.field("rows", pa.int64())]
        )
        self._writer = pq.ParquetWriter(self.partial, self.schema, compression="zstd")
        self._buffer = _ParquetBuffer(self._writer, self.schema, ENTRY_BATCH_ROWS)
        self.run: Counter[tuple[str, ...]] = Counter()
        self.owner: str | None = None
        self.runs = 0
        self.order_breaks = 0

    def add(self, accession: str, variant: tuple[str, ...]) -> None:
        if accession != self.owner:
            self._close_run()
            if self.owner is not None and accession < self.owner:
                self.order_breaks += 1
            self.owner = accession
            self.runs += 1
        self.run[variant] += 1

    def _close_run(self) -> None:
        for variant, n in sorted(self.run.items()):
            self._buffer.append(self.owner, *variant, n)
        self.run.clear()

    def finish(self) -> int:
        """Write the file; the number of accessions with entries."""
        self._close_run()
        self._buffer.flush()
        self._writer.close()
        if self.order_breaks == 0:
            self.partial.replace(self.path)
            return self.runs
        table = pq.read_table(self.partial)
        summed = table.group_by(list(self.fields)).aggregate([("rows", "sum")])
        table = summed.select([*self.fields, "rows_sum"]).rename_columns([*self.fields, "rows"])
        order = [(n, "ascending") for n in (*self.fields, "rows")]
        write_table(self.path, table.sort_by(order))
        self.partial.unlink()
        return len(pc.unique(table.column(self.fields[0])))
