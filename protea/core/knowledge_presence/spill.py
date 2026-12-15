"""Accession partitions and the spill files a store build works through.

A store of tens of millions of keys is never held whole. The build reads each photo once,
reduces every row to its key, and appends it to the spill file of its accession's
partition; each partition is then reduced alone. Partitions are RANGES of accessions, so
the reduced partitions, written in order, give a file sorted by key with no global sort.

The ranges are cut where the rows are: :func:`partition_bounds` reads how many rows every
accession holds over every snapshot, and puts about :data:`ROWS_PER_PARTITION` rows in
each range. An accession the survey never saw (a secondary accession that is no member)
falls in the range its spelling sorts into.

:class:`RowGroups` writes a Parquet file in row groups of a fixed number of rows whatever
the partitions are, so the bytes of a store do not depend on how its build was cut.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import bisect
from collections.abc import Sequence
from pathlib import Path
from typing import Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

#: Rows of every snapshot one partition holds, about: a few hundred MB once reduced.
ROWS_PER_PARTITION: Final[int] = 4_000_000
#: Rows per row group of the store's Parquet files.
ROW_GROUP_ROWS: Final[int] = 1_000_000
_IPC_OPTIONS = pa.ipc.IpcWriteOptions(compression="zstd")


def partition_bounds(weights: pa.Table, rows_per_partition: int = ROWS_PER_PARTITION) -> list[str]:
    """The first accession of every partition but the first.

    ``weights`` holds ``accession`` and ``rows`` (rows over every snapshot, one row per
    accession). The ranges are cut at multiples of the total over the partition count.
    """
    if weights.num_rows == 0:
        return []
    ordered = weights.sort_by([("accession", "ascending")])
    rows = ordered.column("rows").to_pylist()
    total = sum(rows)
    parts = max(1, -(-total // max(1, rows_per_partition)))
    step = total / parts
    accessions = ordered.column("accession").to_pylist()
    bounds: list[str] = []
    running = 0
    for accession, count in zip(accessions, rows, strict=True):
        if running >= step * (len(bounds) + 1) and len(bounds) < parts - 1:
            bounds.append(accession)
        running += count
    return bounds


def partition_of(accessions: pa.Array | pa.ChunkedArray, bounds: Sequence[str]) -> pa.Array:
    """The partition of every accession: how many bounds sort at or before it."""
    if isinstance(accessions, pa.ChunkedArray):
        accessions = accessions.combine_chunks()
    encoded = pc.dictionary_encode(accessions)
    found = [bisect.bisect_right(bounds, value) for value in encoded.dictionary.to_pylist()]
    return pc.take(pa.array(found, pa.uint16()), encoded.indices)


#: Descriptors kept free beside the spill streams for the photos, the obo files and Python.
SPARE_DESCRIPTORS = 256


def hold_open_files(needed: int) -> int:
    """Raise the soft limit of open files to hold ``needed`` streams; refuse when the hard
    limit cannot. Returns the soft limit in force."""
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    wanted = needed + SPARE_DESCRIPTORS
    if soft != resource.RLIM_INFINITY and soft < wanted:
        if hard != resource.RLIM_INFINITY and hard < wanted:
            raise OSError(
                f"{needed} spill streams need {wanted} open files; the hard limit is {hard}: "
                "raise the rows per partition"
            )
        resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, hard))
        soft = wanted
    return soft


class Spill:
    """One compressed Arrow stream per partition, appended to in any order of snapshots."""

    def __init__(self, folder: Path, name: str, schema: pa.Schema, partitions: int) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        self.paths = [folder / f"{name}-{index:05d}.arrows" for index in range(partitions)]
        self.schema = schema
        self._writers = [
            pa.ipc.new_stream(str(path), schema, options=_IPC_OPTIONS) for path in self.paths
        ]

    def append(self, table: pa.Table, partitions: pa.Array) -> None:
        """Each row of ``table`` to the stream of its partition."""
        if table.num_rows == 0:
            return
        order = pc.sort_indices(partitions)
        table, partitions = table.take(order), partitions.take(order)
        counts = pc.value_counts(partitions)
        start = 0
        for item in counts.to_pylist():
            stop = start + int(item["counts"])
            chunk = table.slice(start, stop - start).cast(self.schema)
            self._writers[int(item["values"])].write_table(chunk)
            start = stop

    def close(self) -> None:
        for writer in self._writers:
            writer.close()

    def read(self, partition: int) -> pa.Table:
        with pa.ipc.open_stream(str(self.paths[partition])) as reader:
            return reader.read_all()

    def remove(self) -> None:
        for path in self.paths:
            path.unlink(missing_ok=True)


class RowGroups:
    """A Parquet file written in row groups of exactly ``rows`` rows (the last may be fewer)."""

    def __init__(self, path: Path, schema: pa.Schema, rows: int = ROW_GROUP_ROWS) -> None:
        self._writer = pq.ParquetWriter(
            str(path), schema, compression="zstd", write_statistics=True
        )
        self._schema = schema
        self._rows = rows
        self._pending: list[pa.Table] = []
        self._held = 0
        self.written = 0

    def write(self, table: pa.Table) -> None:
        if table.num_rows == 0:
            return
        self._pending.append(table.cast(self._schema))
        self._held += table.num_rows
        while self._held >= self._rows:
            self._flush(self._rows)

    def _flush(self, rows: int) -> None:
        held = pa.concat_tables(self._pending)
        # One chunk per column: where the writer stops dictionary-encoding a column whose
        # dictionary outgrows its limit, and so how its pages are laid out, depends on how its
        # input is chunked; a group written from several chunks would carry bytes that follow
        # how its rows arrived (invariants 4 and 7 compare files byte for byte).
        self._writer.write_table(held.slice(0, rows).combine_chunks(), row_group_size=rows)
        rest = held.slice(rows)
        self._pending = [rest] if rest.num_rows else []
        self._held = rest.num_rows
        self.written += rows

    def close(self) -> None:
        if self._held:
            self._flush(self._held)
        self._writer.close()


__all__ = [
    "ROWS_PER_PARTITION",
    "ROW_GROUP_ROWS",
    "SPARE_DESCRIPTORS",
    "RowGroups",
    "Spill",
    "hold_open_files",
    "partition_bounds",
    "partition_of",
]
