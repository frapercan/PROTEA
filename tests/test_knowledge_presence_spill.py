"""The spill files: accession partitions and row groups whose bytes ignore the partitioning."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence.spill import RowGroups, partition_bounds, partition_of


def test_partitions_follow_the_rows() -> None:
    weights = pa.table({"accession": ["A", "B", "C", "D"], "rows": [5, 5, 5, 5]})
    bounds = partition_bounds(weights, rows_per_partition=10)
    assert bounds == ["C"]
    assert partition_of(pa.array(["A", "B", "C", "D", "E"]), bounds).to_pylist() == [0, 0, 1, 1, 1]
    assert partition_bounds(weights.slice(0, 0)) == []


def test_row_groups_ignore_how_the_rows_arrive(tmp_path: Path) -> None:
    schema = pa.schema([("accession", pa.string()), ("rows", pa.int32())])
    table = pa.table(
        {"accession": [f"A{i:03d}" for i in range(25)], "rows": list(range(25))}, schema=schema
    )
    whole = RowGroups(tmp_path / "whole.parquet", schema, rows=10)
    whole.write(table)
    whole.close()
    pieces = RowGroups(tmp_path / "pieces.parquet", schema, rows=10)
    for start in (0, 3, 11, 19):
        pieces.write(table.slice(start, {0: 3, 3: 8, 11: 8, 19: 6}[start]))
    pieces.close()
    assert (tmp_path / "whole.parquet").read_bytes() == (tmp_path / "pieces.parquet").read_bytes()


def test_row_groups_whose_dictionary_outgrows_its_page_ignore_how_the_rows_arrive(
    tmp_path: Path,
) -> None:
    """A group whose dictionary outgrows its page writes the same bytes however its rows arrive."""
    schema = pa.schema([("accession", pa.string()), ("rows", pa.uint64())])
    n = 200_000
    table = pa.table(
        {
            "accession": [f"A{(i * 7_919) % 1_000_003:09d}" for i in range(n)],
            "rows": [(i * 2_654_435_761) % (1 << 40) for i in range(n)],
        },
        schema=schema,
    )
    sizes, start, pieces = [997, 13_001, 4_093, 30_011], 0, []
    while start < n:
        pieces.append(table.slice(start, sizes[len(pieces) % len(sizes)]))
        start += pieces[-1].num_rows
    # One group flushed by close(), and several full groups flushed by write() with a rest held.
    for rows in (1_000_000, 120_000):
        # Control: written straight through pyarrow, these rows give bytes that follow their
        # chunks, so the comparison below cannot pass for want of a dictionary that outgrows
        # its page.
        for name, source in (("direct-whole", table), ("direct-pieces", pa.concat_tables(pieces))):
            with pq.ParquetWriter(
                str(tmp_path / f"{name}-{rows}.parquet"),
                schema,
                compression="zstd",
                write_statistics=True,
            ) as writer:
                writer.write_table(source, row_group_size=rows)
        assert (tmp_path / f"direct-whole-{rows}.parquet").read_bytes() != (
            tmp_path / f"direct-pieces-{rows}.parquet"
        ).read_bytes()
        whole = RowGroups(tmp_path / f"whole-{rows}.parquet", schema, rows=rows)
        whole.write(table)
        whole.close()
        parts = RowGroups(tmp_path / f"pieces-{rows}.parquet", schema, rows=rows)
        for piece in pieces:
            parts.write(piece)
        parts.close()
        assert (tmp_path / f"whole-{rows}.parquet").read_bytes() == (
            tmp_path / f"pieces-{rows}.parquet"
        ).read_bytes()
