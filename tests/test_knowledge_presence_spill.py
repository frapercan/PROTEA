"""The spill files: accession partitions and row groups whose bytes ignore the partitioning."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa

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
