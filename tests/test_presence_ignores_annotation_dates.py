"""Invariant 3: no date read.

Shuffling the date column of every photo leaves the store's content files byte-identical;
only the manifest (which hashes the photos) and the folder name change.
"""

from __future__ import annotations

from pathlib import Path

from tests.helpers.presence_photos import build_from, scenario_specs, write_snapshot_list

CONTENT = ("keys.parquet", "members.parquet", "support.parquet", "reference_fanout.parquet")


def _with_dates(when: str) -> list:
    specs = scenario_specs()
    for spec in specs:
        spec.rows = [(*row[:7], when) for row in spec.rows]
    return specs


def test_presence_ignores_annotation_dates(tmp_path: Path) -> None:
    first, early = build_from(
        tmp_path / "a", write_snapshot_list(tmp_path / "a", 194, _with_dates("20010101"))
    )
    second, late = build_from(
        tmp_path / "b", write_snapshot_list(tmp_path / "b", 194, _with_dates("20991231"))
    )
    for name in CONTENT:
        assert (first / name).read_bytes() == (second / name).read_bytes(), name
    assert first.name != second.name
    assert early["sources"] != late["sources"]
