"""Invariant 4: a rebuild is byte-identical, whatever the partitioning."""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence.snapshots import read_snapshot_list, resolve_all
from tests.helpers.presence_photos import ROOT, build_from, scenario_specs, write_snapshot_list


def test_presence_store_is_deterministic(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    first, _ = build_from(tmp_path, snapshot_list, out=tmp_path / "one")
    second, _ = build_from(tmp_path, snapshot_list, out=tmp_path / "two")
    assert first.name == second.name
    for path in sorted(first.iterdir()):
        assert path.read_bytes() == (second / path.name).read_bytes(), path.name


def test_the_partition_size_changes_no_byte(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    small, _ = build_from(tmp_path, snapshot_list, out=tmp_path / "small")
    mark, sources = read_snapshot_list(snapshot_list)
    request = build.BuildRequest(
        mark=mark,
        snapshots=tuple(resolve_all(mark, sources)),
        out_root=tmp_path / "large" / str(mark),
        work=tmp_path / "work-large",
        revision="0" * 40,
        code_dir=ROOT,
        rows_per_partition=1_000_000,
    )
    large, _ = build.build_store(request)
    assert small.name == large.name
