"""The store builder's own pieces: the fan-out sums and the request from a declared list."""

from __future__ import annotations

import argparse
from pathlib import Path

import pyarrow as pa
import pytest

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence.reduce import FANOUT_SCHEMA
from tests.helpers.presence_photos import scenario_specs, write_snapshot_list


def _partial(rows: list[tuple[int, str, int, int, int]]) -> pa.Table:
    snapshot, reference, code, counted, proteins = zip(*rows, strict=True)
    return pa.table(
        {
            "snapshot": pa.array(snapshot, pa.uint8()),
            "reference": pa.array(reference, pa.string()),
            "code": pa.array(code, pa.uint8()),
            "rows": pa.array(counted, pa.int64()),
            "proteins": pa.array(proteins, pa.int64()),
        }
    )


def test_the_fanout_sums_whatever_the_threshold(monkeypatch: pytest.MonkeyPatch) -> None:
    partials = [
        _partial([(0, "PMID:1", 9, 2, 1), (0, "PMID:2", 9, 1, 1)]),
        _partial([(0, "PMID:1", 9, 3, 2), (1, "PMID:1", 9, 1, 1)]),
        _partial([(1, "PMID:1", 9, 4, 1), (0, "PMID:2", 9, 5, 2)]),
    ]
    results = []
    for held in (1, 3, 1_000):
        monkeypatch.setattr(build, "_FANOUT_HELD_ROWS", held)
        totals = build.Totals()
        for partial in partials:
            totals.add_fanout(partial)
        results.append(totals.summed_fanout())
    assert results[0].schema == FANOUT_SCHEMA
    assert results[0].to_pylist() == [
        {"snapshot": 0, "reference": "PMID:1", "code": 9, "rows": 5, "proteins": 3},
        {"snapshot": 0, "reference": "PMID:2", "code": 9, "rows": 6, "proteins": 3},
        {"snapshot": 1, "reference": "PMID:1", "code": 9, "rows": 5, "proteins": 2},
    ]
    assert results[0].equals(results[1]) and results[0].equals(results[2])
    assert build.Totals().summed_fanout().num_rows == 0


def test_a_view_request_keeps_the_snapshots_up_to_its_mark(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    args = argparse.Namespace(
        out=tmp_path / "out", work=tmp_path / "work", revision="0" * 40, code_dir=".", job_id="7"
    )
    whole = build.request_from_list(snapshot_list, args)
    view = build.request_from_list(snapshot_list, args, mark=172)
    assert [s.release for s in whole.snapshots] == [160, 172, 183, 194]
    assert [s.release for s in view.snapshots] == [160, 172]
    assert view.out_root == tmp_path / "out" / "172" and view.job_id == "7"
