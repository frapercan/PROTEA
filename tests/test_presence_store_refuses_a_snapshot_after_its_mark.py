"""Invariant 5: nothing after the mark.

A declared list holding a snapshot after its own mark is refused, never cut short; a mark
after the platform's is refused; a view asked at a mark after the list's is refused.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pytest

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence.snapshots import StoreRefused, read_snapshot_list, resolve_all
from protea.core.marks import MARK_RELEASE
from tests.helpers.presence_photos import scenario_specs, write_snapshot_list


def test_presence_store_refuses_a_snapshot_after_its_mark(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 183, scenario_specs())
    mark, sources = read_snapshot_list(snapshot_list)
    with pytest.raises(StoreRefused, match="after the mark 183"):
        resolve_all(mark, sources)
    args = argparse.Namespace(
        out=tmp_path / "out", work=tmp_path / "work", revision="0" * 40, code_dir=".", job_id=""
    )
    with pytest.raises(StoreRefused):
        build.request_from_list(snapshot_list, args)
    assert (
        build.main(
            [
                "--snapshots",
                str(snapshot_list),
                "--out",
                str(tmp_path / "out"),
                "--work",
                str(tmp_path / "work"),
                "--revision",
                "0" * 40,
            ]
        )
        == 2
    )


def test_a_mark_after_the_platform_mark_is_refused(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    with pytest.raises(StoreRefused):
        resolve_all(MARK_RELEASE + 1, read_snapshot_list(snapshot_list)[1])


def test_a_view_after_the_list_mark_is_refused(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    declared = json.loads(snapshot_list.read_text(encoding="utf-8"))
    assert declared["mark"] == 194
    args = argparse.Namespace(
        out=tmp_path / "out", work=tmp_path / "work", revision="0" * 40, code_dir=".", job_id=""
    )
    with pytest.raises(StoreRefused):
        build.request_from_list(snapshot_list, args, mark=211)
