"""Invariant 7: an instance view equals a build at its cut.

The store's view at each earlier cut (bits at or before it, runs clipped there) equals,
file by file, manifest part by part and reader by reader, the store built at that cut
from the same list, and the job's exit says so.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.view import mask_words, reader_outputs, view_file
from tests.helpers.presence_photos import scenario_specs, write_snapshot_list


def _main(tmp_path: Path, snapshot_list: Path) -> int:
    return build.main(
        [
            "--snapshots",
            str(snapshot_list),
            "--out",
            str(tmp_path / "stores"),
            "--work",
            str(tmp_path / "work"),
            "--revision",
            "0" * 40,
            "--job-id",
            "1",
            "--view-marks",
            "160,172,183",
            "--views-out",
            str(tmp_path / "views"),
        ]
    )


def test_a_view_at_a_cut_equals_a_build_at_that_cut(tmp_path: Path) -> None:
    assert _main(tmp_path, write_snapshot_list(tmp_path, 194, scenario_specs())) == 0
    (record_path,) = (tmp_path / "stores" / "194").glob("*.instance-views.json")
    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert record["status"] == "equal"
    assert [view["mark"] for view in record["views"]] == [160, 172, 183]
    for view in record["views"]:
        assert view["files_equal"] and view["manifest_equal"] and view["readers_equal"]
        assert view["sampled_accessions"] > 0
    # The readers compared include the action vocabulary and the members (invariant 7).
    store = read.open_store(next(p for p in (tmp_path / "stores" / "194").iterdir() if p.is_dir()))
    compared = json.loads(
        reader_outputs(store, 183, ["P11111", "Q22222"], tmp_path / "obo" / "183.obo")
    )
    assert {"action_vocabulary", "members", "transition"} <= set(compared)
    assert any(row["gains"] for row in compared["action_vocabulary"])


def test_a_view_drops_the_keys_it_holds_no_bit_of(tmp_path: Path) -> None:
    assert mask_words(0) == (1, 0)
    assert mask_words(63) == ((1 << 64) - 1, 0)
    assert mask_words(64) == ((1 << 64) - 1, 1)
    assert _main(tmp_path, write_snapshot_list(tmp_path, 194, scenario_specs())) == 0
    store = next(p for p in (tmp_path / "stores" / "194").iterdir() if p.is_dir())
    view_file(store / "keys.parquet", 0, tmp_path / "keys.parquet")
    kept = pq.read_table(tmp_path / "keys.parquet").to_pylist()
    assert kept and all(row["presence_low"] & 1 and row["presence_high"] == 0 for row in kept)


def test_an_ontology_history_view_at_a_cut_equals_a_build_at_that_cut(tmp_path: Path) -> None:
    """Invariant 34: the ontology history's view at each cut equals a build at that cut."""
    from tests.helpers.ontology_history import scenario_store as history_store

    code, folder = history_store(
        tmp_path, view_marks="150,151,153", views_out=str(tmp_path / "views")
    )
    assert code == 0 and folder is not None
    record = json.loads(
        (folder.parent / f"{folder.name}.instance-views.json").read_text(encoding="utf-8")
    )
    assert record["status"] == "equal"
    assert [view["mark"] for view in record["views"]] == [150, 151, 153]
    assert [view["last_ordinal"] for view in record["views"]] == [0, 1, 2]
    for view in record["views"]:
        assert view["files_equal"] and view["manifest_equal"]


def test_a_view_of_a_store_of_format_two_equals_a_build_at_that_cut(tmp_path: Path) -> None:
    """Invariant 7 extended to every side table: each side file of the view (bits up to the
    cut, per-snapshot rows up to it) hashes as the build's, the seam report up to the cut is
    the build's, and the side readers (the sampled accessions' side state, the whole-store
    tables' digests) read alike."""
    from protea.core.knowledge_presence.manifest import SIDE_FILES
    from tests.helpers.presence_companions import scenario_list

    assert _main(tmp_path, scenario_list(tmp_path)) == 0
    (record_path,) = (tmp_path / "stores" / "194").glob("*.instance-views.json")
    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert record["status"] == "equal"
    for view in record["views"]:
        assert set(SIDE_FILES) <= set(view["files"])
        assert view["files_equal"] and view["manifest_equal"] and view["readers_equal"]
    store = read.open_store(next(p for p in (tmp_path / "stores" / "194").iterdir() if p.is_dir()))
    compared = json.loads(
        reader_outputs(store, 172, ["P11111", "Q22222"], tmp_path / "obo" / "172.obo")
    )
    assert {"sides", "whole"} <= set(compared)
    assert compared["sides"]["P11111"]["entries"] == [
        ["RENAMED", "name of P11111", "syn of P11111", "protein"]
    ]
