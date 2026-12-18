"""Invariant 7: an instance view equals a build at its cut.

The store's view at each earlier cut (bits at or before it, runs clipped there) equals,
file by file, manifest part by part and reader by reader, the store built at that cut
from the same list, and the job's exit says so.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.view import (
    _masked,
    mask_words,
    reader_outputs,
    view_file,
)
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


def test_a_view_reads_a_row_present_at_the_top_bit_of_a_presence_word() -> None:
    """An instance of more than 63 snapshots sets bit 63 of ``presence_low``.

    Measured on the cluster on 2026-12-18: the ontology history store of the 106-release
    series built whole and then died in its own view comparison with ``Integer value
    18446744073707454463 not in range``, a term present in every release but one. Against a
    Python ``0`` pyarrow reads the pair as signed and casts the uint64 column, which refuses
    any word whose top bit is set. Every store of instance 211 has 117 snapshots, so this is
    read by its views, not by a corner of them; the lattice store of 15 never set the bit.
    """
    words = [(1 << 63) | 1, 1 << 63, 1, 0]
    table = pa.table(
        {
            "accession": pa.array([f"P{n:05d}" for n in range(4)], pa.string()),
            "presence_low": pa.array(words, pa.uint64()),
            "presence_high": pa.array([0, 0, 0, 1 << 63], pa.uint64()),
        }
    )
    kept, keep = _masked(table, 63, ("presence_low", "presence_high"))
    assert keep.to_pylist() == [True, True, True, False]
    assert kept.column("presence_low").to_pylist() == words
    # At ordinal 62 the top bit is cleared, and a row that held only it is dropped.
    kept, keep = _masked(table, 62, ("presence_low", "presence_high"))
    assert keep.to_pylist() == [True, False, True, False]
    assert kept.column("presence_low").to_pylist() == [1, 0, 1, 0]
    # The high word's own top bit is ordinal 127, the last an instance can hold.
    kept, keep = _masked(table, 127, ("presence_low", "presence_high"))
    assert keep.to_pylist() == [True, True, True, True]
    assert kept.column("presence_high").to_pylist() == [0, 0, 0, 1 << 63]


def test_an_ontology_history_view_reads_a_term_present_at_the_top_bit() -> None:
    """The same word, read by the ontology history's own view: this is where it was found."""
    from protea.core.ontology_history.view import _masked as _history_masked

    table = pa.table(
        {
            "go_id": pa.array(["GO:0000001", "GO:0000002"], pa.string()),
            "presence_low": pa.array([0xFFFFFFFFFFDFFFFF, 0], pa.uint64()),
            "presence_high": pa.array([0, 0], pa.uint64()),
        }
    )
    kept = _history_masked(table, 105)
    assert kept.column("go_id").to_pylist() == ["GO:0000001"]
    assert kept.column("presence_low").to_pylist() == [0xFFFFFFFFFFDFFFFF]
