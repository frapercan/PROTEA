"""A store of format 2 places each snapshot on every history axis its list declares.

The addendum's section 4.4 (landing L5, ADR-D75): a format-2 list that names its history
stores under ``history_stores`` has ``snapshot_axes.parquet`` record one row per snapshot and
axis, the snapshot's ordinal on that axis and the sha256 of what places it there, and the
manifest and the build id name every store. Every place is verified: a snapshot the ontology
history store pairs with another obo file than its truth view (go-basic where the release
holds one, else go.obo, as for the paired releases before go-basic) or does not pair, a
snapshot the protein facts store places on another archive or photo, a history store whose
files do not hash as recorded, and a list that names an axis this code cannot place, or names
any in format 1, refuse the build. A view at an earlier mark that names the same stores
records the same places (invariant 7).
"""

from __future__ import annotations

import argparse
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence.history_links import (
    PLACE_ON_AXIS,
    SNAPSHOT_AXES,
    AxisPlace,
    HistoryStores,
    history_stores_of,
    snapshot_places,
)
from protea.core.knowledge_presence.snapshots import (
    Snapshot,
    StoreRefused,
    read_snapshot_list,
    resolve_all,
)
from tests.helpers.history_store_doubles import (
    go_obo_sha256,
    ontology_history_double,
    protein_facts_double,
)
from tests.helpers.presence_companions import scenario_list
from tests.helpers.presence_photos import ROOT

MARK = 194


def _snapshots(snapshot_list: Path, mark: int = MARK) -> list[Snapshot]:
    _, sources = read_snapshot_list(snapshot_list)
    return resolve_all(mark, [s for s in sources if s.release <= mark])


def _name(snapshot_list: Path, ontology: Path | None, facts: Path | None) -> Path:
    declared = json.loads(snapshot_list.read_text(encoding="utf-8"))
    named = {}
    if ontology:
        named["ontology_history"] = str(ontology)
    if facts:
        named["protein_facts"] = str(facts)
    declared["history_stores"] = named
    snapshot_list.write_text(json.dumps(declared, indent=2), encoding="utf-8")
    return snapshot_list


def _build(root: Path, snapshot_list: Path, mark: int | None = None) -> tuple[Path, dict[str, Any]]:
    args = argparse.Namespace(
        out=root / "stores", work=root / "work", revision="0" * 40, code_dir=ROOT, job_id=""
    )
    request = replace(build.request_from_list(snapshot_list, args, mark), rows_per_partition=3)
    return build.build_store(request)


def _linked(tmp_path: Path, **changes: Any) -> tuple[Path, list[Snapshot], Path, Path]:
    snapshot_list = scenario_list(tmp_path)
    snapshots = _snapshots(snapshot_list)
    ontology = ontology_history_double(
        tmp_path / "history", snapshots, MARK, changes=changes.get("ontology")
    )
    facts = protein_facts_double(
        tmp_path / "history", snapshots, MARK, changes=changes.get("facts")
    )
    return _name(snapshot_list, ontology, facts), snapshots, ontology, facts


def _rows(folder: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = pq.read_table(folder / "snapshots.parquet").to_pylist()
    return rows


def _places(folder: Path, axis: str | None = None) -> list[dict[str, Any]]:
    """The place rows of a store, in file order, of one axis when ``axis`` is given."""
    rows: list[dict[str, Any]] = pq.read_table(folder / SNAPSHOT_AXES).to_pylist()
    return [row for row in rows if axis is None or row["axis"] == axis]


def test_a_linked_store_records_each_snapshot_on_both_axes(tmp_path: Path) -> None:
    snapshot_list, snapshots, ontology, facts = _linked(tmp_path)
    code = build.main(
        [
            "--snapshots",
            str(snapshot_list),
            "--out",
            str(tmp_path / "cli"),
            "--work",
            str(tmp_path / "work-cli"),
            "--revision",
            "0" * 40,
            "--code-dir",
            str(ROOT),
        ]
    )
    assert code == 0
    folder, manifest = _build(tmp_path, snapshot_list)
    assert manifest["status"] == "complete" and manifest["format"] == 2
    assert manifest["history_stores"] == {
        "ontology_history": ontology.name,
        "protein_facts": facts.name,
    }
    assert manifest["snapshot_axes"] == {
        "ontology_history": len(snapshots),
        "protein_facts": len(snapshots),
    }
    rows = _rows(folder)
    folders = sorted({s.go_release for s in snapshots})
    on_go = _places(folder, "ontology_history")
    on_uniprot = _places(folder, "protein_facts")
    for row, snapshot, go, uniprot in zip(rows, snapshots, on_go, on_uniprot, strict=True):
        assert go["ordinal"] == uniprot["ordinal"] == row["ordinal"]
        assert go["axis_ordinal"] == folders.index(snapshot.go_release)
        assert go["placed_by_sha256"] == go_obo_sha256(snapshot.go_release.isoformat())
        assert row["obo_sha256"] == snapshot.obo_sha256 != go["placed_by_sha256"]
        assert uniprot["axis_ordinal"] == 0
        assert uniprot["placed_by_sha256"] == snapshot.uniprot_archive_sha256
        assert len(row["companion_sha256"]) == len(row["gaf_presence_sha256"]) == 64
    # No column of a snapshot names an axis any more.
    assert not {"go_ordinal", "uniprot_ordinal", "go_obo_sha256"} & set(rows[0])


def test_the_places_enter_the_build_id_and_an_unlinked_store_records_none(tmp_path: Path) -> None:
    snapshot_list, _, _, _ = _linked(tmp_path)
    _, linked = _build(tmp_path, snapshot_list)
    folder, unlinked = _build(tmp_path, _name(snapshot_list, None, None))
    assert unlinked["status"] == "complete" and "history_stores" not in unlinked
    assert unlinked["build_id"] != linked["build_id"]
    assert unlinked["files"]["keys.parquet"] == linked["files"]["keys.parquet"]
    # An unlinked store of format 2 says so with an empty file, never with a missing one.
    assert (folder / SNAPSHOT_AXES).is_file() and _places(folder) == []
    assert unlinked["files"][SNAPSHOT_AXES] != linked["files"][SNAPSHOT_AXES]


def test_a_view_at_an_earlier_mark_records_the_same_links(tmp_path: Path) -> None:
    snapshot_list, _, _, _ = _linked(tmp_path)
    folder, _ = _build(tmp_path, snapshot_list)
    earlier, manifest = _build(tmp_path, snapshot_list, mark=183)
    assert manifest["status"] == "complete"
    at_183 = _places(earlier)
    assert at_183 and at_183 == _places(folder)[: len(at_183)]


def _without_go_basic(rows: list[dict[str, Any]]) -> None:
    """The release of snapshot 172 holds no go-basic: its truth view is its go.obo."""
    rows[1]["go_obo_sha256"], rows[1]["go_basic_sha256"] = rows[1]["go_basic_sha256"], ""


def test_a_release_without_go_basic_is_read_through_its_go_obo(tmp_path: Path) -> None:
    """The 27 paired releases before go-basic (snapshots 89 to 117) link through go.obo."""
    snapshot_list, snapshots, _, _ = _linked(tmp_path, ontology=_without_go_basic)
    folder, manifest = _build(tmp_path, snapshot_list)
    assert manifest["status"] == "complete"
    row = _rows(folder)[1]
    place = _places(folder, "ontology_history")[1]
    assert row["release"] == snapshots[1].release and place["ordinal"] == row["ordinal"]
    assert place["placed_by_sha256"] == row["obo_sha256"] == snapshots[1].obo_sha256


def _break_obo(rows: list[dict[str, Any]]) -> None:
    rows[1]["go_basic_sha256"] = "f" * 64


def _break_go_obo_without_go_basic(rows: list[dict[str, Any]]) -> None:
    rows[1]["go_obo_sha256"], rows[1]["go_basic_sha256"] = "f" * 64, ""


def _unpair(rows: list[dict[str, Any]]) -> None:
    rows[2]["snapshots"] = []


def _other_archive(releases: list[dict[str, Any]], _: list[dict[str, Any]]) -> None:
    releases[0]["archive_sha256"] = "e" * 64


def _other_photo(_: list[dict[str, Any]], rows: list[dict[str, Any]]) -> None:
    rows[3]["photo_manifest_sha256"] = "d" * 64


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"ontology": _break_obo}, "truth view"),
        ({"ontology": _break_go_obo_without_go_basic}, "truth view"),
        ({"ontology": _unpair}, "not paired in the ontology history store"),
        ({"facts": _other_archive}, "another archive"),
        ({"facts": _other_photo}, "not the protein facts store's snapshot"),
    ],
)
def test_a_snapshot_placed_otherwise_refuses_the_build(
    tmp_path: Path, changes: dict[str, Any], reason: str
) -> None:
    snapshot_list, _, _, _ = _linked(tmp_path, **changes)
    with pytest.raises(StoreRefused, match=reason):
        _build(tmp_path, snapshot_list)


def test_a_history_store_that_does_not_hash_as_recorded_refuses_the_build(tmp_path: Path) -> None:
    snapshot_list, _, ontology, _ = _linked(tmp_path)
    with open(ontology / "ontology_facts.parquet", "ab") as handle:
        handle.write(b"x")
    with pytest.raises(StoreRefused, match="ontology history store"):
        _build(tmp_path, snapshot_list)


def test_a_list_names_its_axes_under_one_key_and_only_in_format_two() -> None:
    assert history_stores_of({"format": 2}, 2) is None
    assert history_stores_of({"history_stores": {}}, 2) is None
    both = {"ontology_history": "/a/x", "protein_facts": "/b/y"}
    with pytest.raises(StoreRefused, match="only a list of format 2"):
        history_stores_of({"history_stores": both}, 1)
    with pytest.raises(StoreRefused, match="cannot place a snapshot on"):
        history_stores_of({"history_stores": {**both, "interactions": "/c/z"}}, 2)
    named = history_stores_of({"history_stores": both}, 2)
    assert named is not None and named.record() == {"ontology_history": "x", "protein_facts": "y"}
    # One axis alone is a declaration the format can carry; what the platform holds is
    # narrower, and the loader is what refuses it (tests/test_presence_rows_hold_their_places).
    alone = history_stores_of({"history_stores": {"ontology_history": "/a/x"}}, 2)
    assert alone is not None and alone.record() == {"ontology_history": "x"}


def test_an_axis_that_places_another_count_of_snapshots_than_the_store_has_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The places are paired back to the snapshots by position, so the count is checked."""
    snapshots = [object(), object(), object()]
    short = [AxisPlace("ontology_history", 0, "a" * 64)]
    monkeypatch.setitem(PLACE_ON_AXIS, "ontology_history", lambda _s, _f: short)
    stores = HistoryStores({"ontology_history": Path("/a/x")})
    with pytest.raises(StoreRefused, match="placed 1 of the store's 3 snapshots"):
        snapshot_places(snapshots, stores)  # type: ignore[arg-type]
    monkeypatch.setitem(PLACE_ON_AXIS, "ontology_history", lambda _s, _f: short * 3)
    assert len(snapshot_places(snapshots, stores)) == 3  # type: ignore[arg-type]


def test_a_list_that_names_an_axis_anywhere_else_is_refused_and_not_read_as_unlinked() -> None:
    """The names lived at the top level before this format; a list written that way is loud."""
    with pytest.raises(StoreRefused, match="at its top level"):
        history_stores_of({"format": 2, "ontology_history": "/a/x", "protein_facts": "/b/y"}, 2)
    with pytest.raises(StoreRefused, match="at its top level"):
        history_stores_of({"format": 2, "protein_facts": "/b/y"}, 2)
    # A key of its own that is not the one key is a declaration of nothing, as it was before.
    assert history_stores_of({"format": 2, "history_store": {"protein_facts": "/b/y"}}, 2) is None


def test_an_axis_whose_folder_is_not_a_path_is_refused_by_name() -> None:
    """``Path`` of a list raises TypeError, which the cluster script reads as failed, not
    refused; the exit codes are there to tell a bad input from a broken build."""
    with pytest.raises(StoreRefused, match="name no folder"):
        history_stores_of({"history_stores": {"ontology_history": ["/a/x"]}}, 2)
    with pytest.raises(StoreRefused, match="name no folder"):
        history_stores_of({"history_stores": {"ontology_history": None}}, 2)
    with pytest.raises(StoreRefused, match="is a mapping of axis to folder"):
        history_stores_of({"history_stores": ["/a/x"]}, 2)
