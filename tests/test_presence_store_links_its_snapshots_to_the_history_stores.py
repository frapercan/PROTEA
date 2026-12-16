"""A store of format 2 places each snapshot in the ontology history and protein facts stores.

The addendum's section 4.4 (landing L5, ADR-D75): a format-2 list that names the two history
stores has ``snapshots.parquet`` record each snapshot's ordinal on the GO axis with its GO
release's go.obo sha256 and its ordinal on the UniProt axis, and the manifest and the build id
name both stores. Every link is verified: a snapshot the ontology history store pairs with
another obo file than its truth view (go-basic where the release holds one, else go.obo,
as for the paired releases before go-basic) or does not pair, a snapshot the protein facts
store places on another archive or photo, a history store whose files do not hash as
recorded, and a list that names one store, or names them in format 1, refuse the build. A
view at an earlier mark that names the same stores records the same links (invariant 7).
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
from protea.core.knowledge_presence.history_links import history_stores_of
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
    declared["ontology_history"] = str(ontology) if ontology else None
    declared["protein_facts"] = str(facts) if facts else None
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
    rows = _rows(folder)
    folders = sorted({s.go_release for s in snapshots})
    for row, snapshot in zip(rows, snapshots, strict=True):
        assert row["go_ordinal"] == folders.index(snapshot.go_release)
        assert row["go_obo_sha256"] == go_obo_sha256(snapshot.go_release.isoformat())
        assert row["obo_sha256"] == snapshot.obo_sha256 != row["go_obo_sha256"]
        assert row["uniprot_ordinal"] == 0
        assert len(row["companion_sha256"]) == len(row["gaf_presence_sha256"]) == 64


def test_the_links_enter_the_build_id_and_an_unlinked_store_records_none(tmp_path: Path) -> None:
    snapshot_list, _, _, _ = _linked(tmp_path)
    _, linked = _build(tmp_path, snapshot_list)
    folder, unlinked = _build(tmp_path, _name(snapshot_list, None, None))
    assert unlinked["status"] == "complete" and "history_stores" not in unlinked
    assert unlinked["build_id"] != linked["build_id"]
    assert unlinked["files"]["keys.parquet"] == linked["files"]["keys.parquet"]
    for row in _rows(folder):
        assert (row["go_ordinal"], row["go_obo_sha256"], row["uniprot_ordinal"]) == (
            None,
            None,
            None,
        )


def test_a_view_at_an_earlier_mark_records_the_same_links(tmp_path: Path) -> None:
    snapshot_list, _, _, _ = _linked(tmp_path)
    folder, _ = _build(tmp_path, snapshot_list)
    earlier, manifest = _build(tmp_path, snapshot_list, mark=183)
    assert manifest["status"] == "complete"
    fields = ("release", "go_ordinal", "go_obo_sha256", "uniprot_ordinal")
    at_183 = [{f: row[f] for f in fields} for row in _rows(earlier)]
    assert at_183 == [{f: row[f] for f in fields} for row in _rows(folder)][: len(at_183)]


def _without_go_basic(rows: list[dict[str, Any]]) -> None:
    """The release of snapshot 172 holds no go-basic: its truth view is its go.obo."""
    rows[1]["go_obo_sha256"], rows[1]["go_basic_sha256"] = rows[1]["go_basic_sha256"], ""


def test_a_release_without_go_basic_is_read_through_its_go_obo(tmp_path: Path) -> None:
    """The 27 paired releases before go-basic (snapshots 89 to 117) link through go.obo."""
    snapshot_list, snapshots, _, _ = _linked(tmp_path, ontology=_without_go_basic)
    folder, manifest = _build(tmp_path, snapshot_list)
    assert manifest["status"] == "complete"
    row = _rows(folder)[1]
    assert row["release"] == snapshots[1].release
    assert row["go_obo_sha256"] == row["obo_sha256"] == snapshots[1].obo_sha256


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


def test_a_list_names_both_stores_or_neither_and_only_in_format_two() -> None:
    assert history_stores_of({"format": 2}, 2) is None
    with pytest.raises(StoreRefused, match="both history stores or neither"):
        history_stores_of({"ontology_history": "/a"}, 2)
    with pytest.raises(StoreRefused, match="only a list of format 2"):
        history_stores_of({"ontology_history": "/a", "protein_facts": "/b"}, 1)
    named = history_stores_of({"ontology_history": "/a/x", "protein_facts": "/b/y"}, 2)
    assert named is not None and named.record() == {"ontology_history": "x", "protein_facts": "y"}
