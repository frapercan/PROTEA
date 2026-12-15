"""Invariant 30 on dev: a loaded ontology is joined to the store by its file, never by folder.

The dev half of invariant 30 (the addendum, 2.7 rule 4) runs
``scripts/check_ontology_history_truth_views.py``, which hands the loaded snapshots to
:func:`protea.core.ontology_history.loaded.compare_loaded`: each is joined to one file of
the store by its OBO sha256, else by its data-version as written; its view is compared with
the view the store's truth check recorded for that file; a snapshot the store does not hold
is counted, never read; a view that differs or cannot be read is a difference, and the
script exits non-zero on any.
"""

from __future__ import annotations

import hashlib
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.ontology_history import read
from protea.core.ontology_history.loaded import LoadedSnapshot, compare_loaded
from tests.helpers.ontology_history import FOLDERS, scenario_store, truth_view_check_script


def test_a_loaded_ontology_is_joined_by_its_file_and_compared_by_its_view(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    archive = tmp_path / "archive"
    basic_last = archive / FOLDERS[3] / "go-basic.obo"
    basic_second = archive / FOLDERS[1] / "go-basic.obo"
    releases = pq.read_table(folder / "ontology_releases.parquet").to_pylist()
    files = {
        "by-sha": basic_last,
        "by-version": basic_second,
        "differs": basic_second,
        "unreadable": basic_second,
    }

    def view_of(snapshot_id: str) -> EndOntology:
        if snapshot_id == "unreadable":
            raise ValueError("ontology snapshot unreadable has no alias rows")
        view = read_end_ontology(files[snapshot_id])
        if snapshot_id == "differs":
            live = dict(view.live)
            live.pop(next(iter(live)))
            return replace(view, live=live)
        return view

    loaded = [
        LoadedSnapshot("by-sha", "as loaded", hashlib.sha256(basic_last.read_bytes()).hexdigest()),
        LoadedSnapshot("by-version", releases[1]["go_basic_data_version"], None),
        LoadedSnapshot("differs", releases[1]["go_basic_data_version"], "0" * 64),
        LoadedSnapshot("unreadable", releases[1]["go_basic_data_version"], None),
        LoadedSnapshot("later", "releases/2099-01-01", "f" * 64),
    ]
    found = compare_loaded(store, loaded, view_of)
    rows = {row["snapshot_id"]: row for row in found["compared"]}
    assert (rows["by-sha"]["joined_by"], rows["by-sha"]["folder"]) == ("sha256", FOLDERS[3])
    assert rows["by-sha"]["file"] == "go-basic.obo" and rows["by-sha"]["equal"]
    assert rows["by-version"]["joined_by"] == "data_version" and rows["by-version"]["equal"]
    assert not rows["differs"]["equal"]
    assert not rows["unreadable"]["equal"] and "alias rows" in rows["unreadable"]["error"]
    assert found["differ"] == 2 and found["not_in_store"] == 1
    script = truth_view_check_script()
    assert script.status(found) == 1
    assert script.status({**found, "differ": 0}) == 0
    assert script.status({**found, "compared": []}) == 2
