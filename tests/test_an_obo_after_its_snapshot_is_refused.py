"""Invariant 5: nothing after the snapshot (and invariant 31 for the ontology history).

An obo file whose data-version is after its snapshot's GOA date, a UniProt release
published after it, and a UniProt release at or after the ceiling are each refused. The
ontology history refuses the same way for every GO file kind it reads (go.obo, go-basic,
go-plus in either serialization, a mapping file), whose own date is after the GOA date of
the earliest snapshot its release pairs with, and a release folder after that date.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pytest

from protea.core.knowledge_presence.snapshots import StoreRefused, read_snapshot_list, resolve_all
from protea.core.marks import UNIPROT_CEILING
from tests.helpers.ontology_history import (
    FOLDERS,
    scenario_store,
    write_archive,
    write_release_list,
)
from tests.helpers.presence_photos import scenario_specs, write_snapshot_list


def _refused(tmp_path: Path, **change: object) -> None:
    specs = [replace(scenario_specs()[0], **change)]
    snapshot_list = write_snapshot_list(tmp_path, 160, specs)
    with pytest.raises(StoreRefused):
        resolve_all(*read_snapshot_list(snapshot_list))


def test_an_obo_after_its_snapshot_is_refused(tmp_path: Path) -> None:
    _refused(tmp_path, go_release=date(2016, 11, 1) + timedelta(days=1))


def test_a_uniprot_release_published_after_its_snapshot_is_refused(tmp_path: Path) -> None:
    _refused(tmp_path, uniprot_published=date(2016, 11, 2))


def test_a_uniprot_release_at_the_ceiling_is_refused(tmp_path: Path) -> None:
    _refused(tmp_path, uniprot_release=UNIPROT_CEILING)


def test_an_obo_of_the_snapshot_day_is_read(tmp_path: Path) -> None:
    specs = [replace(scenario_specs()[0], go_release=date(2016, 11, 1))]
    (snapshot,) = resolve_all(*read_snapshot_list(write_snapshot_list(tmp_path, 160, specs)))
    assert snapshot.go_release == date(2016, 11, 1)


def test_an_obo_whose_folder_is_after_its_snapshot_is_refused(tmp_path: Path) -> None:
    """Invariant 31: the later of the header's date and the folder's is checked."""
    specs = [replace(scenario_specs()[0], go_release=date(2016, 10, 29))]
    listed = write_snapshot_list(tmp_path, 160, specs, obo_dir=tmp_path / "go" / "2016-11-02")
    with pytest.raises(StoreRefused, match="the obo file is GO 2016-11-02"):
        resolve_all(*read_snapshot_list(listed))


def test_an_obo_whose_header_cannot_be_read_is_dated_by_its_folder(tmp_path: Path) -> None:
    """GO wrote 2013-05-32 in a header (version 1 raised on it, section 2.10)."""
    specs = [replace(scenario_specs()[0], go_release=date(2016, 10, 29))]
    obo_dir = tmp_path / "go" / "2016-10-28"
    listed = write_snapshot_list(tmp_path, 160, specs, obo_dir=obo_dir)
    (obo,) = obo_dir.iterdir()
    obo.write_text(obo.read_text().replace("releases/2016-10-29", "2016-10-32"))
    (snapshot,) = resolve_all(*read_snapshot_list(listed))
    assert snapshot.go_release == date(2016, 10, 28)


def test_an_obo_with_no_date_and_no_dated_folder_is_refused(tmp_path: Path) -> None:
    specs = [replace(scenario_specs()[0], go_release=date(2016, 10, 29))]
    listed = write_snapshot_list(tmp_path, 160, specs)
    (obo,) = (tmp_path / "obo").iterdir()
    obo.write_text(obo.read_text().replace("data-version: releases/2016-10-29\n", ""))
    with pytest.raises(StoreRefused, match="no data-version date and no folder"):
        resolve_all(*read_snapshot_list(listed))


@pytest.mark.parametrize(
    ("path", "old", "new"),
    [
        ("go.obo", "releases/2016-01-31", "releases/2016-02-11"),
        ("go-basic.obo", "releases/2016-01-31", "releases/2016-02-11"),
        ("go-plus.obo", "releases/2016-02-01", "releases/2016-02-11"),
        ("external2go/ec2go", "2015-12-30", "2016-02-11"),
    ],
)
def test_a_go_file_after_its_snapshot_is_refused(
    tmp_path: Path, path: str, old: str, new: str
) -> None:
    write_archive(tmp_path / "archive")
    target = tmp_path / "archive" / FOLDERS[1] / path
    text = target.read_text(encoding="utf-8")
    assert old in text
    target.write_text(text.replace(old, new), encoding="utf-8")
    code, folder = scenario_store(tmp_path)
    assert code == 2 and folder is None


def test_a_go_plus_graph_after_its_snapshot_is_refused(tmp_path: Path) -> None:
    write_archive(tmp_path / "archive")
    target = tmp_path / "archive" / FOLDERS[3] / "go-plus.json"
    text = target.read_text(encoding="utf-8")
    assert "releases/2016-04-01/" in text
    target.write_text(
        text.replace("releases/2016-04-01/", "releases/2016-04-12/"), encoding="utf-8"
    )
    code, folder = scenario_store(tmp_path)
    assert code == 2 and folder is None


def test_a_go_folder_after_its_snapshot_is_refused(tmp_path: Path) -> None:
    write_archive(tmp_path / "archive")
    write_release_list(
        tmp_path / "list.tsv",
        [(150, "2016-01-12", "2016-01-01"), (151, "2016-01-31", "2016-02-01")],
    )
    code, folder = scenario_store(tmp_path)
    assert code == 2 and folder is None
