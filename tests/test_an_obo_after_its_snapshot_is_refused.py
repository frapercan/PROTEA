"""Invariant 5: nothing after the snapshot.

An obo file whose data-version is after its snapshot's GOA date, a UniProt release
published after it, and a UniProt release at or after the ceiling are each refused.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pytest

from protea.core.knowledge_presence.snapshots import StoreRefused, read_snapshot_list, resolve_all
from protea.core.marks import UNIPROT_CEILING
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
