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
