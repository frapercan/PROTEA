"""Invariant 4: the folder is the manifest's sha256, the build id the sha256 of the
sources, the parameters and the revision, and a folder whose files do not hash as
recorded is refused."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from protea.core.knowledge_presence.manifest import StoreUnverified, build_id, verify_folder
from tests.helpers.presence_photos import build_from, scenario_specs, write_snapshot_list


def test_presence_store_is_keyed_by_its_inputs(tmp_path: Path) -> None:
    folder, manifest = build_from(
        tmp_path / "a", write_snapshot_list(tmp_path / "a", 194, scenario_specs())
    )
    assert hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest() == folder.name
    assert manifest["build_id"] == build_id(
        manifest["sources"], {"mark": 194, "format": manifest["format"]}, manifest["revision"]
    )
    assert (
        build_id(manifest["sources"], {"mark": 194, "format": 1}, "1" * 40) != manifest["build_id"]
    )
    specs = scenario_specs()
    specs[0].rows = specs[0].rows[:-1]
    other, changed = build_from(tmp_path / "b", write_snapshot_list(tmp_path / "b", 194, specs))
    assert other.name != folder.name
    assert changed["build_id"] != manifest["build_id"]


def test_a_folder_whose_files_do_not_hash_is_refused(tmp_path: Path) -> None:
    folder, _ = build_from(tmp_path, write_snapshot_list(tmp_path, 194, scenario_specs()))
    verify_folder(folder)
    (folder / "support.parquet").write_bytes(b"changed")
    with pytest.raises(StoreUnverified):
        verify_folder(folder)
