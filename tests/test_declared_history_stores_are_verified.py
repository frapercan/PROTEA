"""The loaders of the stores declared beside the presence store verify a folder first (ADR-D75).

The shared flow (``protea.core.operations._declared_store``) and each kind's checks, without a
database: a real ontology history store and a real protein facts store, as their builders
write them, verify at this revision; a store built by other code (invariant 28), a declared
table that is not this revision's, a refused store, a mark after the platform's, another
build id, snapshots out of order, a GO or UniProt release that pairs no snapshot, a GO
release after the one that pairs the mark, a UniProt release published after its snapshot's
GOA date and one at the ceiling are refused. An observation store is refused by a revision
whose observation builder is not the one that built it (this revision holds its own), and
accepted by the revision that built it. A delivery
that would cross the disk floor is refused before any file is put (decision B8 (b)).
"""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence.manifest import builder_files, file_sha256, write_manifest
from protea.core.marks import UNIPROT_CEILING
from protea.core.ontology_history import manifest as ontology_layout
from protea.core.operations import _declared_store as declared
from protea.core.operations import _knowledge_presence_local_copy as local_copy
from protea.core.operations.load_observation_store import CONTENT_FILES, OBSERVATION
from protea.core.operations.load_ontology_history import (
    ONTOLOGY_HISTORY,
    descriptors,
    refuse_other_declared_tables,
)
from protea.core.operations.load_protein_facts import PROTEIN_FACTS
from protea.core.protein_facts.files import RELEASES
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers import ontology_history as history_scenario
from tests.helpers import protein_facts_photos as facts_scenario
from tests.helpers.presence_photos import ROOT
from tests.helpers.presence_stores import deployed_copy, rewritten_store

Refused = declared.DeclaredStoreRefused


def _ontology_history(tmp_path: Path) -> Path:
    code, folder = history_scenario.scenario_store(tmp_path)
    assert code == 0 and folder is not None
    return folder


def _protein_facts(tmp_path: Path) -> tuple[Path, dict[str, Any]]:
    specs = facts_scenario.scenario()
    specs[-1] = replace(specs[-1], role="photo")
    return facts_scenario.build(tmp_path, facts_scenario.write_list(tmp_path, 183, specs))


def test_a_real_ontology_history_store_verifies_at_this_revision(tmp_path: Path) -> None:
    folder = _ontology_history(tmp_path)
    verified = declared.verify_store(ONTOLOGY_HISTORY, folder, folder.name)
    assert verified.mark == 154 and verified.manifest["store"] == "ontology-history"
    short, long = descriptors(verified)
    assert short == f"ontology-history-154-4-releases-{folder.name[:12]}"
    assert "2016-01-01 to 2016-04-01" in long


def test_a_real_protein_facts_store_verifies_at_this_revision(tmp_path: Path) -> None:
    folder, manifest = _protein_facts(tmp_path)
    assert manifest["status"] == "complete"
    verified = declared.verify_store(PROTEIN_FACTS, folder, folder.name)
    assert verified.mark == 183


def test_a_store_built_by_other_code_is_refused(tmp_path: Path) -> None:
    folder = _ontology_history(tmp_path)
    manifest = json.loads((folder / "manifest.json").read_text())
    deployed = deployed_copy(tmp_path, manifest)
    shutil.copytree(
        ROOT / ontology_layout.DECLARED_FOLDER, deployed / ontology_layout.DECLARED_FOLDER
    )
    declared.verify_store(ONTOLOGY_HISTORY, folder, folder.name, deployed)
    with open(deployed / "protea/core/ontology_history/events.py", "a") as handle:
        handle.write("\n# another revision\n")
    with pytest.raises(Refused, match="invariant 28"):
        declared.verify_store(ONTOLOGY_HISTORY, folder, folder.name, deployed)


def test_a_declared_table_that_is_not_this_revisions_is_refused(tmp_path: Path) -> None:
    folder = _ontology_history(tmp_path)
    manifest = json.loads((folder / "manifest.json").read_text())
    refuse_other_declared_tables(manifest, ROOT)
    deployed = tmp_path / "deployed"
    shutil.copytree(
        ROOT / ontology_layout.DECLARED_FOLDER, deployed / ontology_layout.DECLARED_FOLDER
    )
    with open(deployed / ontology_layout.DECLARED_FOLDER / "go_ref_renumbering.tsv", "a") as h:
        h.write("GO_REF:0000999\tGO_REF:0000998\n")
    with pytest.raises(Refused, match=r"declared tables \['go_ref_renumbering.tsv'\]"):
        refuse_other_declared_tables(manifest, deployed)


def _unpaired_trailing_release(manifest: dict[str, Any]) -> None:
    releases = manifest["releases"]
    releases.append({"ordinal": len(releases), "folder": "2030-01-01", "snapshots": []})


def _trailing_release_after_the_marks(manifest: dict[str, Any]) -> None:
    releases = manifest["releases"]
    earlier = releases[0]["snapshots"][0]
    releases.append({"ordinal": len(releases), "folder": "2030-01-01", "snapshots": [earlier]})


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda m: m.update(status="refused"), "is 'refused'"),
        (lambda m: m.update(mark=228), "platform's mark"),
        (lambda m: m.update(format=9), "of format 9"),
        (lambda m: m.update(store="protein-facts"), "this loader reads ontology history"),
        (lambda m: m["releases"][-1].update(snapshots=[155]), "none may be after the mark"),
        (lambda m: m["releases"].reverse(), "ordinals 0, 1"),
        (_unpaired_trailing_release, "pair no snapshot"),
        (_trailing_release_after_the_marks, "no GO release may come after"),
    ],
)
def test_an_ontology_history_store_is_refused_before_anything_is_written(
    tmp_path: Path, change: Any, reason: str
) -> None:
    folder = rewritten_store(_ontology_history(tmp_path), manifest=change)
    with pytest.raises(Refused, match=reason):
        declared.verify_store(ONTOLOGY_HISTORY, folder, folder.name)


def _lattice_mark(rows: list[dict[str, Any]]) -> None:
    rows[-1]["kind"] = "lattice"


def _out_of_order(rows: list[dict[str, Any]]) -> None:
    rows[1]["release"], rows[2]["release"] = rows[2]["release"], rows[1]["release"]


def _unpaired_trailing_uniprot_release(rows: list[dict[str, Any]]) -> None:
    rows.append({**rows[-1], "ordinal": len(rows), "release": "2030_01"})


def _published_after_its_snapshot(rows: list[dict[str, Any]]) -> None:
    rows[0]["published"] = date(2030, 1, 1)


def _first_release_at_the_ceiling(rows: list[dict[str, Any]]) -> None:
    rows[0]["release"] = UNIPROT_CEILING


def _its_snapshots_at_the_ceiling(rows: list[dict[str, Any]]) -> None:
    for row in rows:
        if row["uniprot_ordinal"] == 0:
            row["uniprot_release"] = UNIPROT_CEILING


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"manifest": lambda m: m.update(build_id="0" * 64)}, "build id"),
        ({"snapshots": _lattice_mark}, "last snapshot is 183 of kind 'lattice'"),
        ({"snapshots": _out_of_order}, "does not come after"),
        ({"tables": {RELEASES: _unpaired_trailing_uniprot_release}}, "pair no snapshot"),
        ({"tables": {RELEASES: _published_after_its_snapshot}}, "after its GOA date"),
        (
            {
                "tables": {RELEASES: _first_release_at_the_ceiling},
                "snapshots": _its_snapshots_at_the_ceiling,
            },
            f"is at or after {UNIPROT_CEILING}",
        ),
    ],
)
def test_a_protein_facts_store_is_refused_before_anything_is_written(
    tmp_path: Path, changes: dict[str, Any], reason: str
) -> None:
    folder, _ = _protein_facts(tmp_path)
    folder = rewritten_store(folder, **changes)
    with pytest.raises(Refused, match=reason):
        declared.verify_store(PROTEIN_FACTS, folder, folder.name)


def _observation_store(root: Path, recorded: dict[str, str], **extra: Any) -> Path:
    staging = root / ".observation"
    staging.mkdir(parents=True)
    for name in CONTENT_FILES:
        pq.write_table(pa.table({"count": pa.array([1], pa.int64())}), staging / name)
    manifest = {
        "store": "observation",
        "format": 1,
        "mark": 211,
        "status": "complete",
        "revision": "0" * 40,
        "job_id": "13",
        "builder_files": recorded,
        "knowledge_presence": "a" * 64,
        "ontology_history": "b" * 64,
        "files": {name: file_sha256(staging / name) for name in CONTENT_FILES},
        **extra,
    }
    folder = root / write_manifest(staging, manifest)
    staging.rename(folder)
    return folder


def _observation_builder(root: Path) -> Path:
    deployed = root / "deployed"
    entry = deployed / "protea/core/observation_model/build.py"
    entry.parent.mkdir(parents=True)
    entry.write_text('"""The observation model\'s builder."""\n')
    (deployed / OBSERVATION.job).parent.mkdir(parents=True)
    (deployed / OBSERVATION.job).write_text("#!/bin/bash\n")
    return deployed


def test_an_observation_store_is_read_by_the_revision_that_built_it(tmp_path: Path) -> None:
    deployed = _observation_builder(tmp_path)
    recorded = builder_files(deployed, entry_point=OBSERVATION.entry_point, job=OBSERVATION.job)
    folder = _observation_store(tmp_path / "stores", recorded)
    with pytest.raises(Refused, match="built by other code than this revision's"):
        declared.verify_store(OBSERVATION, folder, folder.name)
    with pytest.raises(Refused, match="no builder of observation stores"):
        declared.verify_store(OBSERVATION, folder, folder.name, tmp_path / "no-builder")
    verified = declared.verify_store(OBSERVATION, folder, folder.name, deployed)
    assert verified.manifest["knowledge_presence"] == "a" * 64


def test_an_observation_store_names_the_stores_it_read(tmp_path: Path) -> None:
    deployed = _observation_builder(tmp_path)
    recorded = builder_files(deployed, entry_point=OBSERVATION.entry_point, job=OBSERVATION.job)
    folder = _observation_store(tmp_path / "stores", recorded, ontology_history="")
    with pytest.raises(Refused, match="names no ontology_history store"):
        declared.verify_store(OBSERVATION, folder, folder.name, deployed)


def test_a_delivery_that_would_cross_the_disk_floor_puts_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = _ontology_history(tmp_path)
    verified = declared.verify_store(ONTOLOGY_HISTORY, folder, folder.name)
    store = LocalFsArtifactStore(tmp_path / "artifacts")
    monkeypatch.setenv(local_copy.STORE_CACHE_ENV, str(tmp_path / "cache"))
    monkeypatch.setenv(local_copy.DISK_FLOOR_ENV, str(shutil.disk_usage(tmp_path).free))
    with pytest.raises(Refused, match="under the floor"):
        declared.deliver(ONTOLOGY_HISTORY, store, verified)
    assert not (tmp_path / "artifacts").exists() or not any((tmp_path / "artifacts").rglob("*.*"))
    monkeypatch.setenv(local_copy.DISK_FLOOR_ENV, "0")
    store_uri, manifest_uri, replaced = declared.deliver(ONTOLOGY_HISTORY, store, verified)
    assert store_uri.endswith(f"ontology-history/154/{folder.name}") and replaced == []
    assert manifest_uri.endswith(f"{folder.name}/manifest.json")
    keys = declared.store_keys(ONTOLOGY_HISTORY, 154, folder.name)
    assert len(keys) == len(ontology_layout.STORE_FILES) + 1
    assert declared.deliver(ONTOLOGY_HISTORY, store, verified) == (store_uri, manifest_uri, [])
