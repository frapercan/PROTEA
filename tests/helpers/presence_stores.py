"""Knowledge presence stores for the loader's tests: built, given roles, rewritten, deployed.

:func:`store_with_roles` builds the scenario's four snapshots (160, 172, 183 and 194, the
lattice of opening cut 194) as the cluster job does, with the roles the tests give them.
:func:`rewritten_store` makes a store folder whose manifest or content files were changed
after the build, re-hashed so that only the change can be refused: the folder is renamed to
its new manifest's sha256 and the manifest records the new files' sha256. :func:`deployed_copy`
copies the files a store's builder recorded, the revision a test then edits.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence.manifest import MANIFEST, canonical_json, file_sha256
from tests.helpers.presence_photos import ROOT, build_from, scenario_specs, write_snapshot_list

#: The roles of the scenario's snapshots in the loader's tests: two loaded photos around
#: two lattice points.
ROLES: Mapping[int, str] = {160: "photo", 172: "lattice", 183: "lattice", 194: "photo"}


def store_with_roles(
    root: Path, roles: Mapping[int, str] = ROLES, *, job_id: str = "7"
) -> tuple[Path, dict[str, Any]]:
    """The scenario's store at mark 194, each snapshot with its role in ``roles``."""
    specs = [replace(spec, role=roles[spec.release]) for spec in scenario_specs()]
    snapshot_list = write_snapshot_list(root, 194, specs)
    return build_from(root, snapshot_list, out=root / f"stores-{job_id}", job_id=job_id)


def rewritten_store(
    folder: Path,
    *,
    manifest: Callable[[dict[str, Any]], None] | None = None,
    snapshots: Callable[[list[dict[str, Any]]], None] | None = None,
    tables: Mapping[str, Callable[[list[dict[str, Any]]], None]] | None = None,
) -> Path:
    """A copy of ``folder`` with its manifest and its content files changed in place.

    ``snapshots`` edits the rows of ``snapshots.parquet``, ``tables`` the rows of any content
    file by name. Each change edits the decoded record; the copy is then hashed again, so it
    verifies as a store folder and only what changed is left to refuse.
    """
    copy = folder.parent / f"rewritten-{folder.name}"
    shutil.copytree(folder, copy)
    record: dict[str, Any] = json.loads((copy / MANIFEST).read_text(encoding="utf-8"))
    changes = dict(tables or {})
    if snapshots is not None:
        changes["snapshots.parquet"] = snapshots
    for name, change in changes.items():
        table = pq.read_table(copy / name)
        rows = table.to_pylist()
        change(rows)
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), copy / name)
        record["files"][name] = file_sha256(copy / name)
    if manifest is not None:
        manifest(record)
    blob = canonical_json(record)
    (copy / MANIFEST).write_bytes(blob)
    named = folder.parent / file_sha256(copy / MANIFEST)
    copy.rename(named)
    return named


def deployed_copy(root: Path, manifest: Mapping[str, Any]) -> Path:
    """The builder files a store recorded, copied from this checkout under ``root``."""
    deployed = root / "deployed"
    for name in manifest["builder_files"]:
        target = deployed / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, target)
    return deployed


def photo_manifest_of(manifest: Mapping[str, Any], release: int) -> str:
    """The sha256 of the photo manifest a store's snapshot of ``release`` was built from."""
    (source,) = (s for s in manifest["sources"] if int(s["release"]) == release)
    return str(source["photo_manifest_sha256"])
