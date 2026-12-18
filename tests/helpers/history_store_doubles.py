"""Ontology history and protein facts stores that place a presence scenario's snapshots.

A presence store of format 2 links its snapshots to the two history stores of its instance
(:mod:`protea.core.knowledge_presence.history_links`). The scenario's photos pair each
snapshot with an obo file and a UniProt archive of their own, which no real ontology history
or protein facts build reads, so these stores are written directly from the presence
snapshots: complete store folders, named by their manifest's sha256, that verify as their
builders' stores do and hold only what a link reads, the release rows. Every other content
file is an empty table of its schema, and the declared tables are this checkout's.

``changes`` edit a release or snapshot row before the store is written, to make a store that
places a snapshot otherwise; ``builder`` records this checkout's builder files, so a loader
of this revision accepts the store.
"""

from __future__ import annotations

import hashlib
import shutil
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence.manifest import (
    build_id,
    builder_files,
    file_sha256,
    write_manifest,
)
from protea.core.knowledge_presence.snapshots import Snapshot
from protea.core.ontology_history import manifest as ontology_layout
from protea.core.ontology_history.declared import TABLES
from protea.core.ontology_history.tables import SCHEMAS
from protea.core.protein_facts import files as facts_layout
from tests.helpers.presence_photos import ROOT

Rows = list[dict[str, Any]]


def _empty(schema: pa.Schema, path: Path) -> None:
    pq.write_table(schema.empty_table(), path)


def _named(staging: Path, manifest: dict[str, Any]) -> Path:
    sha256 = write_manifest(staging, manifest)
    folder = staging.parent / sha256
    if folder.exists():
        shutil.rmtree(folder)
    staging.rename(folder)
    return folder


def go_obo_sha256(folder: str) -> str:
    """The go.obo digest the double records for a GO release folder."""
    return hashlib.sha256(f"go.obo of {folder}".encode()).hexdigest()


def ontology_history_double(
    root: Path,
    snapshots: Sequence[Snapshot],
    mark: int,
    *,
    changes: Callable[[Rows], None] | None = None,
    builder: bool = True,
) -> Path:
    """An ontology history store pairing each GO release of ``snapshots`` with them."""
    staging = root / f".ontology-history-{mark}"
    staging.mkdir(parents=True)
    by_folder: dict[str, list[Snapshot]] = {}
    for snapshot in sorted(snapshots, key=lambda s: s.go_release):
        by_folder.setdefault(snapshot.go_release.isoformat(), []).append(snapshot)
    rows: Rows = []
    for ordinal, (folder, paired) in enumerate(sorted(by_folder.items())):
        rows.append(
            {
                "ordinal": ordinal,
                "folder": paired[0].go_release,
                "snapshots": [s.release for s in paired],
                "go_obo_bytes": 1,
                "go_obo_sha256": go_obo_sha256(folder),
                "data_version": f"releases/{folder}",
                "date_header": "",
                "format_version": "1.2",
                "go_basic_sha256": paired[0].obo_sha256,
                "go_basic_data_version": f"releases/{folder}",
                "go_plus_file": "none",
                "go_plus_sha256": "",
                "go_plus_json_sha256": "",
                "external2go_present": False,
                "go_references_sha256": "",
                "latest_datum_date": paired[0].go_release,
            }
        )
    if changes is not None:
        changes(rows)
    for name, schema in SCHEMAS.items():
        _empty(schema, staging / name)
    pq.write_table(
        pa.Table.from_pylist(rows, schema=SCHEMAS["ontology_releases.parquet"]),
        staging / "ontology_releases.parquet",
    )
    for name in TABLES:
        shutil.copyfile(ROOT / ontology_layout.DECLARED_FOLDER / name, staging / name)
    manifest = {
        "store": ontology_layout.STORE,
        "format": ontology_layout.FORMAT,
        "mark": mark,
        "revision": "0" * 40,
        "job_id": "11",
        "status": "complete",
        "refusals": [],
        "builder_files": ontology_layout.builder_files(ROOT) if builder else {},
        "declared_tables": {name: file_sha256(staging / name) for name in TABLES},
        "files": {name: file_sha256(staging / name) for name in ontology_layout.STORE_FILES},
        "sources": [
            {
                "folder": row["folder"].isoformat(),
                "kind": "go_obo",
                "name": "go.obo",
                "bytes": row["go_obo_bytes"],
                "sha256": row["go_obo_sha256"],
            }
            for row in rows
        ],
        "releases": [
            {
                "ordinal": row["ordinal"],
                "folder": row["folder"].isoformat(),
                "snapshots": list(row["snapshots"]),
            }
            for row in rows
        ],
    }
    return _named(staging, manifest)


def protein_facts_double(
    root: Path,
    snapshots: Sequence[Snapshot],
    mark: int,
    *,
    changes: Callable[[Rows, Rows], None] | None = None,
    builder: bool = True,
) -> Path:
    """A protein facts store pairing each UniProt release of ``snapshots`` with them."""
    staging = root / f".protein-facts-{mark}"
    staging.mkdir(parents=True)
    by_release: dict[str, Snapshot] = {}
    for snapshot in sorted(snapshots, key=lambda s: s.uniprot_published):
        by_release.setdefault(snapshot.uniprot_release, snapshot)
    releases: Rows = [
        {
            "ordinal": ordinal,
            "release": name,
            "published": snapshot.uniprot_published,
            "archive_sha256": snapshot.uniprot_archive_sha256,
            "flat_file_read": True,
            "flat_file_sha256": "",
            "facts_sha256": "",
            "entries": 0,
            "facts": 0,
        }
        for ordinal, (name, snapshot) in enumerate(by_release.items())
    ]
    ordinal_of = {row["release"]: row["ordinal"] for row in releases}
    rows: Rows = [
        {
            "ordinal": s.ordinal,
            "release": s.release,
            "goa_date": s.goa_date,
            "kind": s.role,
            "member_kind": s.member_kind,
            "photo_manifest_sha256": s.photo_manifest_sha256,
            "uniprot_release": s.uniprot_release,
            "uniprot_ordinal": ordinal_of[s.uniprot_release],
            "uniprot_gap_days": s.uniprot_gap_days,
            "same_day_pairing": False,
            "gaf_date_generated": "",
            "members": 0,
            "swiss_prot_members": 0,
            "outside_swiss_prot": 0,
            "seen_through_gaf": 0,
            "masked": 0,
        }
        for s in snapshots
    ]
    if changes is not None:
        changes(releases, rows)
    _empty(facts_layout.FACTS_SCHEMA, staging / facts_layout.FACTS)
    _empty(facts_layout.FACTS_SCHEMA, staging / facts_layout.SEEN)
    pq.write_table(
        pa.Table.from_pylist(releases, schema=facts_layout.RELEASES_SCHEMA),
        staging / facts_layout.RELEASES,
    )
    pq.write_table(
        pa.Table.from_pylist(rows, schema=facts_layout.SNAPSHOTS_SCHEMA),
        staging / facts_layout.SNAPSHOTS,
    )
    # The archive sha256 is what places a snapshot on this axis, so the double records it
    # as the builder does (protea/core/protein_facts/store.py's own source records).
    sources = [
        {
            "release": s.release,
            "uniprot_release": s.uniprot_release,
            "uniprot_archive_sha256": s.uniprot_archive_sha256,
        }
        for s in snapshots
    ]
    revision = "0" * 40
    manifest = {
        "store": "protein-facts",
        "format": facts_layout.FORMAT,
        "mark": mark,
        "status": "complete",
        "refusals": {},
        "build_id": build_id(sources, {"mark": mark, "format": facts_layout.FORMAT}, revision),
        "revision": revision,
        "job_id": "12",
        "builder_files": (
            builder_files(
                ROOT,
                entry_point=facts_layout.BUILDER_ENTRY_POINT,
                job=facts_layout.BUILDER_JOB,
            )
            if builder
            else {}
        ),
        "sources": sources,
        "snapshots": [
            {
                "release": row["release"],
                "uniprot_release": row["uniprot_release"],
                "uniprot_ordinal": row["uniprot_ordinal"],
            }
            for row in rows
        ],
        "files": {name: file_sha256(staging / name) for name in facts_layout.CONTENT_FILES},
    }
    return _named(staging, manifest)


__all__ = ["go_obo_sha256", "ontology_history_double", "protein_facts_double"]
