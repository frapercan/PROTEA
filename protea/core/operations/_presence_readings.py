"""What the readings of a declared knowledge presence store share: its axis, its ends, its files.

The two readings of section 8.5 of the knowledge-state data model that run on the platform,
``check_presence_against_window_truth`` and ``measure_knowledge_transitions``, open a store
declared by ``load_knowledge_presence`` and write their tables and record to the artifact
store, under ``knowledge-presence-readings/<store short name>/<reading>/<record sha256>/``,
the record naming every table's sha256. Nothing is fitted and no label after the store's
mark is read: the reader refuses every snapshot after it.
"""

from __future__ import annotations

import json
import tempfile
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core._end_ontology import EndOntology
from protea.core._own_graph_frame_data import load_end_ontology
from protea.core.code_revision import code_revision
from protea.core.file_stage import file_sha256
from protea.core.knowledge_presence.store import Store
from protea.core.method_write import artifact_store
from protea.core.operations._method_node import scratch_root
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
)

#: Where the readings of a store are written.
READINGS_PREFIX: Final[str] = "knowledge-presence-readings"
RECORD: Final[str] = "record.json"


def cut_axis(session: Session, row: KnowledgePresenceSet, release: int) -> EndOntology:
    """The ontology of the store's photo snapshot of ``release``; refused for another kind."""
    snapshot = session.execute(
        select(KnowledgePresenceSnapshot).where(
            KnowledgePresenceSnapshot.set_id == row.id,
            KnowledgePresenceSnapshot.release == release,
        )
    ).scalar_one_or_none()
    if snapshot is None or snapshot.cut_photo_id is None:
        raise KnowledgePresenceRefused(
            f"the store {row.short_name} holds no photo snapshot of cut {release}: a cut's "
            "axis is its photo's ontology"
        )
    photo = session.get(CutPhoto, snapshot.cut_photo_id)
    assert photo is not None  # the foreign key holds it
    return load_end_ontology(session, photo.ontology_snapshot_id)


def opening_cuts(session: Session, row: KnowledgePresenceSet) -> list[int]:
    """The releases of the store's photo snapshots, the opening cuts it can be read on."""
    found = session.scalars(
        select(KnowledgePresenceSnapshot.release)
        .where(
            KnowledgePresenceSnapshot.set_id == row.id,
            KnowledgePresenceSnapshot.cut_photo_id.is_not(None),
        )
        .order_by(KnowledgePresenceSnapshot.release)
    )
    return [int(release) for release in found]


def ordinal_of_corpus(
    session: Session, row: KnowledgePresenceSet, store: Store, annotation_set_id: uuid.UUID
) -> int:
    """The ordinal of the store's snapshot that is the photo of ``annotation_set_id``."""
    found = session.execute(
        select(KnowledgePresenceSnapshot.ordinal)
        .join(CutPhoto, CutPhoto.id == KnowledgePresenceSnapshot.cut_photo_id)
        .where(
            KnowledgePresenceSnapshot.set_id == row.id,
            CutPhoto.annotation_set_id == annotation_set_id,
        )
    ).scalar_one_or_none()
    if found is None:
        raise KnowledgePresenceRefused(
            f"the store {row.short_name} holds no snapshot whose photo loaded the corpus "
            f"{annotation_set_id}: a window's ends are photos the store holds"
        )
    return int(found)


def store_record(row: KnowledgePresenceSet, store: Store) -> dict[str, Any]:
    """What a reading records of the store it read."""
    return {
        "set_id": str(row.id),
        "short_name": row.short_name,
        "manifest_sha256": row.manifest_sha256,
        "store_sha256": row.store_sha256,
        "mark": int(store.mark),
        "snapshots": [int(s.release) for s in store.snapshots],
    }


def written_reading(
    row: KnowledgePresenceSet,
    reading: str,
    tables: Mapping[str, pa.Table],
    record: dict[str, Any],
) -> dict[str, Any]:
    """The tables and the record put in the artifact store; the record's sha256 and URIs."""
    with tempfile.TemporaryDirectory(prefix="protea-presence-", dir=scratch_root()) as scratch:
        work = Path(scratch)
        digests = {}
        for name, table in tables.items():
            pq.write_table(table, work / name, compression="zstd")
            digests[name] = file_sha256(work / name)
        document = {**record, "files": digests, "code_revision": code_revision()}
        blob = json.dumps(document, indent=1, sort_keys=True, default=str).encode()
        (work / RECORD).write_bytes(blob)
        sha = file_sha256(work / RECORD)
        prefix = f"{READINGS_PREFIX}/{row.short_name}/{reading}/{sha}"
        store = artifact_store()
        uris = {name: str(store.put(f"{prefix}/{name}", work / name)) for name in (*tables, RECORD)}
    return {"record_sha256": sha, "prefix": prefix, "files": uris}


__all__ = [
    "READINGS_PREFIX",
    "RECORD",
    "cut_axis",
    "opening_cuts",
    "ordinal_of_corpus",
    "store_record",
    "written_reading",
]
