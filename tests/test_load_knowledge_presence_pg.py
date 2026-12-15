"""``load_knowledge_presence`` on Postgres: a store declared as a set, then opened from its row.

The scenario's store at mark 194 (the photos of cuts 160 and 194 around lattice points 172
and 183), with the photos of cuts 160 and 194 loaded under the manifests the store was built
from. The loader writes one set row and one row per snapshot (each lattice point without a
cut photo, each photo naming its own), puts the store in the artifact store, and the reader
opens it from its row. The same manifest again is a no-op; a rebuild by another job is
another store with the same content digest. A store whose photo is not the loaded one, whose
photo's ontology is another GO release or other obo bytes, whose mark's photo is not loaded,
whose lattice point is the cut of a loaded photo, or whose builder is not this revision's is
refused before anything is written, and a snapshot row names a cut photo only when it is
one and holds no pairing after its GOA date. The reader refuses a set id no row has, a
folder that was changed or moved, a row whose content digest differs, and a store whose
builder is not the running revision's.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from protea.core.knowledge_presence.manifest import file_sha256
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers.cut_photos import make_photo
from tests.helpers.presence_stores import deployed_copy, photo_manifest_of, store_with_roles

pytestmark = pytest.mark.integration


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def artifacts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LocalFsArtifactStore:
    built = LocalFsArtifactStore(tmp_path / "artifacts")
    monkeypatch.setattr(load, "artifact_store", lambda: built)
    return built


def _photos(
    pg: Session, manifest: dict[str, Any], releases: tuple[int, ...] = (160, 194)
) -> list[CutPhoto]:
    """The loaded photos of ``releases``, each under the manifest and GO release of the store."""
    photos = []
    for release in releases:
        photo = make_photo(pg, [], cut=release)
        photo.manifest_sha256 = photo_manifest_of(manifest, release)
        _ontology(pg, photo).obo_version = f"releases/{_source(manifest, release)['go_release']}"
        photos.append(photo)
    pg.flush()
    return photos


def _source(manifest: dict[str, Any], release: int) -> dict[str, Any]:
    (source,) = (s for s in manifest["sources"] if int(s["release"]) == release)
    return dict(source)


def _ontology(pg: Session, photo: CutPhoto) -> OntologySnapshot:
    ontology = pg.get(OntologySnapshot, photo.ontology_snapshot_id)
    assert ontology is not None
    return ontology


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _load(pg: Session, folder: Path) -> dict[str, Any]:
    payload = {"store_dir": str(folder), "manifest_sha256": folder.name}
    result: dict[str, Any] = (
        load.LoadKnowledgePresenceOperation().execute(pg, payload, emit=_quiet).result
    )
    return result


def _counts(pg: Session) -> tuple[int, int]:
    sets = pg.scalar(select(func.count()).select_from(KnowledgePresenceSet))
    snapshots = pg.scalar(select(func.count()).select_from(KnowledgePresenceSnapshot))
    return int(sets or 0), int(snapshots or 0)


def test_a_store_is_declared_with_one_row_per_snapshot(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    photo_160, photo_194 = _photos(pg, manifest)
    result = _load(pg, folder)
    row = pg.get(KnowledgePresenceSet, uuid.UUID(result["set_id"]))
    assert row is not None and _counts(pg) == (1, 4)
    assert (row.mark_release, row.mark_cut_photo_id) == (194, photo_194.id)
    assert row.manifest_sha256 == folder.name and row.manifest == manifest
    assert row.store_sha256 == load.store_content_sha256(manifest["files"])
    assert row.alias_sha256 == load.record_sha256(manifest["aliases"])
    assert (
        row.build_id == manifest["build_id"]
        and row.builder_files_sha256 == manifest["builder_files"]
    )
    assert (row.builder_revision, row.builder_job_id) == ("0" * 40, "7")
    assert (row.key_rule, row.member_rule) == (load.KEY_RULE_OF_FORMAT[1], "truth_only")
    keys = pq.ParquetFile(folder / "keys.parquet").metadata.num_rows
    runs = pq.ParquetFile(folder / "members.parquet").metadata.num_rows
    assert (row.snapshots, row.presence_keys, row.member_runs) == (4, keys, runs)
    assert result["short_name"] == row.short_name and result["same_content_as"] == []
    snapshots = pg.scalars(
        select(KnowledgePresenceSnapshot)
        .where(KnowledgePresenceSnapshot.set_id == row.id)
        .order_by(KnowledgePresenceSnapshot.ordinal)
    ).all()
    assert [(s.ordinal, s.release, s.kind, s.cut_photo_id) for s in snapshots] == [
        (0, 160, "photo", photo_160.id),
        (1, 172, "lattice", None),
        (2, 183, "lattice", None),
        (3, 194, "photo", photo_194.id),
    ]
    for snapshot, record in zip(snapshots, manifest["snapshots"], strict=True):
        assert snapshot.photo_manifest_sha256 == photo_manifest_of(manifest, snapshot.release)
        assert (snapshot.photo_rows, snapshot.presence_keys) == (record["rows"], record["keys"])
    stored = load.local_folder(row.store_uri)
    assert row.store_uri == result["store_uri"] and stored.name == folder.name
    assert {name: file_sha256(stored / name) for name in manifest["files"]} == manifest["files"]
    assert file_sha256(load.local_folder(row.manifest_uri)) == folder.name
    opened_row, store = load.opened_store(pg, row.id)
    assert opened_row is row and store.mark == 194
    assert [s.release for s in store.snapshots] == [160, 172, 183, 194]


def test_the_same_manifest_again_is_a_no_op(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    _photos(pg, manifest)
    first = _load(pg, folder)
    again = _load(pg, folder)
    assert again == {"set_id": first["set_id"], "short_name": first["short_name"], "skipped": True}
    assert _counts(pg) == (1, 4)


def test_a_rebuild_by_another_job_is_another_store_with_the_same_content(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    first, manifest = store_with_roles(tmp_path, job_id="1")
    second, rebuilt = store_with_roles(tmp_path, job_id="2")
    assert first.name != second.name and manifest["files"] == rebuilt["files"]
    _photos(pg, manifest)
    loaded = _load(pg, first)
    assert _load(pg, second)["same_content_as"] == [loaded["short_name"]]
    assert _counts(pg) == (2, 8)


def _nothing_written(pg: Session, tmp_path: Path) -> None:
    assert _counts(pg) == (0, 0)
    assert not (tmp_path / "artifacts" / load.PREFIX).exists()


def test_a_store_whose_photo_is_not_the_loaded_one_is_refused(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    photo_160, _ = _photos(pg, manifest)
    photo_160.manifest_sha256 = "c" * 64
    pg.flush()
    with pytest.raises(KnowledgePresenceRefused, match="the loaded photo of cut 160 has c"):
        _load(pg, folder)
    _nothing_written(pg, tmp_path)


def test_a_store_whose_marks_photo_is_not_loaded_is_refused(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    _photos(pg, manifest, releases=(160,))
    with pytest.raises(KnowledgePresenceRefused, match="no photo of cut 194 is loaded"):
        _load(pg, folder)
    _nothing_written(pg, tmp_path)


def test_a_store_from_another_builder_is_refused_by_the_job(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    _photos(pg, manifest)
    deployed = deployed_copy(tmp_path, manifest)
    changed = deployed / "protea/core/knowledge_presence/read.py"
    changed.write_bytes(changed.read_bytes() + b"\n")
    monkeypatch.setattr(load, "DEPLOYED_ROOT", deployed)
    with pytest.raises(KnowledgePresenceRefused, match="invariant 28"):
        _load(pg, folder)
    _nothing_written(pg, tmp_path)


def test_a_snapshot_names_a_cut_photo_only_when_it_is_one(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    photo_160, _ = _photos(pg, manifest)
    row = pg.get(KnowledgePresenceSet, uuid.UUID(_load(pg, folder)["set_id"]))
    lattice = pg.get(KnowledgePresenceSnapshot, (row.id, 1))
    assert lattice is not None and lattice.kind == "lattice"
    lattice.cut_photo_id = photo_160.id
    with pytest.raises(IntegrityError, match="ck_knowledge_presence_snapshot_photo"):
        pg.flush()
    pg.rollback()


def test_a_photo_paired_with_another_ontology_is_refused(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    photo_160, _ = _photos(pg, manifest)
    ontology = _ontology(pg, photo_160)
    ontology.obo_version = "releases/2001-01-01"
    pg.flush()
    with pytest.raises(KnowledgePresenceRefused, match="has the ontology 'releases/2001-01-01'"):
        _load(pg, folder)
    _nothing_written(pg, tmp_path)
    ontology.obo_version = f"releases/{_source(manifest, 160)['go_release']}"
    ontology.obo_sha256 = "d" * 64
    pg.flush()
    with pytest.raises(KnowledgePresenceRefused, match="the store's obo file hashes to"):
        _load(pg, folder)
    _nothing_written(pg, tmp_path)
    ontology.obo_sha256 = _source(manifest, 160)["obo_sha256"]
    pg.flush()
    assert _load(pg, folder)["snapshots"] == 4


def test_a_lattice_point_at_a_loaded_photos_cut_is_refused(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    roles = {160: "lattice", 172: "lattice", 183: "lattice", 194: "photo"}
    folder, manifest = store_with_roles(tmp_path, roles)
    _photos(pg, manifest)
    with pytest.raises(
        KnowledgePresenceRefused, match="snapshot 160 is a 'lattice' snapshot, and a photo"
    ):
        _load(pg, folder)
    _nothing_written(pg, tmp_path)


def test_a_snapshot_row_holds_no_pairing_after_its_goa_date(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest = store_with_roles(tmp_path)
    _photos(pg, manifest)
    row = pg.get(KnowledgePresenceSet, uuid.UUID(_load(pg, folder)["set_id"]))
    lattice = pg.get(KnowledgePresenceSnapshot, (row.id, 1))
    assert lattice is not None
    lattice.go_release = date(2030, 1, 1)
    with pytest.raises(IntegrityError, match="ck_knowledge_presence_snapshot_counts"):
        pg.flush()
    pg.rollback()


def _loaded(pg: Session, tmp_path: Path) -> tuple[KnowledgePresenceSet, dict[str, Any]]:
    folder, manifest = store_with_roles(tmp_path)
    _photos(pg, manifest)
    row = pg.get(KnowledgePresenceSet, uuid.UUID(_load(pg, folder)["set_id"]))
    assert row is not None
    return row, manifest


def test_the_reader_refuses_an_unknown_set(pg: Session) -> None:
    unknown = uuid.uuid4()
    with pytest.raises(
        KnowledgePresenceRefused, match=f"no knowledge presence set has the id {unknown}"
    ):
        load.opened_store(pg, unknown)


def test_the_reader_refuses_a_changed_folder_or_a_changed_row(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    row, manifest = _loaded(pg, tmp_path)
    stored = load.local_folder(row.store_uri) / "keys.parquet"
    whole = stored.read_bytes()
    stored.write_bytes(whole + b"\0")
    with pytest.raises(KnowledgePresenceRefused, match="keys.parquet does not hash as"):
        load.opened_store(pg, row.id)
    stored.write_bytes(whole)
    recorded = row.store_sha256
    row.store_sha256 = "e" * 64
    pg.flush()
    with pytest.raises(KnowledgePresenceRefused, match="do not make the digest its row records"):
        load.opened_store(pg, row.id)
    row.store_sha256 = recorded
    row.store_uri = row.store_uri.replace(load.PREFIX, "moved")
    pg.flush()
    with pytest.raises(KnowledgePresenceRefused):
        load.opened_store(pg, row.id)


def test_the_reader_refuses_a_store_of_another_builder(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    row, manifest = _loaded(pg, tmp_path)
    deployed = deployed_copy(tmp_path, manifest)
    assert load.opened_store(pg, row.id, deployed)[1].mark == 194
    changed = deployed / "protea/core/knowledge_presence/keys.py"
    changed.write_bytes(changed.read_bytes() + b"\n")
    with pytest.raises(KnowledgePresenceRefused, match="invariant 28"):
        load.opened_store(pg, row.id, deployed)
