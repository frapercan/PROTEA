"""The stores declared beside the presence store, on Postgres (ADR-D75).

``load_ontology_history`` and ``load_protein_facts`` declare a real store of each kind with one
row that names the loaded photo of its mark, deliver its files to the artifact store and
open it again from its row; the same manifest again is a no-op. A store whose mark's photo
is not loaded, that pairs a loaded photo's cut with another GO release than the loaded
ontology's, or whose photo is not the loaded one is refused before anything is written.

A presence store of format 2 linked to the two history stores is declared only after both:
its row names them, and each snapshot row records its format, its companion and its
ordinals; a snapshot the declared stores place otherwise, or with another go.obo, is
refused. An observation store is declared after the presence and ontology history stores
it read, and names both; one that read another ontology history store than the one its
presence store is linked to, or a presence store linked to none, is refused.
"""

from __future__ import annotations

import argparse
import json
import uuid
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from protea.core.knowledge_presence import build
from protea.core.knowledge_presence.history_links import SNAPSHOT_AXES
from protea.core.knowledge_presence.manifest import builder_files, file_sha256, write_manifest
from protea.core.knowledge_presence.snapshots import read_snapshot_list, resolve_all
from protea.core.operations import _declared_store as declared
from protea.core.operations import _knowledge_presence_local_copy as local_copy
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from protea.core.operations.load_observation_store import (
    CONTENT_FILES,
    OBSERVATION,
    LoadObservationStoreOperation,
)
from protea.core.operations.load_ontology_history import (
    ONTOLOGY_HISTORY,
    LoadOntologyHistoryOperation,
    opened_ontology_history,
)
from protea.core.operations.load_protein_facts import (
    LoadProteinFactsOperation,
    opened_protein_facts,
)
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    ObservationSet,
    OntologyHistorySet,
    ProteinFactsSet,
)
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
    KnowledgePresenceSnapshotAxis,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers import ontology_history as history_scenario
from tests.helpers import protein_facts_photos as facts_scenario
from tests.helpers.cut_photos import make_photo
from tests.helpers.history_store_doubles import ontology_history_double, protein_facts_double
from tests.helpers.presence_companions import scenario_list
from tests.helpers.presence_photos import ROOT, scenario_specs
from tests.helpers.presence_stores import ROLES, photo_manifest_of, rewritten_store

pytestmark = pytest.mark.integration

Refused = declared.DeclaredStoreRefused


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
    monkeypatch.setattr(declared, "artifact_store", lambda: built)
    monkeypatch.setattr(load, "artifact_store", lambda: built)
    monkeypatch.setenv(local_copy.STORE_CACHE_ENV, str(tmp_path / "cache"))
    monkeypatch.setenv(local_copy.DISK_FLOOR_ENV, "0")
    return built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _payload(folder: Path) -> dict[str, Any]:
    return {"store_dir": str(folder), "manifest_sha256": folder.name}


def _ontology(pg: Session, photo: CutPhoto) -> OntologySnapshot:
    ontology = pg.get(OntologySnapshot, photo.ontology_snapshot_id)
    assert ontology is not None
    return ontology


def _count(pg: Session, model: Any) -> int:
    return int(pg.scalar(select(func.count()).select_from(model)) or 0)


def _history_store(tmp_path: Path) -> Path:
    code, folder = history_scenario.scenario_store(tmp_path / "ontology")
    assert code == 0 and folder is not None
    return folder


def test_an_ontology_history_store_is_declared_and_opened_from_its_row(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder = _history_store(tmp_path)
    photo = make_photo(pg, [], cut=154)
    # The folder is 2016-04-01; the truth view inside it calls itself releases/2016-03-31,
    # and a loaded photo is named after the file, not after the archive path it came from.
    _ontology(pg, photo).obo_version = "releases/2016-03-31"
    pg.flush()
    result = LoadOntologyHistoryOperation().execute(pg, _payload(folder), emit=_quiet).result
    row = pg.get(OntologyHistorySet, uuid.UUID(result["set_id"]))
    assert row is not None and (row.mark_release, row.mark_cut_photo_id) == (154, photo.id)
    assert (row.go_releases, str(row.first_go_release), str(row.last_go_release)) == (
        4,
        "2016-01-01",
        "2016-04-01",
    )
    assert row.manifest_sha256 == folder.name and row.ontology_facts > 0
    assert row.declared_tables_sha256 == row.manifest["declared_tables"]
    assert row.store_uri.endswith(f"ontology-history/154/{folder.name}")
    keys = declared.store_keys(ONTOLOGY_HISTORY, 154, folder.name)
    assert all((artifacts.root / key).is_file() for key in keys.values())
    again = LoadOntologyHistoryOperation().execute(pg, _payload(folder), emit=_quiet).result
    assert again == {"set_id": result["set_id"], "short_name": row.short_name, "skipped": True}
    opened, verified = opened_ontology_history(pg, row.id)
    assert opened.id == row.id and verified.manifest_sha256 == folder.name
    assert verified.folder == artifacts.root / ONTOLOGY_HISTORY.prefix / "154" / folder.name


@pytest.mark.parametrize(
    ("version", "reason"),
    [("releases/2016-03-01", "pairs its mark with GO 2016-03-31"), (None, "no photo of cut 154")],
)
def test_an_ontology_history_store_is_refused_before_anything_is_written(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path, version: str | None, reason: str
) -> None:
    folder = _history_store(tmp_path)
    if version is not None:
        _ontology(pg, make_photo(pg, [], cut=154)).obo_version = version
        pg.flush()
    with pytest.raises(Refused, match=reason):
        LoadOntologyHistoryOperation().execute(pg, _payload(folder), emit=_quiet)
    assert _count(pg, OntologyHistorySet) == 0 and not any(artifacts.root.rglob("*.*"))


def test_every_loaded_photo_the_store_pairs_has_the_ontology_it_pairs(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    """Snapshot 152 is paired with GO 2016-02-28: its loaded photo may not hold another.

    That release sits in the folder ``2016-03-01`` and its go-basic view is another build,
    which calls itself ``releases/2016-02-28``. The pairing is read from the file, so neither
    the folder's own date nor the date of the folder before it stands in for it.
    """
    folder = _history_store(tmp_path)
    _ontology(pg, make_photo(pg, [], cut=154)).obo_version = "releases/2016-03-31"
    _ontology(pg, make_photo(pg, [], cut=152)).obo_version = "releases/2016-02-01"
    pg.flush()
    with pytest.raises(Refused, match="the store pairs cut 152 with GO 2016-02-28"):
        LoadOntologyHistoryOperation().execute(pg, _payload(folder), emit=_quiet)
    assert _count(pg, OntologyHistorySet) == 0


def _facts_store(tmp_path: Path) -> tuple[Path, list[dict[str, Any]]]:
    specs = facts_scenario.scenario()
    specs[-1] = replace(specs[-1], role="photo")
    root = tmp_path / "facts"
    folder, _ = facts_scenario.build(root, facts_scenario.write_list(root, 183, specs))
    return folder, pq.read_table(folder / "snapshots.parquet").to_pylist()


def test_a_protein_facts_store_is_declared_and_opened_from_its_row(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, rows = _facts_store(tmp_path)
    photo = make_photo(pg, [], cut=183)
    photo.manifest_sha256 = rows[-1]["photo_manifest_sha256"]
    pg.flush()
    result = LoadProteinFactsOperation().execute(pg, _payload(folder), emit=_quiet).result
    row = pg.get(ProteinFactsSet, uuid.UUID(result["set_id"]))
    assert row is not None and (row.mark_release, row.mark_cut_photo_id) == (183, photo.id)
    assert (row.uniprot_releases, row.snapshots) == (3, 4) and row.protein_facts > 0
    assert row.build_id == row.manifest["build_id"] and row.store_bytes > 0
    opened, _ = opened_protein_facts(pg, row.id)
    assert opened.id == row.id


def test_a_protein_facts_store_whose_photo_is_not_the_loaded_one_is_refused(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, _ = _facts_store(tmp_path)
    make_photo(pg, [], cut=183)
    pg.flush()
    with pytest.raises(Refused, match="the loaded photo of cut 183 is"):
        LoadProteinFactsOperation().execute(pg, _payload(folder), emit=_quiet)
    assert _count(pg, ProteinFactsSet) == 0


def _linked_store(tmp_path: Path) -> tuple[Path, dict[str, Any], Path, Path]:
    specs = [replace(spec, role=ROLES[spec.release]) for spec in scenario_specs()]
    snapshot_list = scenario_list(tmp_path, 194, specs)
    _, sources = read_snapshot_list(snapshot_list)
    snapshots = resolve_all(194, sources)
    ontology = ontology_history_double(tmp_path / "history", snapshots, 194)
    facts = protein_facts_double(tmp_path / "history", snapshots, 194)
    listed = json.loads(snapshot_list.read_text(encoding="utf-8"))
    listed["history_stores"] = {
        "ontology_history": str(ontology),
        "protein_facts": str(facts),
    }
    snapshot_list.write_text(json.dumps(listed), encoding="utf-8")
    args = argparse.Namespace(
        out=tmp_path / "stores", work=tmp_path / "work", revision="0" * 40, code_dir=ROOT, job_id=""
    )
    request = replace(build.request_from_list(snapshot_list, args), rows_per_partition=3)
    folder, manifest = build.build_store(request)
    assert manifest["status"] == "complete"
    return folder, manifest, ontology, facts


def _photos(pg: Session, manifest: dict[str, Any]) -> None:
    for release in (160, 194):
        photo = make_photo(pg, [], cut=release)
        photo.manifest_sha256 = photo_manifest_of(manifest, release)
        (source,) = (s for s in manifest["sources"] if int(s["release"]) == release)
        _ontology(pg, photo).obo_version = f"releases/{source['go_release']}"
    pg.flush()


def _declare_history(pg: Session, ontology: Path, facts: Path) -> None:
    LoadOntologyHistoryOperation().execute(pg, _payload(ontology), emit=_quiet)
    LoadProteinFactsOperation().execute(pg, _payload(facts), emit=_quiet)


def test_a_linked_presence_store_is_declared_after_both_history_stores(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path
) -> None:
    folder, manifest, ontology, facts = _linked_store(tmp_path)
    _photos(pg, manifest)
    with pytest.raises(KnowledgePresenceRefused, match="not declared: load it first"):
        load.LoadKnowledgePresenceOperation().execute(pg, _payload(folder), emit=_quiet)
    assert _count(pg, KnowledgePresenceSet) == 0
    _declare_history(pg, ontology, facts)
    result = load.LoadKnowledgePresenceOperation().execute(pg, _payload(folder), emit=_quiet)
    row = pg.get(KnowledgePresenceSet, uuid.UUID(result.result["set_id"]))
    assert row is not None and result.result["linked"] is True
    assert f"ontology_history {ontology.name[:12]}" in row.description
    assert f"protein_facts {facts.name[:12]}" in row.description
    history = pg.execute(select(OntologyHistorySet)).scalar_one()
    protein = pg.execute(select(ProteinFactsSet)).scalar_one()
    assert (row.ontology_history_set_id, row.protein_facts_set_id) == (history.id, protein.id)
    snapshots = pg.execute(
        select(KnowledgePresenceSnapshot).order_by(KnowledgePresenceSnapshot.ordinal)
    ).scalars()
    stored = pq.read_table(folder / "snapshots.parquet").to_pylist()
    for snapshot, written in zip(snapshots, stored, strict=True):
        assert snapshot.format == 2
        assert snapshot.companion_sha256 == written["companion_sha256"]
        assert snapshot.gaf_presence_sha256 == written["gaf_presence_sha256"]
    # Every place of the store is a row of its own table, and no column of a snapshot.
    placed = pg.execute(
        select(KnowledgePresenceSnapshotAxis).order_by(
            KnowledgePresenceSnapshotAxis.ordinal, KnowledgePresenceSnapshotAxis.axis
        )
    ).scalars()
    written_places = sorted(
        pq.read_table(folder / SNAPSHOT_AXES).to_pylist(),
        key=lambda place: (place["ordinal"], place["axis"]),
    )
    assert written_places
    for place, written in zip(placed, written_places, strict=True):
        assert place.set_id == row.id
        assert (place.ordinal, place.axis) == (written["ordinal"], written["axis"])
        assert place.axis_ordinal == written["axis_ordinal"]
        assert place.placed_by_sha256 == written["placed_by_sha256"]
        if place.axis == "ontology_history":
            assert place.axis_ordinal == place.ordinal
        else:
            assert place.axis_ordinal == 0


def _moved(rows: list[dict[str, Any]]) -> None:
    """The snapshot at ordinal 1 is placed elsewhere on the ontology history axis."""
    _on_go_axis(rows)["axis_ordinal"] = 3


def _another_go_obo(rows: list[dict[str, Any]]) -> None:
    _on_go_axis(rows)["placed_by_sha256"] = "f" * 64


def _on_go_axis(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return next(r for r in rows if r["ordinal"] == 1 and r["axis"] == "ontology_history")


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (_moved, "the declared store puts it at"),
        (_another_go_obo, "the declared store puts it at"),
    ],
)
def test_a_snapshot_the_declared_stores_place_otherwise_is_refused(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path, change: Any, reason: str
) -> None:
    folder, manifest, ontology, facts = _linked_store(tmp_path)
    _photos(pg, manifest)
    _declare_history(pg, ontology, facts)
    moved = rewritten_store(folder, tables={SNAPSHOT_AXES: change})
    with pytest.raises(KnowledgePresenceRefused, match=reason):
        load.LoadKnowledgePresenceOperation().execute(pg, _payload(moved), emit=_quiet)
    assert _count(pg, KnowledgePresenceSet) == 0


def _observation(root: Path, deployed: Path, presence: str, ontology: str) -> Path:
    staging = root / ".observation"
    staging.mkdir(parents=True)
    for name in CONTENT_FILES:
        pq.write_table(pa.table({"count": pa.array([1], pa.int64())}), staging / name)
    manifest = {
        "store": "observation",
        "format": 1,
        "mark": 194,
        "status": "complete",
        "revision": "0" * 40,
        "job_id": "13",
        "builder_files": builder_files(
            deployed, entry_point=OBSERVATION.entry_point, job=OBSERVATION.job
        ),
        "knowledge_presence": presence,
        "ontology_history": ontology,
        "files": {name: file_sha256(staging / name) for name in CONTENT_FILES},
    }
    folder = root / write_manifest(staging, manifest)
    staging.rename(folder)
    return folder


def test_an_observation_store_is_declared_after_the_stores_it_read(
    pg: Session, artifacts: LocalFsArtifactStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder, manifest, ontology, facts = _linked_store(tmp_path)
    _photos(pg, manifest)
    deployed = tmp_path / "deployed"
    entry = deployed / "protea/core/observation_model/build.py"
    entry.parent.mkdir(parents=True)
    entry.write_text('"""The observation model\'s builder."""\n')
    observed = _observation(tmp_path / "observation", deployed, folder.name, ontology.name)
    monkeypatch.setattr(declared, "DEPLOYED_ROOT", deployed)
    with pytest.raises(Refused, match="not declared: load them first"):
        LoadObservationStoreOperation().execute(pg, _payload(observed), emit=_quiet)
    monkeypatch.setattr(declared, "DEPLOYED_ROOT", ROOT)
    _declare_history(pg, ontology, facts)
    other = rewritten_store(ontology, manifest=lambda m: m.update(job_id="14"))
    LoadOntologyHistoryOperation().execute(pg, _payload(other), emit=_quiet)
    load.LoadKnowledgePresenceOperation().execute(pg, _payload(folder), emit=_quiet)
    monkeypatch.setattr(declared, "DEPLOYED_ROOT", deployed)
    elsewhere = _observation(tmp_path / "elsewhere", deployed, folder.name, other.name)
    with pytest.raises(Refused, match="linked to the ontology history set"):
        LoadObservationStoreOperation().execute(pg, _payload(elsewhere), emit=_quiet)
    presence = pg.execute(select(KnowledgePresenceSet)).scalar_one()
    linked = (presence.ontology_history_set_id, presence.protein_facts_set_id)
    presence.ontology_history_set_id = presence.protein_facts_set_id = None
    pg.flush()
    with pytest.raises(Refused, match="linked to none"):
        LoadObservationStoreOperation().execute(pg, _payload(observed), emit=_quiet)
    presence.ontology_history_set_id, presence.protein_facts_set_id = linked
    pg.flush()
    assert _count(pg, ObservationSet) == 0
    result = LoadObservationStoreOperation().execute(pg, _payload(observed), emit=_quiet).result
    row = pg.get(ObservationSet, uuid.UUID(result["set_id"]))
    history = pg.get(OntologyHistorySet, presence.ontology_history_set_id)
    assert history is not None and history.manifest_sha256 == ontology.name
    assert row is not None and row.mark_release == 194
    assert (row.knowledge_presence_set_id, row.ontology_history_set_id) == (presence.id, history.id)
    assert row.short_name == f"observation-194-{observed.name[:12]}"
