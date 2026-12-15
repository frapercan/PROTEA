"""The store's two readings on Postgres: the construction check and the counts table.

The scenario's store at mark 194 is declared over the photos of cuts 160 and 194, whose
corpora hold the photos' own rows and whose ontologies the obo files the store read. A
window of the own-graph frame opens on 160 and closes on 194, its truth built by the
platform from those rows and stored as a build stores it.

``check_presence_against_window_truth`` (invariant 9, decision 9) builds the window's truth
again from the store and finds no difference; a corpus row the store does not hold is a
difference attributed to the rows at that end, and a stored pair nothing explains is
unattributed. Beside them it records the store's construction reports.
``measure_knowledge_transitions`` (invariant 20, decisions 10 and 11) counts every atomic
step over the proteins at risk at its start and names the blocks, provisionally on a store
of photos and lattice points; it refuses a cut that is not a photo of the store.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, delete, select
from sqlalchemy.orm import Session

from protea.core.evaluation import (
    EvaluationData,
    groundtruth_key_for,
    serialize_evaluation_data_to_parquet,
)
from protea.core.operations import _presence_readings as readings
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.check_presence_against_window_truth import (
    CheckPresenceAgainstWindowTruthOperation,
    frame_of,
)
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from protea.core.operations.measure_knowledge_transitions import (
    MeasureKnowledgeTransitionsOperation,
)
from protea.core.own_graph_frame import compute_evaluation_data_own_graph
from protea.core.window_declarations import named_truth_rules
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.go_term_alias import GOTermAlias
from protea.infrastructure.orm.models.annotation.go_term_relationship import GOTermRelationship
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers.cut_photos import make_photo
from tests.helpers.presence_photos import P1, TERMS, scenario_specs
from tests.helpers.presence_stores import photo_manifest_of, store_with_roles

pytestmark = pytest.mark.integration

ASPECTS = {"biological_process": "P", "molecular_function": "F", "cellular_component": "C"}


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _ontology(pg: Session, snapshot: uuid.UUID) -> dict[str, int]:
    """The scenario's GO under one snapshot: every term, its edges and its renamings, and
    each alternative id as a term of its own the rows can name."""
    rows = {
        t["id"]: GOTerm(
            go_id=t["id"],
            aspect=ASPECTS[t["namespace"]],
            ontology_snapshot_id=snapshot,
            is_obsolete=bool(t.get("obsolete")),
        )
        for t in TERMS
    }
    for t in TERMS:
        for alt in t.get("alt_id", []):
            rows[alt] = GOTerm(
                go_id=alt,
                aspect=ASPECTS[t["namespace"]],
                ontology_snapshot_id=snapshot,
                is_obsolete=True,
            )
    pg.add_all(rows.values())
    pg.flush()
    for t in TERMS:
        for relation in ("is_a", "part_of"):
            pg.add_all(
                GOTermRelationship(
                    child_go_term_id=rows[t["id"]].id,
                    parent_go_term_id=rows[parent].id,
                    relation_type=relation,
                    ontology_snapshot_id=snapshot,
                )
                for parent in t.get(relation, [])
            )
        renamings = [("alt_id", alt) for alt in t.get("alt_id", [])]
        if t.get("replaced_by"):
            renamings.append(("replaced_by", t["id"]))
        pg.add_all(
            GOTermAlias(
                ontology_snapshot_id=snapshot,
                alias_go_id=alias,
                primary_go_id=t["replaced_by"] if kind == "replaced_by" else t["id"],
                kind=kind,
            )
            for kind, alias in renamings
        )
    pg.flush()
    return {go_id: term.id for go_id, term in rows.items()}


def _corpus(pg: Session, photo: CutPhoto, release: int) -> None:
    """The photo's own rows in its corpus, as a photo's load writes them."""
    (spec,) = (s for s in scenario_specs() if s.release == release)
    ids = _ontology(pg, photo.ontology_snapshot_id)
    known = set(pg.scalars(select(Protein.accession)))
    fresh = sorted({row[0] for row in spec.rows} - known)
    pg.add_all(Protein(accession=a, canonical_accession=a) for a in fresh)
    pg.flush()
    pg.add_all(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession=accession,
            go_term_id=ids[go_id],
            evidence_code=code,
            qualifier=qualifier or None,
            db_reference=reference,
            with_from=with_from or None,
            assigned_by=assigner,
        )
        for accession, go_id, qualifier, code, reference, with_from, assigner in spec.rows
    )
    pg.flush()


def _stored_truth(
    pg: Session, window: EvaluationSet, store: LocalFsArtifactStore, tmp: Path
) -> None:
    """The window's truth as the platform builds it from the corpora, stored as a build does."""
    truth, _stats = compute_evaluation_data_own_graph(pg, frame_of(window))
    _store_truth(window, truth, store, tmp)


def _store_truth(
    window: EvaluationSet, truth: EvaluationData, store: LocalFsArtifactStore, tmp: Path
) -> None:
    local = serialize_evaluation_data_to_parquet(truth, tmp / f"truth-{uuid.uuid4().hex}.parquet")
    window.groundtruth_uri = store.put(groundtruth_key_for(window.id), local)
    window.groundtruth_sha256 = hashlib.sha256(local.read_bytes()).hexdigest()


@dataclass
class Declared:
    set_id: str
    window: EvaluationSet
    photos: tuple[CutPhoto, CutPhoto]
    artifacts: LocalFsArtifactStore
    tmp: Path


def _name_the_go_release(
    pg: Session, photo: CutPhoto, manifest: dict[str, Any], release: int
) -> None:
    """The photo's ontology names the GO release the store pairs with ``release``."""
    (source,) = (s for s in manifest["sources"] if int(s["release"]) == release)
    ontology = pg.get(OntologySnapshot, photo.ontology_snapshot_id)
    assert ontology is not None
    ontology.obo_version = f"releases/{source['go_release']}"


@pytest.fixture()
def declared(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Declared:
    artifacts = LocalFsArtifactStore(tmp_path / "artifacts")
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(load, "artifact_store", lambda: artifacts)
    monkeypatch.setattr(readings, "artifact_store", lambda: artifacts)
    monkeypatch.setattr(readings, "scratch_root", lambda: str(scratch))
    monkeypatch.setattr("protea.core._evaluation_groundtruth._store", lambda: artifacts)
    folder, manifest = store_with_roles(tmp_path)
    photos = []
    for release in (160, 194):
        photo = make_photo(pg, [], cut=release)
        photo.manifest_sha256 = photo_manifest_of(manifest, release)
        _name_the_go_release(pg, photo, manifest, release)
        _corpus(pg, photo, release)
        photos.append(photo)
    window = EvaluationSet(
        old_annotation_set_id=photos[0].annotation_set_id,
        new_annotation_set_id=photos[1].annotation_set_id,
        pivot_snapshot_id=photos[0].ontology_snapshot_id,
        old_native_snapshot_id=photos[0].ontology_snapshot_id,
        new_native_snapshot_id=photos[1].ontology_snapshot_id,
        truth_profile="own_graph",
        toi_rule="both_ends_trimmed",
        not_codes="experimental",
        target_population="every_protein",
        binding_rule="binding_and_ancestors_t1",
        window_role="training",
        truth_rules=named_truth_rules("own-graph-frame").as_json(),
        stats={},
    )
    pg.add(window)
    pg.flush()
    _stored_truth(pg, window, artifacts, tmp_path)
    payload = {"store_dir": str(folder), "manifest_sha256": folder.name}
    loaded = load.LoadKnowledgePresenceOperation().execute(pg, payload, emit=_quiet).result
    pg.flush()
    return Declared(loaded["set_id"], window, (photos[0], photos[1]), artifacts, tmp_path)


def _check(pg: Session, declared: Declared) -> dict[str, Any]:
    payload = {
        "knowledge_presence_set_id": declared.set_id,
        "evaluation_set_ids": [str(declared.window.id)],
    }
    result: dict[str, Any] = (
        CheckPresenceAgainstWindowTruthOperation().execute(pg, payload, emit=_quiet).result
    )
    return result


def test_the_store_reproduces_the_windows_stored_truth(pg: Session, declared: Declared) -> None:
    result = _check(pg, declared)
    (window,) = result["windows"]
    assert (window["t0"], window["t1"]) == (160, 194)
    assert result["differences"] == 0 and result["every_difference_attributed"]
    assert sum(b["both"] for b in window["buckets"].values()) > 0
    assert all(b["store_only"] == b["stored_only"] == 0 for b in window["buckets"].values())
    record_path = load.local_folder(result["files"]["record.json"])
    record = json.loads(record_path.read_text())
    assert record["windows"] == result["windows"]
    reports = record["reports"]
    naming = reports["naming_on_each_cut_axis"]
    assert list(naming) == ["160", "194"]
    assert [r["release"] for r in naming["160"]] == [160]
    assert [r["release"] for r in naming["194"]] == [160, 172, 183, 194]
    assert {r["group"] for r in reports["restoration"]} >= {"truth", "curated"}
    assert reports["continuity"]["undeclared_assigner_changes"] == []
    assert record["files"]["differences.parquet"]
    statistics = window["window_statistics"]
    # The fixture's window stores no statistics: every key is the store's own, and nothing
    # compared differs.
    assert statistics["equal"] and statistics["stored_only_keys"] == []
    assert "terms_of_interest" in statistics["store_only_keys"]


def test_a_corpus_row_the_store_lacks_is_attributed_to_its_end(
    pg: Session, declared: Declared
) -> None:
    # The end's corpus loses R66666's hydrolase: the platform's truth no longer gains it.
    pg.execute(
        delete(ProteinGOAnnotation).where(
            ProteinGOAnnotation.annotation_set_id == declared.photos[1].annotation_set_id,
            ProteinGOAnnotation.protein_accession == "R66666",
            ProteinGOAnnotation.evidence_code == "IDA",
        )
    )
    _stored_truth(pg, declared.window, declared.artifacts, declared.tmp)
    pg.flush()
    result = _check(pg, declared)
    (window,) = result["windows"]
    assert result["differences"] > 0 and result["every_difference_attributed"]
    assert window["by_cause"]["rows_at_t1"] == result["differences"]
    table = pq.read_table(load.local_folder(result["files"]["differences.parquet"]))
    assert set(table.column("accession").to_pylist()) == {"R66666"}
    assert set(table.column("side").to_pylist()) == {"store_only"}


def test_a_stored_pair_nothing_explains_is_unattributed(pg: Session, declared: Declared) -> None:
    truth, _stats = compute_evaluation_data_own_graph(pg, frame_of(declared.window))
    truth.removed.setdefault(P1, set()).add("GO:0006950")
    _store_truth(declared.window, truth, declared.artifacts, declared.tmp)
    pg.flush()
    result = _check(pg, declared)
    assert result["differences"] == 1 and result["unattributed"] == 1
    assert not result["every_difference_attributed"]


def test_the_frames_statistics_from_the_store_equal_the_windows_own(
    pg: Session, declared: Declared
) -> None:
    _truth, stats = compute_evaluation_data_own_graph(pg, frame_of(declared.window))
    declared.window.stats = stats
    pg.flush()
    (window,) = _check(pg, declared)["windows"]
    statistics = window["window_statistics"]
    assert statistics["compared"] and statistics["equal"]
    assert statistics["store_only_keys"] == statistics["stored_only_keys"] == []


def test_a_window_whose_end_the_store_does_not_hold_is_refused(
    pg: Session, declared: Declared
) -> None:
    other = make_photo(pg, [], cut=205)
    declared.window.new_annotation_set_id = other.annotation_set_id
    pg.flush()
    with pytest.raises(KnowledgePresenceRefused, match="holds no snapshot"):
        _check(pg, declared)


def test_the_transitions_are_counted_and_their_blocks_named(
    pg: Session, declared: Declared
) -> None:
    payload = {"knowledge_presence_set_id": declared.set_id}
    result = MeasureKnowledgeTransitionsOperation().execute(pg, payload, emit=_quiet).result
    assert result["cut_release"] == 194
    assert [(s["earlier"], s["later"], s["at_risk"]) for s in result["steps"]] == [
        (160, 172, 6),
        (172, 183, 5),
        (183, 194, 4),
    ]
    counts = pq.read_table(load.local_folder(result["files"]["counts.parquet"]))
    assert counts.num_rows == result["counts_rows"] > 0
    assert set(counts.column("population").to_pylist()) == {"at_risk", "swissprot_same_sequence"}
    record = json.loads(load.local_folder(result["files"]["record.json"]).read_text())
    assert record["provisional_names"] is True
    assert record["named_blocks"] == sorted(record["named_blocks"], key=lambda r: -r["bits_saved"])


def test_the_counts_refuse_a_cut_that_is_not_a_photo_of_the_store(
    pg: Session, declared: Declared
) -> None:
    payload = {"knowledge_presence_set_id": declared.set_id, "cut_release": 172}
    with pytest.raises(KnowledgePresenceRefused, match="no photo snapshot of cut 172"):
        MeasureKnowledgeTransitionsOperation().execute(pg, payload, emit=_quiet)
