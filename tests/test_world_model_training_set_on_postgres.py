"""``export_world_model_training_set`` on a real store: rung 12c's training set of one cut.

The cut of :mod:`tests.helpers.supervised_head_world` (one full photo at 211, its window
211 to 227 declaring the targets T1, T2 and T3, twenty more experimental members), with an
information accretion table of the photo's ontology and corpus and annotation dates on some
rows. The export:

- writes the members with their folds in the instance's shared assignment, the window's
  targets, their states at the cut (named under the cut's ontology, the ``NOT`` terms and
  everything under them out), the ``NOT`` terms, the dated rows, the cut's live terms in
  ascending GO id order with their accretion, and the rebuilt past's record, each file in
  the store under its sha256, the same bytes from the same inputs;
- the cluster's readers take the files back into the graph and the state arrays;
- refuses a members' set that is not one of the photo's, and an accretion table of another
  corpus, before it writes anything.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from protea.core.calibration.folds import fold_assignment, instance_photos
from protea.core.operations import _world_model_training_files as training_files
from protea.core.operations import declare_photo_member_set as member_sets
from protea.core.operations import export_world_model_training_set as export
from protea.core.operations.declare_photo_member_set import DeclarePhotoMemberSetOperation
from protea.core.world_model import files
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from tests.helpers import native_methods as native
from tests.helpers.cut_photos import make_job
from tests.helpers.supervised_head_world import (
    EXTRAS,
    SEED,
    UNHELD_TERM,
    HeadWorld,
    make_head_world,
)

#: The last date of the rebuilt past: the photo's date (2022-01-01) minus 1,096 days.
EARLIER = "20190101"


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
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[HeadWorld]:
    built = make_head_world(pg, tmp_path)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(export, "artifact_store", lambda: built.store)
    monkeypatch.setattr(export, "scratch_root", lambda: str(scratch))
    monkeypatch.setattr(training_files, "scratch_root", lambda: str(scratch))
    monkeypatch.setattr(member_sets, "publish", lambda key, _blob: f"memory://{key}")
    # D1's rows predate the rebuilt past's last date, T1's follow it, the rest are undated.
    pg.execute(
        text(
            "UPDATE protein_go_annotation SET annotation_date = '20150101' WHERE protein_accession = 'D1'"
        )
    )
    pg.execute(
        text(
            "UPDATE protein_go_annotation SET annotation_date = '20211201' WHERE protein_accession = 'T1'"
        )
    )
    pg.commit()
    yield built


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _members(pg: Session, world: HeadWorld) -> str:
    payload = {
        "cut_photo_id": str(world.photo.id),
        "any_of": ["truth"],
        "output_name": "world-model-members-experimental-211",
        "_job_id": str(make_job(pg, "declare_photo_member_set")),
    }
    result = DeclarePhotoMemberSetOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return str(result.result["query_set_id"])


def _accretion(pg: Session, world: HeadWorld, tmp_path: Path, corpus: Any = None) -> str:
    live = sorted(native.TERMS)
    body = "".join(f"{t}\t{0.0 if not native.TERMS[t][1] else 1.5}\n" for t in live).encode()
    path = tmp_path / f"ia-{corpus or 'cut'}.tsv"
    path.write_bytes(body)
    row = InformationAccretionSet(
        ontology_snapshot_id=world.photo.ontology_snapshot_id,
        annotation_set_id=corpus or world.photo.annotation_set_id,
        evidence_regime="lafa",
        evidence_codes=["EXP", "IDA", "IPI", "IMP"],
        artifact_uri=f"file://{path}",
        content_sha256=hashlib.sha256(body).hexdigest(),
        term_count=len(live),
        nonzero_count=len(live) - 3,
        annotation_count=len(native.ROWS),
        protein_count=4,
        propagated_pairs=len(native.ROWS),
        ia_max=1.5,
        ia_mean=1.0,
        description="The information accretion of the cut's ontology and corpus.",
    )
    pg.add(row)
    pg.commit()
    return str(row.id)


def _payload(world: HeadWorld, members: str, accretion: str, **changes: Any) -> dict[str, Any]:
    return {
        "cut_photo_id": str(world.photo.id),
        "members_query_set_id": members,
        "evaluation_set_id": str(world.window.id),
        "embedding_config_id": str(world.config.id),
        "information_accretion_set_id": accretion,
        "folds": {"count": 5, "seed": SEED},
        "instance_release": 211,
        **changes,
    }


def _export(pg: Session, payload: dict[str, Any]) -> dict[str, Any]:
    result = export.ExportWorldModelTrainingSetOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    return result.result


def _table(world: HeadWorld, exported: dict[str, Any], name: str) -> Any:
    return pq.read_table(io.BytesIO(world.store.get(exported["files"][name]["uri"])))


def _pairs(table: Any, accession: str) -> set[str]:
    rows = table.to_pylist()
    return {r["go_id"] for r in rows if r["accession"] == accession}


class TestTheTrainingSet:
    def test_every_file_in_the_store_under_its_digest(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        payload = _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        exported = _export(pg, payload)
        assert set(exported["files"]) == set(files.FILES)
        for name, entry in exported["files"].items():
            blob = world.store.get(entry["uri"])
            assert hashlib.sha256(blob).hexdigest() == entry["sha256"], name
            key = export.training_key_for(211, exported["manifest_sha256"], name)
            assert entry["uri"].endswith(key)
        again = _export(pg, payload)
        assert again["manifest_sha256"] == exported["manifest_sha256"]

    def test_the_members_folds_and_the_targets(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        exported = _export(
            pg, _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        )
        members = _table(world, exported, files.MEMBERS).to_pylist()
        expected = sorted({"T1", "TW", "D1", "D2", *EXTRAS})
        assert [m["accession"] for m in members] == expected
        assignment = fold_assignment(pg, instance_photos(pg, 211), SEED, 5, world.store)
        assert all(m["fold"] == assignment.fold_of(m["accession"]) for m in members)
        targets = _table(world, exported, files.TARGETS).column("accession").to_pylist()
        assert targets == ["T1", "T2", "T3"]
        assert exported["targets_without_a_sequence"] == 0

    def test_the_states_the_denials_and_the_dated_rows(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        exported = _export(
            pg, _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        )
        states = _table(world, exported, files.STATES)
        assert _pairs(states, "TW") == {"GO:0008150", "GO:0000001", "GO:0000002"}
        assert {"GO:0000001", "GO:0000006", "GO:0000003"} <= _pairs(states, "D1")
        assert _pairs(_table(world, exported, files.DENIALS), "TW") == {"GO:0000003"}
        dated = _table(world, exported, files.DATED_ROWS).to_pylist()
        renamed = [r for r in dated if r["accession"] == "D1" and r["code"] == "TAS"]
        assert [(r["go_id"], r["annotation_date"]) for r in renamed] == [("GO:0000001", "20150101")]

    def test_the_cluster_reads_the_files_back(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        exported = _export(
            pg, _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        )
        terms = _table(world, exported, files.TERMS)
        go_ids, graph, frame = files.ontology(terms)
        assert list(go_ids) == sorted({*native.TERMS, UNHELD_TERM})
        assert graph.n == len(go_ids) and float(frame.information.max()) == 1.5
        inputs = files.StateInputs(
            members=_table(world, exported, files.MEMBERS),
            states=_table(world, exported, files.STATES),
            denials=_table(world, exported, files.DENIALS),
            dated_rows=_table(world, exported, files.DATED_ROWS),
            go_ids=go_ids,
            graph=graph,
            information=frame.information,
        )
        accessions, arrays = files.states(inputs)
        tw = accessions.index("TW")
        denied = arrays.denial_indices[arrays.denial_indptr[tw] : arrays.denial_indptr[tw + 1]]
        assert [go_ids[t] for t in denied] == ["GO:0000003"]
        assert int(arrays.leaf_indptr[-1]) > 0

    def test_the_rebuilt_past(self, pg: Session, world: HeadWorld, tmp_path: Path) -> None:
        exported = _export(
            pg, _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        )
        record = json.loads(world.store.get(exported["files"][files.CALIBRATION]["uri"]))
        assert record["rule"] == "annotation_dates" and record["span_days"] == 1096
        assert record["earlier_date"] == EARLIER
        assert record["undated_rows"] > 0
        # T1's rows follow the past's last date: it gains its whole state, from no knowledge.
        assert record["pseudo_gains"]["no_knowledge"] >= 1
        assert exported["pseudo_gains"] == record["pseudo_gains"]


class TestTheRefusals:
    def test_a_set_that_is_not_the_photos_members(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        targets = pg.execute(
            text("SELECT id FROM query_set WHERE source_kind = 'evaluation_targets'")
        ).scalar_one()
        payload = _payload(world, str(targets), _accretion(pg, world, tmp_path))
        with pytest.raises(export.WorldModelTrainingRefused, match="photo_members"):
            _export(pg, payload)

    def test_an_accretion_table_of_another_corpus(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        later = _accretion(pg, world, tmp_path, corpus=world.window.new_annotation_set_id)
        with pytest.raises(export.WorldModelTrainingRefused, match="ontology and corpus"):
            _export(pg, _payload(world, _members(pg, world), later))
