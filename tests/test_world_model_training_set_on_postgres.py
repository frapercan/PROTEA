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
- writes the donors (the members of the level-1 set) with their states, and per member or
  target and aspect the donors nearest by the stored vectors, the query's own accession left
  out, at the declared depth; a target without a stored vector is left out and counted;
- names the term codes it was given, their files' sha256, and the declared parity targets;
- refuses a members' set that is not one of the photo's, an accretion table of another
  corpus and term codes of another cut, before it writes anything;
- dates the rebuilt past's rows by the earliest date each carries in the photos before the
  cut and leaves a refresh-dated source's rows undated (``earliest_annotation_dates``, the
  default), or by each row's own date (``annotation_dates``).
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from protea.core.calibration.folds import fold_assignment, instance_photos
from protea.core.operations import _world_model_training_files as training_files
from protea.core.operations import declare_photo_member_set as member_sets
from protea.core.operations import export_world_model_training_set as export
from protea.core.operations.declare_photo_member_set import DeclarePhotoMemberSetOperation
from protea.core.query_population import population_of
from protea.core.world_model import files
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from tests.helpers import native_methods as native
from tests.helpers.cut_photos import make_job, make_photo
from tests.helpers.supervised_head_world import (
    DENIED_MEMBER,
    EXTRAS,
    SEED,
    UNHELD_TERM,
    WITHOUT_A_VECTOR,
    HeadWorld,
    make_head_world,
)
from tests.helpers.supervised_head_world import TARGETS as world_targets

#: The last date of the rebuilt past: the photo's date (2022-01-01) minus 1,096 days.
EARLIER = "20190101"
#: The term-codes weights row the payload names, stood in for (``registered_term_codes``).
TERM_CODES_ID = "00000000-0000-4000-8000-00000000c0de"
DEPTH = 3


def _term_codes(cut: int) -> Any:
    """A stand-in for ``registered_term_codes``: the ontology codes of ``cut`` on the live terms."""
    go_ids = tuple(sorted({*native.TERMS, UNHELD_TERM}))

    def registered(_session: Session, _store: Any, weights_id: str) -> tuple[Any, Any]:
        row = SimpleNamespace(id=weights_id, name=f"term-codes-ontology-{cut}", sha256="c" * 64)
        return row, SimpleNamespace(source="ontology", cut_release=cut, go_ids=go_ids)

    return registered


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
    monkeypatch.setattr(export, "registered_term_codes", _term_codes(built.photo.cut_release))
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
        "donor_set_id": members,
        "neighbour_depth": DEPTH,
        "term_codes_weights_ids": [TERM_CODES_ID],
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
        assert targets == sorted({"T1", "T2", "T3"} - {WITHOUT_A_VECTOR})
        assert exported["targets_without_a_sequence"] == 0
        assert exported["without_a_vector"]["targets"] == 1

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
        assert record["rule"] == "earliest_annotation_dates" and record["span_days"] == 1096
        assert record["earlier_date"] == EARLIER
        assert record["undated_rows"] > 0
        # No photo before the cut and no refresh-dated row: every row keeps its own date.
        assert record["dating"] == {
            "refresh_dated_assigners": ["IntAct"],
            "earlier_photos": [],
            "earlier_rows": 0,
            "refresh_dated_rows": 0,
            "rows_dated_earlier": 0,
        }
        # T1's rows follow the past's last date: it gains its whole state, from no knowledge.
        assert record["pseudo_gains"]["no_knowledge"] >= 1
        assert exported["pseudo_gains"] == record["pseudo_gains"]


def _other_photo(
    pg: Session, cut: int, when: date, rows: list[tuple[str, str, str, str]]
) -> CutPhoto:
    """A truth-only photo of ``cut`` dated ``when``, on its own ontology, holding ``rows``
    (protein, GO id, evidence code, annotation date)."""
    photo = make_photo(pg, [], cut=cut)
    photo.kind = "truth_only"
    photo.cut_date = when
    photo.uniref_release = photo.uniref_published_at = photo.uniref_clusters_sha256 = None
    ids = native._ontology(pg, photo)
    pg.add_all(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession=protein,
            go_term_id=ids[go_id],
            evidence_code=code,
            db_reference="PMID:1",
            annotation_date=dated,
        )
        for protein, go_id, code, dated in rows
    )
    pg.commit()
    return photo


class TestTheRebuiltPastsDates:
    """T1's two rows follow the past's last date (2021-12-01). A photo before the cut holds
    the first with a date before it; the second is assigned by IntAct. TW's row on
    GO:0000002 is undated at the cut and dated in the earlier photo. A photo after the cut
    dates D1's row before any other date, and is never read."""

    @pytest.fixture()
    def dated_world(self, pg: Session, world: HeadWorld) -> tuple[HeadWorld, CutPhoto]:
        earlier = _other_photo(
            pg,
            205,
            date(2021, 1, 1),
            [
                ("T1", "GO:0000001", "EXP", "20180101"),
                # A later date in an earlier photo moves nothing.
                ("D1", "GO:0000001", "TAS", "20200101"),
                ("TW", "GO:0000002", "IDA", "20201201"),
            ],
        )
        _other_photo(pg, 227, date(2023, 1, 1), [("D1", "GO:0000001", "TAS", "20000101")])
        pg.execute(
            text(
                "UPDATE protein_go_annotation SET assigned_by = 'IntAct' "
                "WHERE protein_accession = 'T1' AND evidence_code = 'IDA' "
                "AND annotation_set_id = :corpus"
            ),
            {"corpus": world.photo.annotation_set_id},
        )
        pg.commit()
        return world, earlier

    def test_each_row_takes_its_earliest_date_and_a_refresh_dated_source_none(
        self, pg: Session, dated_world: tuple[HeadWorld, CutPhoto], tmp_path: Path
    ) -> None:
        world, earlier = dated_world
        payload = _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        exported = _export(pg, payload)
        record = json.loads(world.store.get(exported["files"][files.CALIBRATION]["uri"]))
        assert record["rule"] == "earliest_annotation_dates"
        assert record["dating"] == {
            "refresh_dated_assigners": ["IntAct"],
            "earlier_photos": [
                {
                    "cut_release": 205,
                    "kind": "truth_only",
                    "photo_id": str(earlier.id),
                    "manifest_sha256": earlier.manifest_sha256,
                }
            ],
            "earlier_rows": 3,
            "refresh_dated_rows": 1,
            "rows_dated_earlier": 1,
        }
        dated = _table(world, exported, files.DATED_ROWS).to_pylist()
        t1 = {
            (r["go_id"], r["code"]): r["annotation_date"] for r in dated if r["accession"] == "T1"
        }
        assert t1 == {("GO:0000001", "EXP"): "20180101", ("GO:0000004", "IDA"): None}
        # Neither the earlier photo's later date nor the later photo's earlier one moves D1's.
        d1 = [r["annotation_date"] for r in dated if r["accession"] == "D1" and r["code"] == "TAS"]
        assert d1 == ["20150101"]
        # An undated row stays undated, so it stays in the rebuilt past.
        tw = [r["annotation_date"] for r in dated if r["accession"] == "TW" and r["code"] == "IDA"]
        assert tw and set(tw) == {None}
        # Both of T1's rows are now in the rebuilt past: T1 gains nothing.
        earlier_states = _table(world, exported, files.EARLIER_STATES)
        assert _pairs(earlier_states, "T1") == _pairs(_table(world, exported, files.STATES), "T1")
        assert _pairs(earlier_states, "TW") == {"GO:0008150", "GO:0000001", "GO:0000002"}

    def test_the_rows_own_dates_under_annotation_dates(
        self, pg: Session, dated_world: tuple[HeadWorld, CutPhoto], tmp_path: Path
    ) -> None:
        world, _ = dated_world
        members, accretion = _members(pg, world), _accretion(pg, world, tmp_path)
        own = _export(
            pg,
            _payload(
                world,
                members,
                accretion,
                mask_calibration={"rule": "annotation_dates", "span_days": 1096},
            ),
        )
        record = json.loads(world.store.get(own["files"][files.CALIBRATION]["uri"]))
        assert record["rule"] == "annotation_dates" and "dating" not in record
        assert _pairs(_table(world, own, files.EARLIER_STATES), "T1") == set()
        earliest = _export(pg, _payload(world, members, accretion))
        assert earliest["manifest_sha256"] != own["manifest_sha256"]
        # The rule only takes pseudo-gains away; one that stays may change kind (a past that
        # grows in another aspect turns no knowledge into limited knowledge), so the counts
        # checked are the total and no knowledge, which only fall.
        assert own["pseudo_gains"]["no_knowledge"] > earliest["pseudo_gains"]["no_knowledge"]
        assert sum(earliest["pseudo_gains"].values()) < sum(own["pseudo_gains"].values())
        assert _pairs(_table(world, own, files.EARLIER_STATES), "TW") == _pairs(
            _table(world, earliest, files.EARLIER_STATES), "TW"
        )


class TestTheNeighbours:
    def test_the_lists_rank_the_nearest_donors_by_the_stored_vectors(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        exported = _export(
            pg, _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        )
        donors = _table(world, exported, files.DONORS).to_pylist()
        md5 = {d["accession"]: d["sequence_md5"] for d in donors}
        for side in (files.MEMBERS, files.TARGETS):
            md5 |= {
                r["accession"]: r["sequence_md5"] for r in _table(world, exported, side).to_pylist()
            }
        unit = {a: world.vectors[m] / np.linalg.norm(world.vectors[m]) for a, m in md5.items()}
        rows = _table(world, exported, files.NEIGHBOURS).to_pylist()
        assert rows and exported["neighbour_rows"] == len(rows)
        lists: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in rows:
            lists.setdefault((row["accession"], row["aspect"]), []).append(row)
        for (query, _aspect), found in lists.items():
            assert [r["rank"] for r in found] == list(range(len(found))) and len(found) <= DEPTH
            assert query not in {r["donor_accession"] for r in found}
            distances = [r["cosine_distance"] for r in found]
            assert distances == sorted(distances)
            for r in found:
                cosine = float(np.dot(unit[query], unit[r["donor_accession"]]))
                assert abs(1.0 - cosine - r["cosine_distance"]) < 1e-3
                assert r["twin"] == (md5[r["donor_accession"]] == md5[query])
        queried = {q for q, _ in lists}
        assert WITHOUT_A_VECTOR not in queried and "T1" in queried

    def test_the_manifest_names_the_codes_the_search_and_the_parity_targets(
        self, pg: Session, world: HeadWorld, tmp_path: Path
    ) -> None:
        exported = _export(
            pg, _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        )
        manifest = json.loads(world.store.get(exported["files"][files.MANIFEST]["uri"]))
        (codes,) = manifest["term_codes"]
        assert codes["weights_id"] == TERM_CODES_ID and codes["file"] == "ontology-211.npz"
        assert manifest["neighbours"]["depth"] == DEPTH
        # The donors the predict path's pool holds beside the world model's: rows, no state.
        assert manifest["neighbours"]["silent_donors"] == {"P": [], "F": [DENIED_MEMBER], "C": []}
        assert manifest["neighbours"]["search"]["self_exclusion"] == "accession"
        targets = _table(world, exported, files.TARGETS).column("accession").to_pylist()
        parity = manifest["parity_targets"]
        assert parity["accessions"] == files.parity_targets(targets) == sorted(targets)
        assert manifest["coverage"]["targets"]["proteins"] == len(targets)
        # The declared list, every target (T3 has no stored vector and is not exported).
        declared = manifest["targets"]["declared_population"]
        assert declared == population_of(world_targets) and len(targets) < declared["proteins"]
        earlier = _table(world, exported, files.EARLIER_STATES)
        assert set(earlier.column("accession").to_pylist()) <= set(md5_members(world, exported))


def md5_members(world: HeadWorld, exported: dict[str, Any]) -> list[str]:
    return _table(world, exported, files.MEMBERS).column("accession").to_pylist()


class TestTheRefusals:
    def test_term_codes_of_another_cut(
        self, pg: Session, world: HeadWorld, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(export, "registered_term_codes", _term_codes(194))
        payload = _payload(world, _members(pg, world), _accretion(pg, world, tmp_path))
        with pytest.raises(export.WorldModelTrainingRefused, match="of cut 194"):
            _export(pg, payload)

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
