"""``export_world_model_training_set`` in the form ``presence`` on Postgres (section 9.2).

The head world's cut 211 is the mark of a declared store whose lattice points 192, 200 and
205 hold an earlier state of two of its members: T1 without the component it gains by the
cut, D1 with a process term the cut no longer holds. The export reads the past from the
store and no row's date: ``direct_rows.parquet`` holds the dated rows' columns without the
date, ``earlier_states.parquet`` the real past with ``held_at_cut``, the states of every
evidence group, the history and the transitions are written beside them, the manifest names
the form, the store and the lattice, and the calibration counts the removal apart. The store
is refused for a cut after its mark and for a cut whose snapshot is not the export's photo,
and the payload names the transition panel's share. A world model fitted on the presence
export, in the arm held_at_cut, is loaded under a name of its own and applied natively,
reproducing the cluster's parity scores; the image, which declares the form dates' files,
refuses it.
"""

from __future__ import annotations

import hashlib
import io
import json
import uuid
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.method_runtime.contract import BundleRefused
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations._world_model_inputs import world_model_inputs
from protea.core.operations._world_model_presence_form import PresenceForm, open_presence
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from protea.core.world_model import files
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers import native_methods as native
from tests.helpers.cut_photos import make_photo
from tests.helpers.presence_photos import PhotoSpec, build_from, write_snapshot_list
from tests.helpers.presence_stores import photo_manifest_of
from tests.helpers.supervised_head_world import HeadWorld
from tests.test_world_model_training_set_on_postgres import (  # noqa: F401
    _accretion,
    _export,
    _members,
    _payload,
    _quiet,
    pg,
    world,
)

pytestmark = pytest.mark.integration

#: The declared GOA dates of instance 211's lattice and cut.
DATES = {
    192: date(2019, 10, 17),
    200: date(2020, 10, 7),
    205: date(2021, 11, 9),
    211: date(2022, 9, 16),
}
NAMESPACES = {"P": "biological_process", "F": "molecular_function", "C": "cellular_component"}
T1_ROWS = [
    ("T1", "GO:0000001", "", "EXP", "PMID:1", "", "UniProt"),
    ("T1", "GO:0000005", "", "IEA", "GO_REF:0000107", "Ensembl:ENSG1", "Ensembl"),
]
D1_ROWS = [("D1", "GO:0000002", "", "IMP", "PMID:3", "", "UniProt")]


def _terms() -> tuple[dict[str, Any], ...]:
    terms = []
    for go_id, (aspect, parents) in native.TERMS.items():
        term: dict[str, Any] = {"id": go_id, "namespace": NAMESPACES[aspect]}
        if parents:
            term["is_a"] = list(parents)
        if go_id == native.ALIAS[1]:
            term["alt_id"] = [native.ALIAS[0]]
        terms.append(term)
    return tuple(terms)


def _specs() -> list[PhotoSpec]:
    """The store's snapshots: the lattice points hold the past, the cut the photo's rows."""
    swissprot = {"T1": native.md5("T1"), "D1": native.md5("D1")}
    past = [*T1_ROWS, *D1_ROWS, ("D1", "GO:0000005", "", "IDA", "PMID:9", "", "UniProt")]
    cut = [
        *T1_ROWS,
        ("T1", "GO:0000004", "", "IDA", "PMID:1", "", "UniProt"),
        *D1_ROWS,
        ("D1", "GO:0000006", "", "IPI", "PMID:3", "UniProtKB:T1", "IntAct"),
    ]
    roles = {192: "lattice", 200: "lattice", 205: "lattice", 211: "photo"}
    return [
        PhotoSpec(
            release,
            DATES[release],
            cut if release == 211 else past,
            swissprot=swissprot,
            role=roles[release],
            terms=_terms(),
            secondaries=[],
        )
        for release in (192, 200, 205, 211)
    ]


@pytest.fixture()
def declared(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> str:
    folder, manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 211, _specs()))
    monkeypatch.setattr(load, "artifact_store", lambda: world.store)
    # The store's cut is this photo: the photo, and the bank that covers it, carry the manifest
    # the store was built from.
    old, new = world.photo.manifest_sha256, photo_manifest_of(manifest, 211)
    world.photo.manifest_sha256 = new
    (source,) = (s for s in manifest["sources"] if int(s["release"]) == 211)
    ontology = pg.get(OntologySnapshot, world.photo.ontology_snapshot_id)
    assert ontology is not None
    # The world's ontology and the store's are the same release, written by two fixtures.
    ontology.obo_version = f"releases/{source['go_release']}"
    ontology.obo_sha256 = source["obo_sha256"]
    for bank in pg.scalars(select(EmbeddingBank)):
        bank.photos = [
            {**p, "manifest_sha256": new} if p.get("manifest_sha256") == old else p
            for p in bank.photos
        ]
    pg.flush()
    payload = {"store_dir": str(folder), "manifest_sha256": folder.name}
    loaded = load.LoadKnowledgePresenceOperation().execute(pg, payload, emit=lambda *a, **k: None)
    pg.commit()
    return str(loaded.result["set_id"])


def _table(world: HeadWorld, exported: dict[str, Any], name: str) -> Any:  # noqa: F811
    return pq.read_table(io.BytesIO(world.store.get(exported["files"][name]["uri"])))


def test_the_presence_form_reads_its_past_from_the_store(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    declared: str,
    tmp_path: Path,
) -> None:
    members, accretion = _members(pg, world), _accretion(pg, world, tmp_path)
    dates = _export(pg, _payload(world, members, accretion))
    presence = {"knowledge_presence_set_id": declared, "transition_panel_share": 1.0}
    exported = _export(pg, _payload(world, members, accretion, form="presence", presence=presence))
    assert exported["form"] == "presence" and dates["form"] == "dates"
    assert set(exported["files"]) == set(files.PRESENCE_FILES)
    manifest = json.loads(world.store.get(exported["files"][files.MANIFEST]["uri"]))
    assert manifest["form"] == "presence"
    assert manifest["knowledge_presence"]["set_id"] == declared
    assert manifest["lattice"]["points"] == [
        [192, "2019-10-17", 1065],
        [200, "2020-10-07", 709],
        [205, "2021-11-09", 311],
    ]
    assert manifest["mask_calibration"] == {
        "rule": "presence",
        "earlier_snapshot": 192,
        "days_back": 1065,
    }
    # The same rows as the form dates, without their date.
    direct = _table(world, exported, files.DIRECT_ROWS)
    dated = _table(world, dates, files.DATED_ROWS)
    assert direct.column_names == ["accession", "go_id", "code"]
    assert direct.to_pylist() == dated.select(["accession", "go_id", "code"]).to_pylist()
    # The like-for-like states are the form dates' own.
    assert _table(world, exported, files.STATES).equals(_table(world, dates, files.STATES))
    earlier = {
        (r["accession"], r["go_id"]): r["held_at_cut"]
        for r in _table(world, exported, files.EARLIER_STATES).to_pylist()
    }
    assert earlier[("D1", "GO:0000005")] is False
    assert earlier[("T1", "GO:0000001")] is True
    by_group = _table(world, exported, files.STATES_BY_GROUP).to_pylist()
    assert {r["group"] for r in by_group if r["accession"] == "T1"} >= {
        "truth",
        "orthology_electronic",
    }
    assert _table(world, exported, files.TRANSITIONS).num_rows > 0
    calibration = json.loads(world.store.get(exported["files"][files.CALIBRATION]["uri"]))
    assert calibration["form"] == "presence"
    assert calibration["removals"] == {"pairs": 1, "proteins": 1}
    assert calibration["held_at_cut"]["removals"] == {"pairs": 0, "proteins": 0}
    assert calibration["removals_by_binding_rule"] == {"pairs": 0, "proteins": 0}
    assert set(calibration["declared_differences"]) == {
        "source",
        "intersection",
        "span_days",
        "removals",
        "binding_rule",
    }


def test_a_presence_payload_names_its_store_and_no_dates(
    world: HeadWorld,  # noqa: F811
) -> None:
    from pydantic import ValidationError

    from protea.core.operations.export_world_model_training_set import (
        ExportWorldModelTrainingSetPayload as Payload,
    )

    base = _payload(world, str(world.window.id), str(world.window.id))
    store = {"knowledge_presence_set_id": str(world.window.id), "transition_panel_share": 1.0}
    assert Payload.model_validate(base).form == "dates"
    assert Payload.model_validate({**base, "form": "presence", "presence": store}).presence
    for wrong in (
        {"form": "presence"},
        {"presence": store},
        {"form": "presence", "presence": store, "mask_calibration": {"rule": "annotation_dates"}},
        {"form": "presence", "presence": {**store, "transition_panel_share": 0.0}},
        {"form": "presence", "presence": {"knowledge_presence_set_id": str(world.window.id)}},
    ):
        with pytest.raises(ValidationError):
            Payload.model_validate({**base, **wrong})


def test_the_store_is_refused_after_its_mark_and_off_the_exports_photo(
    pg: Session,  # noqa: F811
    declared: str,
) -> None:
    form = PresenceForm(knowledge_presence_set_id=declared, transition_panel_share=1.0)
    after = make_photo(pg, [], cut=212)
    with pytest.raises(KnowledgePresenceRefused, match="marked at 211, before the cut 212"):
        open_presence(pg, form, after)
    # 205 is a lattice snapshot of the store: no photo of the store is this one.
    lattice = make_photo(pg, [], cut=205)
    with pytest.raises(KnowledgePresenceRefused, match="no snapshot of cut 205"):
        open_presence(pg, form, lattice)


def test_a_fit_on_the_presence_form_is_loaded_and_applied(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    declared: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sqlalchemy import text

    from protea.core import method_write
    from protea.core.operations import apply_world_model as applying
    from protea.core.operations import export_bundle_inputs as bundle_inputs
    from protea.core.operations import export_world_model_training_set as export
    from protea.core.operations import load_world_model_weights as loading
    from protea.core.operations.load_term_codes import registered_term_codes
    from protea.core.world_model import build
    from tests.test_world_model_load_and_apply_on_postgres import (
        _args,
        _codes_row,
        _small_configs,
    )

    monkeypatch.setattr(export, "registered_term_codes", registered_term_codes)
    for module in (applying, loading, bundle_inputs):
        monkeypatch.setattr(module, "artifact_store", lambda: world.store)
    for module in (applying, bundle_inputs):
        monkeypatch.setattr(module, "scratch_root", lambda: str(tmp_path))
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    codes = _codes_row(pg, world)
    members, accretion = _members(pg, world), _accretion(pg, world, tmp_path)
    presence = {"knowledge_presence_set_id": declared, "transition_panel_share": 1.0}
    payload = _payload(world, members, accretion, form="presence", presence=presence)
    exported = _export(pg, payload | {"term_codes_weights_ids": [codes]})
    folder = Path(world.store.root) / exported["prefix"]
    manifest = json.loads((folder / files.MANIFEST).read_text())
    (record,) = manifest["term_codes"]
    codes_dir = tmp_path / "codes"
    codes_dir.mkdir()
    uri = pg.execute(text("SELECT uri FROM model_weights WHERE id = :i"), {"i": codes}).scalar_one()
    (codes_dir / record["file"]).write_bytes(world.store.get(uri))
    _small_configs(monkeypatch)
    out = tmp_path / "bundle"
    args = _args(folder, world.bank_dir, codes_dir, out)
    args.past = "held_at_cut"
    build.run(args)
    document = json.loads((out / "world-model.json").read_text())
    assert (document["inputs"]["form"], document["inputs"]["past"]) == ("presence", "held_at_cut")
    sha = hashlib.sha256((out / "world-model.json").read_bytes()).hexdigest()
    load_payload = {"world_model_dir": str(out), "manifest_sha256": sha}
    loaded = loading.LoadWorldModelWeightsOperation().execute(pg, load_payload, emit=_quiet)
    pg.commit()
    row = pg.get(ModelWeights, uuid.UUID(loaded.result["model_weights_id"]))
    assert row is not None and row.name.endswith("-seed-0-presence-held-at-cut")
    assert (row.meta["form"], row.meta["past"]) == ("presence", "held_at_cut")
    assert files.DIRECT_ROWS in row.meta["export"]["files"]
    assert files.DATED_ROWS not in row.meta["export"]["files"]
    applied = (
        applying.ApplyWorldModelOperation()
        .execute(
            pg,
            {"model_weights_id": str(row.id), "evaluation_set_id": str(world.window.id)},
            emit=_quiet,
        )
        .result
    )
    pg.commit()
    rows = pg.execute(
        text(
            "SELECT ps.protein_accession, gt.go_id, s.score FROM prediction_score ps "
            "CROSS JOIN LATERAL unnest(ps.go_term_ids, ps.scores) AS s(term, score) "
            "JOIN go_term gt ON gt.id = s.term WHERE ps.prediction_set_id = :p"
        ),
        {"p": uuid.UUID(applied["prediction_set_id"])},
    ).all()
    parity = pq.read_table(out / build.PARITY_SCORES).to_pylist()
    chosen = {r["accession"] for r in parity}
    mine = {(a, g): float(s) for a, g, s in rows if a in chosen}
    theirs = {(r["accession"], r["go_id"]): r["score"] for r in parity}
    assert mine.keys() == theirs.keys() and theirs
    assert max(abs(mine[k] - theirs[k]) for k in theirs) <= 1e-5
    # The image declares the form dates' files: a fit of the form presence is refused there.
    pset = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    with pytest.raises(BundleRefused, match="applied natively"):
        world_model_inputs(pg, world.store, pset, world.window, tmp_path)
