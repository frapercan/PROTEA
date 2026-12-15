"""``export_world_model_training_set`` in the form ``presence`` on Postgres (section 9.2).

The head world's cut 211 is the mark of a declared store whose lattice points 192, 200 and
205 hold an earlier state of two of its members: T1 without the component it gains by the
cut, D1 with a process term the cut no longer holds. The export reads the past from the
store and no row's date: ``direct_rows.parquet`` holds the dated rows' columns without the
date, ``earlier_states.parquet`` the real past with ``held_at_cut``, the states of every
evidence group, the history and the transitions are written beside them, the manifest names
the form, the store and the lattice, and the calibration counts the removal apart.
"""

from __future__ import annotations

import io
import json
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.operations import load_knowledge_presence as load
from protea.core.world_model import files
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from tests.helpers import native_methods as native
from tests.helpers.presence_photos import PhotoSpec, build_from, write_snapshot_list
from tests.helpers.presence_stores import photo_manifest_of
from tests.helpers.supervised_head_world import HeadWorld
from tests.test_world_model_training_set_on_postgres import (  # noqa: F401
    _accretion,
    _export,
    _members,
    _payload,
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
    presence = {"knowledge_presence_set_id": declared}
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
    store = {"knowledge_presence_set_id": str(world.window.id)}
    assert Payload.model_validate(base).form == "dates"
    assert Payload.model_validate({**base, "form": "presence", "presence": store}).presence
    for wrong in (
        {"form": "presence"},
        {"presence": store},
        {"form": "presence", "presence": store, "mask_calibration": {"rule": "annotation_dates"}},
        {"form": "presence", "presence": {**store, "transition_panel_share": 0.0}},
    ):
        with pytest.raises(ValidationError):
            Payload.model_validate({**base, **wrong})
