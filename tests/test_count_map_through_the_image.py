"""Rung 12a end to end on Postgres: a count map through the image equals its native set.

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227 of
the own-graph frame), a lexicon bank of the photo is registered with one cut shard in the
store and, for families, the photo's segment families with their permissive file, under
each lexicon the store keeps, whose maps have image-run codes of their own. The
count map runs natively (``run_count_map``, by accession, at the grid floor), and its
image-run method is made the way the ladder's driver makes one:

1. ``export_bundle_inputs`` writes the set's bundle inputs: the pinned map as it stands in
   the store, the reading, and the units, the donors' states and the denials at the cut;
2. ``build_method_bundle`` packages them into a compartment and writes the method;
3. ``run_method`` runs the method on the window, the image's ``predict`` verb run as
   ``python -m protea.core.method_runtime predict`` on the node's paths;
4. the child ``ingest_method_predictions`` writes the image-run set;
5. ``check_method_parity`` holds it equal to the native set, row by row in the contract's
   spelling, with the same window, corpus, snapshot and population.

Besides: the bundle answers a member the window does not ask about, and a query set of a
subset of the targets equals the native set restricted to it.
"""

from __future__ import annotations

import hashlib
import io
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core.method_parity import compare_sets, side_of
from protea.core.method_runtime import count_map
from protea.core.method_runtime.verbs import describe_document
from protea.core.operations import _method_node as node
from protea.core.operations import build_method_bundle, export_bundle_inputs
from protea.core.operations import ingest_method_predictions as ingest
from protea.core.operations import run_count_map as counted
from protea.core.operations import run_method as rm
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.lexicon_bank import LexiconBank
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.segment_families import SegmentFamilies
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import SEQUENCES, World, make_world, md5

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
DIGEST = "sha256:" + "e" * 64
IMAGE_ID = "f" * 64

#: The lexicon's themes of each member's sequence (T1 and TW share one).
THEMES = {
    "T1": [0, 1],
    "T2": [1, 2],
    "T3": [2],
    "D1": [0, 2],
    "D2": [1],
    "D3": [0],
    "N1": [3],
}
#: The permissive families of each sequence's cores: (family, masked); -1 is a core no
#: family took, and a masked core gives no unit.
FAMILIES = {
    "T1": [(10, False), (11, False)],
    "T2": [(11, False), (12, True)],
    "T3": [(12, False)],
    "D1": [(10, False), (12, False)],
    "D2": [(11, False)],
    "D3": [(-1, False)],
}
#: The image-run codes of the arms, by their units and their lexicon.
CODES = {
    ("themes", "lexico-93k"): "count-map-themes-lexico-93k-own-graph-container",
    ("families", "lexico-93k"): "count-map-families-permissive-lexico-93k-own-graph-container",
    ("themes", "lexico-final"): "count-map-themes-lexico-final-own-graph-container",
    ("families", "lexico-final"): "count-map-families-permissive-lexico-final-own-graph-container",
}


def _quiet(*_: Any, **__: Any) -> None:
    return None


def _parquet(table: pa.Table) -> bytes:
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def _sha256(blob: bytes) -> str:
    return hashlib.sha256(blob).hexdigest()


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


def _local_predict(run: node.ContainerRun, work: Path, name: str) -> list[str]:
    """The image's predict verb, run by its entry point on the node's paths."""
    return [
        sys.executable, "-m", "protea.core.method_runtime", "predict",
        "--bundle", str(run.bundle),
        "--query_file", str(work / "in" / node.QUERY_FILE),
        "--output", str(work / "out" / node.PREDICTIONS_FILE),
        "--method_id", run.method_id,
    ]  # fmt: skip


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    built = make_world(pg, tmp_path)
    store = built.store
    monkeypatch.setattr(_TRUTH_STORE, lambda: store)
    monkeypatch.setattr(counted, "get_artifact_store", lambda settings: store)
    for module in (export_bundle_inputs, build_method_bundle, rm):
        monkeypatch.setattr(module, "artifact_store", lambda: store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    (tmp_path / "scratch").mkdir()
    (tmp_path / "bundles").mkdir()
    for module in (export_bundle_inputs, build_method_bundle, rm, node):
        monkeypatch.setattr(module, "scratch_root", lambda: str(tmp_path / "scratch"))
    monkeypatch.setattr(node, "bundle_root", lambda: str(tmp_path / "bundles"))
    monkeypatch.setattr(node, "runtime_image", lambda: "protea-method-runtime:test")
    monkeypatch.setattr(node, "image_on_node", lambda tag: node.ImageOnNode(tag, IMAGE_ID, DIGEST))
    monkeypatch.setattr(node, "image_describe", lambda image, code: describe_document(code, None))
    monkeypatch.setattr(node, "clear_previous_attempt", lambda name: None)
    monkeypatch.setattr(node, "container_command", _local_predict)

    def fetched(path: str | None, uri: str | None) -> str:
        local = tmp_path / "ingested" / hashlib.sha256(str(uri).encode()).hexdigest()
        local.parent.mkdir(exist_ok=True)
        local.write_bytes(store.get(str(uri)))
        return str(local)

    monkeypatch.setattr(ingest, "resolve_encoder_artifact", fetched)
    return built


def _bank(pg: Session, world: World, name: str) -> LexiconBank:
    """The photo's lexicon bank: the lexicon's weights and one cut shard in the store."""
    lexicon = ModelWeights(
        kind="lexicon",
        name=name,
        format="pt",
        uri=f"lexicons/{name}/modelo.pt",
        sha256="9" * 64,
        size_bytes=1,
        meta={},
    )
    pg.add(lexicon)
    pg.flush()
    sequences = sorted({md5(a) for a in THEMES})
    themes = {md5(a): units for a, units in THEMES.items()}
    blob = _parquet(
        pa.table(
            {
                "md5": pa.array(sequences, pa.string()),
                "seg_theme": pa.array([themes[m] for m in sequences], pa.list_(pa.int32())),
            }
        )
    )
    key = world.store.put(f"lexicon-bank/{name}/cut/shard-00000.parquet", blob)
    bank = LexiconBank(
        model_weights_id=lexicon.id,
        name=name,
        photos=[{"cut": 211, "kind": "full", "manifest_sha256": world.photo.manifest_sha256}],
        sequences=len(sequences),
        residues=sum(len(SEQUENCES[a]) for a in THEMES),
        sequences_sha256="a" * 64,
        shards=[
            {"pass": "cut", "shard": 0, "rows": len(sequences), "uri": key, "sha256": _sha256(blob)}
        ],
        passes={},
        parity={},
        manifest={},
        manifest_uri="file:///lexicon-bank.json",
        manifest_sha256="b" * 64,
        short_name=f"lexicon-bank-{name}-cuts-211",
        description="The lexicon bank of the photo at 211.",
    )
    pg.add(bank)
    pg.commit()
    return bank


def _families(pg: Session, world: World, bank: LexiconBank) -> SegmentFamilies:
    """The photo's segment families under the bank: one permissive file in the store."""
    rows = sorted((md5(a), f, masked) for a, cores in FAMILIES.items() for f, masked in cores)
    blob = _parquet(
        pa.table(
            {
                "md5": pa.array([r[0] for r in rows], pa.string()),
                "family": pa.array([r[1] for r in rows], pa.int64()),
                "masked": pa.array([r[2] for r in rows], pa.bool_()),
            }
        )
    )
    name = "families-permissive.parquet"
    key = world.store.put(f"segment-families/211/{name}", blob)
    families = SegmentFamilies(
        cut_photo_id=world.photo.id,
        lexicon_bank_id=bank.id,
        cut_release=211,
        scopes=["permissive"],
        segments=len(rows),
        outputs=[{"name": name, "uri": key, "sha256": _sha256(blob)}],
        counts={},
        mmseqs={},
        manifest={},
        manifest_uri="file:///segment-families.json",
        manifest_sha256="c" * 64,
        short_name=f"segment-families-{bank.name}-211",
        description="The segment families of the photo at 211.",
    )
    pg.add(families)
    pg.commit()
    return families


def _native(pg: Session, world: World, units: str, lexicon: str = "lexico-93k") -> uuid.UUID:
    """The lexicon's count map run natively on the window, by accession, at the grid floor."""
    bank = _bank(pg, world, lexicon)
    payload: dict[str, Any] = {
        "evaluation_set_id": str(world.window.id),
        "lexicon_bank_id": str(bank.id),
        "top": None,
        "exclusion": "accession",
    }
    if units == "families":
        families = _families(pg, world, bank)
        payload |= {
            "units": "families",
            "segment_families_id": str(families.id),
            "scope": "permissive",
        }
    payload["_job_id"] = str(make_job(pg, "run_count_map"))
    result = counted.RunCountMapOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return uuid.UUID(result["prediction_set_id"])


def _image_method(pg: Session, native: uuid.UUID) -> tuple[uuid.UUID, dict[str, Any]]:
    """Export the native set's inputs, build the bundle; the method that pins it, and the export."""
    exported = export_bundle_inputs.ExportBundleInputsOperation().execute(
        pg, {"prediction_set_id": str(native)}, emit=_quiet
    )
    pg.commit()
    built = build_method_bundle.BuildMethodBundleOperation().execute(
        pg, exported.result["payload"], emit=_quiet
    )
    pg.commit()
    return uuid.UUID(built.result["method_id"]), exported.result


def _run_and_ingest(pg: Session, method_id: uuid.UUID, **where: str) -> tuple[dict, uuid.UUID]:
    """run_method on the window or a query set, then its child ingestion; the run, the set."""
    job_id = make_job(pg, "run_method")
    payload = {"method_id": str(method_id), **where, "_job_id": str(job_id)}
    result = rm.RunMethodOperation().execute(pg, payload, emit=_quiet)
    pg.commit()
    child = pg.get(Job, uuid.UUID(result.result["ingest_job_id"]))
    ingested = ingest.IngestMethodPredictionsOperation().execute(pg, child.payload, emit=_quiet)
    pg.commit()
    return result.result, uuid.UUID(ingested.result["prediction_set_id"])


@pytest.mark.integration
@pytest.mark.parametrize("lexicon", ["lexico-93k", "lexico-final"])
@pytest.mark.parametrize("units", ["themes", "families"])
def test_a_count_map_through_the_image_equals_its_native_set(
    pg: Session, world: World, units: str, lexicon: str
) -> None:
    native = _native(pg, world, units, lexicon)
    method_id, exported = _image_method(pg, native)
    method = pg.get(Method, method_id)
    assert (method.code, method.runtime, method.family) == (
        CODES[units, lexicon],
        "container",
        "explainable-units",
    )
    inputs = {i["path"]: i for i in exported["payload"]["inputs"]}
    assert sorted(inputs) == sorted(count_map.FILES)
    pinned = next(p for p in pg.get(PredictionSet, native).method.pins if p.role == "count-map")
    assert inputs[count_map.MAP_FILE]["sha256"] == pinned.sha256, "the native map, unchanged"
    _, image_set = _run_and_ingest(pg, method_id, evaluation_set_id=str(world.window.id))
    report = compare_sets(pg, native, image_set)
    assert report.equal, report.document()
    assert report.lines["native"] > 0 and report.sha256["native"] == report.sha256["image"]
    receipt = pg.get(PredictionSet, image_set).meta["producer"]
    assert (receipt["image_digest"], receipt["bundle_sha256"]) == (DIGEST, method.pins[0].sha256)


def _query_set(pg: Session, accessions: list[str]) -> uuid.UUID:
    """A query set of some members, with their sequences at the cut."""
    row = QuerySet(name="some members of the photo", source_kind="fasta_upload")
    pg.add(row)
    pg.flush()
    ids = dict(
        pg.execute(
            select(Sequence.sequence_hash, Sequence.id).where(
                Sequence.sequence_hash.in_([md5(a) for a in accessions])
            )
        ).all()
    )
    pg.add_all(
        QuerySetEntry(query_set_id=row.id, accession=a, sequence_id=ids[md5(a)]) for a in accessions
    )
    pg.commit()
    return row.id


@pytest.mark.integration
def test_the_bundle_reads_members_beyond_the_windows_targets(pg: Session, world: World) -> None:
    """The window asks about T1, T2 and T3; the bundle holds every truth and superset member,
    so a query set of T1 and D3 (a superset member no window here asks about) is answered,
    T1 as the native set answers it; N1, a neighbour only, is not held and gets no row."""
    native = _native(pg, world, "themes")
    method_id, _ = _image_method(pg, native)
    _, part = _run_and_ingest(pg, method_id, query_set_id=str(_query_set(pg, ["T1", "D3", "N1"])))
    rows = side_of(pg, part).rows
    assert {r[0] for r in rows} == {"T1", "D3"}
    report = compare_sets(pg, native, part, proteins=["T1"])
    assert report.equal and report.restricted_to == 1, report.document()
