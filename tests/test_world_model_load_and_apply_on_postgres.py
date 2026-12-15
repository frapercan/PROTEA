"""Rung 12c end to end on a real store: export, the cluster stage, the load, the apply.

The cut of :mod:`tests.helpers.supervised_head_world` with real term codes registered as
``load_term_codes`` registers them; the export's folder in the store is fitted by the cluster
stage (small configurations, a few steps), ``load_world_model_weights`` registers the bundle
and ``apply_world_model`` scores the window:

- the apply's rows of the parity targets reproduce the cluster's ``parity-scores.parquet``
  within 1e-5, the rows at or above the floor the same;
- ``input_artifacts`` names only the bundle's, the export's, the codes' and the vectors'
  files, no truth among them; ``input_coverage`` is keyed ``t0``;
- loading the same bundle again does nothing;
- the native set's bundle inputs build the image's bundle, whose predict path (its own search
  over the bundle's donors) writes the native set's rows.
"""

from __future__ import annotations

import csv
import hashlib
import json
import uuid
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core import method_write
from protea.core.method_runtime import verbs
from protea.core.operations import apply_world_model as applying
from protea.core.operations import build_method_bundle as build_bundle
from protea.core.operations import export_bundle_inputs as bundle_inputs
from protea.core.operations import load_world_model_weights as loading
from protea.core.semantic_model import load as load_semantic_model
from protea.core.term_codes.codes import build_term_codes, term_codes_bytes
from protea.core.world_model import build
from protea.core.world_model.definitions import WorldConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.services import model_weights_service as weights_service
from tests.helpers import native_methods as native
from tests.helpers.supervised_head_world import SEQUENCES, UNHELD_TERM, HeadWorld
from tests.test_world_model_cluster_stage import BOUNDS  # noqa: F401
from tests.test_world_model_training_set_on_postgres import (  # noqa: F401
    _accretion,
    _export,
    _members,
    _payload,
    _quiet,
    pg,
    world,
)

TRUTH_WORDS = ("groundtruth", "ground_truth", "truth", "new_annotation", "t1", "gains")


def _codes_row(pg: Session, world: HeadWorld) -> str:  # noqa: F811
    go_ids = sorted({*native.TERMS, UNHELD_TERM})
    raw = np.random.default_rng(0).normal(size=(len(go_ids), 4)).astype(np.float32)
    identity = {
        "term_code_source": "ontology",
        "cut_release": 211,
        "obo_version": "releases/2022-07-01",
        "archived_obo_sha256": "a" * 64,
        "construction": {"what": "a synthetic source"},
        "code_revision": "0123456789abcdef",
    }
    blob = term_codes_bytes(build_term_codes(identity, go_ids, raw))
    sha = hashlib.sha256(blob).hexdigest()
    key = weights_service.content_key(
        "term_ontology_vectors", "term-codes-ontology-211", sha, ".npz"
    )
    world.store.put(key, blob)
    info = weights_service.WeightsInfo(
        kind="term_ontology_vectors",
        name="term-codes-ontology-211",
        meta={"term_code_source": "ontology", "cut_release": 211},
    )
    row = weights_service.register_by_reference(pg, world.store, info, key, sha)
    pg.commit()
    return str(row.id)


@pytest.fixture()
def fitted(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> dict[str, Any]:
    from protea.core.operations import export_world_model_training_set as export
    from protea.core.operations.load_term_codes import registered_term_codes

    monkeypatch.setattr(export, "registered_term_codes", registered_term_codes)
    monkeypatch.setattr(applying, "artifact_store", lambda: world.store)
    monkeypatch.setattr(loading, "artifact_store", lambda: world.store)
    for module in (applying, bundle_inputs, build_bundle):
        monkeypatch.setattr(module, "scratch_root", lambda: str(tmp_path))
    for module in (bundle_inputs, build_bundle):
        monkeypatch.setattr(module, "artifact_store", lambda: world.store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    codes = _codes_row(pg, world)
    members = _members(pg, world)
    payload = _payload(world, members, _accretion(pg, world, tmp_path))
    exported = _export(pg, payload | {"term_codes_weights_ids": [codes]})
    folder = Path(world.store.root) / exported["prefix"]
    codes_dir = tmp_path / "codes"
    codes_dir.mkdir()
    manifest = json.loads((folder / "manifest.json").read_text())
    (record,) = manifest["term_codes"]
    blob = world.store.get(
        pg.execute(text("SELECT uri FROM model_weights WHERE id = :i"), {"i": codes}).scalar_one()
    )
    (codes_dir / record["file"]).write_bytes(blob)
    out = tmp_path / "bundle"
    _small_configs(monkeypatch)
    args = _args(folder, world.bank_dir, codes_dir, out)
    build.run(args)
    return {"out": out, "exported": exported}


def _small_configs(monkeypatch: pytest.MonkeyPatch) -> None:
    from functools import partial

    from protea.core.world_model import definitions
    from protea.core.world_model.examples.batches import ExampleConfig

    monkeypatch.setattr(
        build,
        "FusionConfig",
        partial(
            definitions.FusionConfig, d_z=16, d_head_hidden=32, d=16, n_blocks=1, n_heads=2, d_ff=32
        ),
    )
    monkeypatch.setattr(
        build,
        "WorldConfig",
        partial(
            definitions.WorldConfig,
            d=16,
            k=2,
            heads=2,
            set_layers=1,
            term_edges=64,
            readback_cap=64,
        ),
    )
    monkeypatch.setattr(
        build,
        "ExampleConfig",
        partial(ExampleConfig, batch=8, validation_examples=16, relabel_probe=64),
    )
    monkeypatch.setattr(build, "bounds_of", lambda m, d: (dict(BOUNDS), 1.0))


def _args(folder: Path, bank: Path, codes: Path, out: Path) -> Any:
    import argparse

    return argparse.Namespace(
        export_dir=folder, bank_dir=bank, term_codes_dir=codes, out=out, revision="0123456",
        seed=0, mode="train", part="all", device="cpu", time_left=None, masks=128, sample_steps=2,
        past="as_exported",
    )  # fmt: skip


def test_the_apply_reproduces_the_cluster_and_reads_no_truth(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    fitted: dict[str, Any],  # noqa: F811
) -> None:
    out = fitted["out"]
    sha = hashlib.sha256((out / "world-model.json").read_bytes()).hexdigest()
    load = {"world_model_dir": str(out), "manifest_sha256": sha}
    loaded = loading.LoadWorldModelWeightsOperation().execute(pg, load, emit=_quiet).result
    pg.commit()
    again = loading.LoadWorldModelWeightsOperation().execute(pg, load, emit=_quiet).result
    assert again["skipped"] and again["model_weights_id"] == loaded["model_weights_id"]
    payload = {
        "model_weights_id": loaded["model_weights_id"],
        "evaluation_set_id": str(world.window.id),
    }
    applied = applying.ApplyWorldModelOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    assert set(payload) == {"model_weights_id", "evaluation_set_id"}
    text_of = json.dumps(applied["input_artifacts"])
    assert not any(
        f'"{w}' in text_of or f"/{w}" in text_of or f"_{w}" in text_of for w in TRUTH_WORDS
    )
    assert set(applied["input_coverage"]) == {"t0"}
    pset = pg.get(PredictionSet, uuid.UUID(applied["prediction_set_id"]))
    # The recipe names what the fit was by the semantic model's current names: the latent
    # loss weight under its own name, and no key the model has retired.
    assert pset.method is not None
    recipe = pset.method.recipe
    assert recipe["latent_loss_weight"] == WorldConfig().latent_loss_weight
    retired = {n for c in load_semantic_model().concepts.values() for n in c.deprecated_names}
    assert not set(recipe) & retired
    rows = pg.execute(
        text(
            "SELECT ps.protein_accession, gt.go_id, s.score FROM prediction_score ps "
            "CROSS JOIN LATERAL unnest(ps.go_term_ids, ps.scores) AS s(term, score) "
            "JOIN go_term gt ON gt.id = s.term WHERE ps.prediction_set_id = :p"
        ),
        {"p": pset.id},
    ).all()
    parity = pq.read_table(out / build.PARITY_SCORES).to_pylist()
    chosen = {r["accession"] for r in parity}
    mine = {(a, g): float(s) for a, g, s in rows if a in chosen}
    theirs = {(r["accession"], r["go_id"]): r["score"] for r in parity}
    assert mine.keys() == theirs.keys()
    assert max((abs(mine[k] - theirs[k]) for k in theirs), default=0.0) <= 1e-5


def _native_rows(pg: Session, prediction_set_id: str) -> dict[tuple[str, str], float]:  # noqa: F811
    rows = pg.execute(
        text(
            "SELECT ps.protein_accession, gt.go_id, s.score FROM prediction_score ps "
            "CROSS JOIN LATERAL unnest(ps.go_term_ids, ps.scores) AS s(term, score) "
            "JOIN go_term gt ON gt.id = s.term WHERE ps.prediction_set_id = :p"
        ),
        {"p": uuid.UUID(prediction_set_id)},
    ).all()
    return {(a, g): float(s) for a, g, s in rows}


def test_the_image_writes_the_native_rows_with_its_own_search(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    fitted: dict[str, Any],
    tmp_path: Path,  # noqa: F811
) -> None:
    out = fitted["out"]
    sha = hashlib.sha256((out / "world-model.json").read_bytes()).hexdigest()
    load = {"world_model_dir": str(out), "manifest_sha256": sha}
    loaded = loading.LoadWorldModelWeightsOperation().execute(pg, load, emit=_quiet).result
    payload = {
        "model_weights_id": loaded["model_weights_id"],
        "evaluation_set_id": str(world.window.id),
    }
    native = applying.ApplyWorldModelOperation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    exported = bundle_inputs.ExportBundleInputsOperation().execute(
        pg, {"prediction_set_id": native["prediction_set_id"]}, emit=_quiet
    )
    bundle_payload = exported.result["payload"]
    assert bundle_payload["method_code"] == "annotation-world-model-container"
    built = build_bundle.BuildMethodBundleOperation().execute(pg, bundle_payload, emit=_quiet)
    pg.commit()
    bundle = tmp_path / "image-bundle"
    bundle.mkdir()
    for stored in (world.store.root / built.result["compartment"]).iterdir():
        (bundle / stored.name).write_bytes(stored.read_bytes())
    targets = sorted({a for a, _ in _native_rows(pg, native["prediction_set_id"])})
    fasta = tmp_path / "queries.fasta"
    fasta.write_text("".join(f">{a}\n{SEQUENCES[a]}\n" for a in targets))
    output = tmp_path / "predictions.tsv"
    verbs.predict(bundle, fasta, output)
    with output.open(encoding="ascii") as handle:
        rows = {
            (row["protein"], row["go_id"]): float(row["score"])
            for row in csv.DictReader(handle, delimiter="\t")
        }
    expected = _native_rows(pg, native["prediction_set_id"])
    assert rows.keys() == expected.keys() and expected
    assert max(abs(rows[k] - expected[k]) for k in expected) <= 1e-5


def test_a_window_declaring_another_target_list_is_refused(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    fitted: dict[str, Any],
) -> None:
    """The apply checks the window's declared list by its sha256 beside its query set."""
    from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights

    out = fitted["out"]
    sha = hashlib.sha256((out / "world-model.json").read_bytes()).hexdigest()
    load = {"world_model_dir": str(out), "manifest_sha256": sha}
    loaded = loading.LoadWorldModelWeightsOperation().execute(pg, load, emit=_quiet).result
    row = pg.get(ModelWeights, uuid.UUID(loaded["model_weights_id"]))
    meta = dict(row.meta)
    targets = {
        **meta["export"]["targets"],
        "declared_population": {"proteins": 1, "sha256": "0" * 64},
    }
    row.meta = {**meta, "export": {**meta["export"], "targets": targets}}
    pg.flush()
    payload = {"model_weights_id": str(row.id), "evaluation_set_id": str(world.window.id)}
    with pytest.raises(applying.WorldModelApplyRefused, match="another target list"):
        applying.ApplyWorldModelOperation().execute(pg, payload, emit=_quiet)
