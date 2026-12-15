"""Rung 12c's bundle inputs: the files the world model's native apply read.

The world model's part of :mod:`protea.core.operations.export_bundle_inputs`. A set
``apply_world_model`` wrote names the weights it applied through its method's pin
(``world-model-weights``); the bundle of ``annotation-world-model-container`` holds the folder
that apply scored (:data:`protea.core.method_runtime.world_model.FILES`): the bundle's
document and six models and the export's files as the store holds them, the term codes as
registered, the stored vectors of the targets' and the donors' sequences written as the apply
wrote them, and ``embedding.json``.

The method rebuilt from the weights and the photo must be the set's, and the targets the
window declares the ones the set was asked about. Every input names the photo the window
opens on; the weights also name their row, dated by the cut's annotation set.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.method_runtime import world_model
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.supervised_head import write_embedding
from protea.core.operations._bundle_inputs_common import (
    refuse_another_method,
    refuse_another_population,
    stored,
)
from protea.core.operations._supervised_head_inputs import embedding_document
from protea.core.operations._supervised_head_records import declared_window_targets, stored_vectors
from protea.core.operations.apply_world_model import method_spec, world_model_row
from protea.core.world_model import application, definitions, files
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The files of the world model's bundle, which the dispatch reads a declaration by.
WORLD_MODEL_FILES = world_model.FILES


def applied_world_model(session: Session, pset: PredictionSet) -> ModelWeights:
    """The weights row the set's method pins as the world model it applied."""
    for pin in pset.method.pins:
        if pin.role == definitions.PIN_ROLE:
            for ref in pin.refs or ():
                table, _, rest = str(ref).partition(":")
                if table == "model_weights":
                    return world_model_row(session, str(uuid.UUID(rest)))
    raise BundleRefused(f"method {pset.method.short_name} pins no world model")


def _registered(store: Any, name: str, key: str, sha256: str, refs: list[str]) -> dict[str, Any]:
    return {"path": name, "uri": store.url(key), "sha256": sha256, "refs": refs}


def registered_inputs(
    session: Session, store: Any, row: ModelWeights, at_cut: list[str]
) -> list[dict[str, Any]]:
    """The files the store already holds: the fit's, the export's and the term codes'."""
    meta = row.meta or {}
    fit = [f"model_weights:{row.id}", *at_cut]
    inputs = [
        {"path": name, "uri": entry["uri"], "sha256": entry["sha256"], "refs": fit}
        for name, entry in sorted(meta["bundle"].items())
        if name in application.BUNDLE_FILES
    ]
    export = meta["export"]
    for name in application.export_files(str(meta.get("form", files.DATES_FORM))):
        key = f"{export['prefix']}/{name}"
        inputs.append(_registered(store, name, key, export["files"][name]["sha256"], at_cut))
    key = f"{export['prefix']}/{files.MANIFEST}"
    sha256 = export["manifest_sha256"]
    inputs.append(_registered(store, application.EXPORT_MANIFEST_FILE, key, sha256, at_cut))
    (codes,) = meta["term_codes"]
    codes_row = session.get(ModelWeights, uuid.UUID(codes["weights_id"]))
    if codes_row is None or codes_row.sha256 != codes["sha256"]:
        raise BundleRefused(f"the term codes {codes['name']} are not registered")
    refs = [f"model_weights:{codes_row.id}", *at_cut]
    inputs.append(
        {"path": application.TERM_CODES_FILE, "uri": codes_row.uri, "sha256": codes_row.sha256}
        | {"refs": refs}
    )
    return inputs


def vectors_and_backend(
    session: Session, store: Any, row: ModelWeights, work: Path
) -> tuple[Path, Path, str]:
    """``vectors.parquet`` and ``embedding.json`` written in ``work``, as the apply wrote them,
    and the configuration's reference."""
    meta = row.meta or {}
    embedding, prefix = meta["embedding"], meta["export"]["prefix"]
    config = session.get(EmbeddingConfig, uuid.UUID(str(embedding["embedding_config_id"])))
    if config is None:
        raise BundleRefused(f"no embedding configuration {embedding['embedding_config_id']}")
    md5s: set[str] = set()
    for name in (files.TARGETS, files.DONORS):
        table = pq.read_table(pa.BufferReader(store.get(f"{prefix}/{name}")))
        md5s |= set(table.column("sequence_md5").to_pylist())
    vectors, backend = work / application.VECTORS_FILE, work / world_model.EMBEDDING_FILE
    application.write_vectors(vectors, stored_vectors(session, config.id, md5s))
    write_embedding(backend, embedding_document(config, embedding["bank"]))
    return vectors, backend, f"embedding_config:{config.id}"


def world_model_inputs(
    session: Session, store: Any, pset: PredictionSet, window: EvaluationSet, work: Path
) -> list[dict[str, Any]]:
    """Rung 12c: the world model's bundle, its export's files, codes, vectors and backend."""
    row = applied_world_model(session, pset)
    form = str((row.meta or {}).get("form", files.DATES_FORM))
    if form != files.DATES_FORM:
        raise BundleRefused(
            f"the world model {row.name} was fitted on an export of the form {form}; the "
            f"image declares the form {files.DATES_FORM}'s files, so a fit of another form is "
            "applied natively (apply_world_model)"
        )
    photo = session.execute(
        select(CutPhoto).where(CutPhoto.annotation_set_id == row.trained_on_annotation_set_id)
    ).scalar_one_or_none()
    if photo is None or window.old_annotation_set_id != photo.annotation_set_id:
        raise BundleRefused(f"window {window.id} does not open at the world model's cut")
    refuse_another_method(pset, method_spec(row, photo).method_id)
    declared = declared_window_targets(session, window, BundleRefused)
    refuse_another_population(pset, list(declared.accessions), declared)
    at_cut = [f"cut_photo:{photo.id}"]
    inputs = registered_inputs(session, store, row, at_cut)
    vectors, backend, configuration = vectors_and_backend(session, store, row, work)
    for path in (vectors, backend):
        inputs.append(stored(store, pset, window, path, [*at_cut, configuration]))
    order = {path: i for i, path in enumerate(WORLD_MODEL_FILES)}
    return sorted(inputs, key=lambda item: order[item["path"]])


__all__ = [
    "WORLD_MODEL_FILES",
    "applied_world_model",
    "registered_inputs",
    "vectors_and_backend",
    "world_model_inputs",
]
