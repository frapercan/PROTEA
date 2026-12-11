"""Rung 10's bundle inputs: a head's weights, the vectors its apply read, and their backend.

The supervised heads' part of :mod:`protea.core.operations.export_bundle_inputs`. A set
``apply_supervised_head`` wrote names the head it applied through its method's pin
(``supervised-head``); the bundle of the head's image-run method holds:

- ``models.npz``: that head's weights, as the store holds them;
- ``vectors.parquet``: the stored vector of each sequence the native apply read (every
  target of the window, at the photo the window opens on) and of each of the head's
  training members, of the configuration the head was fitted on;
- ``embedding.json``: the embedding backend those vectors come from (the configuration's
  id and recipe, the bank's manifest sha256, the width, no transform), which the image
  reads to embed a sequence the bundle does not hold.

The method rebuilt from the head and the photo must be the set's, and the targets the
window declares the ones the set was asked about (a window that declares none is
refused: the apply never reads a window's truth). Every input names the photo the window
opens on, which the bundle's leakage guard dates at its cut; the weights also name their
row, dated by the corpus the head was fitted on.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from protea.core.count_map.inputs import member_md5s
from protea.core.embedding_identity import recipe_of
from protea.core.heads.files import MODELS_FILE
from protea.core.method_runtime import supervised_head
from protea.core.method_runtime.contract import BundleRefused
from protea.core.operations._bundle_inputs_common import (
    refuse_another_method,
    refuse_another_population,
    stored,
)
from protea.core.operations._supervised_head_records import (
    declared_window_targets,
    head_photo,
    registered_head,
    stored_vectors,
)
from protea.core.operations.apply_supervised_head import HEAD_ROLE, method_spec
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet


def applied_weights_id(pset: PredictionSet) -> str:
    """The weights row the set's method pins as the head it applied."""
    for pin in pset.method.pins:
        if pin.role == HEAD_ROLE:
            for ref in pin.refs or ():
                table, _, rest = str(ref).partition(":")
                if table == "model_weights":
                    return str(uuid.UUID(rest))
    raise BundleRefused(f"method {pset.method.short_name} pins no supervised head")


def embedding_document(config: EmbeddingConfig, bank: dict[str, Any]) -> dict[str, Any]:
    """``embedding.json``: the backend the vectors come from, as the bank's builder reads it."""
    return {
        "embedding_config_id": str(config.id),
        "recipe": recipe_of(config),
        "dimension": int(bank["dim"]),
        "embedding_transform": None,
        "bank": {
            "id": str(bank["id"]),
            "short_name": bank["short_name"],
            "manifest_sha256": bank["manifest_sha256"],
        },
    }


def supervised_head_inputs(
    session: Session, store: Any, pset: PredictionSet, window: EvaluationSet, work: Path
) -> list[dict[str, Any]]:
    """Rung 10: the head's weights, the vectors its apply read and their backend."""
    row, head = registered_head(session, store, applied_weights_id(pset))
    if head.groups:
        raise BundleRefused(
            f"the head {row.name} is grouped by evidence: the platform applies its blocks one "
            "group at a time (apply_supervised_head with evidence_group), and the method "
            "runtime's predict path scores an ungrouped head only, so it has no bundle yet"
        )
    photo = head_photo(session, row)
    if window.old_annotation_set_id != photo.annotation_set_id:
        raise BundleRefused(f"window {window.id} does not open at the head's cut")
    refuse_another_method(pset, method_spec(session, row, photo).method_id)
    declared = declared_window_targets(session, window, BundleRefused)
    targets = list(declared.accessions)
    refuse_another_population(pset, targets, declared)
    embedding = (row.meta or {})["embedding"]
    config = session.get(EmbeddingConfig, uuid.UUID(str(embedding["embedding_config_id"])))
    if config is None:
        raise BundleRefused(f"no embedding configuration {embedding['embedding_config_id']}")
    md5_of = member_md5s(session, photo.id, set(targets) | set(head.members))
    vectors = stored_vectors(session, config.id, md5_of.values())
    document = embedding_document(config, embedding["bank"])
    supervised_head.write_vectors(
        work / supervised_head.VECTORS_FILE, vectors, document["dimension"]
    )
    supervised_head.write_embedding(work / supervised_head.EMBEDDING_FILE, document)
    at_cut = [f"cut_photo:{photo.id}"]
    configuration = f"embedding_config:{config.id}"
    return [
        {
            "path": MODELS_FILE,
            "uri": row.uri,
            "sha256": row.sha256,
            "refs": [f"model_weights:{row.id}", *at_cut],
        },
        stored(store, pset, window, work / supervised_head.VECTORS_FILE, [*at_cut, configuration]),
        stored(
            store, pset, window, work / supervised_head.EMBEDDING_FILE, [*at_cut, configuration]
        ),
    ]


__all__ = ["applied_weights_id", "embedding_document", "supervised_head_inputs"]
