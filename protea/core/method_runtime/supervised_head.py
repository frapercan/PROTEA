"""Rung 10 through the image: a supervised head over its bundle's vectors (ADR-D70).

A head is fitted on the cluster (``deploy/cluster/supervised_head.sh``), registered by
``load_head_weights`` and applied natively by ``apply_supervised_head``. Its image-run
methods (``per-term-logistic-container``, ``multilayer-perceptron-container``) apply the
same weights from a bundle of three files:

- ``models.npz``: the head's weights as the platform registered them (the five fold
  models, the full model, the vocabulary and the training members with their folds;
  :mod:`protea.core.heads.files`);
- ``vectors.parquet``: the stored vector of every sequence the bundle reads (``md5``,
  ``vector``: half-precision values at the configuration's width, the embedding bank's
  own format), each target's of the window the bundle was built for and each training
  member's, at the cut;
- ``embedding.json``: the embedding backend the vectors come from: the configuration's
  id and recipe (its backend, its model, its layers and pooling), the bank's manifest
  sha256, the width and the transform (none: the raw vectors).

The apply is the native's own (:func:`protea.core.heads.apply.floor_rows`): each query by
the cross-fitting rule, a training member by the fold model that excluded its fold and
every other query by the full model, every term at or above the grid's first threshold,
in float64 on the processor. A query is read by its sequence: its vector is the bundle's
vector of that sequence. A query whose sequence the bundle does not hold (a visitor's)
is embedded by the backend ``embedding.json`` names, through the function the embedding
bank's builder computes the bank with (:func:`protea.core.embedding_bank.build.embed_rows`,
the backend's padded pass), when the image holds that backend with its padded pass and
the model's weights: no verb opens a network connection, so the weights come from a model
cache the caller mounts (``HF_HOME``). When it cannot, the query receives no row and the
run says so on its error stream. Each query's rows are its own.

Reads the tables with pyarrow and scores with torch, which the image installs.
"""

from __future__ import annotations

import hashlib
import os
import sys
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import read_record, write_record
from protea.core.heads import definitions
from protea.core.heads.apply import Head, floor_rows
from protea.core.heads.files import MODELS_FILE, read_models
from protea.core.method_runtime.contract import BundleRefused

#: Each head's image-run code: its native code plus ``-container``.
CODES: dict[str, str] = {
    kind: f"{definitions.METHOD_CODE[kind]}-container" for kind in definitions.HEAD_KINDS
}
#: The weights kind of the fit whose model the bundle holds.
APPLIED_KIND = definitions.WEIGHTS_KIND
#: The stored vectors of the sequences the bundle reads.
VECTORS_FILE = "vectors.parquet"
#: The embedding backend the vectors come from.
EMBEDDING_FILE = "embedding.json"
#: Every file of a head's bundle, in the order a bundle lists them.
FILES: tuple[str, ...] = (MODELS_FILE, VECTORS_FILE, EMBEDDING_FILE)
#: What each file holds, as the image's declaration describes it.
INPUTS: tuple[tuple[str, str], ...] = (
    (
        MODELS_FILE,
        "A supervised head as load_head_weights registered it: the five fold models and "
        "the full model, fitted nested in the instance's shared folds on the cut's own "
        "experimental labels, with the vocabulary and the training members' folds the "
        "cross-fitting rule reads.",
    ),
    (
        VECTORS_FILE,
        "The stored vector of each sequence the native apply read (every target of the "
        "window, at the photo it opens on) and of each training member, by md5, in half "
        "precision at the configuration's width.",
    ),
    (
        EMBEDDING_FILE,
        "The embedding backend the vectors come from: the configuration's id and the "
        "recipe that derives it, the bank's manifest sha256, the width and the transform "
        "(none); the image embeds a sequence the bundle does not hold through it.",
    ),
)
#: The tokens one batch of a visitor's sequences may hold when the backend embeds them.
LIVE_TOKEN_BUDGET = 8192
#: Where the backend embeds a visitor's sequences: the image-run method's device.
LIVE_DEVICE = "cpu"

#: One row: the query, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


def write_vectors(path: Path, vectors: Mapping[str, np.ndarray], width: int) -> None:
    """``vectors.parquet``: one row per md5, sorted, its vector in half precision."""
    held = sorted(vectors)
    flat = (
        np.concatenate([np.asarray(vectors[m], dtype=np.float16).reshape(-1) for m in held])
        if held
        else np.zeros(0, dtype=np.float16)
    )
    if flat.size != len(held) * width:
        raise BundleRefused(f"a vector is not {width} values wide")
    pq.write_table(
        pa.table(
            {
                "md5": pa.array(held, pa.string()),
                "vector": pa.FixedSizeListArray.from_arrays(pa.array(flat, pa.float16()), width),
            }
        ),
        path,
        compression="zstd",
    )


def read_vectors(bundle: Path, wanted: Iterable[str], width: int) -> dict[str, np.ndarray]:
    """The half-precision vector of each wanted sequence the bundle holds, by md5."""
    table = pq.read_table(bundle / VECTORS_FILE)
    keep = pc.is_in(table.column("md5"), value_set=pa.array(sorted(set(wanted)), pa.string()))
    table = table.filter(keep)
    md5s = table.column("md5").to_pylist()
    flat = table.column("vector").combine_chunks().flatten().to_numpy(zero_copy_only=False)
    vectors = np.asarray(flat, dtype=np.float16).reshape(len(md5s), width)
    return {str(m): vectors[i] for i, m in enumerate(md5s)}


def write_embedding(path: Path, document: Mapping[str, Any]) -> None:
    """``embedding.json``: the backend, the configuration and the width the vectors have."""
    write_record(path, dict(document))


def read_embedding(bundle: Path) -> dict[str, Any]:
    """``embedding.json``, refused unless it names a configuration, the recipe that derives
    it, and its width, with no transform."""
    document = read_record(bundle / EMBEDDING_FILE)
    for key in ("embedding_config_id", "recipe", "dimension"):
        if key not in document:
            raise BundleRefused(f"{EMBEDDING_FILE} names no {key}")
    derived = str(derive_embedding_config_id(document["recipe"]))
    if derived != str(document["embedding_config_id"]):
        raise BundleRefused(
            f"the recipe {EMBEDDING_FILE} names derives configuration {derived}, not "
            f"{document['embedding_config_id']}"
        )
    if document.get("embedding_transform") is not None:
        raise BundleRefused(
            f"{EMBEDDING_FILE} reads the vectors through {document['embedding_transform']!r}; "
            "this revision's heads read the raw vectors"
        )
    return document


def _say(event: str, message: Any = None, fields: Any = None, level: str = "info") -> None:
    print(f"{level} {event} {fields or message or ''}", file=sys.stderr, flush=True)


def embedded_live(document: Mapping[str, Any], sequences: Sequence[str]) -> np.ndarray | None:
    """The backend's vectors of sequences the bundle does not hold, in their order, or None
    when the image cannot compute them (no such backend, or its weights not in the cache)."""
    recipe = dict(document["recipe"])
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    try:
        from protea.core.embedding_bank.build import backend_of, embed_rows

        plugin = backend_of(recipe)
        loaded = plugin.load_model(recipe["model_name"], LIVE_DEVICE, _say)
        run = {"token_budget": LIVE_TOKEN_BUDGET, "device": LIVE_DEVICE}
        vectors = embed_rows(plugin, loaded, list(sequences), SimpleNamespace(**recipe), run)
    except Exception as failed:  # any backend failure leaves the queries without rows
        print(
            f"warning: {len(sequences)} queries are not in the bundle and the backend "
            f"{recipe.get('model_backend')!r} ({recipe.get('model_name')}) could not embed "
            f"them here ({type(failed).__name__}: {failed}); they receive no row",
            file=sys.stderr,
            flush=True,
        )
        return None
    if vectors.shape != (len(sequences), int(document["dimension"])):
        raise BundleRefused(
            f"the backend gave vectors of shape {vectors.shape}, not {int(document['dimension'])} "
            "values per sequence"
        )
    return vectors


def query_vectors(
    bundle: Path, document: Mapping[str, Any], queries: Mapping[str, str]
) -> tuple[list[str], np.ndarray]:
    """The queries that have a vector, in their order, and their vectors."""
    width = int(document["dimension"])
    md5_of = {
        accession: hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()
        for accession, sequence in queries.items()
        if sequence
    }
    held = read_vectors(bundle, md5_of.values(), width)
    absent = sorted({m for m in md5_of.values() if m not in held})
    if absent:
        sequence_of = {md5_of[a]: queries[a] for a in md5_of}
        live = embedded_live(document, [sequence_of[m] for m in absent])
        if live is not None:
            held.update({m: live[i] for i, m in enumerate(absent)})
    asked = [a for a in queries if a in md5_of and md5_of[a] in held]
    matrix = (
        np.stack([held[md5_of[a]] for a in asked]) if asked else np.zeros((0, width), np.float16)
    )
    return asked, matrix


def predict(bundle: Path, queries: Mapping[str, str]) -> Iterator[Row]:
    """Rung 10's predict path: each query scored by the head the bundle holds."""
    arrays = read_models(bundle / MODELS_FILE)
    if arrays.groups:
        raise BundleRefused(
            "the bundle's head is grouped by evidence, whose blocks the platform applies one "
            "group at a time (apply_supervised_head with evidence_group); this predict path "
            "scores an ungrouped head"
        )
    head = Head.of(arrays)
    document = read_embedding(bundle)
    if str(document["embedding_config_id"]) != str(head.arrays.document["embedding_config_id"]):
        raise BundleRefused(
            f"the bundle's vectors are of configuration {document['embedding_config_id']}, and "
            f"its head was fitted on {head.arrays.document['embedding_config_id']}"
        )
    if int(document["dimension"]) != head.dimension:
        raise BundleRefused(
            f"the bundle's vectors are {document['dimension']} values wide; its head reads "
            f"{head.dimension}"
        )
    asked, matrix = query_vectors(bundle, document, queries)
    for accession, go_id, aspect, score, _ in floor_rows(head, asked, matrix):
        yield accession, go_id, aspect, score


__all__ = [
    "APPLIED_KIND",
    "CODES",
    "EMBEDDING_FILE",
    "FILES",
    "INPUTS",
    "LIVE_DEVICE",
    "LIVE_TOKEN_BUDGET",
    "MODELS_FILE",
    "VECTORS_FILE",
    "embedded_live",
    "predict",
    "query_vectors",
    "read_embedding",
    "read_vectors",
    "write_embedding",
    "write_vectors",
]
