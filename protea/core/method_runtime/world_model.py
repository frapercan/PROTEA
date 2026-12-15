"""Rung 12c through the image: the annotation world model over its bundle's files (ADR-D70).

A cut's world model is fitted on the cluster (``deploy/cluster/world_model.sh``), registered
by ``load_world_model_weights`` and applied natively by ``apply_world_model``, which scores a
folder of files with :func:`protea.core.world_model.application.window_rows`. Its image-run
method (``annotation-world-model-container``) holds the same folder as its bundle
(:data:`FILES`): the bundle's document and six models, the export's files the apply reads, the
cut's term codes, the stored vectors of the targets' and the donors' sequences, and
``embedding.json``, the backend those vectors come from.

The predict path computes each query's neighbour lists itself (the author's answer to Q20),
with the export's own search over the donors the bundle carries
(:func:`protea.core.world_model.application.query_rows`): a query the export also searched
gets the export's lists, so a window's targets score as the native apply scores them, and any
other query, outside the photo, is searched the same way. A query's state at the cut is the
bundle's when the bundle holds its accession with the same sequence, and empty otherwise. A
query whose sequence the bundle does not hold is embedded by the backend ``embedding.json``
names, as the supervised heads' image does, or receives no row. Each query is scored by the
cross-fitting rule, every term at or above the grid's first threshold.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator, Mapping
from pathlib import Path

from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.supervised_head import (
    EMBEDDING_FILE,
    Row,
    query_vectors,
    read_embedding,
)
from protea.core.world_model import application, definitions, files
from protea.core.world_model.apply import BUNDLE_DOCUMENT, WorldModelRefused

#: The image-run code: the native code plus ``-container``.
CODE = f"{definitions.METHOD_CODE}-container"
#: The weights kind of the fit whose model the bundle holds.
APPLIED_KIND = definitions.WEIGHTS_KIND
#: Every file of the bundle, in the order a bundle lists them.
FILES: tuple[str, ...] = (*application.BUNDLE_FILES, EMBEDDING_FILE)
_MODEL = (
    "One of the six models load_world_model_weights registered (the five fold models and the "
    "full model, fitted on the cluster nested in the instance's shared folds on the cut's own "
    "states), as world-model.json names it by sha256."
)
_ABOUT: dict[str, str] = {
    BUNDLE_DOCUMENT: (
        "The cluster's record of the fit: the cut, the seed, the configurations, the inner "
        "choices, the sha256 of each model and of the export's manifest it was fitted on."
    ),
    **dict.fromkeys(application.MODEL_FILES, _MODEL),
    files.MEMBERS: (
        "The training members, by accession, with their sequence md5 and their fold in the "
        "instance's shared assignment, which the cross-fitting rule reads."
    ),
    files.TARGETS: "The window's declared targets at the cut, by accession, with their md5.",
    files.DONORS: (
        "The donor set's members at the cut: the neighbour front's donors and the pool the "
        "image searches a query's neighbours in."
    ),
    files.STATES: (
        "The closed experimental state at the cut of every member, target and donor; nothing "
        "dated after the cut."
    ),
    files.DENIALS: "The NOT terms at the cut, which the denied-terms front reads.",
    files.DATED_ROWS: (
        "The direct experimental rows at the cut with their evidence code, which the "
        "experimental-leaves front reads as a signal. The image applies fits of the export's "
        "form dates; a fit of the form presence, whose rows are direct_rows.parquet, is "
        "applied natively."
    ),
    files.TERMS: "The cut's live terms, their aspects and parents: the ontology axis.",
    files.NEIGHBOURS: (
        "The export's neighbour lists: per target and aspect, the donors nearest by cosine "
        "distance at the export's depth, the query left out and twins flagged."
    ),
    application.EXPORT_MANIFEST_FILE: (
        "The export's manifest: the sha256 of every file above, the search, the term codes "
        "and the embedding configuration."
    ),
    application.TERM_CODES_FILE: "The cut's term codes the export names, one source.",
    application.VECTORS_FILE: (
        "The stored vector of every target's and donor's sequence, by md5, in half precision "
        "at the configuration's width."
    ),
    EMBEDDING_FILE: (
        "The embedding backend the vectors come from: the configuration's id and recipe, the "
        "bank's manifest sha256 and the width; the image embeds a sequence the bundle does "
        "not hold through it."
    ),
}
#: What each file holds, as the image's declaration describes it.
INPUTS: tuple[tuple[str, str], ...] = tuple((path, _ABOUT[path]) for path in FILES)


def predict(bundle: Path, queries: Mapping[str, str]) -> Iterator[Row]:
    """Rung 12c's predict path: each query searched, then scored by the cross-fitting rule."""
    document = read_embedding(bundle)
    asked, matrix = query_vectors(bundle, document, queries)
    if not asked:
        return
    md5_of = {a: hashlib.md5(queries[a].encode(), usedforsecurity=False).hexdigest() for a in asked}
    vectors = {md5_of[a]: matrix[i] for i, a in enumerate(asked)}
    try:
        rows, _ = application.query_rows(bundle, md5_of, vectors)
    except WorldModelRefused as refused:
        raise BundleRefused(str(refused)) from refused
    for r in rows.to_pylist():
        yield r["accession"], r["go_id"], r["aspect"], float(r["score"])


__all__ = ["APPLIED_KIND", "CODE", "FILES", "INPUTS", "predict"]
