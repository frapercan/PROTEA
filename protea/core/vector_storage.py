"""Which column holds a configuration's vectors, and the refusal of a reader of the dense one (ADR-D72).

A configuration declares where its rows of ``sequence_embedding`` hold their vectors
(``embedding_config.vector_storage``): ``dense``, the half-precision ``embedding``
(``halfvec``), or ``sparse``, the ``sparse_embedding`` (``sparsevec``: the indices and
single-precision values of a vector's non-zero entries), which the lexicon theme mass is
stored in. A row holds exactly one of the two (the table's ``ck_sequence_embedding_one_vector``).

The predict path reads both: a sparse configuration is searched by its exact cosine
(``protea.core.operations.predict_go_terms._stored_sparse``). Every other reader of the dense
column that a sparse configuration can reach refuses it here, by name, before it reads a row,
rather than read NULLs or a column of another shape:

- the embedding space statistics of a declared search space
  (``compute_embedding_space_statistics``), whose transforms are dense;
- the exports of stored vectors: a gate bundle (``export_gate_bundle``), the inputs of a
  method's bundle (``export_bundle_inputs``), a supervised head's training set
  (``export_head_training_set``) and the research dataset dumps
  (``protea.core._training_dump_loaders``: ``export_research_dataset``,
  ``export_minijobs``), and the frozen bundle export script (``scripts/export_lafa_bundle.py``);
- the readers that apply a fitted model to stored vectors: a learned encoder's source
  (``apply_learned_encoder``), a supervised head (``apply_supervised_head``), the classifier's
  features (``protea.core.classifier_producer``, the two-tower classifier's too) and the
  text-aligned ProtST rows (``protea.core.operations.predict_go_terms._protst_text``);
- the writer of the dense column (``compute_embeddings``), which has no model for a
  producer's configuration.

The readers of a bank's shards on disk refuse a sparse bank from its manifest, with the same
message, before they read a shard: the weighted cosine fusion's parts
(``protea.core.weighted_cosine_fusion.part_manifests``) and a supervised head's training
(``protea.core.heads.train.bank_vectors``). That refusal, the message and the two storage
names live in :mod:`protea.core.embedding_bank.vector_storage`, which imports nothing beyond
the standard library, so a cluster node trains a head without the platform's database
dependencies; this module takes them from there.

The quick annotation path (``protea.api.routers.annotate``) never picks a sparse
configuration.

The counts of rows (a configuration's coverage, the listings of the API, the store's
statistics) count a sparse configuration's rows as any other's: it keeps a row, possibly
empty, for every sequence its bank covers.
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select

from protea.core.embedding_bank.vector_storage import (
    SPARSE_STORAGE,
    SparseVectorsRefused,
    refusal_message,
)

__all__ = [
    "SparseVectorsRefused",
    "is_sparse",
    "refusal_message",
    "refuse_sparse",
    "refuse_sparse_configuration",
]


def is_sparse(config: Any) -> bool:
    """Whether a configuration's vectors are stored sparse (``vector_storage`` ``sparse``)."""
    return config is not None and getattr(config, "vector_storage", None) == SPARSE_STORAGE


def refuse_sparse(
    config: Any, reader: str, refused: type[Exception] = SparseVectorsRefused
) -> None:
    """Refuse a configuration stored sparse with ``refused``, naming ``reader``; any other passes."""
    if is_sparse(config):
        raise refused(refusal_message(reader, config.id, config.model_name))


def refuse_sparse_configuration(
    bind: Any, config_id: Any, reader: str, refused: type[Exception] = SparseVectorsRefused
) -> None:
    """Refuse the configuration ``config_id`` with ``refused`` if it is stored sparse, read through ``bind``.

    ``bind`` is a session or a connection. A configuration the store does not hold passes:
    its reader finds no row and says so itself.
    """
    from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig

    named = uuid.UUID(str(config_id))
    found = bind.execute(
        select(EmbeddingConfig.vector_storage, EmbeddingConfig.model_name).where(
            EmbeddingConfig.id == named
        )
    ).one_or_none()
    if found is not None and found[0] == SPARSE_STORAGE:
        raise refused(refusal_message(reader, named, found[1]))
