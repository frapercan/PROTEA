"""Where a configuration's vectors are, dense or sparse, as its bank's manifest says (ADR-D72).

A configuration declares where its rows of ``sequence_embedding`` hold their vectors
(``embedding_config.vector_storage``), and its bank's manifest says the same in
``vector_storage``, ``dense`` when it names none (every bank written before ADR-D72):

- ``dense``: each shard's ``vector`` column of fixed-size lists, loaded into
  ``sequence_embedding.embedding`` (``halfvec``);
- ``sparse``: each shard's ``themes`` and ``shares`` columns, the indices and values of a
  vector's non-zero entries, loaded into ``sequence_embedding.sparse_embedding``
  (``sparsevec``). The lexicon theme mass is stored so.

A reader of a bank's shards on disk that reads the ``vector`` column refuses a sparse bank by
name, from its manifest, before it reads a shard (:func:`refuse_sparse_bank`): the weighted
cosine fusion's parts and a supervised head's training. The message is the store's guard's
(:mod:`protea.core.vector_storage`), which takes this module's names, as the configuration
table does.

THE STANDARD LIBRARY ALONE. A supervised head is trained on a cluster node from the files
``deploy/cluster/builder_files.txt`` ships, in an environment without the platform's database
dependencies, so this module imports nothing else.
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "DENSE_STORAGE",
    "SPARSE_STORAGE",
    "SparseVectorsRefused",
    "refusal_message",
    "refuse_sparse_bank",
    "vector_storage_of",
]

#: Vectors in ``sequence_embedding.embedding``, a bank's in its shards' ``vector`` column.
DENSE_STORAGE = "dense"
#: Vectors in ``sequence_embedding.sparse_embedding``, a bank's in ``themes`` and ``shares``.
SPARSE_STORAGE = "sparse"


class SparseVectorsRefused(ValueError):
    """A reader of dense vectors was handed a configuration whose vectors are stored sparse."""


def refusal_message(reader: str, config_id: Any, model_name: Any) -> str:
    """Why ``reader`` refuses a configuration stored sparse, naming both."""
    return (
        f"{reader} reads dense vectors, and embedding configuration {config_id} ({model_name}) "
        "stores its vectors sparse (vector_storage sparse, in sequence_embedding."
        "sparse_embedding); predict_go_terms searches it by its exact cosine"
    )


def vector_storage_of(manifest: dict[str, Any]) -> str:
    """Where a bank's vectors are: the manifest's ``vector_storage``, ``dense`` when it names none."""
    return str(manifest.get("vector_storage", DENSE_STORAGE))


def refuse_sparse_bank(
    manifest: dict[str, Any], reader: str, refused: type[Exception] = SparseVectorsRefused
) -> None:
    """Refuse with ``refused`` a bank whose manifest stores its vectors sparse, naming ``reader``.

    Its shards hold ``themes`` and ``shares``, not the ``vector`` column a reader of dense
    shards reads; the message names the manifest's configuration and model.
    """
    if vector_storage_of(manifest) == SPARSE_STORAGE:
        recipe = manifest.get("recipe") or {}
        raise refused(refusal_message(reader, manifest.get("config_id"), recipe.get("model_name")))
