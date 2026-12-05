"""A configuration stored sparse in the predict path: its stored vectors searched by their exact cosine (ADR-D72).

A configuration whose ``vector_storage`` is ``sparse`` (the lexicon theme mass,
:mod:`protea.core.lexicon_theme_mass`) holds its vectors in ``sequence_embedding.sparse_embedding``
and none in ``embedding``. A run with it searches them through the exact cosine path the
standardised residue words take (:mod:`._exact_cosine`); this module is its source of rows:

- the donors are the ones the dense pool admits, in its order (the annotation set's donors
  through the donor policy, its donor set, its reviewed-only and admitted-by-release filters,
  :func:`._batch_op_reference.stored_sparse_pool_query`), each with its stored vector;
- the queries are the dense path's, a query set's entries or the photo's members or the
  proteins, each with its stored vector (:func:`._batch_op_feature.query_vector_rows`);
- both are read over a binary cursor, so each value arrives in single precision bit for bit,
  and packed into a CSR with one index type (:func:`._sparse_bank.stored_sparse_rows`);
- ``protea_method.fused_cosine.SparseCosine`` ranks every donor by the plain cosine of the
  stored vectors, as a dense configuration's cosine ranks its vectors.

WHAT IT REFUSES, at the coordinator before the prediction set exists and in every batch, as the
words do: aspect-separated retrieval, a metric other than ``cosine``, a ``faiss`` search, a
declared search space (``embedding_transform``) and ``compute_v6_features``, whose readers are
dense.

A VECTOR WITH NO ENTRY (a protein without mass keeps a row with an empty vector, so the
configuration covers the sequences a dense bank covers) is a zero vector: as a donor it lies at
distance 1 from every query, and as a query it gets the first k donors of the pool's order at
distance 1, as a zero dense vector does under the dense cosine. Each batch counts its queries
whose vector has no entry, in its ``predict_go_terms_batch.stored_sparse`` event.

MEMORY, on the batch's worker: the pool is read once per process and kept in the process cache
as a dense pool is, never on disk; 8 bytes per stored entry (about 200 MB for the theme mass of
the 2,523,987 sequences of lexico-93k's mass pass, 24,913,654 entries), and twice that while it
is packed.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, NamedTuple

from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn
from protea.core.operations.predict_go_terms import _exact_cosine as _exact
from protea.core.operations.predict_go_terms._common import _REF_CACHE
from protea.core.operations.predict_go_terms._exact_cosine import BatchKeys, ExactSearch
from protea.core.operations.predict_go_terms._missing_query_vectors import (
    report_queries_without_vector,
)
from protea.core.vector_storage import is_sparse
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig

if TYPE_CHECKING:
    from protea.core.operations.predict_go_terms._batch_op import (
        PredictGOTermsBatchOperation,
        _BatchExecCtx,
        _KnnResult,
    )

__all__ = [
    "BATCH_EVENT",
    "BATCH_KEYS",
    "POOL_EVENT",
    "TAG",
    "StoredSparseSearch",
    "run_stored_sparse_path",
    "stored_sparse_search",
]

#: What the cache key of a stored sparse pool starts with, the batch's events and their keys.
TAG = "stored-sparse"
POOL_EVENT = "predict_go_terms_batch.stored_sparse_pool"
BATCH_EVENT = "predict_go_terms_batch.stored_sparse"
BATCH_KEYS = BatchKeys("queries_with_an_empty_vector", "pool_read", "reading_seconds")

#: Why a run of a configuration stored sparse refuses each option an exact search does not run.
_WHY_NOT = {
    "aspect_separated_knn": (
        "its vectors are one search over the whole pool; set aspect_separated_knn to false"
    ),
    "metric": "its vectors are ranked by their exact cosine",
    "search_backend": "its vectors are searched exactly",
    "embedding_transform": "a declared search space maps dense vectors",
    "compute_v6_features": "the v6 features read dense vectors",
}


class StoredSparseSearch(NamedTuple):
    """A run's configuration stored sparse: what its set's description and receipt say of it."""

    config_id: uuid.UUID
    model_name: str

    def receipt_block(self) -> dict[str, Any]:
        """Nothing: the receipt's ``embedding_config_id`` names the configuration, which says
        where its vectors are."""
        return {}

    def description_sentence(self) -> str:
        """The search, as the set's description says it."""
        return " Searched by the exact cosine of the vectors it stores sparse."


def stored_sparse_search(
    session: Session, p: Any, config: EmbeddingConfig | None
) -> StoredSparseSearch | None:
    """The run's configuration stored sparse, or None when its vectors are dense.

    :raises RuntimeError: when this worker's protea-method predates the exact searches.
    :raises ValueError: when the payload asks what an exact search cannot run.
    """
    if config is None or not is_sparse(config):
        return None
    _exact.exact_search(f"a configuration stored sparse ({config.model_backend})")
    stored = f"{config.model_backend}, whose vectors are stored sparse"
    _exact.refuse_what_an_exact_search_cannot_run(p, stored, _WHY_NOT)
    return StoredSparseSearch(config.id, config.model_name)


def _stored_rows(query: Any) -> Any:
    """``(accession, SparseVector)`` rows of ``query`` over a binary cursor, each value bit for bit.

    The engine registers pgvector's adapters on every connection
    (``infrastructure/database/engine.py``); a connection without them hands the binary form
    over as bytes, read here the same way.
    """
    from pgvector import SparseVector

    from protea.config.tuning import get_tuning
    from protea.core.operations.predict_go_terms._reference_binary import _binary_pool_rows

    for accession, vector in _binary_pool_rows(query, get_tuning().operation.stream_chunk_size):
        if not isinstance(vector, SparseVector):
            vector = SparseVector.from_binary(bytes(vector))
        yield accession, vector


def _pool(session: Session, request: Any) -> tuple[list[str], Any, dict[str, Any]]:
    """The pool's accessions in the dense pool's order, and their stored vectors as a CSR."""
    from protea.core.operations.predict_go_terms._batch_op_reference import (
        stored_sparse_pool_query,
    )
    from protea.core.operations.predict_go_terms._sparse_bank import stored_sparse_rows

    accessions, rows = stored_sparse_rows(_stored_rows(stored_sparse_pool_query(session, request)))
    return accessions, rows, {"dimensions": int(rows.shape[1])}


def _batch_queries(session: Session, ctx: Any, emit: EmitFn) -> tuple[list[str], Any]:
    """The batch's queries with a stored vector, in the batch's order, and their vectors as a CSR."""
    from protea.core.operations.predict_go_terms._batch_op_feature import query_vector_rows
    from protea.core.operations.predict_go_terms._sparse_bank import stored_sparse_rows
    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding

    p = ctx.p
    query = query_vector_rows(
        session,
        p,
        list(p.query_accessions),
        ctx.embedding_config_id,
        SequenceEmbedding.sparse_embedding,
    )
    found = dict(_stored_rows(query))
    accessions = [accession for accession in p.query_accessions if accession in found]
    report_queries_without_vector(
        p.query_accessions, accessions, embedding_config_id=ctx.embedding_config_id, emit=emit
    )
    return stored_sparse_rows((accession, found[accession]) for accession in accessions)


class _StoredSparseSource:
    """A configuration stored sparse as an exact run's source: its stored vectors, as they are."""

    tag = TAG
    pool_event = POOL_EVENT
    batch_event = BATCH_EVENT
    batch_keys = BATCH_KEYS

    def pool(self, session: Session, request: Any) -> tuple[list[str], Any, dict[str, Any]]:
        return _pool(session, request)

    def queries(self, session: Session, ctx: Any, emit: EmitFn) -> tuple[list[str], Any]:
        return _batch_queries(session, ctx, emit)

    size = staticmethod(_exact.csr_size)
    zero_rows = staticmethod(_exact.csr_zero_rows)

    def components(self, method: ExactSearch, queries: Any, pool: Any) -> list[tuple[float, Any]]:
        return [(1.0, method.sparse_cosine(queries, pool))]


def run_stored_sparse_path(
    op: PredictGOTermsBatchOperation, session: Session, ctx: _BatchExecCtx, emit: EmitFn
) -> tuple[_KnnResult | None, float]:
    """One batch of a run of a configuration stored sparse: its neighbours, votes, pair features and record.

    Returned with the moment its search began, once the pool and the queries are read (the
    exact path's clock). None for the result, as the dense path returns, when no query of the
    batch has a stored vector or the pool holds no donor.
    """
    config = session.get(EmbeddingConfig, ctx.embedding_config_id)
    if stored_sparse_search(session, ctx.p, config) is None:
        raise ValueError(
            f"configuration {ctx.embedding_config_id} does not store its vectors sparse"
        )
    return _exact.run_exact_cosine_path(op, session, ctx, emit, _StoredSparseSource(), _REF_CACHE)
