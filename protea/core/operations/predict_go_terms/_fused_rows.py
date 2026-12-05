"""The rows a fused exact cosine reads: each component's pool on one set of donors, and each component's queries (ADR-D73).

The fused search (:mod:`._fused_cosine`) hands protea-method one component per part, and every
component must hold the same donors in the same order and the same queries in the same order.
This module reads them:

- the pool is the anchor component's (the first dense, else stored sparse, else the words):
  its donors in the dense path's order (accession in ``C``; no component is chunked), read as that
  component's own path reads them (:func:`fused_pool`). Every other component is read for those
  donors: a dense one from its own pool, a stored sparse one from its stored vectors, the words
  counted for those donors only. A component must hold exactly those donors: one that misses
  one of them, or holds a donor the pool lacks, is refused, naming how many and the first, so
  every subset of the components searches the same pool (:func:`refuse_unequal_pools` counts
  both in the store before the set exists). One that holds them in another order is put in
  the anchor's (a copy of its rows, which the shared order makes rare);
- the queries are the batch's, in its order, that have a row in every component
  (:func:`fused_queries`): a dense vector, a stored sparse vector, a sequence for the words.

Each component's pool is read once, inside the fused pool the exact path keeps in the process
cache; no component's own cache entry is written.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import numpy as np
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn
from protea.core.fused_exact_cosine import DENSE, STORED_SPARSE, WORDS
from protea.core.operations.predict_go_terms import _residue_words as _words
from protea.core.operations.predict_go_terms import _stored_sparse as _stored
from protea.core.operations.predict_go_terms._missing_query_vectors import (
    report_queries_without_vector,
)

if TYPE_CHECKING:
    from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
    from protea.core.operations.predict_go_terms._fused_cosine import FusedSearch, Part

__all__ = [
    "beyond_refusal",
    "coverage_refusal",
    "fused_pool",
    "refuse_unequal_pools",
    "refuse_what_would_not_fit",
    "fused_queries",
    "row_bytes",
    "zero_rows",
]

#: How many of the donors a component misses its refusal names.
_FIRST = 5


def row_bytes(rows: Any) -> int:
    """The bytes a component's rows hold: a dense array's, or a CSR's values, columns and pointers."""
    if isinstance(rows, np.ndarray):
        return int(rows.nbytes)
    return int(rows.data.nbytes + rows.indices.nbytes + rows.indptr.nbytes)


def zero_rows(rows: Any) -> int:
    """How many rows are zero vectors: a dense row of zeros, or a CSR row with no stored value."""
    if isinstance(rows, np.ndarray):
        return int(np.count_nonzero(~np.any(rows != 0, axis=1))) if rows.ndim == 2 else 0
    return int(np.count_nonzero(np.diff(rows.indptr) == 0))


def coverage_refusal(part: Part, anchor: Part, missing: int, first: Sequence[str]) -> str:
    """Why a component that misses donors of the pool is refused (the feature coverage parity rule)."""
    return (
        f"the {part.kind} component {part.config_id} ({part.model_name}) has no row for "
        f"{missing:,} of the donors of the {anchor.kind} component {anchor.config_id}'s pool, "
        f"the pool the fused search reads (the first: {', '.join(first)}): under the feature "
        "coverage parity rule every component covers every donor, so none is searched without "
        "one of its inputs"
    )


def beyond_refusal(part: Part, anchor: Part, beyond: int, first: Sequence[str]) -> str:
    """Why a component that holds donors the pool lacks is refused (the same rule, the other way)."""
    return (
        f"the {part.kind} component {part.config_id} ({part.model_name}) holds {beyond:,} "
        f"admitted donors that the {anchor.kind} component {anchor.config_id}'s pool, the pool "
        f"the fused search reads, lacks (the first: {', '.join(first)}): under the feature "
        "coverage parity rule every component holds the same donors, so every subset of the "
        "components searches the same pool"
    )


def _pool_table(session: Session, request: Any, part: Part) -> Any:
    """The accessions of a component's own pool, as its path admits them, written once.

    A stored component's pool is the dense path's (:func:`._batch_op_reference.reference_pool_query`)
    and the words' the photo's member sequences that pool admits
    (:func:`._batch_op_reference.residue_word_pool_query`): the same donor policy on both.
    """
    from protea.core.operations._donor_admission import materialise_accessions
    from protea.core.operations.predict_go_terms._batch_op_reference import (
        reference_pool_query,
        residue_word_pool_query,
    )

    own = request._replace(embedding_config_id=part.config_id)
    if part.kind == WORDS:
        assert part.words is not None
        query = residue_word_pool_query(session, own, part.words.photo_id)
    else:
        query = reference_pool_query(session, own)
    pool = query.order_by(None).subquery("component_pool")
    return materialise_accessions(session, session.query(pool.c[pool.c.keys()[0]]))


def _absent(session: Session, held: Any, other: Any) -> tuple[int, list[str]]:
    """How many accessions of table ``held`` table ``other`` lacks, and the first of them."""
    accession = held.c.protein_accession
    absent = (
        session.query(accession)
        .outerjoin(other, accession == other.c.protein_accession)
        .filter(other.c.protein_accession.is_(None))
    )
    first = [str(found) for (found,) in absent.order_by(accession.collate("C")).limit(_FIRST)]
    return (absent.count() if first else 0), first


def refuse_unequal_pools(session: Session, request: Any, search: FusedSearch) -> int:
    """Refuse a component whose admitted donors are not exactly the anchor's; the pool's size.

    Counted in the store both ways, the anchor's pool written once: a donor of the pool that a
    component has no row for, and a donor a component holds that the pool lacks. So every
    subset of the components searches one pool.
    """
    anchor = search.parts[search.anchor]
    pool = _pool_table(session, request, anchor)
    for part in search.parts:
        if part is anchor:
            continue
        held = _pool_table(session, request, part)
        missing, first = _absent(session, pool, held)
        if missing:
            raise ValueError(coverage_refusal(part, anchor, missing, first))
        beyond, first = _absent(session, held, pool)
        if beyond:
            raise ValueError(beyond_refusal(part, anchor, beyond, first))
    return int(session.query(pool).count())


#: Bytes a counted words entry takes (an int32 column and a float64 frequency) and a stored
#: sparse row's header in the store (pgvector's sparsevec: length, dimensions, entries, unused).
_WORDS_ENTRY_BYTES = 12
_SPARSEVEC_HEADER_BYTES = 16
#: Rows a stored sparse component's size per row is estimated from.
_SIZE_SAMPLE = 1_000


def _estimated_bytes(session: Session, request: Any, part: Part, donors: int) -> int:
    """A component's rows over ``donors`` donors, estimated from the store before they are read.

    A dense one at 2 x d bytes per donor (half precision); a stored sparse one at its rows'
    mean stored size over a sample, less the header; the words at 12 bytes per word window of
    the pool's sequences, an upper bound of their distinct words.
    """
    from sqlalchemy import func

    from protea.core.operations.predict_go_terms._batch_op_reference import (
        residue_word_pool_query,
        residue_word_pool_size,
    )
    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding

    if part.kind == WORDS:
        assert part.words is not None
        own = request._replace(embedding_config_id=part.config_id)
        query = residue_word_pool_query(session, own, part.words.photo_id)
        _rows, windows = residue_word_pool_size(
            session, query, part.words.words.statistics.word_length
        )
        return _WORDS_ENTRY_BYTES * windows
    rows = session.query(SequenceEmbedding).filter(
        SequenceEmbedding.embedding_config_id == part.config_id
    )
    if part.kind == DENSE:
        dimensions = rows.with_entities(SequenceEmbedding.embedding_dim).limit(1).scalar() or 0
        return 2 * int(dimensions) * donors
    sizes = (
        rows.with_entities(func.pg_column_size(SequenceEmbedding.sparse_embedding).label("size"))
        .limit(_SIZE_SAMPLE)
        .subquery()
    )
    mean = session.query(func.avg(sizes.c.size)).scalar() or 0
    return int(max(float(mean) - _SPARSEVEC_HEADER_BYTES, 0.0) * donors)


def refuse_what_would_not_fit(
    session: Session, request: Any, search: FusedSearch, donors: int, separated: bool
) -> None:
    """Refuse a fused run whose estimated pools exceed their share of the batch worker's memory.

    The pools are kept in the process cache, and an aspect-separated run copies an aspect's
    rows of every component beside them for each batch (:mod:`._exact_aspects`): its peak is
    taken as twice the pools, the largest aspect bounded by the whole pool. Measured at the
    photo of cut 211 with Ankh base, the words and the theme mass: 10.64 GB of pools, a peak
    of 14.1 GB over one search and 22.8 GB aspect by aspect.
    """
    from protea.config.tuning import get_tuning

    tuning = get_tuning().operation
    estimated = {
        str(part.config_id): _estimated_bytes(session, request, part, donors)
        for part in search.parts
    }
    peak = sum(estimated.values()) * (2 if separated else 1)
    budget = tuning.exact_pool_memory_share * tuning.batch_worker_memory_gigabytes * 2**30
    if peak > budget:
        sizes = ", ".join(f"{cid}: {size / 2**30:.1f} GB" for cid, size in estimated.items())
        raise ValueError(
            f"the fused exact cosine's pools over {donors:,} donors would take about "
            f"{peak / 2**30:.1f} GB at their peak ({sizes}"
            f"{'; twice over, aspect by aspect' if separated else ''}), more than "
            f"{tuning.exact_pool_memory_share:g} of the batch worker's "
            f"{tuning.batch_worker_memory_gigabytes:g} GB (operation.exact_pool_memory_share, "
            "operation.batch_worker_memory_gigabytes): drop a component, or run it on a worker "
            "with more memory"
        )


def _in_order(part: Part, anchor: Part, found: tuple[list[str], Any], donors: list[str]) -> Any:
    """A component's rows put in the pool's order, refused unless it holds exactly its donors."""
    accessions, rows = found
    if accessions == donors:
        return rows
    place = {accession: index for index, accession in enumerate(accessions)}
    missing = [donor for donor in donors if donor not in place]
    if missing:
        raise ValueError(coverage_refusal(part, anchor, len(missing), missing[:_FIRST]))
    pooled = set(donors)
    beyond = sorted(accession for accession in place if accession not in pooled)
    if beyond:
        raise ValueError(beyond_refusal(part, anchor, len(beyond), beyond[:_FIRST]))
    order = np.fromiter((place[donor] for donor in donors), dtype=np.int64, count=len(donors))
    return rows[order]


def _component_pool(
    op: PredictGOTermsBatchOperation,
    session: Session,
    request: Any,
    part: Part,
    emit: EmitFn,
    donors: list[str] | None = None,
) -> tuple[list[str], Any]:
    """One component's pool, as its own path reads it; the words counted for ``donors`` only."""
    own = request._replace(embedding_config_id=part.config_id)
    if part.kind == DENSE:
        accessions, vectors, _source, _transfer = op._load_ref_pool(session, own, emit)
        return accessions, vectors
    if part.kind == STORED_SPARSE:
        accessions, rows, _fields = _stored._pool(session, own)
        return accessions, rows
    assert part.words is not None
    keep = None if donors is None else frozenset(donors)
    accessions, rows, _fields = _words._counted_pool(session, own, part.words, keep)
    return accessions, rows


def fused_pool(
    op: PredictGOTermsBatchOperation,
    session: Session,
    request: Any,
    search: FusedSearch,
    emit: EmitFn,
) -> tuple[list[str], tuple[Any, ...], dict[str, Any]]:
    """The pool's donors, each component's rows in their order, and the pool event's fields."""
    anchor = search.parts[search.anchor]
    donors, anchor_rows = _component_pool(op, session, request, anchor, emit)
    rows: list[Any] = []
    for part in search.parts:
        if part is anchor:
            rows.append(anchor_rows)
            continue
        try:
            found = _component_pool(op, session, request, part, emit, donors)
        except _words.DonorsBeyondThePool as beyond:
            raise ValueError(beyond_refusal(part, anchor, beyond.count, beyond.first)) from beyond
        rows.append(_in_order(part, anchor, found, donors))
    described = [
        {
            "kind": part.kind,
            "embedding_config_id": str(part.config_id),
            "megabytes": round(row_bytes(held) / 2**20),
        }
        for part, held in zip(search.parts, rows, strict=True)
    ]
    return donors, tuple(rows), {"components": described}


def _dense_queries(session: Session, p: Any, part: Part) -> dict[str, Any]:
    from protea.core.operations.predict_go_terms._batch_op_feature import query_vector_rows

    rows = query_vector_rows(session, p, list(p.query_accessions), part.config_id).all()
    return {accession: vector for accession, vector in rows}


def _sparse_queries(session: Session, p: Any, part: Part) -> dict[str, Any]:
    from protea.core.operations.predict_go_terms._batch_op_feature import query_vector_rows
    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding

    query = query_vector_rows(
        session, p, list(p.query_accessions), part.config_id, SequenceEmbedding.sparse_embedding
    )
    return dict(_stored._stored_rows(query))


def _query_matrix(part: Part, found: dict[str, Any], accessions: list[str]) -> Any:
    """A component's rows of the searchable queries, in their order."""
    from protea.core.operations.predict_go_terms._sparse_bank import stored_sparse_rows
    from protea.core.standardised_residue_words import frequency_rows

    if part.kind == DENSE:
        if not accessions:
            return np.empty((0, 1), dtype=np.float32)
        # As the dense path reads them (``_load_query_embeddings``): half precision to float32.
        return np.array([found[accession].to_list() for accession in accessions], dtype=np.float32)
    if part.kind == STORED_SPARSE:
        return stored_sparse_rows((accession, found[accession]) for accession in accessions)[1]
    assert part.words is not None
    return frequency_rows(
        [found[accession] for accession in accessions], part.words.words.statistics
    )


def fused_queries(
    session: Session, ctx: Any, search: FusedSearch, emit: EmitFn
) -> tuple[list[str], tuple[Any, ...]]:
    """The batch's queries with a row in every component, in the batch's order, and each component's rows."""
    p = ctx.p
    found: list[dict[str, Any]] = []
    for part in search.parts:
        if part.kind == DENSE:
            found.append(_dense_queries(session, p, part))
        elif part.kind == STORED_SPARSE:
            found.append(_sparse_queries(session, p, part))
        else:
            assert part.words is not None and part.kind == WORDS
            found.append(_words._query_sequences(session, ctx, part.words))
    accessions = [a for a in p.query_accessions if all(a in rows for rows in found)]
    report_queries_without_vector(
        p.query_accessions, accessions, embedding_config_id=ctx.embedding_config_id, emit=emit
    )
    matrices = tuple(
        _query_matrix(part, rows, accessions)
        for part, rows in zip(search.parts, found, strict=True)
    )
    return accessions, matrices
