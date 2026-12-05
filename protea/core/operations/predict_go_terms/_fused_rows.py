"""The rows a fused exact cosine reads: each component's pool on one set of donors, and each component's queries (ADR-D73).

The fused search (:mod:`._fused_cosine`) hands protea-method one component per part, and every
component must hold the same donors in the same order and the same queries in the same order.
This module reads them:

- the pool is the anchor component's (the first dense, else stored sparse, else the words):
  its donors in the dense path's order (accession in ``C``, then the chunk), read as that
  component's own path reads them (:func:`fused_pool`). Every other component is read for those
  donors: a dense one from its own pool, a stored sparse one from its stored vectors, the words
  counted for those donors only. A component that misses one of them is refused, naming how
  many it misses and the first; one that holds them in another order is put in the anchor's
  (a copy of its rows, which the shared order makes rare);
- the queries are the batch's, in its order, that have a row in every component
  (:func:`fused_queries`): a dense vector, a stored sparse vector, a sequence for the words.

Each component's pool is read once, inside the fused pool the exact path keeps in the process
cache; no component's own cache entry is written.
"""

from __future__ import annotations

import uuid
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
    "coverage_refusal",
    "fused_pool",
    "fused_queries",
    "row_bytes",
    "uncovered_donors",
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


def uncovered_donors(session: Session, request: Any, config_id: uuid.UUID) -> tuple[int, list[str]]:
    """How many donors of ``request``'s pool have no row of ``config_id``, and the first of them.

    Both pools as the dense path admits them (:func:`._batch_op_reference.reference_pool_query`),
    so the donor policy's filters are the same on both sides.
    """
    from protea.core.operations.predict_go_terms._batch_op_reference import reference_pool_query

    pool = reference_pool_query(session, request).order_by(None).subquery("fused_pool")
    covered = reference_pool_query(
        session, request._replace(embedding_config_id=config_id)
    ).order_by(None)
    held = covered.subquery("component_pool")
    accession = pool.c[pool.c.keys()[0]]
    missing = (
        session.query(accession)
        .outerjoin(held, accession == held.c[held.c.keys()[0]])
        .filter(held.c[held.c.keys()[0]].is_(None))
    )
    first = [str(found) for (found,) in missing.order_by(accession.collate("C")).limit(_FIRST)]
    return (missing.count() if first else 0), first


def _in_order(part: Part, anchor: Part, found: tuple[list[str], Any], donors: list[str]) -> Any:
    """A component's rows put in the pool's order, refused unless it holds every donor."""
    accessions, rows = found
    if accessions == donors:
        return rows
    place = {accession: index for index, accession in enumerate(accessions)}
    missing = [donor for donor in donors if donor not in place]
    if missing:
        raise ValueError(coverage_refusal(part, anchor, len(missing), missing[:_FIRST]))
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
        found = _component_pool(op, session, request, part, emit, donors)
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
