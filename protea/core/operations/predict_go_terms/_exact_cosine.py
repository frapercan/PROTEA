"""One exact cosine path in the predict path: a source's rows searched by protea-method's exact cosine.

Three kinds of configuration are searched here, through one path, rather than by the dense
path's search:

- the standardised residue words (:mod:`._residue_words`, ADR-D71): nothing is stored; the rows
  are each protein's word frequencies, counted from its sequence, and the component
  standardises them (``protea_method.fused_cosine.StandardisedSparseCosine``);
- a configuration whose vectors are stored sparse (``vector_storage`` ``sparse``;
  :mod:`._stored_sparse`, ADR-D72): the rows are its ``sparse_embedding`` vectors as stored,
  and the component is their plain cosine (``protea_method.fused_cosine.SparseCosine``);
- the fused exact cosine (:mod:`._fused_cosine`, ADR-D73): the rows are each of its
  components' rows, aligned on one pool, and the components are summed by their declared
  weights (a ``DenseCosine`` for a component stored dense, and either of the two above).

Each is a source (:class:`ExactCosineSource`): it reads the pool's rows and a batch's queries'
rows, and builds protea-method's weighted components over them. The rest is this module's, the
same for all three:

- the pool is read once per process and kept in the process cache as a dense pool is, never on
  disk, under a key that starts with the source's tag, so a dense pool's key, which starts with
  its configuration, never names it (:func:`cached_pool`);
- a batch's search time starts once the pool and its queries are read, as a dense batch's
  starts once its pool and its vectors are loaded; the reading is timed apart, in the source's
  batch event, with the queries read and those whose row holds no entry (a zero vector);
- the search is ``protea_method.fused_cosine.fused_unified_knn`` with the source's weighted
  components: the self exclusion's margin, the search at ``k`` plus the margin with the
  distance threshold, the alignment check and the exclusion's drop, as ``unified_knn`` runs
  them for a dense pool, on the batch worker, :data:`SEARCH_WORKERS` reference blocks at a
  time. Under ``aspect_separated_knn`` it is one such search per GO aspect, over the pool's
  donors that hold a term of the aspect, as the dense path's aspect-separated retrieval
  searches (:mod:`._exact_aspects`);
- the votes and the rows are protea-method's own, from the same lists and the GO map the
  search returned (``pipeline.predict_from_neighbours``, the public entry ``pipeline.predict``
  runs after its own search, given the votes' configuration, whose ``sequence_keys`` cover the
  queries and the donors), the pair features PROTEA's (``_predict_go_terms_adapter``) and the
  record the batch's (``prediction_neighbourhood``).

A ZERO ROW (a protein without any population word, or a stored vector with no entry) has a
cosine of 0 with every donor, so in a search of one component it gets the first k donors of the
pool's order at distance 1, as a zero dense vector does under the dense cosine. In a fused
search the component adds 0 for that query, and its other components rank the donors.

PROTEA-METHOD'S EXACT SEARCH IS IMPORTED BY A RUN, NOT AT IMPORT (:func:`exact_search`). The
batch and the coordinator import this module, so a worker whose protea-method predates the
exact searches (``PROTEA_METHOD_NEEDED``) still imports the operation catalog and runs every
dense configuration, and refuses an exact run, before its set exists, naming the revision it
needs. Each source refuses, by name, the options an exact search does not run
(:func:`refuse_what_an_exact_search_cannot_run`).
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol

import numpy as np
from sqlalchemy.orm import Session

from protea.core.alignment_cache import SessionAlignmentCache
from protea.core.contracts.operation import EmitFn
from protea.core.operations._neighbourhood_record import neighbourhood_rows
from protea.core.operations._predict_go_terms_adapter import (
    AdapterInputs,
    _build_pair_features_from_aspect_neighbors,
    _build_pair_features_from_neighbors,
    _build_predict_config,
)
from protea.core.operations.predict_go_terms._common import _UnifiedPredictContext
from protea.core.operations.predict_go_terms._exact_aspects import aspect_lists, aspect_members
from protea.core.operations.predict_go_terms._self_exclusion import (
    exclusion_view,
    needs_sequence_keys,
)
from protea.core.operations.predict_go_terms._sequence_identity import load_sequence_identities

if TYPE_CHECKING:
    from protea.core.operations.predict_go_terms._batch_op import (
        PredictGOTermsBatchOperation,
        _BatchExecCtx,
        _KnnResult,
    )

__all__ = [
    "EXACT_OPTIONS",
    "PROTEA_METHOD_NEEDED",
    "SEARCH_WORKERS",
    "BatchKeys",
    "ExactCosineSource",
    "ExactSearch",
    "cached_pool",
    "csr_size",
    "csr_zero_rows",
    "description_sentence",
    "exact_search",
    "receipt_block",
    "refuse_what_an_exact_search_cannot_run",
    "run_exact_cosine_path",
]

#: The protea-method revision whose public names the exact runs use (protea-method #74, version
#: 0.4.0: ``fused_cosine.fused_unified_knn`` and ``pipeline.predict_from_neighbours``, after the
#: exact sparse and fused cosine searches of #73); ``pyproject.toml`` pins it or a later one.
PROTEA_METHOD_NEEDED = "f29816af"
#: How many reference blocks the search runs at a time, in protea-method's default blocks
#: (``Blocking``, built at the search). The answer is the same for any value. A module constant:
#: the platform's tuning has no setting for a unified search's workers (``aspect_knn_workers``
#: is the aspect-separated search's threads, one per aspect). Measured with the standardised
#: residue words at the photo of cut 211 (2,100 queries against its 1,331,813 member
#: sequences): 52 seconds and 1.6 GB above the rows with four workers, 96 seconds and 0.7 GB
#: with one.
SEARCH_WORKERS = 4
#: The payload options an exact search reads, each with the value it runs (any other is
#: refused by :func:`refuse_what_an_exact_search_cannot_run`). ``aspect_separated_knn`` runs
#: either way (:mod:`._exact_aspects`).
EXACT_OPTIONS = (
    "metric",
    "search_backend",
    "embedding_transform",
    "compute_v6_features",
)


class ExactSearch(NamedTuple):
    """protea-method's exact search, its three components, and the public entry that reads its lists."""

    fused_unified_knn: Any
    blocking: Any
    dense_cosine: Any
    sparse_cosine: Any
    standardised_sparse_cosine: Any
    predict_from_neighbours: Any


def exact_search(searched: str = "a configuration without dense vectors") -> ExactSearch:
    """protea-method's exact search and vote steps, imported by an exact run.

    :raises RuntimeError: when the installed protea-method predates them, naming the revision
        ``searched`` needs.
    """
    try:
        from protea_method.fused_cosine import (
            Blocking,
            DenseCosine,
            SparseCosine,
            StandardisedSparseCosine,
            fused_unified_knn,
        )
        from protea_method.pipeline import predict_from_neighbours
    except ImportError as missing:
        raise RuntimeError(
            f"the exact cosine search of {searched} needs protea-method {PROTEA_METHOD_NEEDED} "
            "or later (protea_method.fused_cosine.fused_unified_knn and "
            f"protea_method.pipeline.predict_from_neighbours), and this worker's protea-method "
            f"lacks them ({missing}): install the revision pyproject.toml pins and restart the "
            "workers"
        ) from missing
    return ExactSearch(
        fused_unified_knn,
        Blocking,
        DenseCosine,
        SparseCosine,
        StandardisedSparseCosine,
        predict_from_neighbours,
    )


def refuse_what_an_exact_search_cannot_run(p: Any, searched: str, why: Mapping[str, str]) -> None:
    """Refuse the payload's options an exact search does not run, each by its name and ``why``.

    By the cosine, exactly (``search_backend`` ``numpy``), in the configuration's own space
    and without the v6 features, which read dense vectors; over the whole pool or aspect by
    aspect.
    """
    wrong = {
        "metric": p.metric != "cosine",
        "search_backend": p.search_backend != "numpy",
        "embedding_transform": getattr(p, "embedding_transform", None) is not None,
        "compute_v6_features": bool(p.compute_v6_features),
    }
    for field in EXACT_OPTIONS:
        if wrong[field]:
            raise ValueError(
                f"{field}={getattr(p, field)!r} cannot run with a configuration of {searched}: "
                f"{why[field]}"
            )


class BatchKeys(NamedTuple):
    """The keys of a source's batch event besides ``queries``: the queries whose row holds no
    entry, whether the batch read the pool, and the reading's seconds."""

    queries_without: str
    pool_read: str
    seconds: str


class ExactCosineSource(Protocol):
    """What an exact run searches: its rows, read for the pool and for a batch's queries.

    ``tag`` starts the pool's key in the process cache; ``pool_event`` and ``batch_event``
    name the events of the pool's reading and of a batch's, and ``batch_keys`` the batch
    event's keys. A source of one CSR (the words, a configuration stored sparse) sizes its
    rows and counts their zero rows with :func:`csr_size` and :func:`csr_zero_rows`.
    """

    tag: str
    pool_event: str
    batch_event: str
    batch_keys: BatchKeys

    def pool(self, session: Session, request: Any) -> tuple[list[str], Any, dict[str, Any]]:
        """The pool's accessions in its order, their rows, and the pool event's own fields."""
        ...

    def queries(self, session: Session, ctx: Any, emit: EmitFn) -> tuple[list[str], Any]:
        """The batch's queries that can be searched, in the batch's order, and their rows."""
        ...

    def size(self, rows: Any) -> dict[str, Any]:
        """The pool event's fields that size the pool's rows."""
        ...

    def zero_rows(self, rows: Any) -> Any:
        """What the batch event says of the queries' rows that are zero vectors."""
        ...

    def components(self, method: ExactSearch, queries: Any, pool: Any) -> list[tuple[float, Any]]:
        """protea-method's weighted cosine components over the queries' and the pool's rows."""
        ...


def csr_size(rows: Any) -> dict[str, Any]:
    """A CSR's stored entries and their megabytes (values and columns)."""
    return {
        "entries": int(rows.nnz),
        "megabytes": round((rows.data.nbytes + rows.indices.nbytes) / 2**20),
    }


def csr_zero_rows(rows: Any) -> int:
    """How many of a CSR's rows hold no entry: zero vectors."""
    return int(np.count_nonzero(np.diff(rows.indptr) == 0))


def receipt_block(search: Any) -> dict[str, Any]:
    """The receipt's block naming what an exact run searched with, empty for a dense run."""
    return {} if search is None else search.receipt_block()


def description_sentence(search: Any) -> str:
    """What an exact run searched with, as the set's description says it; empty for a dense run."""
    return "" if search is None else search.description_sentence()


def _read_pool(
    session: Session, request: Any, source: ExactCosineSource, emit: EmitFn
) -> dict[str, Any]:
    """The pool's accessions and rows, read once, with the source's pool event."""
    started = time.perf_counter()
    accessions, rows, fields = source.pool(session, request)
    emit(
        source.pool_event,
        None,
        {
            "references": len(accessions),
            **source.size(rows),
            "seconds": round(time.perf_counter() - started, 1),
            **fields,
        },
        "info",
    )
    return {"accessions": accessions, "rows": rows}


def cached_pool(
    session: Session, ctx: Any, source: ExactCosineSource, emit: EmitFn, cache: dict[Any, Any]
) -> tuple[dict[str, Any], bool]:
    """The pool of this process, read on its first use and kept in ``cache`` as a dense pool is.

    Keyed by the source's tag, the configuration, the annotation set and the donor policy, so a
    dense pool's key, which starts with the configuration, never names it. An aspect-separated
    run also finds each aspect's donors in it, read with its first such run
    (:func:`._exact_aspects.aspect_members`). Returned with whether this call read the pool.
    """
    from protea.config.tuning import get_tuning
    from protea.core.operations.predict_go_terms._batch_op_reference import _request_for

    request = _request_for(session, ctx)
    key: tuple[Any, ...] = (
        source.tag,
        ctx.embedding_config_id,
        ctx.annotation_set_id,
        request.discriminator,
    )
    read = key not in cache
    if read:
        while cache and len(cache) >= get_tuning().worker.ref_cache_max:
            del cache[next(iter(cache))]
        cache[key] = _read_pool(session, request, source, emit)
    pool = cache[key]
    if ctx.p.aspect_separated_knn and "aspects" not in pool:
        pool["aspects"] = aspect_members(session, request, pool["accessions"], emit)
    return pool, read


def _neighbours(
    ctx: Any,
    source: ExactCosineSource,
    queries: tuple[list[str], Any],
    pool: dict[str, Any],
    keys: Any,
) -> tuple[dict[str, list[list[tuple[str, float]]]], dict[str, Any]]:
    """Every query's neighbours by the source's exact cosine, through the method's exclusion.

    One search over the pool, keyed by ``""``, or under ``aspect_separated_knn`` one per aspect
    over its donors, keyed by ``F``, ``P`` and ``C``. Returned with the GO map the search
    returned, which ``predict_from_neighbours`` takes as it is.
    """
    accessions, rows = queries
    method = exact_search()
    cfg = _build_predict_config(
        ctx.p,
        use_cos=True,
        aspect_separated=False,
        prediction_set_id=ctx.prediction_set_id,
        sequence_keys=keys,
    )

    def search(donors: list[str], donor_rows: Any) -> tuple[dict[str, Any], dict[str, Any]]:
        found: tuple[dict[str, Any], dict[str, Any]] = method.fused_unified_knn(
            query_accessions=accessions,
            components=source.components(method, rows, donor_rows),
            reference_accessions=donors,
            annotations={},
            cfg=cfg,
            blocking=method.blocking(workers=SEARCH_WORKERS),
        )
        return found

    if ctx.p.aspect_separated_knn:
        return aspect_lists(
            pool["accessions"], pool["rows"], pool["aspects"], len(accessions), search
        )
    return search(pool["accessions"], pool["rows"])


def _emit_read(
    emit: EmitFn,
    source: ExactCosineSource,
    queries: tuple[list[str], Any],
    pool_read: bool,
    seconds: float,
) -> None:
    """The batch's reading: its queries, those whose row holds no entry, and its time."""
    accessions, rows = queries
    keys = source.batch_keys
    fields = {
        "queries": len(accessions),
        keys.queries_without: source.zero_rows(rows),
        keys.pool_read: pool_read,
        keys.seconds: round(seconds, 3),
    }
    emit(source.batch_event, None, fields, "info")


def run_exact_cosine_path(
    op: PredictGOTermsBatchOperation,
    session: Session,
    ctx: _BatchExecCtx,
    emit: EmitFn,
    source: ExactCosineSource,
    cache: dict[Any, Any],
) -> tuple[_KnnResult | None, float]:
    """One batch of an exact run: its neighbours, their votes, pair features and record.

    Returned with the moment its search began, once the pool and the queries are read (the
    module's clock). None for the result, as the dense path returns, when no query of the
    batch can be searched or the pool holds no donor.
    """
    from protea.core.operations.predict_go_terms._batch_op import _KnnResult, _QueryBatch

    reading = time.perf_counter()
    pool, pool_read = cached_pool(session, ctx, source, emit, cache)
    accessions, rows = source.queries(session, ctx, emit)
    started = time.perf_counter()
    _emit_read(emit, source, (accessions, rows), pool_read, started - reading)
    if not accessions:
        return None, started
    if not pool["accessions"]:
        emit("predict_go_terms_batch.no_references", None, {}, "warning")
        return None, started
    # The by-sequence exclusion reads the whole pool's identities before the search, as the
    # dense path's does; exclusion_view refuses when they are missing.
    keys = None
    if needs_sequence_keys(ctx.p):
        keys = load_sequence_identities(
            session, set(accessions) | set(pool["accessions"]), ctx.p.annotation_set_id
        )
        exclusion_view(ctx.p, keys)
    neighbours, go_map = _neighbours(ctx, source, (accessions, rows), pool, keys)
    predictions, neighbourhoods = _votes(
        op, session, ctx, (accessions, pool), (neighbours, go_map), keys
    )
    found = _KnnResult(
        prediction_dicts=predictions,
        v6_ctx=None,
        query_batch=_QueryBatch(valid_accessions=accessions, query_embeddings=np.empty((0,))),
        neighbourhoods=neighbourhoods,
    )
    return found, started


def _adapter_inputs(
    op: PredictGOTermsBatchOperation,
    session: Session,
    ctx: Any,
    searched: tuple[list[str], dict[str, Any]],
    donors: set[str],
    identities: dict[str, str] | None,
) -> AdapterInputs:
    """What the votes and the pair features read: the donors' annotations, sequences and taxa.

    Loaded as the dense path's unified search loads them (``_unified_path``), for the donors
    the lists hold.
    """
    accessions, pool = searched
    p = ctx.p
    annotations = op._load_annotations_for(
        session, ctx.annotation_set_id, donors, donor_policy=getattr(p, "donor_policy", None)
    )
    go_id_map, go_aspect_map = op._load_go_term_metadata(session, annotations)
    unified = _UnifiedPredictContext(
        p=p,
        annotation_set_id=ctx.annotation_set_id,
        prediction_set_id=ctx.prediction_set_id,
        valid_accessions=accessions,
        query_embeddings=np.empty((0,)),
        ref_data=pool,
    )
    ref_sequences, query_sequences, ref_taxa, query_taxa = op._unified_load_pair_inputs(
        session, unified, donors
    )
    return AdapterInputs(
        p=p,
        valid_accessions=accessions,
        query_embeddings=np.empty((0,)),
        ref_data=pool,
        annotations=annotations,
        go_id_map=go_id_map,
        go_aspect_map=go_aspect_map,
        prediction_set_id=ctx.prediction_set_id,
        ref_sequences=ref_sequences,
        query_sequences=query_sequences,
        ref_tax_ids=ref_taxa,
        query_tax_ids=query_taxa,
        alignment_cache=SessionAlignmentCache(session),
        ref_sequence_identities=identities,
    )


def _votes(
    op: PredictGOTermsBatchOperation,
    session: Session,
    ctx: Any,
    searched: tuple[list[str], dict[str, Any]],
    found: tuple[dict[str, list[list[tuple[str, float]]]], dict[str, Any]],
    keys: dict[str, str] | None,
) -> tuple[list[dict[str, Any]], tuple[dict[str, Any], ...]]:
    """The candidates the neighbours vote for, with their pair features, and the record of the lists.

    ``pipeline.predict_from_neighbours``, the steps ``pipeline.predict`` runs after its search,
    on the lists and the GO map this search found, with the votes' configuration: its
    ``sequence_keys`` are the sequence identities of the queries and the donors (the whole
    pool's under the by-sequence exclusion, read before the search), so every row carries its
    sequence depth whatever the exclusion rule.
    """
    accessions = searched[0]
    neighbours, go_map = found
    separated = bool(ctx.p.aspect_separated_knn)
    donors = {ref for lists in neighbours.values() for hits in lists for ref, _ in hits}
    identities = (
        keys
        if keys is not None
        else load_sequence_identities(session, set(accessions) | donors, ctx.p.annotation_set_id)
    )
    inputs = _adapter_inputs(op, session, ctx, searched, donors, identities)
    method = exact_search()
    cfg = _build_predict_config(
        ctx.p,
        use_cos=True,
        aspect_separated=separated,
        prediction_set_id=ctx.prediction_set_id,
        sequence_keys=identities,
    )
    pairs = (
        _build_pair_features_from_aspect_neighbors(inputs, neighbours)
        if separated
        else _build_pair_features_from_neighbors(inputs, neighbours[""])
    )
    predictions: list[dict[str, Any]] = method.predict_from_neighbours(
        query_accessions=accessions,
        neighbors_by_aspect=neighbours,
        go_map_by_aspect=go_map,
        annotations=inputs.annotations,
        go_id_map=inputs.go_id_map,
        go_aspect_map=inputs.go_aspect_map,
        config=cfg,
        pair_features=pairs,
    )
    return predictions, neighbourhood_rows(accessions, neighbours, identities)
