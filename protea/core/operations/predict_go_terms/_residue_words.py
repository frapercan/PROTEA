"""The standardised residue words in the predict path: a search of the sequences by their exact cosine (ADR-D71).

A configuration of ``standardised-residue-words`` (:mod:`protea.core.standardised_residue_words`)
stores no vector. Its ``model_name`` names a declaration in the artifact store, and the
declaration names the word statistics of one photo. A run with it searches sequences: the
donors and the queries are read as their sequences, each counted into a row of frequencies over
the statistics' population words (in their column order, by their frequency definition), and
``protea_method.fused_cosine.StandardisedSparseCosine`` ranks every donor by the exact cosine of
the standardised rows.

THE SAME SEARCH AS THE DENSE PATH'S, everywhere but the vectors:

- the donors are the ones the dense pool admits (the annotation set's donors through the donor
  policy, its donor set, its reviewed-only and admitted-by-release filters,
  :func:`._batch_op_reference.residue_word_pool_query`), each with its sequence at the photo's
  cut, by accession (``COLLATE "C"``, the accession being unique among a photo's members);
- the queries are the dense path's: a query set's entries with their sequences, or the photo's
  members with theirs (:func:`with_what_the_search_reads`);
- the search is ``protea_method._knn_step.fused_unified_knn``: the self exclusion's margin,
  the search at ``k`` plus the margin with the distance threshold, the alignment check and the
  exclusion's drop, as ``unified_knn`` runs them for a dense pool; one search, not the dense
  path's pre-search and second search, since the votes, the pair features and the record all
  read its lists;
- the votes and the rows are protea-method's own, from the same lists (``pipeline``'s
  ``_build_row_context`` and ``_accumulate_votes``, which ``pipeline.predict`` runs after its
  search: protea-method has no public entry for neighbours found elsewhere yet), the pair
  features PROTEA's (``_predict_go_terms_adapter``) and the record the batch's
  (``prediction_neighbourhood``).

WHAT IT REFUSES, at the coordinator before the prediction set exists and in every batch:
aspect-separated retrieval (the words are one search over the whole pool, ``aspect_separated_knn``
must be false); a metric other than ``cosine``; a ``faiss`` search; a declared search space
(``embedding_transform``) and ``compute_v6_features``, which read vectors; an annotation set no
photo loaded, and a photo other than the statistics' (each window is standardised on its own t0
photo); and statistics or a declaration the store lacks or that do not hash to their name.

A QUERY WITHOUT ANY POPULATION WORD (shorter than five residues, no word of the twenty, or only
words no member holds) is a zero row: its cosine with every donor is 0, so it gets the first k
donors of the pool's order at distance 1, as a zero dense vector does under the dense cosine.
The laboratory's exact search measured the same for such proteins. Each batch counts them.

MEMORY, on the batch's worker. The pool's rows are counted once per process from the streamed
sequences, about four million residues at a time, into arrays allocated once at the pool's word
bound (:class:`protea.core.standardised_residue_words.FrequencyRows`: 12 bytes per entry), and
kept in the process cache as the dense pools are, never on disk. The search reads them a block
at a time (``protea_method.fused_cosine.Blocking``).

THE CLOCK. A batch's search time starts once the pool and its queries are counted, as the dense
path's starts once its pool and its query vectors are loaded; the counting is timed apart, in
the batch's ``predict_go_terms_batch.residue_words`` event, with the queries counted and those
without any population word.

PROTEA-METHOD'S EXACT SEARCH IS IMPORTED BY A WORDS RUN, NOT AT IMPORT (:func:`exact_search`).
The batch and the coordinator import this module, so a worker whose protea-method predates the
exact searches (``PROTEA_METHOD_NEEDED``) still imports the operation catalog and runs every
other configuration, and refuses a words run, before its set exists, naming the revision it
needs.
"""

from __future__ import annotations

import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import numpy as np
from sqlalchemy.orm import Session

from protea.core.alignment_cache import SessionAlignmentCache
from protea.core.contracts.operation import EmitFn
from protea.core.operations._neighbourhood_record import neighbourhood_rows
from protea.core.operations._predict_go_terms_adapter import (
    AdapterInputs,
    _build_pair_features_from_neighbors,
    _build_predict_config,
)
from protea.core.operations.predict_go_terms._common import (
    _REF_CACHE,
    _UnifiedPredictContext,
)
from protea.core.operations.predict_go_terms._missing_query_vectors import (
    report_queries_without_vector,
)
from protea.core.operations.predict_go_terms._photo_sequences import photo_of, photo_sequences
from protea.core.operations.predict_go_terms._self_exclusion import (
    exclusion_view,
    needs_sequence_keys,
)
from protea.core.operations.predict_go_terms._sequence_identity import load_sequence_identities
from protea.core.residue_word_statistics import COUNTING_RESIDUES, WordStatisticsRefused
from protea.core.standardised_residue_words import (
    BACKEND,
    FrequencyRows,
    ResidueWords,
    frequency_rows,
    resolve,
)
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.query.query_set import QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence

if TYPE_CHECKING:
    from protea.core.operations.predict_go_terms._batch_op import (
        PredictGOTermsBatchOperation,
        _BatchExecCtx,
        _KnnResult,
    )

__all__ = [
    "PROTEA_METHOD_NEEDED",
    "RECEIPT_KEY",
    "ExactSearch",
    "WordsSearch",
    "description_sentence",
    "exact_search",
    "is_residue_words",
    "receipt_block",
    "residue_words_search",
    "run_residue_words_path",
    "with_what_the_search_reads",
]

#: The receipt's block of a words run: what the set's record names its words by.
RECEIPT_KEY = "standardised_residue_words"
#: The protea-method revision that brought the exact sparse and fused cosine searches
#: (protea-method #73), the first the words run with; ``pyproject.toml`` pins it or a later one.
PROTEA_METHOD_NEEDED = "4d47a66e"
#: How many reference blocks the search runs at a time, in protea-method's default blocks
#: (``Blocking``, built at the search). The answer is the same for any value. A module constant:
#: the platform's tuning has no setting for a unified search's workers (``aspect_knn_workers``
#: is the aspect-separated search's threads, one per aspect). Measured at the photo of cut 211
#: (2,100 queries against its 1,331,813 member sequences): 52 seconds and 1.6 GB above the rows
#: with four workers, 96 seconds and 0.7 GB with one.
SEARCH_WORKERS = 4
#: The words read by this process, by declaration sha256; a photo's statistics are about 100 MB.
_WORDS: dict[str, ResidueWords] = {}
_WORDS_KEPT = 2


class WordsSearch(NamedTuple):
    """A run's words, verified, and the photo whose members its pool and queries are."""

    words: ResidueWords
    photo_id: uuid.UUID


class ExactSearch(NamedTuple):
    """protea-method's exact search over the words, and the steps that read its lists."""

    fused_unified_knn: Any
    blocking: Any
    standardised_sparse_cosine: Any
    build_row_context: Any
    accumulate_votes: Any


def exact_search() -> ExactSearch:
    """protea-method's exact search and vote steps, imported by a words run.

    :raises RuntimeError: when the installed protea-method predates them, naming the revision
        the words need.
    """
    try:
        from protea_method._knn_step import fused_unified_knn
        from protea_method.fused_cosine import Blocking, StandardisedSparseCosine
        from protea_method.pipeline import _accumulate_votes, _build_row_context
    except ImportError as missing:
        raise RuntimeError(
            f"the standardised residue words need protea-method {PROTEA_METHOD_NEEDED} or later "
            "(protea_method.fused_cosine and protea_method._knn_step.fused_unified_knn), and "
            f"this worker's protea-method lacks them ({missing}): install the revision "
            "pyproject.toml pins and restart the workers"
        ) from missing
    return ExactSearch(
        fused_unified_knn, Blocking, StandardisedSparseCosine, _build_row_context, _accumulate_votes
    )


def _store() -> Any:
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    return get_artifact_store(load_settings(Path(__file__).resolve().parents[4]))


def is_residue_words(config: EmbeddingConfig | None) -> bool:
    """Whether a configuration is one of the standardised residue words."""
    return config is not None and config.model_backend == BACKEND


def _words_of(name: str) -> ResidueWords:
    """The words a ``model_name`` declares, read and verified once per process."""
    digest = name.partition("/")[2]
    if digest not in _WORDS:
        try:
            words = resolve(_store(), name)
        except WordStatisticsRefused as refused:
            raise ValueError(str(refused)) from refused
        while len(_WORDS) >= _WORDS_KEPT:
            del _WORDS[next(iter(_WORDS))]
        _WORDS[digest] = words
    return _WORDS[digest]


def _refuse_what_the_words_cannot_run(p: Any) -> None:
    """Refuse the payload's options a search of the words does not run."""
    refused = {
        "aspect_separated_knn": (
            bool(p.aspect_separated_knn),
            "the words are one search over the whole pool; set aspect_separated_knn to false",
        ),
        "metric": (p.metric != "cosine", "the words are ranked by their exact cosine"),
        "search_backend": (p.search_backend != "numpy", "the words are searched exactly"),
        "embedding_transform": (
            getattr(p, "embedding_transform", None) is not None,
            "the words are standardised by their own statistics, not mapped into a space",
        ),
        "compute_v6_features": (
            bool(p.compute_v6_features),
            "the v6 features read the configuration's vectors, and the words store none",
        ),
    }
    for field, (wrong, why) in refused.items():
        if wrong:
            raise ValueError(
                f"{field}={getattr(p, field)!r} cannot run with a configuration of {BACKEND}: {why}"
            )


def residue_words_search(
    session: Session, p: Any, config: EmbeddingConfig | None
) -> WordsSearch | None:
    """The run's words, verified, or None when its configuration is not one of the words.

    :raises RuntimeError: when this worker's protea-method predates the exact searches.
    :raises ValueError: when the payload asks what the words cannot run, when no photo loaded
        the run's annotation set or the photo is not the statistics', and when the store lacks
        the declaration or the statistics, or either does not hash to its name.
    """
    if config is None or not is_residue_words(config):
        return None
    exact_search()
    _refuse_what_the_words_cannot_run(p)
    photo_id = photo_of(session, p.annotation_set_id)
    if photo_id is None:
        raise ValueError(
            f"configuration {config.id} searches words standardised on a cut photo, and annotation "
            f"set {p.annotation_set_id} was loaded by no cut photo"
        )
    words = _words_of(config.model_name)
    photo = session.get(CutPhoto, photo_id)
    stated = (int(words.declaration["cut_release"]), words.declaration["photo_manifest_sha256"])
    if photo is None or (int(photo.cut_release), photo.manifest_sha256) != stated:
        found = None if photo is None else (photo.cut_release, photo.manifest_sha256)
        raise ValueError(
            f"configuration {config.id} standardises its words on the photo of cut {stated[0]} "
            f"(manifest {stated[1]}), and the run's annotation set is the photo {found}'s: each "
            "window is standardised on its own t0 photo"
        )
    return WordsSearch(words, photo_id)


def receipt_block(search: WordsSearch | None) -> dict[str, Any]:
    """The receipt's block naming the words a run searched with, empty for any other run."""
    return {} if search is None else {RECEIPT_KEY: search.words.receipt()}


def description_sentence(search: WordsSearch | None) -> str:
    """The words and their statistics, as the set's description says them."""
    if search is None:
        return ""
    words = search.words
    return (
        f" Searched by the exact cosine of the standardised words of "
        f"{words.statistics.word_length} residues, statistics {words.statistics_sha256} of the "
        f"photo of cut {words.declaration['cut_release']}."
    )


def with_what_the_search_reads(
    query: Any, sequence_id: Any, embedding_config_id: Any, words: bool
) -> Any:
    """``query`` restricted to the proteins the search can read: a vector of the configuration, or a sequence.

    A configuration's search reads its vectors, and a words configuration's reads sequences,
    so its queries are those whose sequence the store holds.
    """
    if words:
        return query.join(Sequence, Sequence.id == sequence_id)
    return query.join(
        SequenceEmbedding,
        (SequenceEmbedding.sequence_id == sequence_id)
        & (SequenceEmbedding.embedding_config_id == embedding_config_id),
    )


def _query_sequences(session: Session, ctx: Any, search: WordsSearch) -> dict[str, str]:
    """The batch's queries with their sequences: a query set's own, or the photo's members' at the cut."""
    p = ctx.p
    if p.query_set_id:
        rows = (
            session.query(QuerySetEntry.accession, Sequence.sequence)
            .join(Sequence, Sequence.id == QuerySetEntry.sequence_id)
            .filter(
                QuerySetEntry.query_set_id == uuid.UUID(p.query_set_id),
                QuerySetEntry.accession.in_(p.query_accessions),
            )
            .all()
        )
        return {accession: residues for accession, residues in rows}
    at_cut = photo_sequences(session, search.photo_id, list(p.query_accessions))
    return {accession: residues for accession, (_, residues) in at_cut.items()}


def _counted_pool(
    session: Session, request: Any, search: WordsSearch, emit: EmitFn
) -> dict[str, Any]:
    """The pool's accessions and their rows of frequencies, counted from the streamed sequences."""
    from protea.config.tuning import get_tuning
    from protea.core.operations.predict_go_terms._batch_op_reference import (
        residue_word_pool_query,
        residue_word_pool_size,
    )

    started = time.perf_counter()
    query = residue_word_pool_query(session, request, search.photo_id)
    rows, bound = residue_word_pool_size(session, query, search.words.statistics.word_length)
    counted = FrequencyRows(search.words.statistics, rows, bound)
    accessions: list[str] = []
    pending: list[str] = []
    residues = 0
    for accession, sequence in query.yield_per(get_tuning().operation.stream_chunk_size):
        accessions.append(accession)
        pending.append(sequence)
        residues += len(sequence)
        if residues >= COUNTING_RESIDUES:
            counted.add(pending)
            pending, residues = [], 0
    counted.add(pending)
    matrix = counted.matrix()
    fields = {
        "references": rows,
        "entries": int(matrix.nnz),
        "megabytes": round((matrix.data.nbytes + matrix.indices.nbytes) / 2**20),
        "seconds": round(time.perf_counter() - started, 1),
        "statistics_sha256": search.words.statistics_sha256,
    }
    emit("predict_go_terms_batch.residue_words_pool", None, fields, "info")
    return {"accessions": accessions, "rows": matrix}


def _pool(
    session: Session, ctx: Any, search: WordsSearch, emit: EmitFn
) -> tuple[dict[str, Any], bool]:
    """The pool of this process, counted on its first use and kept as a dense pool is.

    Keyed by the tag, the configuration, the annotation set and the donor policy, so a dense
    pool's key, which starts with the configuration, never names it. Returned with whether
    this call counted it.
    """
    from protea.config.tuning import get_tuning
    from protea.core.operations.predict_go_terms._batch_op_reference import _request_for

    request = _request_for(session, ctx)
    key: tuple[Any, ...] = (
        BACKEND,
        ctx.embedding_config_id,
        ctx.annotation_set_id,
        request.discriminator,
    )
    counted = key not in _REF_CACHE
    if counted:
        while _REF_CACHE and len(_REF_CACHE) >= get_tuning().worker.ref_cache_max:
            del _REF_CACHE[next(iter(_REF_CACHE))]
        _REF_CACHE[key] = _counted_pool(session, request, search, emit)
    return _REF_CACHE[key], counted


def _neighbours(
    ctx: Any, search: WordsSearch, queries: tuple[list[str], Any], pool: dict[str, Any], keys: Any
) -> dict[str, list[list[tuple[str, float]]]]:
    """Every query's neighbours by the exact standardised cosine, through the method's exclusion."""
    accessions, rows = queries
    statistics = search.words.statistics
    method = exact_search()
    cfg = _build_predict_config(
        ctx.p,
        use_cos=True,
        aspect_separated=False,
        prediction_set_id=ctx.prediction_set_id,
        sequence_keys=keys,
    )
    component = method.standardised_sparse_cosine(
        rows, pool["rows"], statistics.mean, statistics.standard_deviation
    )
    neighbours, _ = method.fused_unified_knn(
        query_accessions=accessions,
        components=[(1.0, component)],
        reference_accessions=pool["accessions"],
        annotations={},
        cfg=cfg,
        blocking=method.blocking(workers=SEARCH_WORKERS),
    )
    return neighbours


def _batch_queries(
    session: Session, ctx: Any, search: WordsSearch, emit: EmitFn
) -> tuple[list[str], Any]:
    """The batch's queries that have a sequence, in the batch's order, and their rows."""
    found = _query_sequences(session, ctx, search)
    accessions = [accession for accession in ctx.p.query_accessions if accession in found]
    report_queries_without_vector(
        ctx.p.query_accessions, accessions, embedding_config_id=ctx.embedding_config_id, emit=emit
    )
    sequences = [found[accession] for accession in accessions]
    return accessions, frequency_rows(sequences, search.words.statistics)


def _emit_counted(
    emit: EmitFn, queries: tuple[list[str], Any], pool_counted: bool, seconds: float
) -> None:
    """The batch's counting: its queries, those without any population word, and its time."""
    accessions, rows = queries
    fields = {
        "queries": len(accessions),
        "queries_without_population_words": int(np.count_nonzero(np.diff(rows.indptr) == 0)),
        "pool_counted": pool_counted,
        "counting_seconds": round(seconds, 3),
    }
    emit("predict_go_terms_batch.residue_words", None, fields, "info")


def run_residue_words_path(
    op: PredictGOTermsBatchOperation, session: Session, ctx: _BatchExecCtx, emit: EmitFn
) -> tuple[_KnnResult | None, float]:
    """One batch of a words run: its neighbours, their votes, pair features and record.

    Returned with the moment its search began, once the pool and the queries are counted (the
    module's clock). None for the result, as the dense path returns, when no query of the
    batch has a sequence or the pool holds no donor.
    """
    from protea.core.operations.predict_go_terms._batch_op import _KnnResult, _QueryBatch

    search = residue_words_search(
        session, ctx.p, session.get(EmbeddingConfig, ctx.embedding_config_id)
    )
    if search is None:
        raise ValueError(f"configuration {ctx.embedding_config_id} is not one of {BACKEND}")
    counting = time.perf_counter()
    pool, pool_counted = _pool(session, ctx, search, emit)
    accessions, rows = _batch_queries(session, ctx, search, emit)
    started = time.perf_counter()
    _emit_counted(emit, (accessions, rows), pool_counted, started - counting)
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
    neighbours = _neighbours(ctx, search, (accessions, rows), pool, keys)
    predictions, neighbourhoods = _votes(op, session, ctx, (accessions, pool), neighbours, keys)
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
    neighbours: dict[str, list[list[tuple[str, float]]]],
    keys: dict[str, str] | None,
) -> tuple[list[dict[str, Any]], tuple[dict[str, Any], ...]]:
    """The candidates the neighbours vote for, with their pair features, and the record of the lists.

    The steps ``pipeline.predict`` runs after its search, on the lists this search found: the
    rows' context, with the sequence identities of the queries and the donors (the whole pool's
    under the by-sequence exclusion, read before the search), then the votes.
    """
    accessions = searched[0]
    donors = {ref for hits in neighbours[""] for ref, _ in hits}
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
        aspect_separated=False,
        prediction_set_id=ctx.prediction_set_id,
        sequence_keys=identities,
    )
    row_context = method.build_row_context(
        cfg=cfg,
        annotations=inputs.annotations,
        go_id_map=inputs.go_id_map,
        go_aspect_map=inputs.go_aspect_map,
        pair_features=_build_pair_features_from_neighbors(inputs, neighbours[""]),
    )
    predictions = method.accumulate_votes(
        query_accessions=accessions,
        neighbors_by_aspect=neighbours,
        annotations=inputs.annotations,
        ctx=row_context,
        aspect_separated=False,
    )
    return predictions, neighbourhood_rows(accessions, neighbours, identities)
