"""The standardised residue words in the predict path: a search of the sequences by their exact cosine (ADR-D71).

A configuration of ``standardised-residue-words`` (:mod:`protea.core.standardised_residue_words`)
stores no vector. Its ``model_name`` names a declaration in the artifact store, and the
declaration names the word statistics of one photo. A run with it searches sequences: the
donors and the queries are read as their sequences, each counted into a row of frequencies over
the statistics' population words (in their column order, by their frequency definition), and
``protea_method.fused_cosine.StandardisedSparseCosine`` ranks every donor by the exact cosine of
the standardised rows.

THE SAME SEARCH AS THE DENSE PATH'S, everywhere but the vectors, through the exact cosine path
a configuration stored sparse takes too (:mod:`._exact_cosine`); this module is the words' source
of rows:

- the donors are the ones the dense pool admits (the annotation set's donors through the donor
  policy, its donor set, its reviewed-only and admitted-by-release filters,
  :func:`._batch_op_reference.residue_word_pool_query`), each with its sequence at the photo's
  cut, by accession (``COLLATE "C"``, the accession being unique among a photo's members);
- the queries are the dense path's: a query set's entries with their sequences, or the photo's
  members with theirs (:func:`with_what_the_search_reads`);
- the search is ``protea_method.fused_cosine.fused_unified_knn``: the self exclusion's margin,
  the search at ``k`` plus the margin with the distance threshold, the alignment check and the
  exclusion's drop, as ``unified_knn`` runs them for a dense pool; one search, not the dense
  path's pre-search and second search, since the votes, the pair features and the record all
  read its lists;
- the votes and the rows are protea-method's own, from the same lists
  (``pipeline.predict_from_neighbours``, the steps ``pipeline.predict`` runs after its search),
  the pair features PROTEA's (``_predict_go_terms_adapter``) and the record the batch's
  (``prediction_neighbourhood``).

ASPECT-SEPARATED RETRIEVAL (``aspect_separated_knn``) searches each GO aspect among the donors
that hold a term of it, as the dense path does (:mod:`._exact_aspects`).

WHAT IT REFUSES, at the coordinator before the prediction set exists and in every batch:
a metric other than ``cosine``; a ``faiss`` search; a declared search space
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

PROTEA-METHOD'S EXACT SEARCH IS IMPORTED BY A WORDS RUN, NOT AT IMPORT (:func:`exact_search`,
:func:`._exact_cosine.exact_search`). The batch and the coordinator import this module, so a
worker whose protea-method predates the exact searches (``PROTEA_METHOD_NEEDED``) still imports
the operation catalog and runs every other configuration, and refuses a words run, before its
set exists, naming the revision it needs.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from sqlalchemy.orm import Session, aliased

from protea.core.contracts.operation import EmitFn
from protea.core.operations.predict_go_terms import _exact_cosine as _exact
from protea.core.operations.predict_go_terms._common import _REF_CACHE
from protea.core.operations.predict_go_terms._exact_cosine import (
    PROTEA_METHOD_NEEDED,
    SEARCH_WORKERS,
    BatchKeys,
    ExactSearch,
)
from protea.core.operations.predict_go_terms._missing_query_vectors import (
    report_queries_without_vector,
)
from protea.core.operations.predict_go_terms._photo_sequences import photo_of, photo_sequences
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
    "SEARCH_WORKERS",
    "SearchReads",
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
#: The words read by this process, by declaration sha256; a photo's statistics are about 100 MB.
_WORDS: dict[str, ResidueWords] = {}
_WORDS_KEPT = 2


class WordsSearch(NamedTuple):
    """A run's words, verified, and the photo whose members its pool and queries are."""

    words: ResidueWords
    photo_id: uuid.UUID

    def receipt_block(self) -> dict[str, Any]:
        """The receipt's block naming the words the run searched with."""
        return {RECEIPT_KEY: self.words.receipt()}

    def description_sentence(self) -> str:
        """The words and their statistics, as the set's description says them."""
        return (
            f" Searched by the exact cosine of the standardised words of "
            f"{self.words.statistics.word_length} residues, statistics "
            f"{self.words.statistics_sha256} of the photo of cut "
            f"{self.words.declaration['cut_release']}."
        )


def exact_search() -> ExactSearch:
    """protea-method's exact search and vote steps, imported by a words run.

    :raises RuntimeError: when the installed protea-method predates them, naming the revision
        the words need.
    """
    return _exact.exact_search("the standardised residue words")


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


#: Why a words run refuses each option an exact search does not run.
_WHY_NOT = {
    "metric": "the words are ranked by their exact cosine",
    "search_backend": "the words are searched exactly",
    "embedding_transform": (
        "the words are standardised by their own statistics, not mapped into a space"
    ),
    "compute_v6_features": (
        "the v6 features read the configuration's vectors, and the words store none"
    ),
}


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
    _exact.refuse_what_an_exact_search_cannot_run(p, BACKEND, _WHY_NOT)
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
    return _exact.receipt_block(search)


def description_sentence(search: WordsSearch | None) -> str:
    """The words and their statistics, as the set's description says them."""
    return _exact.description_sentence(search)


class SearchReads(NamedTuple):
    """What a run's search reads of a query: a row of each configuration, and its sequence.

    A configuration's search reads its vectors, a words configuration's reads sequences, and a
    fused exact cosine's reads a row of each stored component and, with the words, a sequence.
    """

    configurations: tuple[Any, ...]
    sequence: bool = False

    @classmethod
    def of(cls, embedding_config_id: Any, words: bool = False) -> SearchReads:
        """A configuration's own: its vectors, or the sequence under the words."""
        return cls((), True) if words else cls((embedding_config_id,))


def with_what_the_search_reads(query: Any, sequence_id: Any, reads: SearchReads) -> Any:
    """``query`` restricted to the proteins the search can read: a row of each configuration it reads, and a sequence if it reads one."""
    if reads.sequence:
        query = query.join(Sequence, Sequence.id == sequence_id)
    for config_id in reads.configurations:
        row = aliased(SequenceEmbedding) if len(reads.configurations) > 1 else SequenceEmbedding
        query = query.join(
            row, (row.sequence_id == sequence_id) & (row.embedding_config_id == config_id)
        )
    return query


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


class DonorsBeyondThePool(ValueError):
    """The words' pool holds donors a fused search's pool lacks: how many, and the first of them."""

    def __init__(self, count: int, first: list[str]) -> None:
        super().__init__(f"the words hold {count:,} donors beyond the pool (the first: {first})")
        self.count = count
        self.first = first


def _counted_pool(
    session: Session, request: Any, search: WordsSearch, keep: Collection[str] | None = None
) -> tuple[list[str], Any, dict[str, Any]]:
    """The pool's accessions and their rows of frequencies, counted from the streamed sequences.

    ``keep``, when given, counts only those donors (a fused search's pool, :mod:`._fused_rows`),
    and refuses a pool that does not hold exactly them: one without a row for one of them, and
    one holding a donor beyond them (:class:`DonorsBeyondThePool`). Their rows are never copied.
    """
    from protea.config.tuning import get_tuning
    from protea.core.operations.predict_go_terms._batch_op_reference import (
        residue_word_pool_query,
        residue_word_pool_size,
    )

    query = residue_word_pool_query(session, request, search.photo_id)
    rows, bound = residue_word_pool_size(session, query, search.words.statistics.word_length)
    rows = rows if keep is None else len(keep)
    counted = FrequencyRows(search.words.statistics, rows, bound)
    accessions: list[str] = []
    beyond: list[str] = []
    pending: list[str] = []
    residues = 0
    for accession, sequence in query.yield_per(get_tuning().operation.stream_chunk_size):
        if keep is not None and accession not in keep:
            beyond.append(accession)
            continue
        accessions.append(accession)
        pending.append(sequence)
        residues += len(sequence)
        if residues >= COUNTING_RESIDUES:
            counted.add(pending)
            pending, residues = [], 0
    counted.add(pending)
    if beyond:
        raise DonorsBeyondThePool(len(beyond), beyond[:5])
    if len(accessions) != rows:
        raise ValueError(
            f"the words of the photo hold {len(accessions):,} of the pool's {rows:,} donors: "
            "a fused search reads every component for every donor"
        )
    return accessions, counted.matrix(), {"statistics_sha256": search.words.statistics_sha256}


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


class _WordsSource:
    """The words as an exact run's source: rows counted from the sequences, standardised."""

    tag = BACKEND
    pool_event = "predict_go_terms_batch.residue_words_pool"
    batch_event = "predict_go_terms_batch.residue_words"
    batch_keys = BatchKeys("queries_without_population_words", "pool_counted", "counting_seconds")

    def __init__(self, search: WordsSearch) -> None:
        self.search = search

    def pool(self, session: Session, request: Any) -> tuple[list[str], Any, dict[str, Any]]:
        return _counted_pool(session, request, self.search)

    def queries(self, session: Session, ctx: Any, emit: EmitFn) -> tuple[list[str], Any]:
        return _batch_queries(session, ctx, self.search, emit)

    size = staticmethod(_exact.csr_size)
    zero_rows = staticmethod(_exact.csr_zero_rows)

    def components(self, method: ExactSearch, queries: Any, pool: Any) -> list[tuple[float, Any]]:
        statistics = self.search.words.statistics
        return [
            (
                1.0,
                method.standardised_sparse_cosine(
                    queries, pool, statistics.mean, statistics.standard_deviation
                ),
            )
        ]


def run_residue_words_path(
    op: PredictGOTermsBatchOperation, session: Session, ctx: _BatchExecCtx, emit: EmitFn
) -> tuple[_KnnResult | None, float]:
    """One batch of a words run: its neighbours, their votes, pair features and record.

    Returned with the moment its search began, once the pool and the queries are counted (the
    exact path's clock). None for the result, as the dense path returns, when no query of the
    batch has a sequence or the pool holds no donor.
    """
    search = residue_words_search(
        session, ctx.p, session.get(EmbeddingConfig, ctx.embedding_config_id)
    )
    if search is None:
        raise ValueError(f"configuration {ctx.embedding_config_id} is not one of {BACKEND}")
    return _exact.run_exact_cosine_path(op, session, ctx, emit, _WordsSource(search), _REF_CACHE)
