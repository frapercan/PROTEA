"""The fused exact cosine in the predict path: its components' exact cosines summed by weight (ADR-D73).

A configuration of ``fused-exact-cosine`` (:mod:`protea.core.fused_exact_cosine`) stores no
vector. Its ``model_name`` names a declaration in the artifact store: the components, each with
its weight. A run with it reads each component's own rows and ranks every donor by
``sum_i w_i * cosine_i`` through the exact cosine path the words and a configuration stored
sparse take (:mod:`._exact_cosine`); this module resolves the components and is the path's
source of rows:

- a ``dense`` component is a configuration whose vectors are stored dense: its pool is the
  dense path's pool of that configuration (the disk cache, the node's bank shards or the store,
  in half precision, as the dense path reads it), its queries' vectors are the dense path's,
  and protea-method's ``DenseCosine`` compares them;
- a ``stored-sparse`` component is a configuration stored sparse (ADR-D72), read as
  :mod:`._stored_sparse` reads it, compared by ``SparseCosine``;
- the ``standardised-residue-words`` component is the words configuration of the run's photo,
  resolved by the words' kind (the alphabet, the word length and the offset) and the photo's
  cut and manifest, counted as :mod:`._residue_words` counts them, compared by
  ``StandardisedSparseCosine``.

ONE POOL. Every component holds the same donors in the same order, as protea-method requires.
The pool is the first dense component's (else the first stored sparse one's, else the words'):
the donors the dense path admits for it, in its order. Every other component must hold
exactly those donors, both ways, under the feature coverage parity rule (PROTEA #1394): a donor
missing from one component would be searched without that input, and a donor one component
holds beyond the pool would make a subset of the components search another pool. Either way the
run is refused before its set exists (:func:`refuse_uncovered_donors`, the donors' count and the
first of them), and again by the batch that reads the pools. The queries are the batch's that
have a row in every component; the others are reported as without vector.

ASPECT-SEPARATED RETRIEVAL (``aspect_separated_knn``) is one fused search per GO aspect, among
the pool's donors that hold a term of it, with every component's rows of them
(:mod:`._exact_aspects`), as the dense path searches each aspect.

WHAT IT REFUSES, at the coordinator before the prediction set exists and in every batch:
a metric other than ``cosine``, a ``faiss`` search, a declared
search space (``embedding_transform``) and ``compute_v6_features``, as every exact search; a
declaration the store lacks, that does not hash to its name or is not canonical; a component
whose configuration is missing, is itself fused (this backend or ``weighted-cosine-fusion``),
is fitted (a backend of the leakage guard's ``FITTED_BACKENDS`` or kind ``learned``: the guard
reads the fused configuration's backend alone, so it could not certify a fitted part), is
embedded in chunks (``use_chunking``) or is stored otherwise than its kind says; words with no
configuration, or more than one, of the run's photo (each window is standardised on its own t0
photo), and an annotation set no photo loaded; a component whose admitted donors are not
exactly the pool's, both ways; and, at the coordinator, pools whose estimate exceeds their share
of the batch worker's memory (``operation.exact_pool_memory_share`` of
``operation.batch_worker_memory_gigabytes``).

A ZERO ROW in one component (a protein without any population word, a theme mass with no
entry, a dense vector of zeros) adds 0 to every donor's fused similarity for that query, and its
other components rank the donors. Each batch counts each component's queries whose row is zero,
in its ``predict_go_terms_batch.fused_exact_cosine`` event (``queries_with_a_zero_vector``, by
the component's configuration id).

MEMORY, on the batch's worker: the pool is read once per process and kept in the process cache
as a dense pool is. It holds each component's rows: a dense one in half precision (Ankh base,
768 dimensions: 1.5 KB per donor), the words at 12 bytes per entry and a stored sparse one at 8.
The words are counted for the pool's donors only, so their rows are never copied to align them.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, NamedTuple

from sqlalchemy.orm import Session

from protea.core import fused_exact_cosine
from protea.core.contracts.operation import EmitFn
from protea.core.fused_exact_cosine import (
    BACKEND,
    DENSE,
    STORED_SPARSE,
    WORDS,
    FusedDeclarationRefused,
)
from protea.core.operations.predict_go_terms import _exact_cosine as _exact
from protea.core.operations.predict_go_terms import _fused_rows as _rows
from protea.core.operations.predict_go_terms import _residue_words as _words
from protea.core.operations.predict_go_terms._common import _REF_CACHE
from protea.core.operations.predict_go_terms._exact_cosine import BatchKeys
from protea.core.operations.predict_go_terms._photo_sequences import photo_of
from protea.core.residue_word_fingerprint import ALPHABET
from protea.core.residue_word_statistics import STANDARD_DEVIATION_OFFSET, WordStatisticsRefused
from protea.core.standardised_residue_words import WORD_LENGTH
from protea.core.standardised_residue_words import read_declaration as read_words_declaration
from protea.core.vector_storage import is_sparse
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.embedding_config import (
    STANDARDISED_RESIDUE_WORDS_BACKEND,
    WEIGHTED_COSINE_FUSION_BACKEND,
    EmbeddingConfig,
)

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
    "RECEIPT_KEY",
    "FusedSearch",
    "Part",
    "fused_search",
    "is_fused",
    "refuse_uncovered_donors",
    "run_fused_path",
]

#: The receipt's block of a fused run, the batch's events and the batch event's keys.
RECEIPT_KEY = "fused_exact_cosine"
POOL_EVENT = "predict_go_terms_batch.fused_exact_cosine_pool"
BATCH_EVENT = "predict_go_terms_batch.fused_exact_cosine"
BATCH_KEYS = BatchKeys("queries_with_a_zero_vector", "pool_read", "reading_seconds")
#: The backends a component may not have: a fusion's cosine is already a weighted sum.
_FUSED_BACKENDS = frozenset({BACKEND, WEIGHTED_COSINE_FUSION_BACKEND})
#: The declarations read by this process, by sha256 (each verified when read): the fused ones,
#: and the words' that resolve a words component (an unreadable one is read again next time).
_DECLARATIONS: dict[str, dict[str, Any]] = {}
_WORDS_DECLARATIONS: dict[str, dict[str, Any]] = {}

#: Why a fused run refuses each option an exact search does not run.
_WHY_NOT = {
    "metric": "its components are ranked by their exact cosines",
    "search_backend": "its components are searched exactly",
    "embedding_transform": "a declared search space maps one configuration's dense vectors",
    "compute_v6_features": "the v6 features read one configuration's dense vectors",
}


class Part(NamedTuple):
    """One component of a run: its kind and weight, its configuration, and the words it resolved."""

    kind: str
    weight: float
    config_id: uuid.UUID
    model_name: str
    words: _words.WordsSearch | None = None

    def receipt(self) -> dict[str, Any]:
        """What the set's record says of the component."""
        named = {
            "kind": self.kind,
            "weight": self.weight,
            "embedding_config_id": str(self.config_id),
            "model_name": self.model_name,
        }
        if self.words is not None:
            named.update(self.words.receipt_block())
        return named


class FusedSearch(NamedTuple):
    """A run's fused configuration, verified: its declaration and its components resolved."""

    config_id: uuid.UUID
    declaration_sha256: str
    declaration: dict[str, Any]
    parts: tuple[Part, ...]

    @property
    def anchor(self) -> int:
        """The component whose pool the search reads: the first dense, else stored sparse, else words."""
        for kind in (DENSE, STORED_SPARSE, WORDS):
            for index, part in enumerate(self.parts):
                if part.kind == kind:
                    return index
        raise AssertionError("a fused search holds at least one component")

    def receipt_block(self) -> dict[str, Any]:
        """The receipt's block: the declaration, the weights' pick and every component resolved."""
        return {
            RECEIPT_KEY: {
                "declaration_sha256": self.declaration_sha256,
                "weights_pick": self.declaration["weights_pick"],
                "components": [part.receipt() for part in self.parts],
            }
        }

    def description_sentence(self) -> str:
        """The fused search, as the set's description says it."""
        parts = ", ".join(f"{part.weight!r} x {part.model_name}" for part in self.parts)
        return (
            f" Searched by the fused exact cosine of declaration {self.declaration_sha256}: "
            f"{parts}."
        )


def is_fused(config: EmbeddingConfig | None) -> bool:
    """Whether a configuration is a fused exact cosine."""
    return config is not None and config.model_backend == BACKEND


def _declared(name: str) -> tuple[str, dict[str, Any]]:
    """The declaration a ``model_name`` names, read and verified once per process."""
    digest = name.partition("/")[2]
    if digest not in _DECLARATIONS:
        try:
            digest, declared = fused_exact_cosine.resolve(fused_exact_cosine._store(), name)
        except FusedDeclarationRefused as refused:
            raise ValueError(str(refused)) from refused
        _DECLARATIONS[digest] = declared
    return digest, _DECLARATIONS[digest]


def _stored_part(session: Session, given: dict[str, Any]) -> Part:
    """A dense or stored sparse component, refused unless its configuration may be one."""
    from protea.core._evaluation_leakage import FITTED_BACKENDS

    config_id = uuid.UUID(given["embedding_config_id"])
    config = session.get(EmbeddingConfig, config_id)
    kind = given["kind"]
    if config is None:
        raise ValueError(f"the {kind} component's configuration {config_id} does not exist")
    backend = config.model_backend
    if backend in _FUSED_BACKENDS:
        raise ValueError(
            f"the {kind} component's configuration {config_id} is itself fused ({backend}): "
            "name its components in this declaration instead"
        )
    if backend == STANDARDISED_RESIDUE_WORDS_BACKEND:
        raise ValueError(
            f"configuration {config_id} holds the standardised residue words: name them by "
            f"kind ({WORDS}), and the search resolves the words of the run's photo"
        )
    if backend in FITTED_BACKENDS or config.kind == "learned":
        raise ValueError(
            f"the {kind} component's configuration {config_id} is fitted ({backend}, kind "
            f"{config.kind}): the leakage guard reads the fused configuration's backend alone "
            "and could not certify it"
        )
    if config.use_chunking:
        # A chunked configuration holds one row per chunk under each accession: the fused pool
        # aligns its components by accession, and the chunks would collapse onto one donor.
        raise ValueError(
            f"the {kind} component's configuration {config_id} embeds its sequences in chunks "
            f"(use_chunking): a fused exact cosine aligns its components on one row per donor"
        )
    if is_sparse(config) != (kind == STORED_SPARSE):
        raise ValueError(
            f"the {kind} component's configuration {config_id} stores its vectors "
            f"{config.vector_storage}"
        )
    return Part(kind, float(given["weight"]), config_id, config.model_name)


def _words_configurations(session: Session, photo: CutPhoto) -> tuple[list[EmbeddingConfig], int]:
    """The words configurations standardised on ``photo``, and how many declarations were unreadable."""
    wanted = (ALPHABET, WORD_LENGTH, STANDARD_DEVIATION_OFFSET)
    found: list[EmbeddingConfig] = []
    unreadable = 0
    configs = session.query(EmbeddingConfig).filter(
        EmbeddingConfig.model_backend == STANDARDISED_RESIDUE_WORDS_BACKEND
    )
    for config in configs.order_by(EmbeddingConfig.id):
        digest = config.model_name.partition("/")[2]
        if digest not in _WORDS_DECLARATIONS:
            try:
                _WORDS_DECLARATIONS[digest] = read_words_declaration(_words._store(), digest)
            except WordStatisticsRefused:
                unreadable += 1
                continue
        declared = _WORDS_DECLARATIONS[digest]
        kind = (
            declared["alphabet"],
            declared["word_length"],
            declared["standard_deviation_offset"],
        )
        cut = (int(declared["cut_release"]), declared["photo_manifest_sha256"])
        if kind == wanted and cut == (int(photo.cut_release), photo.manifest_sha256):
            found.append(config)
    return found, unreadable


def _words_part(session: Session, p: Any, given: dict[str, Any]) -> Part:
    """The words component: the words configuration of the run's photo, verified."""
    photo_id = photo_of(session, p.annotation_set_id)
    photo = None if photo_id is None else session.get(CutPhoto, photo_id)
    if photo is None:
        raise ValueError(
            f"the {WORDS} component standardises its words on a cut photo, and annotation set "
            f"{p.annotation_set_id} was loaded by no cut photo"
        )
    found, unreadable = _words_configurations(session, photo)
    if len(found) != 1:
        raise ValueError(
            f"the {WORDS} component needs one words configuration standardised on the photo of "
            f"cut {photo.cut_release} (manifest {photo.manifest_sha256}), the run's, and the "
            f"store has {len(found)} ({unreadable} words declarations unreadable): each window "
            "is standardised on its own t0 photo"
        )
    config = found[0]
    words = _words.residue_words_search(session, p, config)
    if words is None:  # pragma: no cover - found among the words configurations
        raise ValueError(f"configuration {config.id} is not one of the words")
    return Part(WORDS, float(given["weight"]), config.id, config.model_name, words)


def fused_search(session: Session, p: Any, config: EmbeddingConfig | None) -> FusedSearch | None:
    """The run's fused configuration, verified, or None when its configuration is not fused.

    :raises RuntimeError: when this worker's protea-method predates the exact searches.
    :raises ValueError: when the payload asks what an exact search cannot run, the store lacks
        the declaration or it does not verify, or a component is refused (the module's list).
    """
    if config is None or not is_fused(config):
        return None
    _exact.exact_search(f"a fused exact cosine ({BACKEND})")
    _exact.refuse_what_an_exact_search_cannot_run(p, BACKEND, _WHY_NOT)
    digest, declared = _declared(config.model_name)
    parts = tuple(
        _words_part(session, p, given) if given["kind"] == WORDS else _stored_part(session, given)
        for given in declared["components"]
    )
    return FusedSearch(config.id, digest, declared, parts)


def refuse_uncovered_donors(session: Session, p: Any, search: FusedSearch) -> int:
    """Refuse a component whose admitted donors are not the pool's, counted in the store; the pool's size.

    Both ways, every component against the anchor's pool (:attr:`FusedSearch.anchor`), written
    once (:func:`._fused_rows.refuse_unequal_pools`); the batch that reads the pools checks every
    component again. Then a run whose pools would not fit the batch worker
    (:func:`._fused_rows.refuse_what_would_not_fit`).
    """
    from protea.core.operations.predict_go_terms._batch_op_reference import _PoolRequest

    request = _PoolRequest(
        search.config_id, uuid.UUID(str(p.annotation_set_id)), getattr(p, "donor_policy", None)
    )
    donors = _rows.refuse_unequal_pools(session, request, search)
    _rows.refuse_what_would_not_fit(session, request, search, donors, bool(p.aspect_separated_knn))
    return donors


class _FusedSource:
    """The fused configuration as an exact run's source: each component's rows, on one pool."""

    tag = BACKEND
    pool_event = POOL_EVENT
    batch_event = BATCH_EVENT
    batch_keys = BATCH_KEYS

    def __init__(self, op: PredictGOTermsBatchOperation, search: FusedSearch, emit: EmitFn) -> None:
        self.op = op
        self.search = search
        self.emit = emit

    def pool(self, session: Session, request: Any) -> tuple[list[str], Any, dict[str, Any]]:
        return _rows.fused_pool(self.op, session, request, self.search, self.emit)

    def queries(self, session: Session, ctx: Any, emit: EmitFn) -> tuple[list[str], Any]:
        return _rows.fused_queries(session, ctx, self.search, emit)

    def size(self, rows: Any) -> dict[str, Any]:
        return {"megabytes": round(sum(_rows.row_bytes(part) for part in rows) / 2**20)}

    def zero_rows(self, rows: Any) -> dict[str, int]:
        return {
            str(part.config_id): _rows.zero_rows(matrix)
            for part, matrix in zip(self.search.parts, rows, strict=True)
        }

    def components(
        self, method: _exact.ExactSearch, queries: Any, pool: Any
    ) -> list[tuple[float, Any]]:
        found: list[tuple[float, Any]] = []
        for part, asked, held in zip(self.search.parts, queries, pool, strict=True):
            if part.kind == DENSE:
                component = method.dense_cosine(asked, held)
            elif part.kind == STORED_SPARSE:
                component = method.sparse_cosine(asked, held)
            else:
                assert part.words is not None
                statistics = part.words.words.statistics
                component = method.standardised_sparse_cosine(
                    asked, held, statistics.mean, statistics.standard_deviation
                )
            found.append((part.weight, component))
        return found


def run_fused_path(
    op: PredictGOTermsBatchOperation, session: Session, ctx: _BatchExecCtx, emit: EmitFn
) -> tuple[_KnnResult | None, float]:
    """One batch of a fused run: its neighbours, their votes, pair features and record.

    Returned with the moment its search began, once the pool and the queries are read (the
    exact path's clock). None for the result, as the dense path returns, when no query of the
    batch has a row in every component or the pool holds no donor.
    """
    search = fused_search(session, ctx.p, session.get(EmbeddingConfig, ctx.embedding_config_id))
    if search is None:
        raise ValueError(f"configuration {ctx.embedding_config_id} is not one of {BACKEND}")
    source = _FusedSource(op, search, emit)
    return _exact.run_exact_cosine_path(op, session, ctx, emit, source, _REF_CACHE)
