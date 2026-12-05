from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, ClassVar

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    event,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from protea.core import (
    fused_exact_cosine,
    lexicon_theme_mass,
    own_encoder,
    residue_word_fingerprint,
    standardised_residue_words,
    weighted_cosine_fusion,
)
from protea.core.embedding_bank.vector_storage import DENSE_STORAGE, SPARSE_STORAGE
from protea.core.embedding_identity import IDENTITY_FIELDS, derive_embedding_config_id
from protea.infrastructure.orm.base import Base

#: The closed vocabularies of this table's three recipe columns, here because
#: this is where the columns are. There were two copies: these, which nothing
#: read, and the ones the HTTP validator enforces, which by then were two
#: entries ahead (``residue-sparse`` and ``learned-code``). A dead second list
#: that disagrees with the live one is how the next entry lands in only one of
#: them, so the validator now imports these.
#:
#: ``model_backend`` is NOT only an architecture. Several of its values name the
#: PRODUCER of a representation rather than a model family, and that is what
#: makes the tag usable as evidence elsewhere: ``residue-sparse`` is written
#: only by ``encode_residue_sparse``, ``learned-code`` only by
#: ``apply_learned_encoder``, and ``ingested-method`` only by
#: ``ingest_method_predictions``, whose rows carry a score the platform did
#: not compute. ``protea.core._evaluation_leakage`` reads exactly that: a
#: backend in its ``FITTED_BACKENDS`` was produced by fitting against
#: annotations and therefore has a cut to declare.
#: The backend tag ``ingest_method_predictions`` requires of the config a
#: method's prediction set points at. Named rather than spelled twice: the
#: operation refuses any other tag, which is what makes the tag evidence
#: about how the rows were produced instead of a label.
INGESTED_METHOD_BACKEND = "ingested-method"

#: The tag of the own segment encoder's configurations, spelt where the encoder is
#: (``protea.core.own_encoder``, which a cluster node imports without this module).
OWN_ENCODER_BACKEND = own_encoder.BACKEND
#: The tags of the residue word fingerprint's configurations and of a weighted cosine
#: fusion's, spelt where each bank is written: ``protea.core.residue_word_fingerprint``, which
#: never imports this module, and ``protea.core.weighted_cosine_fusion``, which reaches it
#: only inside a call, through the leakage guard.
RESIDUE_WORD_FINGERPRINT_BACKEND = residue_word_fingerprint.BACKEND
WEIGHTED_COSINE_FUSION_BACKEND = weighted_cosine_fusion.BACKEND
#: The tag of the standardised residue words' configurations, spelt where their declaration
#: is (``protea.core.standardised_residue_words``, which never imports this module).
STANDARDISED_RESIDUE_WORDS_BACKEND = standardised_residue_words.BACKEND
#: The tag of the lexicon theme mass's configurations, spelt where its bank is written
#: (``protea.core.lexicon_theme_mass``, which never imports this module).
LEXICON_THEME_MASS_BACKEND = lexicon_theme_mass.BACKEND
#: The tag of the fused exact cosine's configurations, spelt where their declaration is
#: (``protea.core.fused_exact_cosine``, which never imports this module).
FUSED_EXACT_COSINE_BACKEND = fused_exact_cosine.BACKEND

#: ``vector_storage``: which column of ``sequence_embedding`` holds a configuration's vectors
#: (ADR-D72). ``dense``, every configuration before the sparse column and every protein
#: language model's, is ``embedding`` (``halfvec``); ``sparse`` is ``sparse_embedding``
#: (``sparsevec``: the indices and single-precision values of the non-zero entries). Not an
#: identity field: the storage follows from the producer, so it names no other vectors, and an
#: identity field added now would give every configuration a new id. The two names come from
#: :mod:`protea.core.embedding_bank.vector_storage`, which a bank's readers on a cluster node
#: read without this table.
VALID_VECTOR_STORAGE: frozenset[str] = frozenset({DENSE_STORAGE, SPARSE_STORAGE})
#: The producers whose vectors are stored sparse, and only theirs: a configuration of one of
#: these backends declares ``sparse`` and any other ``dense``, so the declaration and the
#: producer cannot disagree. The lexicon theme mass holds 1 to 196 of 32,768 themes per protein
#: (2,523,987 sequences of lexico-93k's mass pass, 9.87 on average), and its exact cosine is a
#: plain sparse cosine, read as it is stored.
SPARSE_STORAGE_BACKENDS: frozenset[str] = frozenset({LEXICON_THEME_MASS_BACKEND})

#: Backends whose stored vectors are k-WTA codes: a fixed, small number of
#: non-zero entries in a wide space, which makes a dense copy of the bank the
#: wrong shape rather than merely a large one.
#:
#: Measured on this deployment 2026-10-28 over the whole store of 684.048
#: sequences: the ``learned-code`` bank is 8192 dimensions with exactly 64
#: non-zeros per row, so a dense float32 copy is 22,41 GB and the CSR of the
#: same rows is 0,35 GB, a factor of 64. The machine has 30 GiB and
#: ``_derive_reference_views`` used to hold f16 plus two f32 copies at once,
#: a transient 56,0 GB, so the dense route could not run at all.
#:
#: A property of the PRODUCER and not of the dimension: a wide dense bank is
#: expensive and still dense, and a narrow k-WTA code is cheap and still
#: sparse. ``apply_learned_encoder`` is the only writer of ``learned-code``
#: and it applies ``topk_real``, so the tag is evidence about the shape of the
#: rows rather than a hint about their size.
SPARSE_CODE_BACKENDS: frozenset[str] = frozenset({"learned-code"})

#: The closed vocabulary of ``vector_storage``, as the table checks it (and the migration that
#: added the column, which spells it with this constant).
VECTOR_STORAGE_CHECK = "vector_storage IN ('dense', 'sparse')"

VALID_LAYER_AGG: frozenset[str] = frozenset({"mean", "last", "concat", "none"})
VALID_POOLING: frozenset[str] = frozenset({"mean", "max", "cls", "mean_max", "reader"})
VALID_BACKENDS: frozenset[str] = frozenset(
    {
        # pretrained backbones, used as they ship
        "esm",
        "esm3c",
        "t5",
        "ankh",
        "protst",
        "auto",
        # producers: what computed the representation, not what it descends from
        "residue-sparse",
        "learned-code",
        # written only by encode_residue_vocabulary (ADR-D51): per-residue codes in shards
        "residue-vocabulary",
        INGESTED_METHOD_BACKEND,
        # the own segment encoder's bank (protea.core.own_encoder): a label-free encoder of
        # our own, one configuration per trained encoder (``jepa-segments/<sha256 of its
        # weights>``). Not in the leakage guard's FITTED_BACKENDS: it fits no annotation.
        OWN_ENCODER_BACKEND,
        # the residue word fingerprint's bank (protea.core.residue_word_fingerprint): the
        # counts of a protein's words of three residues, folded by a seeded signed hashing,
        # no model and no label; one configuration per folding
        # (``residue-word-fingerprint/<sha256 of the folding table>``). It fits nothing.
        RESIDUE_WORD_FINGERPRINT_BACKEND,
        # a weighted cosine fusion's bank (protea.core.weighted_cosine_fusion): the unit
        # vectors of declared configurations joined, each scaled by the square root of its
        # share; one configuration per declaration (``weighted-cosine-fusion/<sha256 of the
        # declaration>``). It fits nothing, and it refuses a fitted part.
        WEIGHTED_COSINE_FUSION_BACKEND,
        # the standardised residue words (protea.core.standardised_residue_words, ADR-D71):
        # a protein's frequencies of its words of five residues, standardised by one photo's
        # word statistics and searched by their exact cosine from the sequences; no stored
        # vector and no label. One configuration per statistics, so per photo
        # (``standardised-residue-words/<sha256 of the declaration>``). It fits nothing.
        STANDARDISED_RESIDUE_WORDS_BACKEND,
        # the lexicon theme mass (protea.core.lexicon_theme_mass, ADR-D72): a protein's share
        # of its length each of a lexicon's themes explains, stored sparse
        # (``vector_storage`` ``sparse``) and searched by its exact cosine. One configuration
        # per lexicon (``lexicon-theme-mass/<sha256 of the declaration>``). It fits nothing:
        # the lexicon was trained on sequences alone.
        LEXICON_THEME_MASS_BACKEND,
        # the fused exact cosine (protea.core.fused_exact_cosine, ADR-D73): the weighted sum of
        # its components' exact cosines (dense configurations, configurations stored sparse,
        # the standardised residue words of the run's photo); no stored vector. One
        # configuration per declaration (``fused-exact-cosine/<sha256 of the declaration>``).
        # Nothing inside it is fitted; weights picked by F on fitting windows are declared
        # with the last release they read, which the leakage guard holds it to.
        FUSED_EXACT_COSINE_BACKEND,
    }
)

#: ``kind``: the coarse split ``family`` used to carry as a second, unmarked
#: meaning. ``learned`` is anything fitted against our annotations, which is
#: the half that owes a training cut.
VALID_KINDS: frozenset[str] = frozenset({"pretrained", "learned"})


class EmbeddingConfig(Base):
    """Defines a reproducible recipe for computing protein embeddings.

    Every ``SequenceEmbedding`` row points to exactly one ``EmbeddingConfig``,
    providing complete provenance: which model, which transformer layers, how
    layers are aggregated, how the sequence is pooled, and whether the vector
    is L2-normalised.

    Layer indexing convention (reverse, consistent with PIS)
    --------------------------------------------------------
    ``layer_indices`` use **reverse indexing**: 0 = last (most semantic) layer,
    1 = penultimate, 2 = antepenultimate, etc.  This matches the convention
    used across all backends in PIS / FANTASIA.

    Layer aggregation strategies
    ----------------------------
    - ``mean``   : element-wise average across selected layers (dim unchanged).
    - ``concat`` : concatenation of all selected layers (dim × n_layers).

    Sequence pooling strategies
    ---------------------------
    - ``mean``     : mean over residue representations.
    - ``max``      : max over residue representations.
    - ``cls``      : CLS/BOS token only (position 0 of raw hidden states).
    - ``mean_max`` : concatenation of mean and max (dim × 2).

    Model backends
    --------------
    - ``esm``   : HuggingFace ``EsmModel`` (ESM-2 family).
    - ``esm3c`` : ESM SDK ``ESMC`` (ESM3c family).  No external tokenizer.
                  Runs FP16 on GPU.  CLS and EOS tokens stripped for pooling.
    - ``t5``    : HuggingFace ``T5EncoderModel`` (ProstT5, prot_t5_xl…).
                  ProSTT5 mode auto-detected from ``model_name``.
    - ``ankh``  : HuggingFace ``T5EncoderModel`` loaded via ``AutoTokenizer``
                  (Ankh base/large).  No ``<AA2fold>`` prefix; ambiguous
                  residues are substituted with ``X`` like the other T5 path.
    - ``protst``: text-aligned ProtST-ESM1b (``mila-intel/ProtST-esm1b``).
                  Whole-protein ``protein_feature`` projection (512-d,
                  orthogonal text-aligned signal); one vector per sequence,
                  honours only ``normalize``.
    - ``auto``  : falls back to ``esm``.

    Normalisation
    -------------
    - ``normalize_residues`` : L2-normalise each residue representation before
                               pooling (applied after layer aggregation).
    - ``normalize``          : L2-normalise the final pooled vector.

    Chunking
    --------
    Long sequences can be split into overlapping chunks before pooling.
    Each chunk produces one ``SequenceEmbedding`` row identified by
    ``chunk_index_s`` and ``chunk_index_e``.

    Defines a reproducible embedding recipe (model, layer selection, pooling strategy,
    chunking). Referenced by both ``SequenceEmbedding`` rows and ``PredictionSet`` rows
    to ensure query and reference embeddings are always comparable.

    Valid values for ``model_backend`` are ``esm`` (HuggingFace ``EsmModel`` /
    ESM-2), ``esm3c`` (ESM SDK ``ESMC``), ``t5`` (``T5EncoderModel`` for ProstT5
    and ``prot_t5_xl_uniref50``), ``ankh`` (``T5EncoderModel`` for
    ``ElnaggarLab/ankh-base`` / ``ankh-large``, loaded via ``AutoTokenizer``,
    forced to ``bfloat16`` on CUDA because Ankh overflows to ``NaN`` under
    FP16, and tokenised char-by-char with ``is_split_into_words=True`` because
    its SentencePiece vocabulary maps literal spaces to ``<unk>``; the
    ``<AA2fold>`` prefix is never injected), and ``auto`` (alias for ``esm``).
    """

    __tablename__ = "embedding_config"
    implements_concepts: ClassVar[tuple[str, ...]] = ("embedding_configuration",)
    __table_args__ = (
        # T3.5: list endpoints order by ``created_at DESC``.
        Index("ix_embedding_config_created_at", "created_at"),
        CheckConstraint(VECTOR_STORAGE_CHECK, name="ck_embedding_config_vector_storage"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    model_name: Mapped[str] = mapped_column(String, nullable=False, index=True)
    model_backend: Mapped[str] = mapped_column(String, nullable=False, default="esm")
    layer_indices: Mapped[list[Any]] = mapped_column(JSONB, nullable=False)
    layer_agg: Mapped[str] = mapped_column(String, nullable=False, default="mean")
    pooling: Mapped[str] = mapped_column(String, nullable=False, default="mean")
    normalize_residues: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    normalize: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # Uniform per-config divisor applied before the halfvec (fp16) store so
    # high-magnitude PLM layers (e.g. Ankh-base layer 10, |max| ~4.9e5) fit the
    # fp16 range without overflow. Default 1.0 => no-op: every existing config
    # (incl. the byte-for-byte champion) stores its raw embedding unchanged.
    # Safe for all consumers: cosine-KNN is scale-invariant and the downstream
    # per-dim z-score absorbs a uniform scale, so embedding/scale == embedding.
    embedding_scale: Mapped[float] = mapped_column(
        Float, nullable=False, default=1.0, server_default="1.0"
    )
    #: Residues the model sees. NULL means full length: no truncation was
    #: applied. A sentinel integer would make the recipe a function of the
    #: corpus, and max_length is an identity field.
    #: Where the sequence is truncated, or NULL for no truncation at all
    #: (migration ``b4e82f17c9a3``). NO python-side default any more, and the
    #: reason is :func:`_derive_id_from_recipe`: this is an identity field,
    #: the id is derived in ``before_insert``, and a default applied AFTER
    #: that produced a row whose id described a recipe the row did not hold.
    #: Measured: a config created with ``max_length: null`` got the id
    #: derived from NULL, ``f3a7fe16-...``, and stored 1022, whose own recipe
    #: derives ``556c8ebc-...``. The listener fills the default now, before
    #: it hashes.
    max_length: Mapped[int | None] = mapped_column(Integer, nullable=True)
    use_chunking: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    chunk_size: Mapped[int] = mapped_column(Integer, nullable=False, default=512)
    chunk_overlap: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    description: Mapped[str | None] = mapped_column(String, nullable=True)
    display_name: Mapped[str | None] = mapped_column(String, nullable=True)
    #: The lineage a model descends from: ``ankh``, ``esm2``, ``esmc``,
    #: ``prot_t5``, ``prostt5``, ``protst``, ``rung2``. One statement only —
    #: it used to hold architectures for the learned configs too, which made
    #: grouping by it mix lineages with architectures.
    family: Mapped[str | None] = mapped_column(String, nullable=True)
    #: ``pretrained`` or ``learned``. The coarse split that ``family`` was
    #: carrying as a second, unmarked meaning.
    kind: Mapped[str] = mapped_column(String, nullable=False, default="pretrained")
    #: Which column of ``sequence_embedding`` holds this configuration's vectors, ``dense``
    #: (``embedding``) or ``sparse`` (``sparse_embedding``; ADR-D72). Every reader that knows
    #: only the dense column refuses a sparse configuration by name
    #: (:mod:`protea.core.vector_storage`). Not an identity field.
    vector_storage: Mapped[str] = mapped_column(
        String, nullable=False, default=DENSE_STORAGE, server_default=DENSE_STORAGE
    )
    #: For a learned encoding, the config whose vectors it was built on top of.
    #: NULL for a pretrained one — a sentinel would make "no parent" and
    #: "parent unknown" the same answer.
    derived_from_embedding_config_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("embedding_config.id", ondelete="RESTRICT"),
        nullable=True,
    )
    param_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    #: The annotation release this encoding was FITTED against, for
    #: encodings that were fitted at all.
    #:
    #: NULL means "not fitted", which is the honest state for a pretrained
    #: backbone used as it ships: it saw no annotations of ours and has no
    #: cut. It does NOT mean "unknown", and the distinction is the point.
    #: An encoder that cannot say which release it saw can be certified
    #: neither clean nor contaminated for any frame, which is worse than
    #: being known dirty, because a known contamination can be excluded and
    #: an unfalsifiable one cannot.
    #:
    #: The deployed sparse encoder is exactly that today: its artifact
    #: declares pooling, dictionary size, top-k, input width and backbone,
    #: and nothing about when it was fitted.
    trained_on_annotation_set_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("annotation_set.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def __repr__(self) -> str:
        return (
            f"<EmbeddingConfig({self.model_name!r} | backend={self.model_backend} "
            f"| layers={self.layer_indices} | agg={self.layer_agg} "
            f"| pool={self.pooling} | norm_res={self.normalize_residues} "
            f"| norm={self.normalize} | chunking={self.use_chunking})>"
        )


#: What an omitted ``max_length`` means. Not a column default: see
#: :func:`_derive_id_from_recipe`.
_DEFAULT_MAX_LENGTH = 1022

#: The standard recipe's cut, ADR-D48's ``max_length`` 1022 (tokens with the specials;
#: residues on esm3c), the one an omitted ``max_length`` means. A bank of a protein language
#: model cut any other way says so in its name
#: (``protea.core.operations.load_embedding_bank.descriptors``).
STANDARD_MAX_LENGTH = _DEFAULT_MAX_LENGTH

#: The chunk fields of a configuration whose rows are never chunked. There
#: ``chunk_size`` and ``chunk_overlap`` describe nothing, but they are identity
#: fields, so they still need a value. These are the column defaults, so an
#: unchunked recipe hashes the same whether a producer states them or the
#: listener resolves them.
UNCHUNKED: dict[str, Any] = {"use_chunking": False, "chunk_size": 512, "chunk_overlap": 0}


def _what_an_omission_means() -> dict[str, Any]:
    """The value the row ends up holding for each identity field a caller omits.

    Read off the columns rather than restated, so it cannot drift from the
    defaults the INSERT would otherwise apply. ``max_length`` has no column
    default by design and keeps its documented meaning. ``model_name`` and
    ``layer_indices`` have no default at all: a recipe without them is refused
    by the NOT NULL constraint, which is the right answer.
    """
    meanings: dict[str, Any] = {"max_length": _DEFAULT_MAX_LENGTH}
    for field in IDENTITY_FIELDS:
        default = EmbeddingConfig.__table__.c[field].default
        if default is not None and default.is_scalar:
            meanings[field] = default.arg
    return meanings


#: Resolved once, at import, from the table definition.
OMISSION_MEANS: dict[str, Any] = _what_an_omission_means()


def _was_not_set(target: EmbeddingConfig, field: str) -> bool:
    """Whether ``field`` was never assigned, as opposed to assigned ``None``.

    ``None`` cannot answer this on its own, and that is exactly how the
    defect got in: a column default treats "absent" and "explicitly null" as
    the same thing, and for an identity field they are opposite statements.
    """
    from sqlalchemy import inspect as sa_inspect

    history = sa_inspect(target).attrs[field].history
    return not history.added and not history.unchanged


@event.listens_for(EmbeddingConfig, "before_insert")
def _derive_id_from_recipe(_mapper, _connection, target: EmbeddingConfig) -> None:
    """Give every new config the id its own recipe derives.

    ``embedding_identity`` was written so there would be "one derivation with
    callers, rather than one derivation per place that remembers to do it". It
    ended up with none: four call sites construct an ``EmbeddingConfig`` and all
    four took the column's ``uuid.uuid4`` default, which is how five of thirteen
    configs came to hold ids no second machine could reproduce.

    A listener rather than four calls, because the four were the problem. The id
    is what lets two machines build the same recipe and land on the same row
    without talking to each other, and that property cannot depend on each new
    call site remembering it exists.

    An explicitly supplied id is honoured, so a migration or a repair script can
    still place a row deliberately.

    IT ALSO RESOLVES EVERY OMITTED IDENTITY FIELD, AND THAT IS NOT A SIDE
    ERRAND. A column default is applied at INSERT, i.e. AFTER this listener
    has hashed the recipe, so an identity field a caller leaves out is hashed
    as None and stored as its default. The id then describes a recipe the row
    does not hold, which is the one property this derivation exists to
    provide.

    It was first fixed for ``max_length`` alone. Migration ``b4e82f17c9a3``
    made NULL mean "no truncation", and the first configuration created that
    way got an id derived from NULL and a row holding 1022. The same trap
    stayed open for the other defaulted fields. Measured 2026-11-04 on the
    live registry: three configs were minted with ``chunk_size``,
    ``chunk_overlap`` and ``embedding_scale`` hashed as None and stored as
    512, 0 and 1.0. Their producers, ``encode_residue_vocabulary`` (22166300)
    and ``apply_learned_encoder`` (76792dc2, 9d72dc44), left the three out.

    Resolved here, before the hash, for every identity field at once, by
    asking whether the attribute was SET rather than whether it is None. The
    two are different and a column default cannot tell them apart. An omitted
    field means what its column default means, so the id describes what the
    INSERT stores. An omitted ``max_length`` still means 1022, so every id
    minted so far stays valid. An explicit NULL survives.

    The producers now state their recipes in full, because a recipe is a
    decision and an omission hides it. This is the floor under any caller
    that still leaves a field out: such a caller gets the default it would
    have stored anyway, and an id that says so.
    """
    for field, meaning in OMISSION_MEANS.items():
        if _was_not_set(target, field):
            setattr(target, field, meaning)
    if target.id is None:
        target.id = derive_embedding_config_id(target)
