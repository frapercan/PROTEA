from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar

from pgvector.sqlalchemy import HALFVEC
from sqlalchemy import BigInteger, DateTime, ForeignKey, Integer, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from protea.infrastructure.orm.base import Base

if TYPE_CHECKING:
    from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
    from protea.infrastructure.orm.models.sequence.sequence import Sequence


class SequenceEmbedding(Base):
    """Stores a computed embedding for a sequence under a specific EmbeddingConfig.

    One row per (sequence, config, chunk_start). When chunking is disabled
    ``chunk_index_s=0`` and ``chunk_index_e=None`` (NULL in the DB), meaning
    the embedding covers the full sequence.  When chunking is enabled, each
    chunk produces a separate row identified by its start/end residue indices.

    Proteins sharing the same amino-acid sequence share one set of embedding
    rows per config (deduplicated at the ``Sequence`` level).

    Full traceability: ``embedding_config`` records the exact model,
    transformer layers, aggregation strategy, pooling, normalisation, and
    chunking parameters used.

    Stores a pgvector VECTOR for one (sequence, config, chunk) triple.
    When chunking is disabled: ``chunk_index_s=0``, ``chunk_index_e=NULL``.
    When chunking is enabled: each chunk is a separate row with its own start/end indices.

    ``chunk_index_s`` and ``chunk_index_e`` are **amino-acid positions** on
    every backend. The embedding operation strips all special tokens
    (CLS/BOS/EOS and ProstT5's ``<AA2fold>`` prefix) from the residue tensor
    before chunking, so ``chunk_index_s=0`` always refers to the first amino
    acid and ``chunk_index_e`` equals the amino-acid length for the final
    chunk of a full-length sequence. This convention was unified on
    2026-04-10; embeddings computed before that date used backend-specific
    slicing and must be recomputed to be directly comparable.

    .. note::
       KNN search is **never** performed at the DB layer. Embeddings are loaded into
       numpy arrays and searched via ``protea.core.knn_search`` using numpy or FAISS.
    """

    __tablename__ = "sequence_embedding"
    implements_concepts: ClassVar[tuple[str, ...]] = ("embedding_configuration",)
    __table_args__ = (
        UniqueConstraint(
            "sequence_id",
            "embedding_config_id",
            "chunk_index_s",
            name="uq_seq_embedding_seq_config_chunk",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    sequence_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("sequence.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    embedding_config_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("embedding_config.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    # chunk_index_s: start residue index (0-based, inclusive).
    # 0 when chunking is disabled (single embedding per sequence).
    chunk_index_s: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    # chunk_index_e: end residue index (exclusive).
    # NULL when chunking is disabled (covers the full sequence).
    chunk_index_e: Mapped[int | None] = mapped_column(Integer, nullable=True)
    embedding: Mapped[Any] = mapped_column(HALFVEC, nullable=False)
    embedding_dim: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    #: The bank that wrote this row (ADR-D62), or NULL for a row the queue computed.
    #: Not indexed: a bank counts its own rows, and nothing reads a bank's rows by it.
    embedding_bank_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("embedding_bank.id", ondelete="RESTRICT"),
        nullable=True,
    )

    sequence: Mapped[Sequence] = relationship("Sequence")
    embedding_config: Mapped[EmbeddingConfig] = relationship("EmbeddingConfig")
