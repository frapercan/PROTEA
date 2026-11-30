from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar

from sqlalchemy import DateTime, ForeignKey, Index, String, Text, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from protea.infrastructure.orm.base import Base

if TYPE_CHECKING:
    from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
    from protea.infrastructure.orm.models.annotation.protein_go_annotation import (
        ProteinGOAnnotation,
    )
    from protea.infrastructure.orm.models.job import Job


class AnnotationSet(Base):
    """A versioned batch of GO annotations from a single source.

    Each load operation (QuickGO download, GOA GAF ingest, CAFA dataset) creates
    one ``AnnotationSet`` row. This allows multiple temporal snapshots of the
    same source to coexist and be queried independently.

    ``ontology_snapshot_id`` pins the exact GO ontology release used to
    interpret the annotations in this set. ``job_id`` links back to the PROTEA
    job that created it, providing full audit trail.

    Its ``source`` is ``goa`` or ``quickgo``.
    """

    __tablename__ = "annotation_set"
    implements_concepts: ClassVar[tuple[str, ...]] = ("annotation_set",)
    __table_args__ = (
        # T3.5: list endpoints order by ``created_at DESC``.
        Index("ix_annotation_set_created_at", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    source: Mapped[str] = mapped_column(String, nullable=False, index=True)
    source_version: Mapped[str | None] = mapped_column(String, nullable=True)
    ontology_snapshot_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ontology_snapshot.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("job.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    # Upstream publication date (e.g. EBI FTP timestamp for GOA releases).
    # Populated by the ``refresh_goa_release_dates`` operation so the
    # evaluation-page timeline can place each release at its true date
    # instead of the local ``created_at``.
    source_published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    meta: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    #: What the row IS, in a sentence its writer derives (ADR-D58's long
    #: descriptor); NULL on rows written before the column, which read as
    #: "nothing says", never as a default.
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    #: The code that wrote the row (``protea.core.code_revision``); NULL on
    #: rows written before the column.
    code_revision: Mapped[str | None] = mapped_column(String(64), nullable=True)

    ontology_snapshot: Mapped[OntologySnapshot] = relationship(
        "OntologySnapshot", back_populates="annotation_sets"
    )
    job: Mapped[Job | None] = relationship("Job")
    annotations: Mapped[list[ProteinGOAnnotation]] = relationship(
        "ProteinGOAnnotation", back_populates="annotation_set", cascade="all, delete-orphan"
    )
