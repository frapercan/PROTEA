from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, ClassVar

from sqlalchemy import DateTime, Index, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from protea.infrastructure.orm.base import Base

if TYPE_CHECKING:
    from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
    from protea.infrastructure.orm.models.annotation.go_term import GOTerm


class OntologySnapshot(Base):
    """One row per loaded go.obo file.

    ``obo_version`` is extracted from the ``data-version:`` header of the OBO
    file (e.g. ``releases/2024-01-17``). ``obo_url`` is the URL from which the
    file was downloaded, providing full provenance.  Multiple ``AnnotationSet``
    rows can reference the same snapshot when they were built against the same
    ontology release.

    ``obo_uri`` and ``obo_sha256`` archive the RAW OBO bytes in the artifact
    store (ADR-D47). Without them the only record of the ontology behind a score
    is ``obo_url``, a link to a third party that ``evaluate_prediction_set``
    re-fetches on every run: if the upstream file changes or disappears, past
    scores stop being reproducible and nothing says so. Both are nullable
    because the ten snapshots loaded before that ADR predate archival; the
    ``archive_ontology_snapshot`` operation backfills them and gates the fetched
    bytes against the term set already in the database.

    ``ia_url`` optionally points to the Information Accretion (IA) TSV file
    associated with this ontology release.  IA files are published alongside
    each CAFA benchmark (e.g. ``IA_cafa6.tsv``) and contain per-term
    information-content weights that make cafaeval penalise predictions of
    common, easy-to-predict terms less than rare, specific ones.  When present,
    ``evaluate_prediction_set`` downloads and passes this file to cafaeval
    automatically — no manual path is required in the job payload.  Set a new
    ``ia_url`` on each future snapshot (CAFA7, etc.) to keep evaluations
    comparable across benchmark generations.

    One row per loaded OBO file release, versioned by ``obo_version`` (unique constraint).
    Idempotent load: if a snapshot already exists with its relationships, it is skipped.
    If relationships are missing they are backfilled automatically.
    """

    __tablename__ = "ontology_snapshot"
    implements_concepts: ClassVar[tuple[str, ...]] = ("ontology_snapshot",)
    __table_args__ = (
        # T3.5: ``latest snapshot`` lookups order by ``loaded_at DESC``.
        Index("ix_ontology_snapshot_loaded_at", "loaded_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    obo_url: Mapped[str] = mapped_column(String, nullable=False)
    obo_version: Mapped[str] = mapped_column(String, nullable=False, unique=True, index=True)
    obo_uri: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
        comment=(
            "Artifact-store URI of the archived raw OBO (gzipped). NULL means "
            "the ontology behind this snapshot exists only as an upstream URL."
        ),
    )
    obo_sha256: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        comment="sha256 of the UNCOMPRESSED OBO bytes archived at obo_uri.",
    )
    ia_url: Mapped[str | None] = mapped_column(
        String,
        nullable=True,
        comment=(
            "URL of the Information Accretion TSV for this ontology release "
            "(two columns: go_id, ia_value). Used by evaluate_prediction_set to "
            "weight GO terms by information content. NULL means uniform IC=1."
        ),
    )
    loaded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    go_terms: Mapped[list[GOTerm]] = relationship(
        "GOTerm", back_populates="ontology_snapshot", cascade="all, delete-orphan"
    )
    annotation_sets: Mapped[list[AnnotationSet]] = relationship(
        "AnnotationSet", back_populates="ontology_snapshot"
    )
