"""The ontology history, protein facts and observation stores as declared sets (ADR-D75).

The cluster builds three stores beside the knowledge presence store, each a file stage
named by its manifest's sha256 (ADR-D60): the history of the ontology and of GO's
mappings per paired GO release (:mod:`protea.core.ontology_history`,
``ontology-history/<mark>/<manifest sha256>/``), the protein facts of every paired
UniProt release (:mod:`protea.core.protein_facts`, ``protein-facts/<mark>/<manifest
sha256>/``) and the attribution of the knowledge transitions to the instrument that
observed them (``observation/<mark>/<manifest sha256>/``, built by the observation model).
None of them is loaded into the database row by row: what the platform holds is the
declaration, one row per store, written only by its loader, append-only.

Each row meets the four criteria of ``scripts/check_sets.py`` (DESIGN 8.3):

- **declared**: a foreign key to the loaded photo of the store's mark (``cut_photo``), and
  for an observation store the presence store it attributes and the ontology history store
  its graph-only causes read;
- **described**: ADR-D58's short and long descriptors, derived from the manifest;
- **verifiable**: the store's folder by URI with the digest of its content files' record,
  and its manifest by URI and sha256, the folder's name; every declared table the store
  copies is a file whose sha256 its manifest records (``declared_tables_sha256``);
- **produced by**: the platform job and the loader's code revision, and the builder's
  revision, files (the sha256 of each, which the loader compared with the deployed
  revision's, invariant 28) and cluster job.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Integer,
    SmallInteger,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from protea.core.contracts.short_name import SHORT_NAME_CHECK, SHORT_NAME_MAX
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import DESCRIPTIONS_CHECK

#: The GO releases an ontology history store holds: two 64-bit presence words.
MAX_GO_RELEASES = 128
#: The digests every declared store carries: its content and its manifest.
STORE_DIGESTS_CHECK = "length(store_sha256) = 64 AND length(manifest_sha256) = 64"
ONTOLOGY_HISTORY_COUNTS_CHECK = (
    f"mark_release > 0 AND format > 0 AND store_bytes > 0 AND go_releases > 0 AND go_releases <= {MAX_GO_RELEASES} "
    "AND first_go_release <= last_go_release AND ontology_facts >= 0 "
    "AND ontology_events >= 0 AND mapping_facts >= 0"
)
PROTEIN_FACTS_DIGESTS_CHECK = f"{STORE_DIGESTS_CHECK} AND length(build_id) = 64"
PROTEIN_FACTS_COUNTS_CHECK = (
    "mark_release > 0 AND format > 0 AND store_bytes > 0 AND uniprot_releases > 0 AND snapshots > 0 "
    "AND snapshots <= 128 AND protein_facts >= 0 AND facts_seen_through_gaf >= 0"
)
OBSERVATION_COUNTS_CHECK = "mark_release > 0 AND format > 0 AND store_bytes > 0"


def _checks(table: str, digests: str, counts: str) -> tuple[CheckConstraint, ...]:
    """The four checks of a declared store's row, named after its table."""
    return (
        CheckConstraint(SHORT_NAME_CHECK, name=f"ck_{table}_short_name"),
        CheckConstraint(DESCRIPTIONS_CHECK, name=f"ck_{table}_descriptions"),
        CheckConstraint(digests, name=f"ck_{table}_digests"),
        CheckConstraint(counts, name=f"ck_{table}_counts"),
    )


class DeclaredStoreColumns:
    """The columns every declared store's row has, in this order."""

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    #: The mark: the instance's cut, the store's last snapshot, one of the loaded photos.
    mark_release: Mapped[int] = mapped_column(Integer, nullable=False)
    mark_cut_photo_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("cut_photo.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    #: The store's folder in the artifact store and the sha256 of its content files' record
    #: (the manifest's ``files`` in canonical form), which two builds of the same inputs share.
    store_uri: Mapped[str] = mapped_column(String(512), nullable=False)
    store_sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    manifest_uri: Mapped[str] = mapped_column(String(512), nullable=False)
    #: The folder's name: a store is loaded once.
    manifest_sha256: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    #: The store's format, as its manifest records it, and the bytes of its files (the
    #: manifest included), which a reader's disk check counts before it fetches a copy.
    format: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    store_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    #: ADR-D58, derived by the loader from the manifest, never typed.
    short_name: Mapped[str] = mapped_column(String(SHORT_NAME_MAX), nullable=False, unique=True)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    #: The loader's revision; the builder's, its files and its job are the manifest's.
    code_revision: Mapped[str | None] = mapped_column(String(64), nullable=True)
    builder_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    builder_files_sha256: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False)
    builder_job_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("job.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class OntologyHistorySet(DeclaredStoreColumns, Base):
    """One ontology history store: the ontology and GO's mappings at every paired release."""

    __tablename__ = "ontology_history_set"
    __table_args__ = _checks(
        "ontology_history_set", STORE_DIGESTS_CHECK, ONTOLOGY_HISTORY_COUNTS_CHECK
    )

    #: The paired GO releases, by folder date, the first and the last.
    go_releases: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    first_go_release: Mapped[date] = mapped_column(Date, nullable=False)
    last_go_release: Mapped[date] = mapped_column(Date, nullable=False)
    #: The rows of its facts, events and published mapping facts.
    ontology_facts: Mapped[int] = mapped_column(BigInteger, nullable=False)
    ontology_events: Mapped[int] = mapped_column(BigInteger, nullable=False)
    mapping_facts: Mapped[int] = mapped_column(BigInteger, nullable=False)
    #: The declared tables the store copied, each a file of the folder, by its sha256.
    declared_tables_sha256: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False)


class ProteinFactsSet(DeclaredStoreColumns, Base):
    """One protein facts store: the Swiss-Prot facts of every paired UniProt release."""

    __tablename__ = "protein_facts_set"
    __table_args__ = _checks(
        "protein_facts_set", PROTEIN_FACTS_DIGESTS_CHECK, PROTEIN_FACTS_COUNTS_CHECK
    )

    #: The sha256 of the sources' sha256s, the parameters and the builder's revision.
    build_id: Mapped[str] = mapped_column(String(64), nullable=False)
    uniprot_releases: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    snapshots: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    #: The rows of its two facts files: Swiss-Prot's, and those seen through GAF rows.
    protein_facts: Mapped[int] = mapped_column(BigInteger, nullable=False)
    facts_seen_through_gaf: Mapped[int] = mapped_column(BigInteger, nullable=False)


class ObservationSet(DeclaredStoreColumns, Base):
    """One observation store: the knowledge transitions of a presence store, attributed."""

    __tablename__ = "observation_set"
    __table_args__ = _checks("observation_set", STORE_DIGESTS_CHECK, OBSERVATION_COUNTS_CHECK)

    #: The presence store whose transitions it attributes, and the ontology history store
    #: its graph-only causes and mapping events are read from.
    knowledge_presence_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("knowledge_presence_set.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    ontology_history_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ontology_history_set.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )


__all__ = [
    "MAX_GO_RELEASES",
    "OBSERVATION_COUNTS_CHECK",
    "ONTOLOGY_HISTORY_COUNTS_CHECK",
    "PROTEIN_FACTS_COUNTS_CHECK",
    "PROTEIN_FACTS_DIGESTS_CHECK",
    "STORE_DIGESTS_CHECK",
    "DeclaredStoreColumns",
    "ObservationSet",
    "OntologyHistorySet",
    "ProteinFactsSet",
]
