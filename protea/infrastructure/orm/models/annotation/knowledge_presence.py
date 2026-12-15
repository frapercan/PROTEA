"""The knowledge presence store as a declared set (ADR-D74).

``knowledge_presence_set`` is one row per store the cluster built
(:mod:`protea.core.knowledge_presence`) and the platform loaded: the mark and the loaded
photo of the mark, the store's folder in the artifact store by URI with the digest of its
content files, its manifest by URI and sha256 (the folder's name), the build id it is keyed
by, the rules it declares (the presence key, the alias table by its sha256, the member rule
history and transitions read), the counts, the sha256 of every builder file (which the
loader compared with the deployed revision's, invariant 28), the cluster job, the loader's
revision and the builder's, the platform job, and ADR-D58's two descriptors.

``knowledge_presence_snapshot`` is one row per snapshot of a store, the intermediate ones
included (decision 8 of the knowledge-state data model): its ordinal (the bit of the
presence words), its GOA release and date, its kind in the store, the member kind of its
photo, its GAF by URL and sha256, the photo it was built from by the sha256 of its
manifest, its paired GO release and obo file, its paired UniProt release and archive, the
two pairing gaps in days, its secondary-accession and protein-existence files when the
series wrapper wrote them, and the rows and keys it holds. A snapshot of a store of format 2
also names its photo companion and any-row record by sha256 and, when its store is linked
to the ontology history and protein facts stores (ADR-D75), its go.obo by sha256 and its
ordinals in both. A snapshot of kind ``photo`` is
one of the loaded photos and names it (``cut_photo_id``); every other snapshot names none:
no annotation row and no ontology is loaded for an intermediate snapshot, whose obo file is
named by its sha256 only.

Both are written only by ``load_knowledge_presence``, append-only: a store is never
rewritten, and a rebuild is another store.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any, ClassVar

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
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from protea.core.contracts.short_name import SHORT_NAME_CHECK, SHORT_NAME_MAX
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import DESCRIPTIONS_CHECK

#: The presence key a store's format holds (decision 4): accession, GO id as written,
#: evidence code, ``NOT``, assigner after the declared alias table, electronic kind.
KEY_RULES: tuple[str, ...] = ("accession_term_code_negation_assigner_electronic_kind",)
#: The member rule history and transitions read at every snapshot (invariant 25).
MEMBER_RULES: tuple[str, ...] = ("truth_only",)
#: What a snapshot is in its store, and the kinds of photo it was built from.
SNAPSHOT_KINDS: tuple[str, ...] = ("photo", "lattice", "series")
MEMBER_KINDS: tuple[str, ...] = ("full", "truth_only")
#: Two 64-bit presence words hold this many snapshots.
MAX_SNAPSHOTS = 128


def _one_of(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


SET_DIGESTS_CHECK = (
    "length(store_sha256) = 64 AND length(manifest_sha256) = 64 "
    "AND length(alias_sha256) = 64 AND length(build_id) = 64"
)
SET_RULES_CHECK = f"{_one_of('key_rule', KEY_RULES)} AND {_one_of('member_rule', MEMBER_RULES)}"
SET_COUNTS_CHECK = (
    f"mark_release > 0 AND snapshots > 0 AND snapshots <= {MAX_SNAPSHOTS} "
    "AND presence_keys >= 0 AND member_runs >= 0"
)
SNAPSHOT_KINDS_CHECK = (
    f"{_one_of('kind', SNAPSHOT_KINDS)} AND {_one_of('member_kind', MEMBER_KINDS)}"
)
SNAPSHOT_DIGESTS_CHECK = (
    "length(gaf_sha256) = 64 AND length(photo_manifest_sha256) = 64 "
    "AND length(obo_sha256) = 64 AND length(uniprot_archive_sha256) = 64 "
    "AND (secondaries_sha256 IS NULL OR length(secondaries_sha256) = 64) "
    "AND (protein_existence_sha256 IS NULL OR length(protein_existence_sha256) = 64)"
)
#: Nothing after the snapshot: its paired GO and UniProt releases are not later than it,
#: and each gap is the days from the paired release to the snapshot's GOA date.
SNAPSHOT_COUNTS_CHECK = (
    f"ordinal >= 0 AND ordinal < {MAX_SNAPSHOTS} AND release > 0 "
    "AND uniprot_gap_days >= 0 AND go_gap_days >= 0 "
    "AND go_release <= goa_date AND uniprot_published <= goa_date "
    "AND go_gap_days = goa_date - go_release AND uniprot_gap_days = goa_date - uniprot_published "
    "AND photo_rows >= 0 AND presence_keys >= 0"
)
#: A loaded photo, and only a loaded photo, names its cut photo (decision 8).
SNAPSHOT_PHOTO_CHECK = "(kind = 'photo') = (cut_photo_id IS NOT NULL)"
#: The store formats: 1 the keys alone, 2 the keys and their side tables, read from each
#: snapshot's photo companion and any-row record, which a snapshot of format 2 names.
FORMATS: tuple[int, ...] = (1, 2)
SNAPSHOT_SIDES_CHECK = (
    "format IN (1, 2) "
    "AND (format = 2) = (companion_sha256 IS NOT NULL) "
    "AND (format = 2) = (gaf_presence_sha256 IS NOT NULL) "
    "AND (companion_sha256 IS NULL OR length(companion_sha256) = 64) "
    "AND (gaf_presence_sha256 IS NULL OR length(gaf_presence_sha256) = 64)"
)
#: A snapshot of a store linked to the ontology history and protein facts stores names its
#: GO release's go.obo and its ordinals in both, all three or none, in a store of format 2.
SNAPSHOT_HISTORY_CHECK = (
    "(go_ordinal IS NULL) = (go_obo_sha256 IS NULL) "
    "AND (go_ordinal IS NULL) = (uniprot_ordinal IS NULL) "
    "AND (go_ordinal IS NULL OR format = 2) "
    "AND (go_obo_sha256 IS NULL OR length(go_obo_sha256) = 64) "
    f"AND (go_ordinal IS NULL OR (go_ordinal >= 0 AND go_ordinal < {MAX_SNAPSHOTS} "
    f"AND uniprot_ordinal >= 0 AND uniprot_ordinal < {MAX_SNAPSHOTS}))"
)
#: A store links both history stores or neither.
SET_HISTORY_CHECK = "(ontology_history_set_id IS NULL) = (protein_facts_set_id IS NULL)"


class KnowledgePresenceSet(Base):
    """One knowledge presence store, as its verified manifest declared it."""

    __tablename__ = "knowledge_presence_set"
    implements_concepts: ClassVar[tuple[str, ...]] = ("knowledge_presence_store",)
    __table_args__ = (
        CheckConstraint(SHORT_NAME_CHECK, name="ck_knowledge_presence_set_short_name"),
        CheckConstraint(DESCRIPTIONS_CHECK, name="ck_knowledge_presence_set_descriptions"),
        CheckConstraint(SET_DIGESTS_CHECK, name="ck_knowledge_presence_set_digests"),
        CheckConstraint(SET_RULES_CHECK, name="ck_knowledge_presence_set_rules"),
        CheckConstraint(SET_COUNTS_CHECK, name="ck_knowledge_presence_set_counts"),
        CheckConstraint(SET_HISTORY_CHECK, name="ck_knowledge_presence_set_history"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    #: The mark: the instance's cut, the store's last snapshot, one of the loaded photos.
    mark_release: Mapped[int] = mapped_column(Integer, nullable=False)
    mark_cut_photo_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("cut_photo.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    #: The store's folder in the artifact store, ``knowledge-presence/<mark>/<manifest
    #: sha256>/``, and the sha256 of its content files' record (the manifest's ``files``
    #: in canonical form), which two builds of the same inputs share.
    store_uri: Mapped[str] = mapped_column(String(512), nullable=False)
    store_sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    manifest_uri: Mapped[str] = mapped_column(String(512), nullable=False)
    #: The folder's name: a store is loaded once.
    manifest_sha256: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    #: The sha256 of the sources' sha256s, the parameters and the builder's revision.
    build_id: Mapped[str] = mapped_column(String(64), nullable=False)
    key_rule: Mapped[str] = mapped_column(String(64), nullable=False)
    #: The sha256 of the alias table as the manifest records it, in canonical form.
    alias_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    member_rule: Mapped[str] = mapped_column(String(16), nullable=False)
    snapshots: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    presence_keys: Mapped[int] = mapped_column(BigInteger, nullable=False)
    member_runs: Mapped[int] = mapped_column(BigInteger, nullable=False)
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
    #: The ontology history and protein facts stores the snapshots' ordinals point into
    #: (ADR-D75), declared before this store; NULL for a store that names neither.
    ontology_history_set_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ontology_history_set.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    protein_facts_set_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("protein_facts_set.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )


class KnowledgePresenceSnapshot(Base):
    """One snapshot of one store: a GOA release, its photo and its paired sources."""

    __tablename__ = "knowledge_presence_snapshot"
    implements_concepts: ClassVar[tuple[str, ...]] = ("knowledge_snapshot",)
    __table_args__ = (
        UniqueConstraint("set_id", "release", name="uq_knowledge_presence_snapshot_release"),
        CheckConstraint(SNAPSHOT_KINDS_CHECK, name="ck_knowledge_presence_snapshot_kinds"),
        CheckConstraint(SNAPSHOT_DIGESTS_CHECK, name="ck_knowledge_presence_snapshot_digests"),
        CheckConstraint(SNAPSHOT_COUNTS_CHECK, name="ck_knowledge_presence_snapshot_counts"),
        CheckConstraint(SNAPSHOT_PHOTO_CHECK, name="ck_knowledge_presence_snapshot_photo"),
        CheckConstraint(SNAPSHOT_SIDES_CHECK, name="ck_knowledge_presence_snapshot_sides"),
        CheckConstraint(SNAPSHOT_HISTORY_CHECK, name="ck_knowledge_presence_snapshot_history"),
    )

    set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("knowledge_presence_set.id", ondelete="CASCADE"),
        primary_key=True,
    )
    #: The snapshot's bit in the presence words: snapshots in GOA date order.
    ordinal: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    release: Mapped[int] = mapped_column(Integer, nullable=False)
    goa_date: Mapped[date] = mapped_column(Date, nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    member_kind: Mapped[str] = mapped_column(String(16), nullable=False)
    gaf_url: Mapped[str] = mapped_column(String(512), nullable=False)
    gaf_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    photo_manifest_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    go_release: Mapped[date] = mapped_column(Date, nullable=False)
    obo_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    uniprot_release: Mapped[str] = mapped_column(String(16), nullable=False)
    uniprot_published: Mapped[date] = mapped_column(Date, nullable=False)
    uniprot_archive_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    #: Days from the paired UniProt release's publication, and from the paired GO
    #: release, to the snapshot's GOA date: parity covariates (invariant 24).
    uniprot_gap_days: Mapped[int] = mapped_column(Integer, nullable=False)
    go_gap_days: Mapped[int] = mapped_column(Integer, nullable=False)
    #: NULL when the snapshot's merges are unknown (decision 5's declared fallback).
    secondaries_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    protein_existence_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    #: The photo's rows and the distinct keys they make at this snapshot.
    photo_rows: Mapped[int] = mapped_column(BigInteger, nullable=False)
    presence_keys: Mapped[int] = mapped_column(BigInteger, nullable=False)
    #: The loaded photo a snapshot of kind ``photo`` is; NULL for every other kind.
    cut_photo_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("cut_photo.id", ondelete="RESTRICT"), nullable=True
    )
    #: The store's format; a snapshot of format 2 names the sha256 of its photo companion's
    #: manifest and of the any-row record its side tables were read from.
    format: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default=text("1"))
    companion_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    gaf_presence_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    #: The go.obo of its paired GO release (``obo_sha256`` is the truth view's file, go-basic
    #: where the folder holds one), and its ordinals in the ontology history store (the GO
    #: axis) and the protein facts store (the UniProt axis) its set names.
    go_obo_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    go_ordinal: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    uniprot_ordinal: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
