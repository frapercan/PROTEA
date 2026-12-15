"""The knowledge presence set and its snapshots

Two tables (ADR-D74). ``knowledge_presence_set`` declares one knowledge presence store
the cluster built and ``load_knowledge_presence`` loaded: the mark and the loaded photo of
the mark, the store's folder by URI with the digest of its content files, its manifest by
URI and sha256, the build id, the rules it declares (the presence key, the alias table by
its sha256, the member rule), the counts, the sha256 of every builder file, the cluster
job, the loader's revision and the builder's, the platform job and ADR-D58's two
descriptors. ``knowledge_presence_snapshot`` holds one row per snapshot of a store, the
intermediate ones included: no annotation row and no ontology is loaded for them
(decision 8 of the knowledge-state data model), so a snapshot names its GAF, photo, obo
file and UniProt archive by sha256, and only a snapshot that is one of the loaded photos
names its cut photo.

The upgrade creates the two tables and reads or writes no row. The downgrade refuses
while a set is stored, since the world model's readers resolve a store through its row;
otherwise it drops both tables.

Revision ID: 9c3ef359ca60
Revises: 6765c9d7fdef
Create Date: 2026-12-15 02:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "9c3ef359ca60"
down_revision: str | Sequence[str] | None = "6765c9d7fdef"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The model's checks, by the same text; a test compares them.
SHORT_NAME_CHECK = "short_name ~ '^[a-z0-9][a-z0-9-]*$' AND length(short_name) <= 77"
DESCRIPTIONS_CHECK = "length(description) > 0"
SET_DIGESTS_CHECK = (
    "length(store_sha256) = 64 AND length(manifest_sha256) = 64 "
    "AND length(alias_sha256) = 64 AND length(build_id) = 64"
)
SET_RULES_CHECK = (
    "key_rule IN ('accession_term_code_negation_assigner_electronic_kind') "
    "AND member_rule IN ('truth_only')"
)
SET_COUNTS_CHECK = (
    "mark_release > 0 AND snapshots > 0 AND snapshots <= 128 "
    "AND presence_keys >= 0 AND member_runs >= 0"
)
SNAPSHOT_KINDS_CHECK = (
    "kind IN ('photo', 'lattice', 'series') AND member_kind IN ('full', 'truth_only')"
)
SNAPSHOT_DIGESTS_CHECK = (
    "length(gaf_sha256) = 64 AND length(photo_manifest_sha256) = 64 "
    "AND length(obo_sha256) = 64 AND length(uniprot_archive_sha256) = 64 "
    "AND (secondaries_sha256 IS NULL OR length(secondaries_sha256) = 64) "
    "AND (protein_existence_sha256 IS NULL OR length(protein_existence_sha256) = 64)"
)
SNAPSHOT_COUNTS_CHECK = (
    "ordinal >= 0 AND ordinal < 128 AND release > 0 "
    "AND uniprot_gap_days >= 0 AND go_gap_days >= 0 "
    "AND go_release <= goa_date AND uniprot_published <= goa_date "
    "AND go_gap_days = goa_date - go_release AND uniprot_gap_days = goa_date - uniprot_published "
    "AND photo_rows >= 0 AND presence_keys >= 0"
)
SNAPSHOT_PHOTO_CHECK = "(kind = 'photo') = (cut_photo_id IS NOT NULL)"


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "knowledge_presence_set",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("mark_release", sa.Integer(), nullable=False),
        sa.Column(
            "mark_cut_photo_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("cut_photo.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("store_uri", sa.String(length=512), nullable=False),
        sa.Column("store_sha256", sa.String(length=64), nullable=False),
        sa.Column("manifest", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("manifest_uri", sa.String(length=512), nullable=False),
        sa.Column("manifest_sha256", sa.String(length=64), nullable=False, unique=True),
        sa.Column("build_id", sa.String(length=64), nullable=False),
        sa.Column("key_rule", sa.String(length=64), nullable=False),
        sa.Column("alias_sha256", sa.String(length=64), nullable=False),
        sa.Column("member_rule", sa.String(length=16), nullable=False),
        sa.Column("snapshots", sa.SmallInteger(), nullable=False),
        sa.Column("presence_keys", sa.BigInteger(), nullable=False),
        sa.Column("member_runs", sa.BigInteger(), nullable=False),
        sa.Column("short_name", sa.String(length=77), nullable=False, unique=True),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("code_revision", sa.String(length=64), nullable=True),
        sa.Column("builder_revision", sa.String(length=64), nullable=False),
        sa.Column("builder_files_sha256", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("builder_job_id", sa.String(length=64), nullable=True),
        sa.Column(
            "job_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("job.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(SHORT_NAME_CHECK, name="ck_knowledge_presence_set_short_name"),
        sa.CheckConstraint(DESCRIPTIONS_CHECK, name="ck_knowledge_presence_set_descriptions"),
        sa.CheckConstraint(SET_DIGESTS_CHECK, name="ck_knowledge_presence_set_digests"),
        sa.CheckConstraint(SET_RULES_CHECK, name="ck_knowledge_presence_set_rules"),
        sa.CheckConstraint(SET_COUNTS_CHECK, name="ck_knowledge_presence_set_counts"),
    )
    op.create_index(
        "ix_knowledge_presence_set_mark_cut_photo_id",
        "knowledge_presence_set",
        ["mark_cut_photo_id"],
    )
    op.create_index(
        "ix_knowledge_presence_set_store_sha256", "knowledge_presence_set", ["store_sha256"]
    )
    op.create_table(
        "knowledge_presence_snapshot",
        sa.Column(
            "set_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("knowledge_presence_set.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("ordinal", sa.SmallInteger(), primary_key=True),
        sa.Column("release", sa.Integer(), nullable=False),
        sa.Column("goa_date", sa.Date(), nullable=False),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("member_kind", sa.String(length=16), nullable=False),
        sa.Column("gaf_url", sa.String(length=512), nullable=False),
        sa.Column("gaf_sha256", sa.String(length=64), nullable=False),
        sa.Column("photo_manifest_sha256", sa.String(length=64), nullable=False),
        sa.Column("go_release", sa.Date(), nullable=False),
        sa.Column("obo_sha256", sa.String(length=64), nullable=False),
        sa.Column("uniprot_release", sa.String(length=16), nullable=False),
        sa.Column("uniprot_published", sa.Date(), nullable=False),
        sa.Column("uniprot_archive_sha256", sa.String(length=64), nullable=False),
        sa.Column("uniprot_gap_days", sa.Integer(), nullable=False),
        sa.Column("go_gap_days", sa.Integer(), nullable=False),
        sa.Column("secondaries_sha256", sa.String(length=64), nullable=True),
        sa.Column("protein_existence_sha256", sa.String(length=64), nullable=True),
        sa.Column("photo_rows", sa.BigInteger(), nullable=False),
        sa.Column("presence_keys", sa.BigInteger(), nullable=False),
        sa.Column(
            "cut_photo_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("cut_photo.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.UniqueConstraint("set_id", "release", name="uq_knowledge_presence_snapshot_release"),
        sa.CheckConstraint(SNAPSHOT_KINDS_CHECK, name="ck_knowledge_presence_snapshot_kinds"),
        sa.CheckConstraint(SNAPSHOT_DIGESTS_CHECK, name="ck_knowledge_presence_snapshot_digests"),
        sa.CheckConstraint(SNAPSHOT_COUNTS_CHECK, name="ck_knowledge_presence_snapshot_counts"),
        sa.CheckConstraint(SNAPSHOT_PHOTO_CHECK, name="ck_knowledge_presence_snapshot_photo"),
    )


def downgrade() -> None:
    """Downgrade schema."""
    bind = op.get_bind()
    stored = bind.execute(sa.text("select count(*) from knowledge_presence_set")).scalar_one()
    if stored:
        raise RuntimeError(
            f"{stored} knowledge presence stores are declared, and the world model's readers "
            "resolve each store through its row. Remove them first."
        )
    op.drop_table("knowledge_presence_snapshot")
    op.drop_index("ix_knowledge_presence_set_store_sha256", table_name="knowledge_presence_set")
    op.drop_index(
        "ix_knowledge_presence_set_mark_cut_photo_id", table_name="knowledge_presence_set"
    )
    op.drop_table("knowledge_presence_set")
