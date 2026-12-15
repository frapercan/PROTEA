"""The ontology history, protein facts and observation sets, and the presence store's links

ADR-D75. Three tables declare the stores the cluster builds beside the knowledge presence
store, one row per store, each meeting the four criteria of ``scripts/check_sets.py``: a
foreign key to the loaded photo of its mark, ADR-D58's descriptors, its folder and its
manifest by URI with their sha256, and the platform job with the loader's revision beside
the builder's revision, files and cluster job. ``ontology_history_set`` holds the GO
releases it pairs, its counts and the sha256 of every declared table it copied;
``protein_facts_set`` its build id, releases, snapshots and fact counts;
``observation_set`` the presence store it attributes and the ontology history store it
reads.

``knowledge_presence_set`` gains the two history stores its snapshots' ordinals point
into, both or neither. ``knowledge_presence_snapshot`` gains the store's format (1 for
every row stored before), the sha256 of a format-2 snapshot's photo companion and any-row
record, and the sha256 of its paired GO release's go.obo with its ordinals in the two
history stores, all three or none.

The upgrade creates and adds and writes no row beyond the format's server default. The
downgrade refuses while a row of the three tables is stored, or a presence snapshot of
format 2 (whose companion would be lost); otherwise it removes what the upgrade added.

Revision ID: fc9dbf3c9b3c
Revises: 9c3ef359ca60
Create Date: 2026-12-15 23:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "fc9dbf3c9b3c"
down_revision: str | Sequence[str] | None = "9c3ef359ca60"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The models' checks, by the same text; a test compares them.
SHORT_NAME_CHECK = "short_name ~ '^[a-z0-9][a-z0-9-]*$' AND length(short_name) <= 77"
DESCRIPTIONS_CHECK = "length(description) > 0"
STORE_DIGESTS_CHECK = "length(store_sha256) = 64 AND length(manifest_sha256) = 64"
ONTOLOGY_HISTORY_COUNTS_CHECK = (
    "mark_release > 0 AND format > 0 AND store_bytes > 0 AND go_releases > 0 "
    "AND go_releases <= 128 "
    "AND first_go_release <= last_go_release AND ontology_facts >= 0 "
    "AND ontology_events >= 0 AND mapping_facts >= 0"
)
PROTEIN_FACTS_DIGESTS_CHECK = f"{STORE_DIGESTS_CHECK} AND length(build_id) = 64"
PROTEIN_FACTS_COUNTS_CHECK = (
    "mark_release > 0 AND format > 0 AND store_bytes > 0 AND uniprot_releases > 0 AND snapshots > 0 "
    "AND snapshots <= 128 AND protein_facts >= 0 AND facts_seen_through_gaf >= 0"
)
OBSERVATION_COUNTS_CHECK = "mark_release > 0 AND format > 0 AND store_bytes > 0"
SET_HISTORY_CHECK = "(ontology_history_set_id IS NULL) = (protein_facts_set_id IS NULL)"
SNAPSHOT_SIDES_CHECK = (
    "format IN (1, 2) "
    "AND (format = 2) = (companion_sha256 IS NOT NULL) "
    "AND (format = 2) = (gaf_presence_sha256 IS NOT NULL) "
    "AND (companion_sha256 IS NULL OR length(companion_sha256) = 64) "
    "AND (gaf_presence_sha256 IS NULL OR length(gaf_presence_sha256) = 64)"
)
SNAPSHOT_HISTORY_CHECK = (
    "(go_ordinal IS NULL) = (go_obo_sha256 IS NULL) "
    "AND (go_ordinal IS NULL) = (uniprot_ordinal IS NULL) "
    "AND (go_ordinal IS NULL OR format = 2) "
    "AND (go_obo_sha256 IS NULL OR length(go_obo_sha256) = 64) "
    "AND (go_ordinal IS NULL OR (go_ordinal >= 0 AND go_ordinal < 128 "
    "AND uniprot_ordinal >= 0 AND uniprot_ordinal < 128))"
)
#: The three tables, in the order the upgrade creates them.
TABLES = ("ontology_history_set", "protein_facts_set", "observation_set")
#: The columns the upgrade adds to the presence store's two tables.
SET_COLUMNS = ("ontology_history_set_id", "protein_facts_set_id")
SNAPSHOT_COLUMNS = (
    "format",
    "companion_sha256",
    "gaf_presence_sha256",
    "go_obo_sha256",
    "go_ordinal",
    "uniprot_ordinal",
)


def _uuid_fk(name: str, target: str, ondelete: str, *, nullable: bool = False) -> sa.Column:
    return sa.Column(
        name,
        postgresql.UUID(as_uuid=True),
        sa.ForeignKey(f"{target}.id", ondelete=ondelete),
        nullable=nullable,
    )


def _store_columns() -> list[sa.Column]:
    """The columns every declared store's row has, in the models' order."""
    return [
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("mark_release", sa.Integer(), nullable=False),
        _uuid_fk("mark_cut_photo_id", "cut_photo", "RESTRICT"),
        sa.Column("store_uri", sa.String(length=512), nullable=False),
        sa.Column("store_sha256", sa.String(length=64), nullable=False),
        sa.Column("manifest", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("manifest_uri", sa.String(length=512), nullable=False),
        sa.Column("manifest_sha256", sa.String(length=64), nullable=False, unique=True),
        sa.Column("format", sa.SmallInteger(), nullable=False),
        sa.Column("store_bytes", sa.BigInteger(), nullable=False),
        sa.Column("short_name", sa.String(length=77), nullable=False, unique=True),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("code_revision", sa.String(length=64), nullable=True),
        sa.Column("builder_revision", sa.String(length=64), nullable=False),
        sa.Column("builder_files_sha256", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("builder_job_id", sa.String(length=64), nullable=True),
        _uuid_fk("job_id", "job", "SET NULL", nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    ]


def _checks(table: str, digests: str, counts: str) -> list[sa.CheckConstraint]:
    return [
        sa.CheckConstraint(SHORT_NAME_CHECK, name=f"ck_{table}_short_name"),
        sa.CheckConstraint(DESCRIPTIONS_CHECK, name=f"ck_{table}_descriptions"),
        sa.CheckConstraint(digests, name=f"ck_{table}_digests"),
        sa.CheckConstraint(counts, name=f"ck_{table}_counts"),
    ]


def _indexes(table: str, columns: Sequence[str]) -> None:
    for column in columns:
        op.create_index(f"ix_{table}_{column}", table, [column])


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "ontology_history_set",
        sa.Column("go_releases", sa.SmallInteger(), nullable=False),
        sa.Column("first_go_release", sa.Date(), nullable=False),
        sa.Column("last_go_release", sa.Date(), nullable=False),
        sa.Column("ontology_facts", sa.BigInteger(), nullable=False),
        sa.Column("ontology_events", sa.BigInteger(), nullable=False),
        sa.Column("mapping_facts", sa.BigInteger(), nullable=False),
        sa.Column(
            "declared_tables_sha256", postgresql.JSONB(astext_type=sa.Text()), nullable=False
        ),
        *_store_columns(),
        *_checks("ontology_history_set", STORE_DIGESTS_CHECK, ONTOLOGY_HISTORY_COUNTS_CHECK),
    )
    _indexes("ontology_history_set", ("mark_cut_photo_id", "store_sha256"))
    op.create_table(
        "protein_facts_set",
        sa.Column("build_id", sa.String(length=64), nullable=False),
        sa.Column("uniprot_releases", sa.SmallInteger(), nullable=False),
        sa.Column("snapshots", sa.SmallInteger(), nullable=False),
        sa.Column("protein_facts", sa.BigInteger(), nullable=False),
        sa.Column("facts_seen_through_gaf", sa.BigInteger(), nullable=False),
        *_store_columns(),
        *_checks("protein_facts_set", PROTEIN_FACTS_DIGESTS_CHECK, PROTEIN_FACTS_COUNTS_CHECK),
    )
    _indexes("protein_facts_set", ("mark_cut_photo_id", "store_sha256"))
    op.create_table(
        "observation_set",
        _uuid_fk("knowledge_presence_set_id", "knowledge_presence_set", "RESTRICT"),
        _uuid_fk("ontology_history_set_id", "ontology_history_set", "RESTRICT"),
        *_store_columns(),
        *_checks("observation_set", STORE_DIGESTS_CHECK, OBSERVATION_COUNTS_CHECK),
    )
    _indexes(
        "observation_set",
        (
            "knowledge_presence_set_id",
            "mark_cut_photo_id",
            "ontology_history_set_id",
            "store_sha256",
        ),
    )
    op.add_column(
        "knowledge_presence_set",
        _uuid_fk("ontology_history_set_id", "ontology_history_set", "RESTRICT", nullable=True),
    )
    op.add_column(
        "knowledge_presence_set",
        _uuid_fk("protein_facts_set_id", "protein_facts_set", "RESTRICT", nullable=True),
    )
    _indexes("knowledge_presence_set", SET_COLUMNS)
    op.create_check_constraint(
        "ck_knowledge_presence_set_history", "knowledge_presence_set", SET_HISTORY_CHECK
    )
    op.add_column(
        "knowledge_presence_snapshot",
        sa.Column("format", sa.SmallInteger(), nullable=False, server_default=sa.text("1")),
    )
    for name in ("companion_sha256", "gaf_presence_sha256", "go_obo_sha256"):
        op.add_column(
            "knowledge_presence_snapshot", sa.Column(name, sa.String(length=64), nullable=True)
        )
    for name in ("go_ordinal", "uniprot_ordinal"):
        op.add_column("knowledge_presence_snapshot", sa.Column(name, sa.SmallInteger()))
    op.create_check_constraint(
        "ck_knowledge_presence_snapshot_sides", "knowledge_presence_snapshot", SNAPSHOT_SIDES_CHECK
    )
    op.create_check_constraint(
        "ck_knowledge_presence_snapshot_history",
        "knowledge_presence_snapshot",
        SNAPSHOT_HISTORY_CHECK,
    )


def _count(bind: sa.engine.Connection, query: str) -> int:
    return int(bind.execute(sa.text(query)).scalar_one())


def downgrade() -> None:
    """Downgrade schema."""
    bind = op.get_bind()
    stored = {table: _count(bind, f"select count(*) from {table}") for table in TABLES}
    stored["knowledge_presence_snapshot of format 2"] = _count(
        bind, "select count(*) from knowledge_presence_snapshot where format = 2"
    )
    held = {name: n for name, n in stored.items() if n}
    if held:
        raise RuntimeError(
            f"rows are stored that the downgrade would lose ({held}): the readers resolve each "
            "store through its row, and a snapshot of format 2 names its companion. Remove "
            "them first."
        )
    op.drop_constraint(
        "ck_knowledge_presence_snapshot_history", "knowledge_presence_snapshot", type_="check"
    )
    op.drop_constraint(
        "ck_knowledge_presence_snapshot_sides", "knowledge_presence_snapshot", type_="check"
    )
    for name in reversed(SNAPSHOT_COLUMNS):
        op.drop_column("knowledge_presence_snapshot", name)
    op.drop_constraint("ck_knowledge_presence_set_history", "knowledge_presence_set", type_="check")
    for name in reversed(SET_COLUMNS):
        op.drop_index(f"ix_knowledge_presence_set_{name}", table_name="knowledge_presence_set")
        op.drop_column("knowledge_presence_set", name)
    for table in reversed(TABLES):
        op.drop_table(table)
