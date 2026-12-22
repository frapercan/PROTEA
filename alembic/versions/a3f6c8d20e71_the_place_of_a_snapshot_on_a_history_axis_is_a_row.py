"""The place of a snapshot on a history axis is a row, not a column

Revision ID: a3f6c8d20e71
Revises: fc9dbf3c9b3c
Create Date: 2026-12-18 17:05:00.000000

``fc9dbf3c9b3c`` gave ``knowledge_presence_snapshot`` three columns for where a snapshot
sits on the two history axes of ADR-D75: ``go_obo_sha256``, ``go_ordinal`` and
``uniprot_ordinal``, with a check that tied them null together and bounded both ordinals by
the store's own snapshot limit. This revision replaces them with
``knowledge_presence_snapshot_axis``, one row per snapshot and axis.

Why the shape changes, and why now
----------------------------------

A third dated signal, a protein interaction history or a structure feature history, would
have needed a fourth and a fifth column here, a wider check, a new field in the store's
``snapshots.parquet`` and so a rebuild of every store built before it. As rows, this table,
the store's files, its manifest and the views that compare them take another axis without
changing shape: what an axis still costs is the code that reads it, its verifier in
``history_links.PLACE_ON_AXIS``, its extractor in the loader, and the column by which
``knowledge_presence_set`` names the declared store it links to.

The cost of doing it now is nothing. Only a store of format 2 whose declared list names a
history store can put a value in the three columns, and no store of format 2 has been built:
measured on the cluster on 2026-12-18, the two presence stores that exist are both of format
1, one complete and one refused, and neither names a history store. Every row of
``knowledge_presence_snapshot`` therefore has all three columns null, and this revision
drops three always-null columns rather than moving any data. The upgrade refuses if that is
not so, because a row with a place would be data this revision cannot carry across, and the
downgrade refuses while a place row is stored, for the same reason in the other direction.

What the new table says that the columns could not
--------------------------------------------------

An axis that places only part of an instance. The dropped check made all three columns null
together, so an axis covering 60 of 86 snapshots could not be recorded at all; the manifest
now records the count per axis and the rows say which. There is no bound here on
``axis_ordinal``: it is a position in the store of that axis, not in this one, and what
bounds it is that store's own records, which the loader checks every place against before a
row is written.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "a3f6c8d20e71"
down_revision: str | Sequence[str] | None = "fc9dbf3c9b3c"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The columns this revision replaces, and the check that tied them together.
DROPPED: tuple[str, ...] = ("go_obo_sha256", "go_ordinal", "uniprot_ordinal")
DROPPED_CHECK = "ck_knowledge_presence_snapshot_history"
#: One place of one snapshot on one axis. The ordinal is a position in the store of that
#: axis, so nothing here bounds it by this store's snapshot count.
SNAPSHOT_AXIS_CHECK = "axis_ordinal >= 0 AND length(placed_by_sha256) = 64"
#: The check ``fc9dbf3c9b3c`` created, restored by the downgrade.
SNAPSHOT_HISTORY_CHECK = (
    "(go_ordinal IS NULL) = (go_obo_sha256 IS NULL) "
    "AND (go_ordinal IS NULL) = (uniprot_ordinal IS NULL) "
    "AND (go_ordinal IS NULL OR format = 2) "
    "AND (go_obo_sha256 IS NULL OR length(go_obo_sha256) = 64) "
    "AND (go_ordinal IS NULL OR (go_ordinal >= 0 AND go_ordinal < 128 "
    "AND uniprot_ordinal >= 0 AND uniprot_ordinal < 128))"
)


def _counted(statement: str) -> int:
    """A count, or none to guard with when the revision is rendered as SQL and not run.

    ``alembic --sql`` has no database to ask, so a guard that reads one cannot run; the
    comment goes into the script instead, where whoever applies it by hand reads it.
    """
    if op.get_context().as_sql:
        op.execute(f"-- this revision refuses to run while rows answer: {statement}")
        return 0
    return int(op.get_bind().execute(sa.text(statement)).scalar_one())


def upgrade() -> None:
    placed = _counted(
        "SELECT count(*) FROM knowledge_presence_snapshot WHERE go_ordinal IS NOT NULL "
        "OR uniprot_ordinal IS NOT NULL OR go_obo_sha256 IS NOT NULL"
    )
    if placed:
        raise RuntimeError(
            f"{placed} snapshots carry a place in the columns this revision drops; it moves "
            "no data, so load those stores again once it is applied"
        )
    op.create_table(
        "knowledge_presence_snapshot_axis",
        sa.Column("set_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("ordinal", sa.SmallInteger(), nullable=False),
        sa.Column("axis", sa.String(length=32), nullable=False),
        sa.Column("axis_ordinal", sa.SmallInteger(), nullable=False),
        sa.Column("placed_by_sha256", sa.String(length=64), nullable=False),
        sa.PrimaryKeyConstraint("set_id", "ordinal", "axis"),
        sa.ForeignKeyConstraint(
            ["set_id", "ordinal"],
            ["knowledge_presence_snapshot.set_id", "knowledge_presence_snapshot.ordinal"],
            ondelete="CASCADE",
            name="fk_knowledge_presence_snapshot_axis_snapshot",
        ),
        sa.CheckConstraint(SNAPSHOT_AXIS_CHECK, name="ck_knowledge_presence_snapshot_axis"),
    )
    op.drop_constraint(DROPPED_CHECK, "knowledge_presence_snapshot", type_="check")
    for name in DROPPED:
        op.drop_column("knowledge_presence_snapshot", name)


def downgrade() -> None:
    placed = _counted("SELECT count(*) FROM knowledge_presence_snapshot_axis")
    if placed:
        raise RuntimeError(
            f"{placed} rows of knowledge_presence_snapshot_axis are stored; the three columns "
            "this would go back to cannot hold more than one axis each, so load those stores "
            "again after going back"
        )
    op.add_column(
        "knowledge_presence_snapshot",
        sa.Column("go_obo_sha256", sa.String(length=64), nullable=True),
    )
    for name in ("go_ordinal", "uniprot_ordinal"):
        op.add_column("knowledge_presence_snapshot", sa.Column(name, sa.SmallInteger()))
    op.create_check_constraint(DROPPED_CHECK, "knowledge_presence_snapshot", SNAPSHOT_HISTORY_CHECK)
    op.drop_table("knowledge_presence_snapshot_axis")
