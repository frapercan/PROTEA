"""Each annotation row carries its evidence channel at its photo's cut

A donor policy's evidence channels were read from every row of a photo's
annotation set at every admission: the row's code, reference and with/from
classified with the photo's channel table and the member's review state at the
cut. The channel of a row never changes once its photo is loaded, so it is
stored with the row and read as an equality.

SCHEMA ONLY. A first version of this revision wrote every channel in its upgrade:
on the public store (113,487,299 rows, a 16 GB heap and 7 indexes of 19 GB) its
UPDATE rewrote about 70 million rows in 45 minutes, about 26,000 rows a second,
before the transaction was cancelled at the 45-minute cap of a hop and rolled
back; no store applied it. The data now moves outside the migration, while the
instance runs: the ``store_evidence_channels`` operation fills the channels set by
set in committed batches, then validates the check and builds the index
concurrently. This revision only declares what it needs:

- ``protein_go_annotation.evidence_channel``: nullable, with no default, so adding
  it rewrites no row.
- ``ck_pga_evidence_channel``: the channels ``evidence_channel.channel`` admits,
  added NOT VALID, so no row is scanned; ``store_evidence_channels`` validates it.
- ``cut_photo.evidence_channels_stored_through`` and
  ``cut_photo.evidence_channels_stored_at``: how far a photo's set carries its
  channels, and when all of its rows came to; both nullable. A donor policy reads
  the stored column of a set only once the second is set, and computes the
  channels as it reads the rows until then.

Every statement is an Alembic operation; none is SQL text. The index
``ix_pga_set_evidence_channel`` is not built here: building it, even
concurrently, would hold the hop for as long as a scan of the table takes.

The downgrade drops the index (built by the operation, when it was), the check
and the three columns.

Revision ID: d45e334696f4
Revises: c6e2d4667a5e
Create Date: 2026-11-30 04:10:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "d45e334696f4"
down_revision: str | Sequence[str] | None = "c6e2d4667a5e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The model's check as it stands at this revision, frozen here; a test holds it to
#: the model's text.
ANNOTATION_CHANNEL_CHECK = (
    "evidence_channel IN ('curated', 'no_data', 'orthology_electronic', 'phylogenetic', "
    "'reviewed_field_electronic', 'signature_electronic', 'truth')"
)


def upgrade() -> None:
    """Upgrade schema: three nullable columns and a check added NOT VALID, no data."""
    op.add_column(
        "protein_go_annotation",
        sa.Column("evidence_channel", sa.String(length=32), nullable=True),
    )
    op.create_check_constraint(
        "ck_pga_evidence_channel",
        "protein_go_annotation",
        ANNOTATION_CHANNEL_CHECK,
        postgresql_not_valid=True,
    )
    op.add_column(
        "cut_photo",
        sa.Column("evidence_channels_stored_through", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "cut_photo",
        sa.Column("evidence_channels_stored_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    """Downgrade schema: the index the operation built, when it did, then what upgrade added."""
    op.drop_index("ix_pga_set_evidence_channel", table_name="protein_go_annotation", if_exists=True)
    op.drop_column("cut_photo", "evidence_channels_stored_at")
    op.drop_column("cut_photo", "evidence_channels_stored_through")
    op.drop_constraint("ck_pga_evidence_channel", "protein_go_annotation", type_="check")
    op.drop_column("protein_go_annotation", "evidence_channel")
