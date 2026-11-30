"""Every neighbour a search returned is recorded beside the candidates

A candidate set's rows name a neighbour only through the terms it donated, so a
neighbour every one of whose candidates was dropped (each term it donated a
denial of the query) was in no row, and the similarity-weighted vote, which
divides by the summed similarity of every neighbour within the depth, had no
whole denominator. ``prediction_neighbourhood`` holds, per prediction set,
query and ranked list (an aspect, or ``*`` for the one list of a unified
search), every neighbour the search returned, nearest first: three aligned
arrays of accessions, distances (double precision, as the ledgers') and ranks
in distinct sequences.

The upgrade creates the table and nothing else: no statement reads or writes a
row of another table. Sets written before it have no record, and their receipt
does not say ``neighbourhoods_recorded``; the scoring step reads them as it did.

The downgrade refuses while the table holds a record: dropping it would leave
sets whose receipt says their neighbourhoods are recorded and that hold none.

Revision ID: 902c4837709b
Revises: c6e2d4667a5e
Create Date: 2026-11-30 10:24:55.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "902c4837709b"
down_revision: str | Sequence[str] | None = "c6e2d4667a5e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The model's checks, by the same text; a test compares them.
ALIGNED_CHECK = (
    "cardinality(neighbour_distances) = cardinality(neighbour_accessions) "
    "AND (neighbour_sequence_ranks IS NULL "
    "OR cardinality(neighbour_sequence_ranks) = cardinality(neighbour_accessions))"
)
NOT_EMPTY_CHECK = "cardinality(neighbour_accessions) > 0"
ASPECT_CHECK = "aspect IN ('P', 'F', 'C', '*')"


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "prediction_neighbourhood",
        sa.Column("prediction_set_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("protein_accession", sa.String(), nullable=False),
        sa.Column("aspect", sa.String(length=1), nullable=False),
        sa.Column("neighbour_accessions", postgresql.ARRAY(sa.String()), nullable=False),
        sa.Column(
            "neighbour_distances", postgresql.ARRAY(postgresql.DOUBLE_PRECISION()), nullable=False
        ),
        sa.Column("neighbour_sequence_ranks", postgresql.ARRAY(sa.Integer()), nullable=True),
        sa.ForeignKeyConstraint(
            ["prediction_set_id"],
            ["prediction_set.id"],
            name="fk_prediction_neighbourhood_prediction_set_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("prediction_set_id", "protein_accession", "aspect"),
        sa.CheckConstraint(ALIGNED_CHECK, name="ck_prediction_neighbourhood_aligned"),
        sa.CheckConstraint(NOT_EMPTY_CHECK, name="ck_prediction_neighbourhood_not_empty"),
        sa.CheckConstraint(ASPECT_CHECK, name="ck_prediction_neighbourhood_aspect"),
    )


def downgrade() -> None:
    """Downgrade schema."""
    held = (
        op.get_bind()
        .execute(sa.text("SELECT EXISTS (SELECT 1 FROM prediction_neighbourhood)"))
        .scalar_one()
    )
    if held:
        raise RuntimeError(
            "prediction_neighbourhood holds the neighbourhoods of prediction sets whose "
            "receipt says neighbourhoods_recorded; dropping it would leave those sets "
            "saying so and holding none. Delete those sets first."
        )
    op.drop_table("prediction_neighbourhood")
