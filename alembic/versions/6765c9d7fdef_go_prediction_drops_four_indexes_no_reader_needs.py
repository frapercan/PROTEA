"""go_prediction drops four indexes no reader needs

``go_prediction`` is the largest table of the store, and four of its eight indexes
serve no query that the remaining four do not serve as well. Sizes and scans were
read on the development store from ``pg_stat_user_indexes`` (cumulative scans since
the server last started; never reset):

- ``ix_go_prediction_set_accession`` (``prediction_set_id, protein_accession``):
  4,351 MB, 4,128 scans. A prefix of the unique index
  ``uq_go_prediction_set_protein_term`` (``prediction_set_id, protein_accession,
  go_term_id``), which answers the same lookups by set and by set and protein.
- ``ix_go_prediction_prediction_set_id`` (``prediction_set_id``): 2,514 MB,
  616 scans. A prefix of the same unique index.
- ``ix_go_prediction_sequence_rank`` (``prediction_set_id, sequence_rank``, partial
  on ``sequence_rank IS NOT NULL``): 829 MB, 0 scans. The one reader of
  ``sequence_rank`` (``protea.core.operations._candidate_scoring._filtered``)
  filters a set and a list of proteins first, so the rank is a residual filter on
  rows the unique index already found.
- ``ix_go_prediction_jsonb_gin`` (GIN on ``predictions_jsonb``): 441 MB, 0 scans.
  Nothing reads the column; the dual-write that fills it is off by default.

Together they hold 8,135 MB. The unique index, the primary key,
``ix_go_prediction_go_term_id`` and ``ix_go_prediction_protein_accession`` stay.

The upgrade drops each index with ``DROP INDEX CONCURRENTLY IF EXISTS`` inside an
autocommit block: the drop does not lock out the writers, and a store that never had
one of them (the model declared neither the GIN nor the rank index, so a schema built
from the models lacks both) passes through. Reads and writes no row.

The downgrade rebuilds the four exactly as the migrations that created them declared
them (``cdd8510858db``, ``5fc2eb0f986d``, ``e3c8b7a1f592``, ``ccc0494d22f5``), with
``CREATE INDEX CONCURRENTLY IF NOT EXISTS``. On a full store each build is one pass
over the table. A concurrent build that fails leaves an INVALID index of the same
name, which ``IF NOT EXISTS`` then skips: drop it and run the downgrade again.

Revision ID: 6765c9d7fdef
Revises: 1fead388ab15
Create Date: 2026-12-11 12:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "6765c9d7fdef"
down_revision: str | Sequence[str] | None = "1fead388ab15"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TABLE = "go_prediction"

#: The dropped indexes as their creating migrations declared them: name, columns,
#: and the keyword arguments of ``op.create_index``. The downgrade rebuilds them
#: in reverse order.
DROPPED_INDEXES: tuple[tuple[str, tuple[str, ...], dict[str, object]], ...] = (
    ("ix_go_prediction_prediction_set_id", ("prediction_set_id",), {}),
    (
        "ix_go_prediction_set_accession",
        ("prediction_set_id", "protein_accession"),
        {},
    ),
    (
        "ix_go_prediction_sequence_rank",
        ("prediction_set_id", "sequence_rank"),
        {"postgresql_where": sa.text("sequence_rank IS NOT NULL")},
    ),
    (
        "ix_go_prediction_jsonb_gin",
        ("predictions_jsonb",),
        {"postgresql_using": "gin"},
    ),
)


def upgrade() -> None:
    """Drop the four indexes concurrently, each only if it exists."""
    with op.get_context().autocommit_block():
        for name, _columns, _options in DROPPED_INDEXES:
            op.drop_index(
                name,
                table_name=TABLE,
                postgresql_concurrently=True,
                if_exists=True,
            )


def downgrade() -> None:
    """Rebuild the four indexes concurrently, as their creating migrations declared them."""
    with op.get_context().autocommit_block():
        for name, columns, options in reversed(DROPPED_INDEXES):
            op.create_index(
                name,
                TABLE,
                list(columns),
                postgresql_concurrently=True,
                if_not_exists=True,
                **options,
            )
