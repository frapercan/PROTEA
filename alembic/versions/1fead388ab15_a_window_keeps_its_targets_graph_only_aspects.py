"""A window keeps its targets' graph-only aspects: window_placement_target.graph_only_aspects

The strata gain an axis, the gain origin (``protea.core.strata.GainOrigin``): whether a
partial-knowledge target gained anything a new annotation explains, or only terms an
edit to the ontology made (the own-graph frame's rule, ``protea.core.own_graph_frame``).
It is read per target and aspect, once per window, and kept beside the window's
placement, where the length, homology and coverage bands are read from. This revision
declares the column that keeps it, and reads and writes no row:

- ``window_placement_target.graph_only_aspects``: ``varchar(3)``, nullable and with no
  default, so adding it is a change of the catalog alone and rewrites no row. It holds
  the aspect codes, in the order P, F, C, in which the target is a partial-knowledge
  target whose every gain the ontology alone made; empty when none. Every existing row
  holds ``NULL``, "not kept", until ``place_window_targets`` is asked for its window
  again, which then writes that one column of the window's rows.
- ``ck_window_placement_target_graph_only_aspects``: the column holds ``NULL`` or one of
  the eight subsets of P, F and C in that order. Added valid: it reads the table's rows
  once, under the lock the statement takes, and every row passes, since the column is
  new. The table holds one row per target of each placed window, 38 MB on the
  development store's eight windows.

Each direction's first statement bounds the wait for a lock, as in 505c5f2ea47b: a
statement that waits ten seconds for one fails, and the transaction rolls back with
nothing changed.

The downgrade drops the check and the column. What the column held is derived from each
window's truth and annotation sets, and ``place_window_targets`` writes it again after a
later upgrade.

Revision ID: 1fead388ab15
Revises: 505c5f2ea47b
Create Date: 2026-12-08 12:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "1fead388ab15"
down_revision: str | Sequence[str] | None = "505c5f2ea47b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The model's check, by the same text; a test compares them.
GRAPH_ONLY_ASPECTS_CHECK = (
    "graph_only_aspects IS NULL OR graph_only_aspects IN "
    "('', 'P', 'F', 'C', 'PF', 'PC', 'FC', 'PFC')"
)
#: The first statement of each direction. A literal, so the public instance's follower
#: reads it as it audits a migration's SQL.
SET_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '10s'"


def upgrade() -> None:
    """Upgrade schema: the column and its check."""
    op.execute(SET_LOCK_TIMEOUT)
    op.add_column(
        "window_placement_target",
        sa.Column("graph_only_aspects", sa.String(3), nullable=True),
    )
    op.create_check_constraint(
        "ck_window_placement_target_graph_only_aspects",
        "window_placement_target",
        GRAPH_ONLY_ASPECTS_CHECK,
    )


def downgrade() -> None:
    """Downgrade schema: the check and the column, which place_window_targets writes again."""
    op.execute(SET_LOCK_TIMEOUT)
    op.drop_constraint(
        "ck_window_placement_target_graph_only_aspects", "window_placement_target", type_="check"
    )
    op.drop_column("window_placement_target", "graph_only_aspects")
