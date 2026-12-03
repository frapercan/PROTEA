"""An exploration's verdict can be below_effect

Explorations read the literature ladder (ladder design 2.13). An exploration whose
rules name the ``adoption_rule`` is read under the author's rule of 2026-11-27
(ADR-D67, decision 9; ladder design 2.10), and one of that rule's readings has no
word in the first vocabulary: some cell resolved for the arm, none by the effect of
0.01 or more, and none against it. This revision lets the column hold it and
changes nothing else:

- the CHECK ``ck_exploration_verdict`` lists ``below_effect`` beside the five
  verdicts it listed, in the order of ``protea.core.explorations.VERDICTS``.

No row is read or written by the upgrade. The column keeps its width, 16 characters;
``below_effect`` has 12.

The downgrade refuses while an exploration holds ``below_effect``: the restored
CHECK could not hold it, and no other verdict says what it says. Otherwise it
restores the CHECK that b2f6c3d8e154 installed.

Revision ID: c92e6c7507f4
Revises: 3c8f1a6d2b94
Create Date: 2026-11-30 23:50:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "c92e6c7507f4"
down_revision: str | Sequence[str] | None = "3c8f1a6d2b94"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The model's check, by the same text; a test compares them.
VERDICT_CHECK = (
    "verdict IS NULL OR verdict IN "
    "('for', 'against', 'equal', 'below_effect', 'underpowered', 'blocked')"
)

#: The text b2f6c3d8e154 installed, so a downgrade lands where the chain was; a test
#: compares it with that revision's.
PREVIOUS_VERDICT_CHECK = (
    "verdict IS NULL OR verdict IN ('for', 'against', 'equal', 'underpowered', 'blocked')"
)

#: The verdicts the restored CHECK could not hold.
_VERDICTS_BELOW_EFFECT = "SELECT count(*) FROM exploration WHERE verdict = 'below_effect'"


def upgrade() -> None:
    """Upgrade schema."""
    op.drop_constraint("ck_exploration_verdict", "exploration", type_="check")
    op.create_check_constraint("ck_exploration_verdict", "exploration", VERDICT_CHECK)


def downgrade() -> None:
    """Downgrade schema."""
    held = op.get_bind().execute(sa.text(_VERDICTS_BELOW_EFFECT)).scalar_one()
    if held:
        raise RuntimeError(
            f"{held} explorations hold the verdict below_effect, which the restored check "
            "could not hold and no earlier verdict says; the downgrade stops here and "
            "changes nothing."
        )
    op.drop_constraint("ck_exploration_verdict", "exploration", type_="check")
    op.create_check_constraint("ck_exploration_verdict", "exploration", PREVIOUS_VERDICT_CHECK)
