"""The window role test_spent is renamed held_out_test

The third role of an ADR-D60 frame marks the window on which only the final
frozen method is evaluated, once, by the author's word. The author named it the
held-out test on 2026-11-30, and the semantic model records the rename in its
version 0.2.5, where ``test_spent`` is a retired name. This revision renames the
stored value and changes nothing else:

- the CHECK ``ck_evaluation_set_window_role`` lists ``held_out_test`` where it
  listed ``test_spent``;
- every ``evaluation_set`` row holding ``test_spent`` is given ``held_out_test``.

The UPDATE runs between dropping the old CHECK and creating the new one: the
old CHECK refuses the new spelling and the new CHECK the retired one. The column
keeps its width, 16 characters; ``held_out_test`` has 13.

The downgrade takes the same three steps back and gives every ``held_out_test``
row ``test_spent`` again. Neither CHECK admits the other spelling, so the two
values never coexist and a round trip returns every row as it was.

Revision ID: c6e2d4667a5e
Revises: acfe472b787c
Create Date: 2026-11-30 02:18:17.000000

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "c6e2d4667a5e"
down_revision: str | Sequence[str] | None = "acfe472b787c"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The model's check, by the same text; a test compares them.
WINDOW_ROLE_CHECK = (
    "window_role IS NULL OR window_role IN "
    "('valid', 'test', 'training', 'validation', 'held_out_test')"
)

#: The text b71e2396e5c3 installed, so a downgrade lands where the chain was.
PREVIOUS_WINDOW_ROLE_CHECK = (
    "window_role IS NULL OR window_role IN "
    "('valid', 'test', 'training', 'validation', 'test_spent')"
)

#: The stored value, renamed one way and back.
_RENAME_THE_STORED_ROLE = (
    "UPDATE evaluation_set SET window_role = 'held_out_test' WHERE window_role = 'test_spent'"
)
_RESTORE_THE_STORED_ROLE = (
    "UPDATE evaluation_set SET window_role = 'test_spent' WHERE window_role = 'held_out_test'"
)


def upgrade() -> None:
    """Upgrade schema."""
    op.drop_constraint("ck_evaluation_set_window_role", "evaluation_set", type_="check")
    op.execute(_RENAME_THE_STORED_ROLE)
    op.create_check_constraint("ck_evaluation_set_window_role", "evaluation_set", WINDOW_ROLE_CHECK)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_constraint("ck_evaluation_set_window_role", "evaluation_set", type_="check")
    op.execute(_RESTORE_THE_STORED_ROLE)
    op.create_check_constraint(
        "ck_evaluation_set_window_role", "evaluation_set", PREVIOUS_WINDOW_ROLE_CHECK
    )
