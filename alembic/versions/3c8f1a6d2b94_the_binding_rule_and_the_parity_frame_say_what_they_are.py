"""The binding rule and the parity frame say what they are

On 2026-11-30 the author decided that a name says what a thing is and never carries
the name of a competition, a benchmark or a campaign. Two stored vocabularies carried
one, each closed by a check constraint:

* ``evaluation_set.binding_rule`` and the ``binding`` key of
  ``evaluation_set.truth_rules``: ``cafa`` becomes ``binding_and_ancestors_t1``, the
  rule that drops a protein's propagated function side at t1 when it holds only
  protein binding and its two ancestors;
* ``evaluation_result.frame``: ``lafa`` becomes ``parity``, the frame held at parity
  with the reference pipeline.

The upgrade widens the three checks to admit the current name beside the earlier
one, and nothing else: no statement reads or writes a row. A stored row keeps the
spelling it was written with, and the code reads the earlier spelling as the current
one (``protea.core.earlier_names``), so no window and no result moves.

The downgrade refuses while a row holds a current name the restored checks would
reject: rewriting it would be a data statement, and deleting it would lose a window
or a result. Otherwise it restores the checks the chain had.

Revision ID: 3c8f1a6d2b94
Revises: 6b1e4d8a2f57
Create Date: 2026-11-30 17:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "3c8f1a6d2b94"
down_revision: str | Sequence[str] | None = "6b1e4d8a2f57"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The models' checks, by the same text; a test compares them.
BINDING_RULE_CHECK = "binding_rule IN ('descendants_both_ends', 'binding_and_ancestors_t1', 'cafa')"
TRUTH_RULES_CHECK = (
    "truth_rules IS NULL OR ("
    "jsonb_typeof(truth_rules) = 'object' "
    "AND COALESCE(truth_rules ->> 'profile', '') IN ('as_closed', 'projected', 'own_graph') "
    "AND COALESCE(truth_rules ->> 'toi_rule', '') IN "
    "('pivot_terms', 'live_in_both_ends', 'both_ends_trimmed') "
    "AND COALESCE(truth_rules ->> 'not_codes', '') IN ('any', 'experimental') "
    "AND COALESCE(truth_rules ->> 'closure', '') IN "
    "('per_side', 't0_graph', 't1_graph', 'per_side_t0_pivot', 'explicit', 'direct_terms') "
    "AND COALESCE(truth_rules ->> 'binding', '') IN "
    "('descendants_both_ends', 'binding_and_ancestors_t1', 'none', 'cafa'))"
)
RESULT_FRAME_CHECK = "frame IS NULL OR frame IN ('parity', 'internal', 'lafa')"

#: The texts the earlier migrations installed (7c2e9b4d1a6f, 5d3a8c1f7b24 and
#: c3d5e7f9a1b2), so a downgrade lands where the chain was; a test compares each.
PREVIOUS_BINDING_RULE_CHECK = "binding_rule IN ('descendants_both_ends', 'cafa')"
PREVIOUS_TRUTH_RULES_CHECK = (
    "truth_rules IS NULL OR ("
    "jsonb_typeof(truth_rules) = 'object' "
    "AND COALESCE(truth_rules ->> 'profile', '') IN ('as_closed', 'projected', 'own_graph') "
    "AND COALESCE(truth_rules ->> 'toi_rule', '') IN "
    "('pivot_terms', 'live_in_both_ends', 'both_ends_trimmed') "
    "AND COALESCE(truth_rules ->> 'not_codes', '') IN ('any', 'experimental') "
    "AND COALESCE(truth_rules ->> 'closure', '') IN "
    "('per_side', 't0_graph', 't1_graph', 'per_side_t0_pivot', 'explicit', 'direct_terms') "
    "AND COALESCE(truth_rules ->> 'binding', '') IN "
    "('descendants_both_ends', 'cafa', 'none'))"
)
PREVIOUS_RESULT_FRAME_CHECK = "frame IS NULL OR frame IN ('lafa', 'internal')"


#: The rows the restored checks would reject: those written under a current name.
_ROWS_UNDER_A_CURRENT_NAME = (
    "select (select count(*) from evaluation_set "
    "where binding_rule = 'binding_and_ancestors_t1' "
    "or truth_rules ->> 'binding' = 'binding_and_ancestors_t1') "
    "+ (select count(*) from evaluation_result where frame = 'parity')"
)


def upgrade() -> None:
    """Upgrade schema.

    One call per constraint, each naming its table as a literal, so the develop
    follower's audit reads which table every statement touches.
    """
    op.drop_constraint("ck_evaluation_set_binding_rule", "evaluation_set", type_="check")
    op.create_check_constraint(
        "ck_evaluation_set_binding_rule", "evaluation_set", BINDING_RULE_CHECK
    )
    op.drop_constraint("ck_evaluation_set_truth_rules", "evaluation_set", type_="check")
    op.create_check_constraint("ck_evaluation_set_truth_rules", "evaluation_set", TRUTH_RULES_CHECK)
    op.drop_constraint("ck_evaluation_result_frame", "evaluation_result", type_="check")
    op.create_check_constraint(
        "ck_evaluation_result_frame", "evaluation_result", RESULT_FRAME_CHECK
    )


def downgrade() -> None:
    """Downgrade schema."""
    rows = op.get_bind().execute(sa.text(_ROWS_UNDER_A_CURRENT_NAME)).scalar_one()
    if rows:
        raise RuntimeError(
            f"{rows} evaluation_set or evaluation_result rows hold binding_and_ancestors_t1 "
            "or parity, which the restored checks would reject. Delete those rows first."
        )
    op.drop_constraint("ck_evaluation_set_binding_rule", "evaluation_set", type_="check")
    op.create_check_constraint(
        "ck_evaluation_set_binding_rule", "evaluation_set", PREVIOUS_BINDING_RULE_CHECK
    )
    op.drop_constraint("ck_evaluation_set_truth_rules", "evaluation_set", type_="check")
    op.create_check_constraint(
        "ck_evaluation_set_truth_rules", "evaluation_set", PREVIOUS_TRUTH_RULES_CHECK
    )
    op.drop_constraint("ck_evaluation_result_frame", "evaluation_result", type_="check")
    op.create_check_constraint(
        "ck_evaluation_result_frame", "evaluation_result", PREVIOUS_RESULT_FRAME_CHECK
    )
