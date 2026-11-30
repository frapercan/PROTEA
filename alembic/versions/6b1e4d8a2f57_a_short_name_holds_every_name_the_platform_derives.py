"""A short name holds every name the platform derives

ADR-D58 gave a short descriptor at most 64 characters. On 2026-11-30 the author widened
that limit to the longest short name the platform derives, and no more: with the
own-graph frame's content name, ``-own-graph``, in a method's code, an own annotations
channel set at the mark reaches 77 characters
(``own-annotations-phylogenetic-orthology-reviewed-field-signature-own-graph-227``) and a
count map 71. ``protea.core.contracts.short_name.SHORT_NAME_MAX`` is the one constant
every check reads; this migration gives the database the same limit.

It widens every ``short_name`` column, and ``method.code`` (a method's short name less
its cut), from ``varchar(64)`` to ``varchar(77)``, which changes the catalog only: a wider
``varchar`` rewrites no row. And it replaces the eight check constraints that close a
short name's length with the same text at the new limit. No statement writes a row.

The downgrade refuses while a short name or a method code is longer than 64 characters:
the restored columns could not hold it. Otherwise it restores the columns and the checks
the chain had.

Revision ID: 6b1e4d8a2f57
Revises: 902c4837709b
Create Date: 2026-11-30 18:30:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "6b1e4d8a2f57"
down_revision: str | Sequence[str] | None = "902c4837709b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The models' check, by the same text; a test compares them.
SHORT_NAME_CHECK = "short_name ~ '^[a-z0-9][a-z0-9-]*$' AND length(short_name) <= 77"

#: The text the earlier migrations installed, so a downgrade lands where the chain was;
#: a test compares it with them.
PREVIOUS_SHORT_NAME_CHECK = "short_name ~ '^[a-z0-9][a-z0-9-]*$' AND length(short_name) <= 64"

#: The names the restored columns could not hold.
_NAMES_PAST_THE_EARLIER_LIMIT = (
    "select (select count(*) from cut_photo where length(short_name) > 64)"
    " + (select count(*) from evidence_channel_table where length(short_name) > 64)"
    " + (select count(*) from lexicon_bank where length(short_name) > 64)"
    " + (select count(*) from embedding_bank where length(short_name) > 64)"
    " + (select count(*) from segment_families where length(short_name) > 64)"
    " + (select count(*) from window_placement where length(short_name) > 64)"
    " + (select count(*) from homology_self_scores where length(short_name) > 64)"
    " + (select count(*) from homology_table where length(short_name) > 64)"
    " + (select count(*) from method where length(short_name) > 64 or length(code) > 64)"
)


def upgrade() -> None:
    """Upgrade schema.

    One call per column and per constraint, each naming its table as a literal, so the
    develop follower's audit reads which table every statement touches.
    """
    wider, narrower = sa.String(length=77), sa.String(length=64)
    op.alter_column("cut_photo", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("evidence_channel_table", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("lexicon_bank", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("embedding_bank", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("segment_families", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("window_placement", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("homology_self_scores", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("homology_table", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("method", "short_name", type_=wider, existing_type=narrower)
    op.alter_column("method", "code", type_=wider, existing_type=narrower)
    op.drop_constraint("ck_cut_photo_short_name", "cut_photo", type_="check")
    op.create_check_constraint("ck_cut_photo_short_name", "cut_photo", SHORT_NAME_CHECK)
    op.drop_constraint(
        "ck_evidence_channel_table_short_name", "evidence_channel_table", type_="check"
    )
    op.create_check_constraint(
        "ck_evidence_channel_table_short_name", "evidence_channel_table", SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_lexicon_bank_short_name", "lexicon_bank", type_="check")
    op.create_check_constraint("ck_lexicon_bank_short_name", "lexicon_bank", SHORT_NAME_CHECK)
    op.drop_constraint("ck_embedding_bank_short_name", "embedding_bank", type_="check")
    op.create_check_constraint("ck_embedding_bank_short_name", "embedding_bank", SHORT_NAME_CHECK)
    op.drop_constraint("ck_segment_families_short_name", "segment_families", type_="check")
    op.create_check_constraint(
        "ck_segment_families_short_name", "segment_families", SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_window_placement_short_name", "window_placement", type_="check")
    op.create_check_constraint(
        "ck_window_placement_short_name", "window_placement", SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_homology_self_scores_short_name", "homology_self_scores", type_="check")
    op.create_check_constraint(
        "ck_homology_self_scores_short_name", "homology_self_scores", SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_homology_table_short_name", "homology_table", type_="check")
    op.create_check_constraint("ck_homology_table_short_name", "homology_table", SHORT_NAME_CHECK)


def downgrade() -> None:
    """Downgrade schema."""
    names = op.get_bind().execute(sa.text(_NAMES_PAST_THE_EARLIER_LIMIT)).scalar_one()
    if names:
        raise RuntimeError(
            f"{names} short names or method codes are longer than 64 characters, which the "
            "restored columns could not hold. Delete those rows first."
        )
    wider, narrower = sa.String(length=77), sa.String(length=64)
    op.drop_constraint("ck_cut_photo_short_name", "cut_photo", type_="check")
    op.create_check_constraint("ck_cut_photo_short_name", "cut_photo", PREVIOUS_SHORT_NAME_CHECK)
    op.drop_constraint(
        "ck_evidence_channel_table_short_name", "evidence_channel_table", type_="check"
    )
    op.create_check_constraint(
        "ck_evidence_channel_table_short_name", "evidence_channel_table", PREVIOUS_SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_lexicon_bank_short_name", "lexicon_bank", type_="check")
    op.create_check_constraint(
        "ck_lexicon_bank_short_name", "lexicon_bank", PREVIOUS_SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_embedding_bank_short_name", "embedding_bank", type_="check")
    op.create_check_constraint(
        "ck_embedding_bank_short_name", "embedding_bank", PREVIOUS_SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_segment_families_short_name", "segment_families", type_="check")
    op.create_check_constraint(
        "ck_segment_families_short_name", "segment_families", PREVIOUS_SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_window_placement_short_name", "window_placement", type_="check")
    op.create_check_constraint(
        "ck_window_placement_short_name", "window_placement", PREVIOUS_SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_homology_self_scores_short_name", "homology_self_scores", type_="check")
    op.create_check_constraint(
        "ck_homology_self_scores_short_name", "homology_self_scores", PREVIOUS_SHORT_NAME_CHECK
    )
    op.drop_constraint("ck_homology_table_short_name", "homology_table", type_="check")
    op.create_check_constraint(
        "ck_homology_table_short_name", "homology_table", PREVIOUS_SHORT_NAME_CHECK
    )
    op.alter_column("cut_photo", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("evidence_channel_table", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("lexicon_bank", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("embedding_bank", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("segment_families", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("window_placement", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("homology_self_scores", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("homology_table", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("method", "short_name", type_=narrower, existing_type=wider)
    op.alter_column("method", "code", type_=narrower, existing_type=wider)
