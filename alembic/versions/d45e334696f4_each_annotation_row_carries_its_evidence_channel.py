"""Each annotation row carries its evidence channel at its photo's cut

A donor policy's evidence channels were read from every row of a photo's
annotation set at every admission: the row's code, reference and with/from
classified with the photo's channel table and the member's review state at the
cut. A cold reference pool paid that over the whole set (15 to 22 million
positive rows a cut), and the toy ladder's stage S5 spent most of its time
there. The channel of a row never changes once its photo is loaded, so it is
stored with the row and read as an equality.

- ``protein_go_annotation.evidence_channel``: nullable, one of the channels
  ``evidence_channel.channel`` admits (``ck_pga_evidence_channel``). NULL in a
  set no photo loaded, on a row of a protein that is no member of the photo,
  and on a row whose key the photo's table does not list.
- ``ix_pga_set_evidence_channel`` on ``(annotation_set_id, evidence_channel)``.

DATA STATEMENTS. The upgrade writes the channel of every row of every photo's
annotation set, photo by photo in cut order, with the statements
``protea.core.operations._donor_admission.STORE_CHANNELS`` holds (restated here
and held to one text by a test): the distinct electronic keys of the set
classified once by ``evidence_channel_of`` into a temporary table, then one
UPDATE that computes every member row's channel in one pass over the set (its
``*`` pair's, else its key's) and writes it. Every member row of a photo's set
is rewritten once, so the table grows by those rows' new versions until it is
vacuumed, and the run takes as long as writing them (and their entries in every
index of the table) takes. The index is built after the rows are written.

The downgrade drops the index, the check and the column: the channels are a
function of rows the store keeps, and the upgrade writes them again.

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

#: The model's check and the statements that store a photo's channels, as they stand
#: at this revision, frozen here; a test holds them to the code's texts.
ANNOTATION_CHANNEL_CHECK = (
    "evidence_channel IN ('curated', 'no_data', 'orthology_electronic', 'phylogenetic', "
    "'reviewed_field_electronic', 'signature_electronic', 'truth')"
)
WHOLE_SET_WORK_MEM = "128MB"
RAISE_WORK_MEM = (
    "SELECT set_config('work_mem', CASE WHEN pg_size_bytes(current_setting('work_mem')) "
    "< pg_size_bytes(:least) THEN :least ELSE current_setting('work_mem') END, true)"
)
STORE_CHANNELS: tuple[str, ...] = (
    """
    CREATE TEMPORARY TABLE photo_electronic_keys ON COMMIT DROP AS
    SELECT k.db_reference, k.with_from, v.reviewed,
           evidence_channel_of(:table, 'IEA', k.db_reference, k.with_from, v.reviewed)
               AS channel
    FROM (
        SELECT DISTINCT coalesce(a.db_reference, '') AS db_reference,
                        coalesce(a.with_from, '') AS with_from
        FROM protein_go_annotation AS a
        WHERE a.annotation_set_id = :set AND a.evidence_code = 'IEA'
    ) AS k
    CROSS JOIN (VALUES (false), (true)) AS v (reviewed)
    """,
    "ANALYZE photo_electronic_keys",
    """
    UPDATE protein_go_annotation AS a
    SET evidence_channel = s.channel
    FROM (
        SELECT r.id, coalesce(c.channel, k.channel) AS channel
        FROM protein_go_annotation AS r
        JOIN cut_photo_member AS m
            ON m.photo_id = :photo AND m.accession = r.protein_accession
        LEFT JOIN evidence_channel AS c
            ON c.table_sha256 = :table
            AND c.reference_class = '*'
            AND c.evidence_code = r.evidence_code
            AND c.reviewed = m.superset
        LEFT JOIN photo_electronic_keys AS k
            ON r.evidence_code = 'IEA'
            AND k.db_reference = coalesce(r.db_reference, '')
            AND k.with_from = coalesce(r.with_from, '')
            AND k.reviewed = m.superset
        WHERE r.annotation_set_id = :set
    ) AS s
    WHERE a.annotation_set_id = :set
      AND a.id = s.id
      AND a.evidence_channel IS DISTINCT FROM s.channel
    """,
    "DROP TABLE photo_electronic_keys",
)


def upgrade() -> None:
    """Upgrade schema, then write the channel of every row of every photo's set."""
    op.add_column(
        "protein_go_annotation",
        sa.Column("evidence_channel", sa.String(length=32), nullable=True),
    )
    op.create_check_constraint(
        "ck_pga_evidence_channel", "protein_go_annotation", ANNOTATION_CHANNEL_CHECK
    )
    bind = op.get_bind()
    bind.execute(sa.text(RAISE_WORK_MEM), {"least": WHOLE_SET_WORK_MEM})
    photos = bind.execute(
        sa.text(
            "SELECT id, annotation_set_id, channel_table_sha256 FROM cut_photo ORDER BY cut_release"
        )
    ).all()
    for photo, annotation_set, table in photos:
        for statement in STORE_CHANNELS:
            bind.execute(
                sa.text(statement), {"photo": photo, "set": annotation_set, "table": table}
            )
    op.create_index(
        "ix_pga_set_evidence_channel",
        "protein_go_annotation",
        ["annotation_set_id", "evidence_channel"],
    )


def downgrade() -> None:
    """Downgrade schema: the channels go with their column."""
    op.drop_index("ix_pga_set_evidence_channel", table_name="protein_go_annotation")
    op.drop_constraint("ck_pga_evidence_channel", "protein_go_annotation", type_="check")
    op.drop_column("protein_go_annotation", "evidence_channel")
