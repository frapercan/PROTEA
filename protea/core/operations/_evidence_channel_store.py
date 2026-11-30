"""The evidence channel an annotation row stores: one definition, for loads and the backfill.

A row's evidence channel at its photo's cut (ADR-D59) is a function of its code,
its reference and with/from, the photo's channel table and the member's review
state at the cut, and ``_donor_admission`` reads it. It never changes once the
photo is loaded, so it is stored with the row
(``protein_go_annotation.evidence_channel``), and a set whose rows all carry it
says so (``cut_photo.evidence_channels_stored_at``).

HOW A CHANNEL IS STORED, over a range of the set's primary keys, rows still
without one only:

1. :func:`classify_electronic_keys`: the distinct (reference, with/from, review
   state) keys of the range's ``IEA`` rows of members, a missing field as the
   empty string, each classified once by ``evidence_channel_of`` with the photo's
   table, into an analysed temporary table indexed on the key, so a batch looks
   its rows up rather than hashing every key again;
2. :func:`store_channel_range`: one UPDATE of the range's rows of members: the
   channel of the row's (code, review state) pair's ``*`` row, else (an ``IEA``
   row) its key's, as ``evidence_channel_of`` reads the ``*`` row first. A row
   whose channel comes out NULL (a key the table does not list) is left as it is,
   and a row of a protein that is no member of the photo is not read.

The keys and the rows are bound by value (the photo, its set, its table, the
range), so the planner reads the set's own statistics, and every lookup sits on
the inner side of a left join, so none drives a scan of the table by code across
every set. A row that carries its channel is never written again: a second pass
writes nothing.

WHO STORES IT. A photo's load (``load_cut_photo``) and a GOA load into a photo's
set (``load_goa_annotations``) store the whole set in their own transaction and
mark it complete (:func:`store_channels`). The sets loaded before the column
existed are filled by the ``store_evidence_channels`` operation, in committed
batches, with the same two statements.
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.orm import Session

from protea.core.operations._donor_admission import raise_work_mem
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation

__all__ = [
    "classify_electronic_keys",
    "drop_electronic_keys",
    "mark_channels_stored",
    "set_id_range",
    "store_channel_range",
    "store_channels",
]

#: The distinct electronic keys of a range's rows still without a channel, classified.
_CLASSIFY = """
CREATE TEMPORARY TABLE {keys} AS
SELECT k.db_reference, k.with_from, k.reviewed,
       evidence_channel_of(:channel_table, 'IEA', k.db_reference, k.with_from, k.reviewed)
           AS channel
FROM (
    SELECT DISTINCT coalesce(r.db_reference, '') AS db_reference,
                    coalesce(r.with_from, '') AS with_from,
                    m.superset AS reviewed
    FROM protein_go_annotation AS r
    JOIN cut_photo_member AS m
        ON m.photo_id = :photo AND m.accession = r.protein_accession
    WHERE r.annotation_set_id = :set
      AND r.id BETWEEN :first AND :last
      AND r.evidence_code = 'IEA'
      AND r.evidence_channel IS NULL
) AS k
"""

#: The channel of every row of a range still without one, written where it is known.
_STORE = """
UPDATE protein_go_annotation AS a
SET evidence_channel = s.channel
FROM (
    SELECT r.id, coalesce(c.channel, k.channel) AS channel
    FROM protein_go_annotation AS r
    JOIN cut_photo_member AS m
        ON m.photo_id = :photo AND m.accession = r.protein_accession
    LEFT JOIN evidence_channel AS c
        ON c.table_sha256 = :channel_table
        AND c.reference_class = '*'
        AND c.evidence_code = r.evidence_code
        AND c.reviewed = m.superset
    LEFT JOIN {keys} AS k
        ON r.evidence_code = 'IEA'
        AND k.db_reference = coalesce(r.db_reference, '')
        AND k.with_from = coalesce(r.with_from, '')
        AND k.reviewed = m.superset
    WHERE r.annotation_set_id = :set
      AND r.id BETWEEN :first AND :last
      AND r.evidence_channel IS NULL
) AS s
WHERE a.annotation_set_id = :set
  AND a.id BETWEEN :first AND :last
  AND a.id = s.id
  AND a.evidence_channel IS NULL
  AND s.channel IS NOT NULL
"""


def _bound(photo: Any, first: int, last: int) -> dict[str, Any]:
    """The values a statement is bound to: ``photo`` has the photo's id, set and table."""
    return {
        "photo": photo.id,
        "set": photo.annotation_set_id,
        "channel_table": photo.channel_table_sha256,
        "first": first,
        "last": last,
    }


def set_id_range(executor: Any, annotation_set_id: uuid.UUID) -> tuple[int, int] | None:
    """The smallest and the largest primary key of the set's rows, or None for an empty set."""
    low, high = executor.execute(
        select(func.min(ProteinGOAnnotation.id), func.max(ProteinGOAnnotation.id)).where(
            ProteinGOAnnotation.annotation_set_id == annotation_set_id
        )
    ).one()
    return None if low is None else (int(low), int(high))


def classify_electronic_keys(executor: Any, photo: Any, first: int, last: int) -> str:
    """Write the classified electronic keys of the range in a temporary table; its name.

    The table lives as long as the connection, so it outlives the commits of the
    batches that read it; :func:`drop_electronic_keys` drops it.
    """
    keys = f"photo_electronic_keys_{uuid.uuid4().hex}"
    executor.execute(text(_CLASSIFY.format(keys=keys)), _bound(photo, first, last))
    executor.execute(text(f"CREATE INDEX ON {keys} (db_reference, with_from, reviewed)"))
    executor.execute(text(f"ANALYZE {keys}"))
    return keys


def drop_electronic_keys(executor: Any, keys: str) -> None:
    """Drop the table :func:`classify_electronic_keys` wrote."""
    executor.execute(text(f"DROP TABLE IF EXISTS {keys}"))


def store_channel_range(executor: Any, keys: str, photo: Any, first: int, last: int) -> int:
    """Write the channel of the range's rows still without one; how many rows took one."""
    result = executor.execute(text(_STORE.format(keys=keys)), _bound(photo, first, last))
    return max(int(getattr(result, "rowcount", 0) or 0), 0)


def mark_channels_stored(
    executor: Any, photo_id: uuid.UUID, through: int, *, complete: bool
) -> None:
    """Record how far the photo's set carries its channels, and when it came to carry them all.

    Neither goes back: the cursor keeps the larger id, and a set marked complete
    keeps the time it first was.
    """
    stored_through = CutPhoto.evidence_channels_stored_through
    values: dict[str, Any] = {
        "evidence_channels_stored_through": func.greatest(func.coalesce(stored_through, 0), through)
    }
    if complete:
        values["evidence_channels_stored_at"] = func.coalesce(
            CutPhoto.evidence_channels_stored_at, func.now()
        )
    executor.execute(update(CutPhoto).where(CutPhoto.id == photo_id).values(**values))


def store_channels(session: Session, photo_id: uuid.UUID) -> int:
    """Store the channel of every row of the photo's set, then mark it complete; the rows written.

    In the session's transaction, with ``work_mem`` raised: a load's, which has
    just written the rows. A row that carries its channel already is not written
    again, so a load that added rows to a set gives them theirs, and a second call
    writes nothing.
    """
    photo = session.execute(
        select(CutPhoto.id, CutPhoto.annotation_set_id, CutPhoto.channel_table_sha256).where(
            CutPhoto.id == photo_id
        )
    ).one()
    raise_work_mem(session)
    span = set_id_range(session, photo.annotation_set_id)
    if span is None:
        mark_channels_stored(session, photo_id, 0, complete=True)
        return 0
    first, last = span
    keys = classify_electronic_keys(session, photo, first, last)
    try:
        written = store_channel_range(session, keys, photo, first, last)
    finally:
        drop_electronic_keys(session, keys)
    mark_channels_stored(session, photo_id, last, complete=True)
    return written
