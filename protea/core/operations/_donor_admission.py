"""Which annotation rows a donor policy admits: one definition for every reader.

Four readers apply a donor policy to the rows of an annotation set: the reference
pool's admitted donors (``_batch_op_reference._admitted_donors``), the build of
the per-aspect indices and their annotation arrays
(``_aspect_rows.read_admitted_rows``, which an aspect-separated pool built from
the store reads once for its donors too), the per-batch donation loader
(``_fetch_annotation_chunk``) and the homology transfer's donor rows
(``_homology_transfer_inputs.donor_rows``). A fifth reads a
query's own rows through the run's channels alone: the self prior
(``_post_knn_pipeline.apply_self_prior``). Each of them admits its rows with
:func:`_restrict_annotations`, so no two of them can read one policy two ways.
The module imports no part of the predict pipeline, so the homology transfer
reads it without loading the search.

A ROW ADMITS ONLY WHEN IT IS POSITIVE. A row whose qualifier carries ``NOT``
says the protein does not have the term, so it donates nothing. The pool's query
used to admit a protein through any row of the set, so on unified retrieval a
donor whose admitted rows were all ``NOT`` rows took a neighbour slot and donated
nothing; it now admits through a positive row that passes the policy's other
filters, as the aspect indices always did. The pool cache's epoch moved with it
(``protea.core.disk_cache._CACHE_EPOCH``).

THE CODES AND THE PREFIXES, READ ONE WAY. ``evidence_codes`` admits the listed
codes, and an empty list admits every code, as an unset one does: that is how
the pool's cache key reads it (``codes=*``), so a reader that admitted nothing
under ``[]`` would file an empty pool under the key of a full one.
``exclude_reference_prefixes`` drops a row whose reference starts with a prefix,
read literally (an underscore or a percent sign in a prefix is that character,
not a wildcard), and keeps a row with no reference.

THE CHANNEL OF A ROW IS STORED WITH THE ROW, AT ITS PHOTO'S CUT.
``evidence_channels`` admits a row whose evidence channel
(``protea.core.cut_photo.channels.CHANNELS``) is listed. A channel is a function
of the row's code, its reference class and whether the protein was reviewed at
the cut (``cut_photo_member.superset``), declared as the channel table the photo
was classified with. :func:`store_channels` writes it on the row
(``protein_go_annotation.evidence_channel``) when the photo loads
(``load_cut_photo``, and ``load_goa_annotations`` when it writes into a photo's
set), and the column's migration wrote it for the photos loaded before, so a
policy's channels are an equality on an indexed column
(``ix_pga_set_evidence_channel``), not a predicate over every row of the set. An
annotation set no photo loaded has no cut to read a channel at, so a policy
naming channels over one is refused rather than read as admitting nothing.

HOW A CHANNEL IS STORED: :data:`STORE_CHANNELS`, the one definition, which the
migration restates (a test holds the two to one text). A code that decides its
channel alone (every code but ``IEA``: the table gives it one ``*`` row per
review state) takes the channel of its (code, review state) pair. An ``IEA``
row's channel depends on its reference and with/from, so the distinct
(reference, with/from) keys of the set's rows are classified once, under both
review states, by ``evidence_channel_of``, and each row takes its key's channel;
a ``*`` row, were ``IEA`` given one, comes first, as it does in the function
(``coalesce`` of the pair's channel and the key's). A
missing reference or with/from is keyed as the empty string, which the function
reads alike. A row of a protein that is no member of the photo, or whose key the
table does not list, carries no channel and is admitted by no list. The Postgres
tests hold every stored channel to the function evaluated row by row with the
member's review state, the admission as it was read before the column existed.

A WHOLE SET'S ADMISSION RAISES WORK_MEM. The pool and the aspect build admit the
rows of a whole annotation set (``whole_set``): the transaction's ``work_mem``
is raised to :data:`WHOLE_SET_WORK_MEM`, never lowered, so their distinct donors
are hashed in memory. :func:`store_channels` raises it too.

A DECLARED SET RESTRICTS DONORS, NOT ROWS. ``donor_set_id`` names a set of photo
members (``declare_photo_member_set``); the pool admits only the proteins it
lists, by one ``EXISTS`` semi-join on ``query_set_entry`` (unique on the set and
the accession), and so does the homology transfer. Donations are read only for
the pool's neighbours, so the loader needs no second copy of it.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from typing import Any, NamedTuple

from sqlalchemy import (
    Column,
    MetaData,
    String,
    Table,
    exists,
    insert,
    select,
    text,
)
from sqlalchemy.orm import Session

from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry

__all__ = [
    "RAISE_WORK_MEM",
    "STORE_CHANNELS",
    "WHOLE_SET_WORK_MEM",
    "ChannelSource",
    "admit_channels",
    "admit_donor_set",
    "channel_source",
    "channels_of_the_cut",
    "donor_set_refusal",
    "materialise_accessions",
    "positive_rows",
    "store_channels",
    "write_accessions",
]

#: The ``work_mem`` a whole set's admission raises its transaction to (never lowers).
#: The distinct donors of a whole set, and the keys and joins that store a photo's
#: channels, are hashed, and at the store's 16MB (``docker-compose.yml``,
#: ``deploy/dev/quadlet``) the planner sorts the set's rows instead. These statements
#: write a table or stream through a cursor, so none runs in parallel, and each hash
#: node of the one backend takes at most this times ``hash_mem_multiplier`` (2).
WHOLE_SET_WORK_MEM = "128MB"
#: ``SET LOCAL work_mem`` to ``:least`` unless it is already higher (``set_config``
#: with ``is_local``), so a store configured above it is never lowered.
RAISE_WORK_MEM = (
    "SELECT set_config('work_mem', CASE WHEN pg_size_bytes(current_setting('work_mem')) "
    "< pg_size_bytes(:least) THEN :least ELSE current_setting('work_mem') END, true)"
)

#: The statements that store the channel of every row of one photo's annotation set,
#: bound to the photo (``:photo``), its set (``:set``) and its channel table
#: (``:table``): the one definition of a stored channel (the module says how). The set
#: and the table are bound as values, not joined, so the planner reads the set's own
#: statistics; the channels are computed in one pass over the set's rows, with the
#: ``*`` pairs and the keys on the inner side of a left join (a row drives every
#: lookup, so no lookup scans the table by code across every set), and each row is
#: rewritten only when its channel changes. The migration that added the column
#: restates them to backfill the photos loaded before it, and a test holds the two to
#: one text.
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


def positive_rows() -> Any:
    """The rows whose qualifier carries no ``NOT``: the rows that can be donated.

    ``qualifier IS NULL`` is kept explicitly, because ``LIKE`` against a null is
    null and would drop the row, and most rows carry no qualifier at all
    (measured on GOA 156: 871,484 of its 875,990 reliable rows).
    """
    return ProteinGOAnnotation.qualifier.is_(None) | ~ProteinGOAnnotation.qualifier.like("%NOT%")


class ChannelSource(NamedTuple):
    """The cut photo that loaded an annotation set, and the channel table it was classified with.

    Where the channels of the set's rows were read: the photo's members say
    whether each protein was reviewed at the cut, and each row of the set carries
    the channel read there (:func:`store_channels`).
    """

    photo_id: uuid.UUID
    table_sha256: str


def _photo_id(value: Any) -> uuid.UUID | None:
    """``value`` as a photo id, or None when it is not one."""
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str):
        try:
            return uuid.UUID(value)
        except ValueError:
            return None
    return None


def channel_source(session: Session, annotation_set_id: object) -> ChannelSource | None:
    """The photo that loaded ``annotation_set_id`` and its channel table, or None.

    The one lookup of a set's photo: ``_photo_sequences.photo_of`` is its photo id.
    Anything that is not an annotation set id (a malformed value) names no photo,
    and so does an answer that is not a photo id.
    """
    try:
        set_id = uuid.UUID(str(annotation_set_id))
    except ValueError:
        return None
    row = session.execute(
        select(CutPhoto.id, CutPhoto.channel_table_sha256).where(
            CutPhoto.annotation_set_id == set_id
        )
    ).one_or_none()
    if row is None:
        return None
    photo = _photo_id(row[0])
    return None if photo is None else ChannelSource(photo, str(row[1]))


def channels_of_the_cut(
    session: Session, annotation_set_id: object, donor_policy: Any
) -> ChannelSource | None:
    """Where the policy's channels are read, or None when it names no channel.

    Asks nothing of the database when the policy names none, so every policy
    stored before channels existed resolves exactly the queries it did.

    :raises ValueError: when the policy names channels over an annotation set
        no photo loaded.
    """
    if not getattr(donor_policy, "evidence_channels", None):
        return None
    source = channel_source(session, annotation_set_id)
    if source is None:
        raise ValueError(
            f"the donor policy admits annotations by their evidence channel, and annotation "
            f"set {annotation_set_id} was loaded by no cut photo: a channel is read at a "
            "photo's cut, with the channel table it was classified with"
        )
    return source


def store_channels(session: Session, photo_id: uuid.UUID) -> int:
    """Store the channel of every row of the photo's annotation set; the rows it changed.

    :data:`STORE_CHANNELS` in the session's transaction, with ``work_mem`` raised
    for its keys and joins. A row that already carries its channel is not written
    again, so a second call changes nothing and a load that added rows to the set
    gives them theirs.
    """
    annotation_set_id, table_sha256 = session.execute(
        select(CutPhoto.annotation_set_id, CutPhoto.channel_table_sha256).where(
            CutPhoto.id == photo_id
        )
    ).one()
    bound = {"photo": photo_id, "set": annotation_set_id, "table": table_sha256}
    _raise_work_mem(session)
    changed = 0
    for statement in STORE_CHANNELS:
        result = session.execute(text(statement), bound)
        if statement.lstrip().startswith("UPDATE"):
            changed += max(int(getattr(result, "rowcount", 0) or 0), 0)
    return changed


def _temporary_table(prefix: str, *columns: Column[Any]) -> Table:
    """A temporary table named ``prefix`` and a fresh suffix, dropped when the transaction ends."""
    return Table(
        f"{prefix}_{uuid.uuid4().hex}",
        MetaData(),
        *columns,
        prefixes=["TEMPORARY"],
        postgresql_on_commit="DROP",
    )


def _raise_work_mem(session: Session) -> None:
    """``SET LOCAL work_mem`` to :data:`WHOLE_SET_WORK_MEM` unless it is already higher."""
    session.execute(text(RAISE_WORK_MEM), {"least": WHOLE_SET_WORK_MEM})


def admit_channels(
    rows: Any, channels: Sequence[str], source: ChannelSource | None, *, whole_set: bool = False
) -> Any:
    """Narrow ``rows`` (a query over ``protein_go_annotation``) to the listed channels.

    The channel each row carries, stored when its photo loaded
    (:func:`store_channels`): an equality on the set's indexed column, with no
    member to join and no key to classify. A row with no channel (a protein no
    member of the photo, a key the table does not list) is admitted by no list.
    ``whole_set`` raises ``work_mem`` for a whole set's distinct donors; it
    executes a statement as the query is built, on the session of ``rows``.

    :raises ValueError: when no photo was resolved for the rows. A caller that
        forgets to resolve it is refused here instead of reading every channel.
    """
    if source is None:
        raise ValueError(
            "the donor policy admits annotations by their evidence channel, and no cut "
            "photo was resolved for the rows it restricts"
        )
    if whole_set:
        _raise_work_mem(rows.session)
    return rows.filter(ProteinGOAnnotation.evidence_channel.in_(list(channels)))


def _restrict_annotations(
    annotations: Any,
    donor_policy: Any,
    channels_at: ChannelSource | None = None,
    *,
    whole_set: bool = False,
) -> Any:
    """The rows of ``annotations`` the policy admits: every reader's one row admission.

    Positive rows always, then the restrictions that act on the ANNOTATION rather
    than on the protein: the evidence codes, the excluded reference prefixes and
    the evidence channels; combined, all apply. ``channels_at`` is where the
    channels are read (:func:`channels_of_the_cut`), and a policy naming channels
    without it is refused, so a reader cannot drop the channels silently.
    ``whole_set`` says the rows are a whole annotation set's (:func:`admit_channels`).
    """
    annotations = annotations.filter(positive_rows())
    if donor_policy is None:
        return annotations

    codes = getattr(donor_policy, "evidence_codes", None)
    if codes:
        annotations = annotations.filter(ProteinGOAnnotation.evidence_code.in_(list(codes)))

    for prefix in getattr(donor_policy, "exclude_reference_prefixes", ()) or ():
        # A row with no reference is not evidence of the excluded kind, so it
        # stays. Left to SQL alone, NOT LIKE against a null drops it silently.
        annotations = annotations.filter(
            (ProteinGOAnnotation.db_reference.is_(None))
            | (~ProteinGOAnnotation.db_reference.startswith(prefix, autoescape=True))
        )

    channels = getattr(donor_policy, "evidence_channels", None)
    if channels:
        annotations = admit_channels(annotations, channels, channels_at, whole_set=whole_set)
    return annotations


def admit_donor_set(query: Any, accession: Any, donor_set_id: str | None) -> Any:
    """Keep the donors ``donor_set_id`` lists; ``query`` unchanged when no set is named.

    ``accession`` is the column naming the donors: the photo's member accession.
    """
    if donor_set_id is None:
        return query
    listed = exists().where(
        QuerySetEntry.query_set_id == uuid.UUID(str(donor_set_id)),
        QuerySetEntry.accession == accession,
    )
    return query.filter(listed)


def donor_set_refusal(session: Session, donor_set_id: str, photo_id: uuid.UUID) -> str | None:
    """Why ``donor_set_id`` may not restrict the donors of a run over ``photo_id``, or None.

    A donor set is a declared set of the members of one photo
    (``declare_photo_member_set``), and the run's donors are the members of its
    photo: a set of another photo's members or of another kind would restrict the
    donors by a list that is not the corpus at this cut, under a record that says
    it is. The predict coordinator and the homology transfer refuse with it.
    """
    try:
        declared = session.get(QuerySet, uuid.UUID(str(donor_set_id)))
    except ValueError:
        declared = None
    if declared is None:
        return (
            f"donor set {donor_set_id} is not a query set; a donor set is a photo_members set "
            f"of photo {photo_id}"
        )
    if declared.source_kind != "photo_members" or declared.cut_photo_id != photo_id:
        return (
            f"donor set {donor_set_id} is a {declared.source_kind} set "
            f"(photo {declared.cut_photo_id}); the donors of this run are the members of "
            f"photo {photo_id}, so only a photo_members set of that photo may restrict them"
        )
    return None


def _admitted_donors(session: Session) -> Table:
    """The empty temporary table of a pool's admitted donors, one row per accession."""
    table = _temporary_table(
        "admitted_donors", Column("protein_accession", String, primary_key=True)
    )
    table.create(session.connection())
    return table


def materialise_accessions(session: Session, accessions: Any) -> Table:
    """The distinct accessions ``accessions`` selects, written once in a temporary table.

    The pool's donors are counted, sized and streamed by three to five
    statements on a cache miss. Each of them reads this table, so the admission
    runs once, here. The table is analysed, so the planner knows its
    size, and lives as long as the session's transaction (``ON COMMIT DROP``).
    """
    table = _admitted_donors(session)
    session.execute(
        insert(table).from_select(["protein_accession"], accessions.distinct().statement)
    )
    session.execute(text(f"ANALYZE {table.name}"))
    return table


def write_accessions(session: Session, accessions: Iterable[str]) -> Table:
    """``accessions`` (distinct) written in the table :func:`materialise_accessions` writes.

    For a build that has read its admitted rows already, so the admission is not
    run again to name the donors: the aspect-separated pool reads its rows once
    for its donors and its aspects (``predict_go_terms._aspect_rows``). One
    ``COPY``, then the same analysis.
    """
    table = _admitted_donors(session)
    raw = session.connection().connection.driver_connection
    with raw.cursor() as cursor:
        with cursor.copy(f"COPY {table.name} (protein_accession) FROM STDIN") as copy:
            for accession in accessions:
                copy.write_row((accession,))
    session.execute(text(f"ANALYZE {table.name}"))
    return table
