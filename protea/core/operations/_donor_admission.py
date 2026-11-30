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

THE CHANNEL OF A ROW IS READ AT THE PHOTO'S CUT. ``evidence_channels`` admits a
row whose evidence channel (``protea.core.cut_photo.channels.CHANNELS``) is
listed. A channel is a function of the row's code, its reference class and
whether the protein was reviewed at the cut (``cut_photo_member.superset``),
declared as the channel table the photo was classified with and computed in SQL
by ``evidence_channel_of``. An annotation set no photo loaded has no cut to read a
channel at, so a policy naming channels over one is refused rather than read
against another photo's table.

STORED ONCE A SET CARRIES THEM ALL, COMPUTED UNTIL THEN. A row's channel never
changes once its photo is loaded, so it is stored with the row
(``protein_go_annotation.evidence_channel``, by ``_evidence_channel_store``): a
photo's load stores its set's, and the ``store_evidence_channels`` operation fills
the sets loaded before the column existed, in committed batches. A set whose rows
all carry their channel says so (``cut_photo.evidence_channels_stored_at``, read
with the photo: ``ChannelSource.channels_stored``), and a policy's channels are
then an equality on the stored column. Until then they are computed as the rows
are read, as below; both admit the same rows (the Postgres tests hold them to
each other on a set filled to the half).

THE CHANNEL IS NOT COMPUTED ROW BY ROW. ``evidence_channel_of`` is a SQL function
the planner cannot inline, and a cut holds 15 to 22 million positive rows. A code
that decides its channel alone (every code but ``IEA``: the table gives it one
``*`` row per review state) is matched by an uncorrelated, hashed lookup of the
(code, review state) pairs whose channel is listed. An ``IEA`` row's channel
depends on its reference and with/from, so the distinct (reference, with/from)
keys of the rows read are classified once, under both review states, and the
rows are joined to the admitted keys. A missing reference or with/from is keyed
as the empty string, which ``evidence_channel_of`` reads alike (the Postgres
tests pin both the equality of the two predicates and that reading).

A LIST NO REFERENCE CAN REACH BUILDS NO KEYS. The keys add a row to what the
(code, review state) lookup admits only through a channel the table gives an
``IEA`` row by its reference class: one of its rows other than ``*``
(``ChannelSource.channels_by_reference``). A list naming none of them (truth,
curated, phylogenetic or no data, alone or together) admits exactly the rows
the lookup admits, so neither the keys nor their join are built: for every
electronic key the function returns a channel the list does not name, or none.

A WHOLE SET WRITES ITS KEYS ONCE. The pool and the aspect build admit the rows
of a whole annotation set (``whole_set``). Their admitted electronic keys are
written once, in a temporary table of the transaction that is analysed before
the rows are joined to it, so the planner sizes that join by the keys it holds
and hashes them, instead of sorting every row of the set by its key. The
transaction's ``work_mem`` is raised to :data:`WHOLE_SET_WORK_MEM`, never
lowered, for that join, the member join and the distinct donors. A reader of a
few accessions (a batch's donations, the homology transfer, the self prior)
classifies its own keys inline, as before.

A DECLARED SET RESTRICTS DONORS, NOT ROWS. ``donor_set_id`` names a set of photo
members (``declare_photo_member_set``); the pool admits only the proteins it
lists, by one ``EXISTS`` semi-join on ``query_set_entry`` (unique on the set and
the accession), and so does the homology transfer. Donations are read only for
the pool's neighbours, so the loader needs no second copy of it.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Any, NamedTuple

from sqlalchemy import (
    Boolean,
    Column,
    MetaData,
    String,
    Table,
    and_,
    column,
    exists,
    func,
    insert,
    or_,
    select,
    text,
    true,
    tuple_,
    values,
)
from sqlalchemy.orm import Session, aliased

from protea.core.cut_photo.channels import ANY_REFERENCE
from protea.core.cut_photo.formats import AUTOMATIC_CODE
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.annotation.evidence_channel import EvidenceChannel
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry

__all__ = [
    "WHOLE_SET_WORK_MEM",
    "ChannelSource",
    "admit_channels",
    "admit_donor_set",
    "channel_source",
    "channels_at_the_photo",
    "channels_of_the_cut",
    "donor_set_refusal",
    "materialise_accessions",
    "positive_rows",
    "raise_work_mem",
    "read_channels_by_reference",
    "write_accessions",
]

#: The ``work_mem`` a whole set's admission, and a store of its channels, raise their
#: transaction to (never lowering it). The admitted electronic keys, the photo's
#: members and the distinct donors are each hashed, and at the store's 16MB
#: (``docker-compose.yml``, ``deploy/dev/quadlet``) the planner sorts the set's rows
#: instead. These statements write a table or stream through a cursor, so none runs in
#: parallel, and each hash node of the one backend takes at most this times
#: ``hash_mem_multiplier`` (2 by default).
WHOLE_SET_WORK_MEM = "128MB"


def positive_rows() -> Any:
    """The rows whose qualifier carries no ``NOT``: the rows that can be donated.

    ``qualifier IS NULL`` is kept explicitly, because ``LIKE`` against a null is
    null and would drop the row, and most rows carry no qualifier at all
    (measured on GOA 156: 871,484 of its 875,990 reliable rows).
    """
    return ProteinGOAnnotation.qualifier.is_(None) | ~ProteinGOAnnotation.qualifier.like("%NOT%")


class ChannelSource(NamedTuple):
    """The cut photo that loaded an annotation set, and the channel table it was classified with.

    Where the channels of the set's rows are read: the photo's members say
    whether each protein was reviewed at the cut.

    ``channels_by_reference`` are the channels the table gives an ``IEA`` row by
    its reference class (:func:`read_channels_by_reference`); None when they were
    not read, which builds the electronic keys whatever the list names.
    ``channels_stored`` says every row of the set carries its channel
    (``cut_photo.evidence_channels_stored_at``), so the stored column is read;
    False computes the channels as the rows are read.
    """

    photo_id: uuid.UUID
    table_sha256: str
    channels_by_reference: frozenset[str] | None = None
    channels_stored: bool = False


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
    and so does an answer that is not a photo id. It says whether the set's rows
    all carry their stored channel.
    """
    try:
        set_id = uuid.UUID(str(annotation_set_id))
    except ValueError:
        return None
    row = session.execute(
        select(
            CutPhoto.id, CutPhoto.channel_table_sha256, CutPhoto.evidence_channels_stored_at
        ).where(CutPhoto.annotation_set_id == set_id)
    ).one_or_none()
    if row is None:
        return None
    photo = _photo_id(row[0])
    if photo is None:
        return None
    return ChannelSource(photo, str(row[1]), channels_stored=isinstance(row[2], datetime))


def channels_at_the_photo(photo: Any) -> ChannelSource:
    """Where the channels of a loaded photo's rows are read: ``photo`` is its ``cut_photo`` row.

    For a reader that holds the photo already (the homology transfer); the same
    source :func:`channel_source` reads by the photo's set.
    """
    return ChannelSource(
        photo.id,
        str(photo.channel_table_sha256),
        channels_stored=photo.evidence_channels_stored_at is not None,
    )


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
    if source.channels_stored:
        return source
    by_reference = read_channels_by_reference(session, source.table_sha256)
    return source._replace(channels_by_reference=by_reference)


def read_channels_by_reference(session: Session, table_sha256: str) -> frozenset[str]:
    """The channels the table ``table_sha256`` gives an ``IEA`` row by its reference class.

    Its ``IEA`` rows other than ``*``: the only channels an electronic key can add
    to what the (code, review state) lookup admits. A version of the table is
    written once and never changed, so this is a fact of the photo, not of the run.
    """
    found = session.execute(
        select(EvidenceChannel.channel)
        .where(
            EvidenceChannel.table_sha256 == table_sha256,
            EvidenceChannel.evidence_code == AUTOMATIC_CODE,
            EvidenceChannel.reference_class != ANY_REFERENCE,
        )
        .distinct()
    ).scalars()
    return frozenset(str(channel) for channel in found)


def _key(field: Any) -> Any:
    """A reference or with/from as an electronic key: a missing one is the empty string."""
    return func.coalesce(field, "")


def _admitted_electronic_keys(rows: Any, channels: list[str], table_sha256: str) -> Any:
    """The (reference, with/from, review state) keys of the ``IEA`` rows of ``rows`` that are admitted.

    Each distinct key of the rows read is classified once per review state with
    the photo's table, rather than once per row. A ``SELECT``: inlined as a
    subquery, or written once (:func:`_written_electronic_keys`).
    """
    keys = (
        rows.with_entities(
            _key(ProteinGOAnnotation.db_reference).label("db_reference"),
            _key(ProteinGOAnnotation.with_from).label("with_from"),
        )
        .filter(ProteinGOAnnotation.evidence_code == AUTOMATIC_CODE)
        .distinct()
        .subquery("electronic_keys")
    )
    review = values(column("reviewed", Boolean), name="review_state").data([(False,), (True,)])
    channel = func.evidence_channel_of(
        table_sha256, AUTOMATIC_CODE, keys.c.db_reference, keys.c.with_from, review.c.reviewed
    )
    return (
        select(keys.c.db_reference, keys.c.with_from, review.c.reviewed)
        .select_from(keys.join(review, true()))
        .where(channel.in_(channels))
    )


def _temporary_table(prefix: str, *columns: Column[Any]) -> Table:
    """A temporary table named ``prefix`` and a fresh suffix, dropped when the transaction ends."""
    return Table(
        f"{prefix}_{uuid.uuid4().hex}",
        MetaData(),
        *columns,
        prefixes=["TEMPORARY"],
        postgresql_on_commit="DROP",
    )


def _written_electronic_keys(rows: Any, channels: list[str], table_sha256: str) -> Table:
    """The admitted electronic keys of ``rows``, written once in an analysed temporary table.

    No index: the rows are hashed against it, and the analysis gives the planner
    its true size, which the inline subquery's estimate does not.
    """
    session = rows.session
    table = _temporary_table(
        "admitted_electronic_keys",
        Column("db_reference", String, nullable=False),
        Column("with_from", String, nullable=False),
        Column("reviewed", Boolean, nullable=False),
    )
    table.create(session.connection())
    session.execute(
        insert(table).from_select(
            ["db_reference", "with_from", "reviewed"],
            _admitted_electronic_keys(rows, channels, table_sha256),
        )
    )
    session.execute(text(f"ANALYZE {table.name}"))
    return table


def raise_work_mem(executor: Any) -> None:
    """``SET LOCAL work_mem`` to :data:`WHOLE_SET_WORK_MEM` unless it is already higher.

    ``executor`` is a session or a connection; the setting lasts as long as its
    transaction (``set_config`` with ``is_local``).
    """
    executor.execute(
        text(
            "SELECT set_config('work_mem', CASE WHEN pg_size_bytes(current_setting('work_mem')) "
            "< pg_size_bytes(:least) THEN :least ELSE current_setting('work_mem') END, true)"
        ),
        {"least": WHOLE_SET_WORK_MEM},
    )


def _a_reference_can_admit(listed: list[str], source: ChannelSource) -> bool:
    """Whether an electronic key can admit a row the (code, review state) lookup does not.

    True when the table's channels by reference were not read, so the keys are
    built whenever it is not known that they add nothing.
    """
    by_reference = source.channels_by_reference
    return by_reference is None or not by_reference.isdisjoint(listed)


def admit_channels(
    rows: Any, channels: Sequence[str], source: ChannelSource | None, *, whole_set: bool = False
) -> Any:
    """Narrow ``rows`` (a query over ``protein_go_annotation``) to the listed channels.

    Joins the photo's member row of each annotated protein, one per accession by
    the member table's key, for the review state the channel depends on. A code
    with a ``*`` row is admitted by its (code, review state) pair; an ``IEA`` row
    by its key among the admitted electronic keys, which are built only when a
    listed channel can come from a reference. ``whole_set`` writes those keys
    once and raises ``work_mem`` (the module says why); it executes statements
    as the query is built, on the session of ``rows``. A set whose rows all carry
    their channel (``source.channels_stored``) is read on the stored column
    instead: no member, no key, no function.

    :raises ValueError: when no photo was resolved for the rows. A caller that
        forgets to resolve it is refused here instead of reading every channel.
    """
    if source is None:
        raise ValueError(
            "the donor policy admits annotations by their evidence channel, and no cut "
            "photo was resolved for the rows it restricts"
        )
    listed = list(channels)
    if whole_set:
        raise_work_mem(rows.session)
    if source.channels_stored:
        return rows.filter(ProteinGOAnnotation.evidence_channel.in_(listed))
    return _computed_channels(rows, listed, source, whole_set=whole_set)


def _computed_channels(
    rows: Any, listed: list[str], source: ChannelSource, *, whole_set: bool
) -> Any:
    """``rows`` narrowed to the listed channels computed as they are read (the module says how)."""
    member = aliased(CutPhotoMember, name="channel_member")
    by_code = tuple_(ProteinGOAnnotation.evidence_code, member.superset).in_(
        select(EvidenceChannel.evidence_code, EvidenceChannel.reviewed).where(
            EvidenceChannel.table_sha256 == source.table_sha256,
            EvidenceChannel.reference_class == ANY_REFERENCE,
            EvidenceChannel.channel.in_(listed),
        )
    )
    on_the_member = rows.join(
        member,
        and_(
            member.photo_id == source.photo_id,
            member.accession == ProteinGOAnnotation.protein_accession,
        ),
    )
    if not _a_reference_can_admit(listed, source):
        return on_the_member.filter(by_code)
    electronic = (
        _written_electronic_keys(rows, listed, source.table_sha256)
        if whole_set
        else _admitted_electronic_keys(rows, listed, source.table_sha256).subquery(
            "admitted_electronic_keys"
        )
    )
    return on_the_member.outerjoin(
        electronic,
        and_(
            ProteinGOAnnotation.evidence_code == AUTOMATIC_CODE,
            electronic.c.db_reference == _key(ProteinGOAnnotation.db_reference),
            electronic.c.with_from == _key(ProteinGOAnnotation.with_from),
            electronic.c.reviewed == member.superset,
        ),
    ).filter(or_(by_code, electronic.c.reviewed.is_not(None)))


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
