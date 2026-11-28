"""Which annotation rows a donor policy admits: one definition for every reader.

Four readers apply a donor policy to the rows of an annotation set: the reference
pool's query (``_ReferenceMixin._reference_pool_query``), the build of the
per-aspect indices and their annotation arrays (``_collect_aspect_annotations``),
the per-batch donation loader (``_fetch_annotation_chunk``) and the homology
transfer's donor rows (``_homology_transfer_inputs.donor_rows``). A fifth reads a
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
listed. A photo's rows are stored without their channel, which is a function of
the row's code, its reference class and whether the protein was reviewed at the
cut (``cut_photo_member.superset``), declared as the channel table the photo was
classified with and computed in SQL by ``evidence_channel_of``. An annotation set
no photo loaded has no cut to read a channel at, so a policy naming channels over
one is refused rather than read against another photo's table.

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

A DECLARED SET RESTRICTS DONORS, NOT ROWS. ``donor_set_id`` names a set of photo
members (``declare_photo_member_set``); the pool admits only the proteins it
lists, by one ``EXISTS`` semi-join on ``query_set_entry`` (unique on the set and
the accession), and so does the homology transfer. Donations are read only for
the pool's neighbours, so the loader needs no second copy of it.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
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
    "ChannelSource",
    "admit_channels",
    "admit_donor_set",
    "channel_source",
    "channels_of_the_cut",
    "donor_set_refusal",
    "materialise_accessions",
    "positive_rows",
]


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


def _key(field: Any) -> Any:
    """A reference or with/from as an electronic key: a missing one is the empty string."""
    return func.coalesce(field, "")


def _admitted_electronic_keys(rows: Any, channels: list[str], table_sha256: str) -> Any:
    """The (reference, with/from, review state) keys of the ``IEA`` rows of ``rows`` that are admitted.

    Each distinct key of the rows read is classified once per review state with
    the photo's table, rather than once per row.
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
        .subquery("admitted_electronic_keys")
    )


def admit_channels(rows: Any, channels: Sequence[str], source: ChannelSource | None) -> Any:
    """Narrow ``rows`` (a query over ``protein_go_annotation``) to the listed channels.

    Joins the photo's member row of each annotated protein, one per accession by
    the member table's key, for the review state the channel depends on. A code
    with a ``*`` row is admitted by its (code, review state) pair; an ``IEA`` row
    by its key among the admitted electronic keys.

    :raises ValueError: when no photo was resolved for the rows. A caller that
        forgets to resolve it is refused here instead of reading every channel.
    """
    if source is None:
        raise ValueError(
            "the donor policy admits annotations by their evidence channel, and no cut "
            "photo was resolved for the rows it restricts"
        )
    listed = list(channels)
    electronic = _admitted_electronic_keys(rows, listed, source.table_sha256)
    member = aliased(CutPhotoMember, name="channel_member")
    by_code = tuple_(ProteinGOAnnotation.evidence_code, member.superset).in_(
        select(EvidenceChannel.evidence_code, EvidenceChannel.reviewed).where(
            EvidenceChannel.table_sha256 == source.table_sha256,
            EvidenceChannel.reference_class == ANY_REFERENCE,
            EvidenceChannel.channel.in_(listed),
        )
    )
    return (
        rows.join(
            member,
            and_(
                member.photo_id == source.photo_id,
                member.accession == ProteinGOAnnotation.protein_accession,
            ),
        )
        .outerjoin(
            electronic,
            and_(
                ProteinGOAnnotation.evidence_code == AUTOMATIC_CODE,
                electronic.c.db_reference == _key(ProteinGOAnnotation.db_reference),
                electronic.c.with_from == _key(ProteinGOAnnotation.with_from),
                electronic.c.reviewed == member.superset,
            ),
        )
        .filter(or_(by_code, electronic.c.reviewed.is_not(None)))
    )


def _restrict_annotations(
    annotations: Any, donor_policy: Any, channels_at: ChannelSource | None = None
) -> Any:
    """The rows of ``annotations`` the policy admits: every reader's one row admission.

    Positive rows always, then the restrictions that act on the ANNOTATION rather
    than on the protein: the evidence codes, the excluded reference prefixes and
    the evidence channels; combined, all apply. ``channels_at`` is where the
    channels are read (:func:`channels_of_the_cut`), and a policy naming channels
    without it is refused, so a reader cannot drop the channels silently.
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
        annotations = admit_channels(annotations, channels, channels_at)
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


def materialise_accessions(session: Session, accessions: Any) -> Table:
    """The distinct accessions ``accessions`` selects, written once in a temporary table.

    The pool's donors are counted, sized and streamed by three to five
    statements on a cache miss. Each of them reads this table, so the admitted
    rows are scanned once, here. The table is analysed, so the planner knows its
    size, and lives as long as the session's transaction (``ON COMMIT DROP``).
    """
    table = Table(
        f"admitted_donors_{uuid.uuid4().hex}",
        MetaData(),
        Column("protein_accession", String, primary_key=True),
        prefixes=["TEMPORARY"],
        postgresql_on_commit="DROP",
    )
    table.create(session.connection())
    session.execute(
        insert(table).from_select(["protein_accession"], accessions.distinct().statement)
    )
    session.execute(text(f"ANALYZE {table.name}"))
    return table
