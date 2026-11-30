"""Every neighbour a search returned for one query, recorded beside its candidates.

A candidate set's rows name a neighbour only through the terms it donated: each
row's donor ledger holds the donors of its own term. A neighbour every one of
whose candidates was dropped before the write, for instance because each term
it donated was a denial of the query, leaves no trace in them. Its similarity
then cannot be summed into the denominator of the similarity-weighted vote
(``neighbor_similarity_vote``, ``protea.core.operations._donor_recount``),
which is the summed similarity of every neighbour within the depth, and the
scoring step refused the whole set (stage S5 of the toy ladder, 2026-11-30: all
twelve similarity-vote scorings of the four "every member" windows).

One row per prediction set, query and ranked list holds that list as the
search returned it, nearest first, so the n-th entry is the neighbour at
``k_position`` n: its accession, its distance and its rank counted in distinct
sequences, as three aligned arrays. A search that ranks each aspect's
neighbours on its own (``aspect_separated_knn``) writes one row per aspect; one
that ranks one list for every aspect writes one row under
:data:`UNIFIED_ASPECT`. A list the search returned empty has no row.

The distances are ``double precision``, as the ledger's ``donor_distances``,
so a ledger's donor and the record's entry at its position carry the same
number. Written by ``predict_go_terms_batch``, read by ``score_prediction_set``
(``protea.core.operations._neighbourhood_record``).
"""

from __future__ import annotations

import uuid
from typing import ClassVar

from sqlalchemy import CheckConstraint, ForeignKey, Integer, String
from sqlalchemy.dialects.postgresql import ARRAY, DOUBLE_PRECISION, UUID
from sqlalchemy.orm import Mapped, mapped_column

from protea.infrastructure.orm.base import Base

#: The aspect a search that ranks one list for every aspect records its list
#: under. Not an aspect code, and not empty, so a reader of the table sees it.
UNIFIED_ASPECT = "*"

#: The three arrays describe the same neighbours: the n-th distance and the
#: n-th rank are the n-th accession's. The ranks are absent as a whole when the
#: run counted nothing in sequences, never in part.
ALIGNED_CHECK = (
    "cardinality(neighbour_distances) = cardinality(neighbour_accessions) "
    "AND (neighbour_sequence_ranks IS NULL "
    "OR cardinality(neighbour_sequence_ranks) = cardinality(neighbour_accessions))"
)
#: A list the search returned empty has no row, rather than an empty one.
NOT_EMPTY_CHECK = "cardinality(neighbour_accessions) > 0"
#: One of the three GO aspects, or the one list of a unified search.
ASPECT_CHECK = "aspect IN ('P', 'F', 'C', '*')"


class PredictionNeighbourhood(Base):
    """One query's neighbours in one ranked list of one prediction set, nearest first.

    Every neighbour a ``predict_go_terms`` search returned for one query, per
    ranked list: one row per prediction set, query and aspect (``*`` for the one
    list of a unified search), holding the neighbours nearest first as three
    aligned arrays, their accessions, their distances (double precision, as the
    donor ledgers') and their ranks in distinct sequences
    (``ck_prediction_neighbourhood_aligned``; an empty list has no row). Written
    by the batch before any candidate is dropped, so a neighbour all of whose
    candidates were denied is still in its query's neighbourhood, which the
    similarity-weighted vote divides by (:doc:`/architecture/scoring`). About
    36 bytes per neighbour with its index entry: 3.3 kB per query at depth 30
    in three aspects. Deleted with its set.
    """

    __tablename__ = "prediction_neighbourhood"
    implements_concepts: ClassVar[tuple[str, ...]] = ("neighbourhood_vote",)
    __table_args__ = (
        CheckConstraint(ALIGNED_CHECK, name="ck_prediction_neighbourhood_aligned"),
        CheckConstraint(NOT_EMPTY_CHECK, name="ck_prediction_neighbourhood_not_empty"),
        CheckConstraint(ASPECT_CHECK, name="ck_prediction_neighbourhood_aspect"),
    )

    prediction_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "prediction_set.id",
            ondelete="CASCADE",
            name="fk_prediction_neighbourhood_prediction_set_id",
        ),
        primary_key=True,
    )
    #: The query.
    protein_accession: Mapped[str] = mapped_column(String, primary_key=True)
    #: ``P``, ``F`` or ``C`` for a list ranked aspect by aspect, ``*`` for the
    #: one list of a unified search.
    aspect: Mapped[str] = mapped_column(String(1), primary_key=True)
    #: The neighbours, nearest first: the n-th sat at ``k_position`` n.
    neighbour_accessions: Mapped[list[str]] = mapped_column(ARRAY(String), nullable=False)
    #: The distance from the query to each, as the donor ledgers store it.
    neighbour_distances: Mapped[list[float]] = mapped_column(
        ARRAY(DOUBLE_PRECISION), nullable=False
    )
    #: Each one's rank counted in distinct sequences, numbered as the ledgers
    #: number ``donor_sequence_ranks``; NULL when the run counted nothing in
    #: sequences.
    neighbour_sequence_ranks: Mapped[list[int] | None] = mapped_column(
        ARRAY(Integer), nullable=True
    )
