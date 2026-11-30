"""Every neighbour a search returned for each query, recorded beside the candidates.

THE GAP IT CLOSES. The similarity-weighted vote (``neighbor_similarity_vote``,
:mod:`protea.core.operations._donor_recount`) divides by the summed similarity
of every neighbour within the depth. The candidate rows carry a neighbour only
through the terms it donated, and the batch drops candidates after the vote
tally: last of all, every term the bank denies about the query
(:mod:`protea.core.denials`). A neighbour every one of whose candidates went
leaves no trace in the rows, so its similarity was missing from the
denominator and the scoring step refused the set. On 2026-11-30 that refused
all twelve similarity-vote scorings of stage S5 of the toy ladder, depths 2, 5
and 30 on the four "every member" windows.

WHAT IS RECORDED. The lists the method's vote tally walked
(``PredictDiagnostics.neighbors_by_aspect``), before any candidate is dropped:
per query and ranked list (an aspect, or the one list of a unified search,
:data:`UNIFIED_ASPECT`), each neighbour's accession and distance, nearest
first, so the n-th entry sat at ``k_position`` n, and its rank in distinct
sequences, numbered by the method's own rule (``dense_sequence_ranks``) over
the same map it was handed, so the record's ranks are the ledgers'. A list the
search returned empty has no row.

WHO WRITES IT, AND WHEN. ``predict_go_terms_batch``, in its own transaction,
with one ``INSERT`` per batch. The consumer commits that transaction before it
publishes the batch's candidates to the write stage, so every query's record
is stored before the last chunk of its batch can close the job, and a batch
delivered twice writes nothing the second time (``ON CONFLICT DO NOTHING``,
as its candidates).

WHO READS IT. ``score_prediction_set``, when a configuration weights the
similarity vote over a set whose receipt says ``neighbourhoods_recorded``:
one ``SELECT`` per chunk of proteins (:func:`read_neighbourhoods`). Nothing
else reads it; the candidate rows, and every reader of them, are unchanged.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from typing import Any

from protea_method._sequence_depth import dense_sequence_ranks
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from protea.core.operations._donor_recount import RecordedNeighbourhood
from protea.infrastructure.orm.models.embedding.prediction_neighbourhood import (
    UNIFIED_ASPECT,
    PredictionNeighbourhood,
)

__all__ = (
    "neighbourhood_rows",
    "read_neighbourhoods",
    "record_neighbourhoods",
)

#: The key ``protea_method`` gives the one list of a unified search.
_UNIFIED_KEY = ""


def neighbourhood_rows(
    queries: Sequence[str],
    neighbors_by_aspect: Mapping[str, Sequence[Sequence[tuple[str, float]]]],
    sequence_keys: Mapping[str, str] | None,
) -> tuple[dict[str, Any], ...]:
    """The record of every query's lists, as rows of ``prediction_neighbourhood`` without the set.

    Args:
        queries: The batch's queries, in the order the search took them.
        neighbors_by_aspect: The lists the vote tally walked, by aspect (``""``
            for the one list of a unified search), each holding one list per
            query, nearest first.
        sequence_keys: The accession-to-sequence map the method was handed to
            number its lists in sequences, or None when it numbered none.

    Returns:
        One row per query and nonempty list.
    """
    rows: list[dict[str, Any]] = []
    for aspect, per_query in neighbors_by_aspect.items():
        for query, neighbours in zip(queries, per_query, strict=True):
            if not neighbours:
                continue
            rows.append(
                {
                    "protein_accession": query,
                    "aspect": UNIFIED_ASPECT if aspect == _UNIFIED_KEY else aspect,
                    "neighbour_accessions": [str(accession) for accession, _ in neighbours],
                    "neighbour_distances": [float(distance) for _, distance in neighbours],
                    "neighbour_sequence_ranks": (
                        None
                        if sequence_keys is None
                        else dense_sequence_ranks(neighbours, sequence_keys)
                    ),
                }
            )
    return tuple(rows)


def record_neighbourhoods(
    session: Session, prediction_set_id: uuid.UUID, rows: Sequence[Mapping[str, Any]]
) -> int:
    """Write one batch's records into its set in one statement; returns how many were offered.

    A record already there is kept: a batch delivered twice found the same
    neighbours the first time, and its candidates are kept the same way.
    """
    if not rows:
        return 0
    session.execute(
        insert(PredictionNeighbourhood).on_conflict_do_nothing(),
        [{"prediction_set_id": prediction_set_id, **row} for row in rows],
    )
    return len(rows)


def read_neighbourhoods(
    session: Session, prediction_set_id: uuid.UUID, proteins: Collection[str]
) -> dict[tuple[str, str], RecordedNeighbourhood]:
    """The records of some proteins of one set, by protein and list, in one query."""
    if not proteins:
        return {}
    table = PredictionNeighbourhood
    found = session.execute(
        select(
            table.protein_accession,
            table.aspect,
            table.neighbour_accessions,
            table.neighbour_distances,
            table.neighbour_sequence_ranks,
        ).where(
            table.prediction_set_id == prediction_set_id,
            table.protein_accession.in_(list(proteins)),
        )
    ).all()
    return {
        (str(protein), str(aspect)): RecordedNeighbourhood(
            accessions=tuple(accessions),
            distances=tuple(float(d) for d in distances),
            sequence_ranks=None if ranks is None else tuple(int(r) for r in ranks),
        )
        for protein, aspect, accessions, distances, ranks in found
    }
