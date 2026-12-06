"""Aspect-separated retrieval on the exact cosine path: each aspect searched among its own donors.

The dense path's aspect-separated retrieval (``aspect_separated_knn``; protea-method's
``aspect_separated_knn``, which ``pipeline.predict`` runs) searches, for each GO aspect, only the
donors of the pool that hold a term of that aspect: a donor is in aspect ``a``'s bank when one
of its rows the donor policy admits (positive, ``_donor_admission._restrict_annotations``)
names a term of ``a``, and the bank keeps the pool's order. Each aspect is one search, with the
same self exclusion (its margin measured on the aspect's donors), ``k`` and distance threshold,
and the lists go to the votes keyed by ``F``, ``P`` and ``C``. With one search over the whole
pool, a query whose nearest donors hold no term of an aspect gets no prediction in it.

The exact path runs the same retrieval with protea-method's public search: one
``fused_cosine.fused_unified_knn`` per aspect, over the aspect's donors and each component's
rows of them (:func:`aspect_lists`), and then ``pipeline.predict_from_neighbours`` with
``aspect_separated`` true. The aspects' donors are read once per process with the pool
(:func:`aspect_members`, one read of the admitted rows' accession and aspect) and kept with it as
positions in the pool's order. An aspect's rows are taken from the pool's for each batch and let
go when its search returns (:func:`take_rows`), so one aspect's copy at most sits beside the
pool: the three copies kept would hold the pool's rows about once more again.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

import numpy as np
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn
from protea.core.domain.aspect import ASPECT_CODES
from protea.core.operations._donor_admission import _restrict_annotations, channels_of_the_cut
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation

__all__ = ["aspect_lists", "aspect_members", "take_rows"]

#: Rows a round trip of the streamed read.
_STREAM_ROWS = 100_000

#: A search over some donors' rows: ``(donor accessions, each component's rows of them)`` to the
#: lists and the GO map, both keyed by ``""``, as ``fused_unified_knn`` returns them.
Search = Callable[[list[str], Any], tuple[dict[str, Any], dict[str, Any]]]


def aspect_members(
    session: Session, request: Any, accessions: Sequence[str], emit: EmitFn
) -> dict[str, np.ndarray]:
    """Each aspect's donors, as ascending positions in the pool's order.

    From one read of the admitted rows of the run's annotation set, their accession and the
    aspect of their term, distinct; a protein with rows outside the pool is not a donor and is
    skipped. Each aspect's count goes to the event the dense path's per-aspect load emits
    (``predict_go_terms_batch.load_references_per_aspect_done``).
    """
    place = {accession: index for index, accession in enumerate(accessions)}
    held: dict[str, list[int]] = {aspect: [] for aspect in ASPECT_CODES}
    rows = (
        session.query(ProteinGOAnnotation.protein_accession, GOTerm.aspect)
        .join(ProteinGOAnnotation.go_term)
        .filter(
            ProteinGOAnnotation.annotation_set_id == request.annotation_set_id,
            GOTerm.aspect.in_(list(ASPECT_CODES)),
        )
    )
    channels = channels_of_the_cut(session, request.annotation_set_id, request.donor_policy)
    admitted = _restrict_annotations(rows, request.donor_policy, channels, whole_set=True)
    for accession, aspect in admitted.distinct().yield_per(_STREAM_ROWS):
        index = place.get(accession)
        if index is not None:
            held[aspect].append(index)
    members = {aspect: np.unique(np.asarray(held[aspect], dtype=np.int64)) for aspect in held}
    for aspect in ASPECT_CODES:
        emit(
            "predict_go_terms_batch.load_references_per_aspect_done",
            None,
            {"aspect": aspect, "references": len(members[aspect]), "source": "database"},
            "info",
        )
    return members


def take_rows(rows: Any, positions: np.ndarray) -> Any:
    """The rows at ``positions``, in that order: of a dense array, a CSR, or each of a tuple of them."""
    if isinstance(rows, tuple):
        return tuple(take_rows(part, positions) for part in rows)
    return rows[positions]


def aspect_lists(
    accessions: Sequence[str],
    rows: Any,
    members: dict[str, np.ndarray],
    queries: int,
    search: Search,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Each aspect's lists and GO map, keyed by ``F``, ``P`` and ``C``, from one search per aspect.

    An aspect without a donor gives every query an empty list, as the dense path's does.
    """
    neighbours: dict[str, Any] = {}
    go_maps: dict[str, Any] = {}
    for aspect in ASPECT_CODES:
        positions = members[aspect]
        if not len(positions):
            neighbours[aspect], go_maps[aspect] = [[] for _ in range(queries)], {}
            continue
        donors = [accessions[index] for index in positions]
        found, go_map = search(donors, take_rows(rows, positions))
        neighbours[aspect], go_maps[aspect] = found[""], go_map[""]
    return neighbours, go_maps
