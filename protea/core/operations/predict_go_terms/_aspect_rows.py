"""The admitted rows of an aspect-separated pool, read once for its donors and its aspects.

Aspect-separated retrieval asks two things of the rows a donor policy admits from
the run's annotation set: the pool's donors (every protein with an admitted row,
whatever its aspect) and, for each aspect, its donors with their annotations
(the index arrays and the annotation arrays of ``_aspect_caches``). Read apart,
a pool built from the store admitted the set's rows twice, and under evidence
channels each admission is a scan of the whole set: on the toy ladder's stage S5
(the review of 2026-11-30), 4,462 s loading pools and 4,629 s building aspects
against 3,543 s of batch compute over its first 52 runs.

ONE READ. The aspect-separated load names the aspects whose index is absent from
disk (:func:`aspects_absent_on_disk`) and hands them to the pool's request
(:class:`AspectsWithThePool`). When the pool is then built from the store, its
donors come from one read of the admitted rows with their aspect
(:func:`read_admitted_rows` with ``donors``): every row names a donor, and a row
of a named aspect also goes to that aspect. The donors are written in the pool's
temporary table (``_donor_admission.write_accessions``) and the aspects are kept
for the build that follows the pool. A pool served from disk reads no rows, and
an aspect it still lacks is read alone, as before.

THE SAME ROWS. Both halves are the rows ``_restrict_annotations`` admits from the
set, and the join to ``go_term`` follows a foreign key that is never null, so it
keeps every row: the donors are the ones the pool's own admission writes, and
each aspect's donors and annotations are the ones the aspect build reads alone
(the Postgres tests compare both).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from sqlalchemy import Table
from sqlalchemy.orm import Session

from protea.core.annotation_intern import intern_string
from protea.core.disk_cache import _aspect_index_path
from protea.core.domain.aspect import ASPECT_CODES as _ASPECTS
from protea.core.operations._donor_admission import (
    _restrict_annotations,
    channels_of_the_cut,
    write_accessions,
)
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation

if TYPE_CHECKING:
    from protea.core.operations.predict_go_terms._batch_op_reference import _PoolRequest

__all__ = [
    "AspectRows",
    "AspectsWithThePool",
    "_pin_annotation_order",
    "_pin_donor_annotation_order",
    "aspects_absent_on_disk",
    "read_admitted_rows",
]

#: Each aspect's donors, and each aspect's donors with their annotation rows.
AspectRows = tuple[dict[str, set[str]], dict[str, dict[str, list[dict[str, Any]]]]]

#: Rows a round trip of the streamed read.
_STREAM_ROWS = 50_000


def _pin_annotation_order(
    aspect_to_go_map: dict[str, dict[str, list[dict[str, Any]]]],
) -> None:
    """Sort every per-donor annotation list in place, deterministically.

    Same defect as the pool's, one level down. The lists are appended in whatever
    order the plan emits, ``disk_cache._build_anno_csr`` flattens them into the CSR
    positionally and ``_csr_lookup`` reads them back in that order, so the order
    freezes into the on-disk CSR exactly as the pool order did. It reaches the
    output because a candidate takes its ``evidence_code`` from the first
    matching row, and the code multiplies the score.

    Sorted here rather than with an ORDER BY because the query that fills these
    scans 11.160.704 rows for release 219, and a sort that size on this Postgres
    is the ``work_mem`` spill pathology. These lists hold tens of entries each,
    so this is linear in rows already in memory. The order is
    :func:`_pin_donor_annotation_order`'s, the one every path reads a donor's
    annotations in.
    """
    for asp_map in aspect_to_go_map.values():
        _pin_donor_annotation_order(asp_map)


def _pin_donor_annotation_order(go_map: dict[str, list[dict[str, Any]]]) -> None:
    """Sort each donor's annotation list in place: by term, then evidence code, then qualifier.

    The one order every predict path reads a donor's annotations in: the aspect-separated
    pool (:func:`_pin_annotation_order`) and the loader of the unified, exact and fused
    paths (``_FeatureLoadingMixin._load_annotations_for``). A candidate shows, and a scoring
    configuration's evidence weights read, the first row of its nearest donor's term, so a
    donor holding a term under several evidence codes or qualifiers shows the same row on
    every path, whatever order the database returned its rows in. Codes and qualifiers
    compare as strings by code point, a missing one first.
    """
    for anns in go_map.values():
        anns.sort(
            key=lambda a: (
                a["go_term_id"],
                a["evidence_code"] or "",
                a["qualifier"] or "",
            )
        )


def read_admitted_rows(
    session: Session,
    annotation_set_id: uuid.UUID,
    donor_policy: Any,
    aspects: Sequence[str],
    *,
    donors: set[str] | None = None,
) -> AspectRows:
    """Each of ``aspects`` with its donors and their annotations, from one read of the admitted rows.

    The positive rows the policy admits (``_donor_admission._restrict_annotations``,
    a whole set's admission), the ones the pool admits its donors through.
    ``donors``, when given, receives the accession of every admitted row of the
    set, whatever its aspect, and the read covers every aspect for it; without it
    only ``aspects`` are read.
    """
    by_aspect: dict[str, set[str]] = {asp: set() for asp in aspects}
    go_maps: dict[str, dict[str, list[dict[str, Any]]]] = {asp: {} for asp in aspects}
    in_the_set = ProteinGOAnnotation.annotation_set_id == annotation_set_id
    rows = session.query(
        ProteinGOAnnotation.protein_accession,
        GOTerm.aspect,
        ProteinGOAnnotation.go_term_id,
        ProteinGOAnnotation.qualifier,
        ProteinGOAnnotation.evidence_code,
    ).join(ProteinGOAnnotation.go_term)
    if donors is None:
        rows = rows.filter(in_the_set, GOTerm.aspect.in_(list(aspects)))
    else:
        rows = rows.filter(in_the_set)
    channels_at = channels_of_the_cut(session, annotation_set_id, donor_policy)
    admitted = _restrict_annotations(rows, donor_policy, channels_at, whole_set=True)
    for acc, asp, go_term_id, qualifier, evidence_code in admitted.yield_per(_STREAM_ROWS):
        if donors is not None:
            donors.add(acc)
        if asp not in by_aspect:
            continue
        by_aspect[asp].add(acc)
        go_maps[asp].setdefault(acc, []).append(
            {
                "go_term_id": go_term_id,
                # Flyweight; see ``protea.core.annotation_intern``.
                "qualifier": intern_string(qualifier),
                "evidence_code": intern_string(evidence_code),
            }
        )
    _pin_annotation_order(go_maps)
    return by_aspect, go_maps


def aspects_absent_on_disk(request: _PoolRequest) -> list[str]:
    """The aspects of ``request`` whose index no build has written, which its build reads.

    Only the index file is looked for: an aspect whose index is present but stale
    is found by ``_aspect_caches._find_missing_aspects`` once the pool is loaded,
    and read alone then.
    """
    ecid, asid, d = request.embedding_config_id, request.annotation_set_id, request.discriminator
    return [asp for asp in _ASPECTS if not _aspect_index_path(ecid, asid, asp, d).exists()]


class AspectsWithThePool:
    """The aspects a pool's build reads with its donors, and what it read for them.

    Made by the aspect-separated load, carried by the pool's request, filled when
    the pool's donors are written from the store (:meth:`write_donors`) and taken
    once by the aspect build that follows (:meth:`take`). It holds nothing when the
    pool came from disk.
    """

    def __init__(self, aspects: Sequence[str]) -> None:
        self.aspects = tuple(aspects)
        self._read: AspectRows | None = None

    def write_donors(self, session: Session, annotation_set_id: uuid.UUID, policy: Any) -> Table:
        """Read the admitted rows once, keep the aspects, write the donors; their table."""
        donors: set[str] = set()
        self._read = read_admitted_rows(
            session, annotation_set_id, policy, self.aspects, donors=donors
        )
        return write_accessions(session, donors)

    def take(self, aspects: Sequence[str]) -> AspectRows | None:
        """``aspects`` as read with the donors, or None unless all of them were read.

        Taken once: what was read is released either way, so an aspect read alone
        after it never sits in memory beside a second copy.
        """
        read, self._read = self._read, None
        if read is None or not set(aspects) <= set(self.aspects):
            return None
        by_aspect, go_maps = read
        return {a: by_aspect[a] for a in aspects}, {a: go_maps[a] for a in aspects}
