"""A source's rows on a window: its stored scores, restored, and each row's stratum key.

The scores are the set's as the evaluator reads them (``method_rows``: a method's
``go_prediction`` rows or a scored set's arrays), for the window's targets, made
hierarchy-consistent under the window's ancestry before anything is dropped. The
stratum keys beyond the cell and the source are read from what the source stored
about its rows, at the window's opening cut:

- **a homology vote**: its evidence artifact names each row's best voter (the donor,
  its sequence, the local identity and the alignment length, whether it is a twin);
- **a nearest neighbour**: its candidate rows name each row's donors with their
  rank, the closest one (the smallest rank) is the best donor, and its identity to
  the target is the hit of the cut's homology table between the two sequences (100
  for a twin, no band for no hit);
- **a source without donors**: the target's own placement band, and its own route
  for its own annotations (no route otherwise).

A row the restoration added (an ancestor the source left out, such as an aspect's
root) takes the donor of the descendant that raised it, the highest-scoring one.

**A fit reads them as columns.** A fit's rows are held as integer codes for the
proteins and the terms (:class:`Vocabulary`, one per fit), the scores as float64 (the
isotonic maps' block starts are the scores themselves, so a narrower type would change
the maps) and the attributes as codes into a few strings; a window is read and restored
in batches of whole targets of about :data:`ROWS_PER_BATCH` stored rows
(:func:`stored_score_batches`), and a batch's route and band are read as columns
(:mod:`protea.core.operations._calibration_attribute_columns`). A restoration is the same per protein whatever else its
table holds, and its output is ordered by protein, so the batches of a window, read in
protein order, give the rows and the counts one read of the window gives. The applies
read a set's rows as lists (:func:`restored`, :func:`row_attributes`), and those are the
reference the columns are tested against.

The route is a member's admission route at the photo, its first flag in the order
truth, superset, curated, neighbour. The identity is local (MMseqs2's ``fident``)
or global (``nident / max(qlen, slen)``) as the fit declares.
"""

from __future__ import annotations

import io
import tempfile
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify, fetch_verified_to_file
from protea.core.calibration.calibration_stratum import NO_ROUTE, UNDECLARED, band_of
from protea.core.cut_photo.members import admission_route
from protea.core.homology import transfer
from protea.core.operating_point.hierarchy import RestorationCounts, restore_with_counts
from protea.core.operating_point.window_fields import prediction_set_row
from protea.core.operations._calibration_frame import CalibrationRefused, WindowSide
from protea.core.operations._evaluate_prediction_set_artifacts import WritePredictionsContext
from protea.core.operations._homology_transfer_inputs import sequence_lengths
from protea.core.operations._method_score_predictions import method_rows, refuse_unless_scored
from protea.core.window_placement import identity_percent, placement_of_window
from protea.infrastructure.orm.models.annotation.homology_table import HomologyTable

#: The member flags a route is read from, as the photo stores them.
_MEMBER_FLAGS = (
    "SELECT accession, truth, superset, curated, neighbour, sequence_md5 FROM cut_photo_member "
    "WHERE photo_id = :p AND accession = ANY(:a)"
)

#: Each candidate row's closest donor: the smallest rank, then the smallest distance.
_BEST_DONOR = (
    "SELECT DISTINCT ON (p.protein_accession, t.go_id) p.protein_accession, t.go_id, "
    "p.ref_protein_accession FROM go_prediction p JOIN go_term t ON t.id = p.go_term_id "
    "WHERE p.prediction_set_id = :s AND p.protein_accession = ANY(:a) "
    "ORDER BY p.protein_accession, t.go_id, p.k_position NULLS LAST, p.distance NULLS LAST, "
    "p.ref_protein_accession"
)


def set_row(session: Session, prediction_set_id: str) -> dict[str, Any]:
    """The whole ``prediction_set`` row of an input, or a refusal."""
    row = prediction_set_row(session, prediction_set_id)
    if row is None:
        raise CalibrationRefused(f"prediction set {prediction_set_id} is not in prediction_set")
    return row


#: About how many stored rows a fit reads, restores and keys at once: a window is read in
#: batches of whole targets sized from the rows per target read so far, so no copy a fit
#: makes of a window's rows grows with the window.
ROWS_PER_BATCH = 1 << 19

#: The targets of a window's first batch, before any row per target is known.
FIRST_BATCH_TARGETS = 64


def stored_scores(session: Session, prediction_set_id: str, targets: Sequence[str]) -> pa.Table:
    """``(protein_accession, go_id, score)`` of the set for ``targets``, as the evaluator reads it."""
    key = uuid.UUID(str(prediction_set_id))
    refuse_unless_scored(session, key)
    rows = method_rows(session, WritePredictionsContext(key, set(targets), ""))
    if rows["method_score"].null_count:
        raise CalibrationRefused(f"prediction set {prediction_set_id} stores rows without a score")
    return rows.rename_columns(["protein_accession", "go_id", "score"])


def stored_score_batches(
    session: Session, prediction_set_id: str, targets: Sequence[str]
) -> Iterator[pa.Table]:
    """The set's stored scores for ``targets``, in batches of whole targets in protein order.

    Each batch is what :func:`stored_scores` reads for its targets; the targets are
    taken in sorted order, so batch after batch the rows are those of one read, and a
    batch holds about :data:`ROWS_PER_BATCH` rows (the next batch's targets are sized by
    the rows per target read so far).
    """
    key = uuid.UUID(str(prediction_set_id))
    refuse_unless_scored(session, key)
    ordered = sorted(set(targets))
    start, size, read = 0, FIRST_BATCH_TARGETS, 0
    while start < len(ordered):
        batch = ordered[start : start + size]
        rows = method_rows(session, WritePredictionsContext(key, set(batch), ""))
        if rows["method_score"].null_count:
            raise CalibrationRefused(
                f"prediction set {prediction_set_id} stores rows without a score"
            )
        start += len(batch)
        read += rows.num_rows
        size = max(1, int(ROWS_PER_BATCH * start / max(read, 1)))
        yield rows.rename_columns(["protein_accession", "go_id", "score"])


def protein_batches(table: pa.Table) -> Iterator[pa.Table]:
    """``table``'s rows in batches of whole proteins, in protein order, about
    :data:`ROWS_PER_BATCH` rows each (a lower level's out-of-fold rows on a window)."""
    if table.num_rows == 0:
        return
    order = pc.sort_indices(table, sort_keys=[("protein_accession", "ascending")])
    table = table.take(order)
    proteins = table["protein_accession"].combine_chunks()
    changes = np.flatnonzero(
        np.asarray(pc.not_equal(proteins[1:], proteins[:-1]).to_numpy(zero_copy_only=False))
    )
    starts = np.concatenate(([0], changes + 1, [table.num_rows]))
    begin = 0
    for at in range(1, starts.size):
        end = int(starts[at])
        if end - begin >= ROWS_PER_BATCH or at == starts.size - 1:
            yield table.slice(begin, end - begin)
            begin = end


@dataclass
class Vocabulary:
    """Strings coded as integers in order of first appearance: one fit's proteins or terms.

    Only the distinct strings are Python objects; every row holds its code.
    """

    values: list[str] = field(default_factory=list)
    code_of: dict[str, int] = field(default_factory=dict)
    _array: pa.Array | None = field(default=None, repr=False)

    def __len__(self) -> int:
        return len(self.values)

    def code(self, value: str) -> int:
        """The code of ``value``, coded now when new."""
        found = self.code_of.get(value)
        if found is None:
            found = len(self.values)
            self.code_of[value] = found
            self.values.append(value)
            self._array = None
        return found

    def codes(self, column: pa.Array | pa.ChunkedArray) -> np.ndarray:
        """Each value's code, as int32; values first seen here are coded in order, a null -1."""
        if len(column) == 0:
            return np.zeros(0, dtype=np.int32)
        distinct = pc.unique(column)
        local = pc.index_in(column, value_set=distinct)
        mapped = np.fromiter(
            (-1 if v is None else self.code(str(v)) for v in distinct.to_pylist()),
            dtype=np.int32,
            count=len(distinct),
        )
        return mapped[np.asarray(local.to_numpy(zero_copy_only=False), dtype=np.int64)]

    def strings(self, codes: np.ndarray) -> pa.Array:
        """The values of ``codes``, as an arrow string array."""
        if self._array is None or len(self._array) != len(self.values):
            self._array = pa.array(self.values, pa.string())
        return self._array.take(pa.array(np.asarray(codes, dtype=np.int64)))


@dataclass(frozen=True)
class RestoredRows:
    """A source's rows on a window after the raw restoration, as aligned lists."""

    proteins: list[str]
    terms: list[str]
    scores: np.ndarray
    restoration: RestorationCounts

    @property
    def size(self) -> int:
        return len(self.proteins)


def restored(table: pa.Table, side: WindowSide) -> RestoredRows:
    """The rows made hierarchy-consistent under the window's ancestry, and what that changed."""
    rows, counts = restore_with_counts(table, side.ancestry)
    return RestoredRows(
        proteins=[str(v) for v in rows["protein_accession"].to_pylist()],
        terms=[str(v) for v in rows["go_id"].to_pylist()],
        scores=np.asarray(rows["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
        restoration=counts,
    )


def restored_scores(
    side: WindowSide, proteins: Sequence[str], terms: Sequence[str], scores: np.ndarray
) -> tuple[pa.Table, dict[str, int]]:
    """Scores restored under the window's ancestry, and what the restoration moved."""
    table = pa.table(
        {
            "protein_accession": pa.array(list(proteins), pa.string()),
            "go_id": pa.array(list(terms), pa.string()),
            "score": pa.array(np.asarray(scores, dtype=np.float64), pa.float64()),
        }
    )
    rows, counts = restore_with_counts(table, side.ancestry)
    return rows, {"raised": counts.raised, "added": counts.added, "rows": counts.rows_out}


@dataclass
class _Members:
    """The photo's members read so far: their routes and their sequences."""

    route: dict[str, str] = field(default_factory=dict)
    md5: dict[str, str | None] = field(default_factory=dict)


@dataclass
class AttributeReader:
    """Reads the route and identity band of every row of a window's sources, caching per window."""

    session: Session
    side: WindowSide
    identity: str
    store: Any
    _members: _Members = field(default_factory=_Members)
    _placement: dict[str, Any] | None = None
    _hits: dict[str, dict[str, transfer.Hit]] | None = None
    _lengths: dict[str, int] = field(default_factory=dict)

    def members(self, accessions: Sequence[str]) -> _Members:
        """The routes and sequences of ``accessions`` in the window's photo (absent: no route)."""
        wanted = sorted(set(accessions) - set(self._members.route))
        if wanted:
            rows = self.session.execute(text(_MEMBER_FLAGS), {"p": self.side.photo.id, "a": wanted})
            for accession, truth, superset, curated, neighbour, md5 in rows:
                flags = {"truth": truth, "superset": superset, "curated": curated}
                self._members.route[str(accession)] = admission_route(
                    {**flags, "neighbour": neighbour}
                )
                self._members.md5[str(accession)] = None if md5 is None else str(md5)
            for accession in wanted:
                self._members.route.setdefault(accession, NO_ROUTE)
                self._members.md5.setdefault(accession, None)
        return self._members

    def placement(self) -> dict[str, Any]:
        """The window's placements, read once."""
        if self._placement is None:
            self._placement = placement_of_window(self.session, str(self.side.window.id))
        return self._placement

    def placement_bands(self, proteins: Sequence[str]) -> list[str]:
        """Each target's placement band, the same for every method on the window."""
        placement = self.placement()
        missing = sorted({p for p in proteins if p not in placement})
        if missing:
            raise CalibrationRefused(
                f"{len(missing)} targets of window {self.side.window.id} have no placement "
                f"(first {missing[:3]}), so no identity band"
            )
        return [band_of(placement[p].identity) for p in proteins]

    def lengths(self, md5s: Sequence[str]) -> dict[str, int]:
        wanted = sorted(set(md5s) - set(self._lengths))
        if wanted:
            self._lengths.update(sequence_lengths(self.session, wanted))
        return self._lengths

    def identity_of(self, fident: float, alnlen: int, md5s: tuple[str, str]) -> float:
        """The identity as a percentage: local ``fident``, or global over the two lengths.

        The lengths are read beforehand (:meth:`lengths`) for every sequence a source names.
        """
        if self.identity == "local":
            return identity_percent(fident)
        lengths = self._lengths
        value = transfer.global_identity(fident, alnlen, lengths[md5s[0]], lengths[md5s[1]])
        return round(value * 100.0, 1)

    def hits(self) -> dict[str, dict[str, transfer.Hit]]:
        """The cut's homology hits of the targets' sequences, by query and hit sequence."""
        if self._hits is not None:
            return self._hits
        table = (
            self.session.query(HomologyTable)
            .filter(HomologyTable.cut_photo_id == self.side.photo.id)
            .one_or_none()
        )
        if table is None:
            raise CalibrationRefused(
                f"the photo of cut {self.side.photo.cut_release} has no homology table, so a "
                "neighbour's identity band cannot be read"
            )
        queries = {m for m in self.members(self.side.targets).md5.values() if m}
        with tempfile.TemporaryDirectory(prefix="protea_calibration_hits_") as scratch:
            path = fetch_verified_to_file(
                self.store,
                table.hits_uri,
                table.hits_sha256,
                Path(scratch) / "hits.parquet",
                f"the homology hits of cut {table.cut_release}",
            )
            found = transfer.read_hits(path, queries)
        self._hits = {q: {h.md5: h for h in hits} for q, hits in found.items()}
        return self._hits


def _donor_band(
    reader: AttributeReader, query: str | None, hit_md5: str | None, record: dict[str, Any] | None
) -> str:
    """A best donor's band: a twin at 100, a hit at its identity, no hit ``none``."""
    if record is not None and record.get("best_is_twin"):
        return band_of(100.0, twin=True)
    if query is None or hit_md5 is None:
        return band_of(None)
    if query == hit_md5:
        return band_of(100.0, twin=True)
    if record is not None:
        fident, alnlen = record["best_fident"], record["best_alnlen"]
    else:
        hit = reader.hits().get(query, {}).get(hit_md5)
        if hit is None:
            return band_of(None)
        fident, alnlen = hit.fident, hit.alnlen
    return band_of(reader.identity_of(float(fident), int(alnlen), (query, hit_md5)))


def _homology_records(reader: AttributeReader, row: dict[str, Any]) -> dict[tuple[str, str], dict]:
    """Each (target, term) of a homology vote's evidence: its best voter."""
    evidence = (row.get("meta") or {}).get("evidence_artifact") or {}
    if not evidence.get("uri"):
        raise CalibrationRefused(
            f"homology set {row['id']} records no evidence artifact, so its rows' best donors "
            "cannot be read"
        )
    blob = fetch_and_verify(
        reader.store, evidence["uri"], evidence.get("sha256"), f"evidence of set {row['id']}"
    )
    table = pq.read_table(io.BytesIO(blob))
    columns = ("accession", "go_id", "best_donor", "best_donor_md5", "best_fident")
    data = {c: table[c].to_pylist() for c in (*columns, "best_alnlen", "best_is_twin")}
    return {
        (a, g): {
            "donor": d,
            "md5": m,
            "best_fident": f,
            "best_alnlen": n,
            "best_is_twin": t,
        }
        for a, g, d, m, f, n, t in zip(
            *(data[c] for c in (*columns, "best_alnlen", "best_is_twin")), strict=True
        )
    }


def _neighbour_donors(
    reader: AttributeReader, row: dict[str, Any], targets: Sequence[str]
) -> dict[tuple[str, str], str]:
    """Each (target, term) of a neighbour set's candidates: its closest donor."""
    candidates = str(row["id"])
    scored_from = (row.get("meta") or {}).get("scored_from")
    if scored_from:
        candidates = str(scored_from)
    rows = reader.session.execute(text(_BEST_DONOR), {"s": candidates, "a": sorted(targets)})
    return {(str(a), str(g)): str(d) for a, g, d in rows}


def _ancestor_sets(ancestry: Any, terms: Sequence[str]) -> dict[str, frozenset[str]]:
    """Each term's ancestors (itself included), read once per distinct term."""
    where = ancestry.index()
    out: dict[str, frozenset[str]] = {}
    for term in set(terms):
        found: set[str] = set()
        for primary in ancestry.primaries_of(term, where):
            found.update(ancestry.terms[int(j)] for j in ancestry.ancestors[where[primary]])
        out[term] = frozenset(found)
    return out


def inherited(
    rows: RestoredRows, donors: list[Any], found: list[Any], ancestry: Any
) -> tuple[list[Any], list[Any]]:
    """Rows the restoration added take the donor of the descendant that raised them.

    A row without a record of its own (an ancestor the restoration added, such as
    an aspect's root a source leaves out) is raised to its highest-scoring
    descendant, so it takes that descendant's donor and record (the smallest term
    on ties). A row no descendant names stays without one.
    """
    missing = [i for i, d in enumerate(donors) if d is None]
    if not missing:
        return donors, found
    by_protein: dict[str, list[int]] = {}
    for i, protein in enumerate(rows.proteins):
        if donors[i] is not None:
            by_protein.setdefault(protein, []).append(i)
    ancestors = _ancestor_sets(ancestry, rows.terms)
    donors, found = list(donors), list(found)
    for i in missing:
        term = rows.terms[i]
        raising = [
            j for j in by_protein.get(rows.proteins[i], []) if term in ancestors[rows.terms[j]]
        ]
        if raising:
            best = min(raising, key=lambda j: (-float(rows.scores[j]), rows.terms[j]))
            donors[i], found[i] = donors[best], found[best]
    return donors, found


def donor_attributes(
    reader: AttributeReader, kind: str, row: dict[str, Any], rows: RestoredRows
) -> tuple[list[str], list[str]]:
    """Each row's route and identity band, for a source of ``kind``."""
    if kind == "homology_vote":
        records = _homology_records(reader, row)
        found = [records.get((p, t)) for p, t in zip(rows.proteins, rows.terms, strict=True)]
        donors = [None if r is None else r["donor"] for r in found]
    elif kind == "nearest_neighbour":
        best = _neighbour_donors(reader, row, sorted(set(rows.proteins)))
        found = [None] * rows.size
        donors = [best.get((p, t)) for p, t in zip(rows.proteins, rows.terms, strict=True)]
    else:
        raise CalibrationRefused(f"a source of kind {kind!r} has no donors")
    donors, found = inherited(rows, donors, found, reader.side.ancestry)
    missing = sum(1 for d in donors if d is None)
    if missing:
        raise CalibrationRefused(
            f"{missing} rows of set {row['id']} name no donor, theirs or a descendant's, so their "
            "route and band cannot be read; declare strata without the donor's keys"
        )
    members = reader.members(sorted(set(rows.proteins) | {str(d) for d in donors}))
    queries = [members.md5.get(p) for p in rows.proteins]
    hit_md5s = [
        (r["md5"] if r is not None else members.md5.get(str(d)))
        for d, r in zip(donors, found, strict=True)
    ]
    if reader.identity == "global":
        reader.lengths([m for m in (*queries, *hit_md5s) if m])
    routes = [members.route[str(d)] for d in donors]
    bands = [_donor_band(reader, q, h, r) for q, h, r in zip(queries, hit_md5s, found, strict=True)]
    return routes, bands


def row_attributes(
    reader: AttributeReader, kind: str, row: dict[str, Any], rows: RestoredRows
) -> tuple[list[str], list[str]]:
    """Each row's route and band, for a source of ``kind``."""
    if kind in ("homology_vote", "nearest_neighbour"):
        return donor_attributes(reader, kind, row, rows)
    if kind in ("own_annotations", "own_annotations_ranked"):
        members = reader.members(rows.proteins)
        routes = [members.route[p] for p in rows.proteins]
    else:
        routes = [NO_ROUTE] * rows.size
    return routes, reader.placement_bands(rows.proteins)


def undeclared_attributes(rows: RestoredRows) -> tuple[list[str], list[str]]:
    """The route and band of rows whose fit declares neither key."""
    return [UNDECLARED] * rows.size, [UNDECLARED] * rows.size


# ---------------------------------------------------------------------------
# The route and band of a fit's rows, as columns
# ---------------------------------------------------------------------------


__all__ = [
    "AttributeReader",
    "FIRST_BATCH_TARGETS",
    "ROWS_PER_BATCH",
    "RestoredRows",
    "Vocabulary",
    "donor_attributes",
    "protein_batches",
    "inherited",
    "restored",
    "restored_scores",
    "row_attributes",
    "set_row",
    "stored_score_batches",
    "stored_scores",
    "undeclared_attributes",
]
