"""A batch's route and identity band, read as columns of codes.

The columns of :mod:`protea.core.operations._calibration_rows`' row attributes
(:func:`~protea.core.operations._calibration_rows.row_attributes`, which the applies read
and which these are tested against): a fit reads a window's rows batch by batch, so each
batch's rows get their route and band here, as codes into the fit's words
(:class:`AttributeWords`), without a Python object per row.

- **a homology vote**: its evidence artifact, read once per window and kept as columns
  (:func:`homology_evidence`), names each row's best voter;
- **a nearest neighbour**: its candidates' closest donor per row, read per batch
  (:func:`neighbour_donor_columns`);
- **a source without donors**: each target's own placement band, and its own route for
  its own annotations.

A row without a donor of its own takes the donor of its highest-scoring descendant
(:func:`inheriting_rows`); a window whose rows lack a donor or a placement is refused once
its last batch is read (:meth:`WindowAttributes.finish`), with the message one read of the
window gives.
"""

from __future__ import annotations

import io
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._artifact_identity import fetch_and_verify
from protea.core.calibration.calibration_stratum import NO_ROUTE, UNDECLARED, band_of
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import (
    AttributeReader,
    Vocabulary,
    _donor_band,
    _neighbour_donors,
)


def _refused_placement(window: Any, missing: Sequence[str]) -> CalibrationRefused:
    return CalibrationRefused(
        f"{len(missing)} targets of window {window} have no placement "
        f"(first {list(missing)[:3]}), so no identity band"
    )


def _refused_donors(row: dict[str, Any], missing: int) -> CalibrationRefused:
    return CalibrationRefused(
        f"{missing} rows of set {row['id']} name no donor, theirs or a descendant's, so their "
        "route and band cannot be read; declare strata without the donor's keys"
    )


#: A null identity or alignment length of the evidence, which neither can be (both are
#: at least 0); read back as None, as the evidence's rows hold it.
_NO_VALUE = -1


@dataclass(frozen=True)
class _Evidence:
    """A homology vote's evidence on one window: each (target, term)'s best voter, by code.

    ``keys`` are the sorted ``(target code << 32) | term code`` of the evidence, the last
    row of a repeated pair kept as a dictionary of the rows keeps it; ``rows`` the
    evidence row of each key; the evidence's own columns follow, a null as
    :data:`_NO_VALUE`.
    """

    keys: np.ndarray
    rows: np.ndarray
    donors: np.ndarray
    md5: list[str | None]
    fident: np.ndarray
    alnlen: np.ndarray
    twin: np.ndarray


def _pair_keys(proteins: np.ndarray, terms: np.ndarray) -> np.ndarray:
    return (np.asarray(proteins, dtype=np.int64) << 32) | np.asarray(terms, dtype=np.int64)


def _lookup(keys: np.ndarray, values: np.ndarray, wanted: np.ndarray) -> np.ndarray:
    """``values`` at each of ``wanted`` among the sorted ``keys``, -1 where it is absent."""
    if keys.size == 0:
        return np.full(wanted.shape[0], -1, dtype=np.int64)
    at = np.minimum(np.searchsorted(keys, wanted), keys.size - 1)
    return np.where(keys[at] == wanted, values[at], -1)


def homology_evidence(
    reader: AttributeReader, row: dict[str, Any], proteins: Vocabulary, terms: Vocabulary
) -> _Evidence:
    """A homology vote's evidence artifact as columns (:func:`_homology_records`'s, by code)."""
    evidence = (row.get("meta") or {}).get("evidence_artifact") or {}
    if not evidence.get("uri"):
        raise CalibrationRefused(
            f"homology set {row['id']} records no evidence artifact, so its rows' best donors "
            "cannot be read"
        )
    blob = fetch_and_verify(
        reader.store, evidence["uri"], evidence.get("sha256"), f"evidence of set {row['id']}"
    )
    columns = (
        "accession",
        "go_id",
        "best_donor",
        "best_donor_md5",
        "best_fident",
        "best_alnlen",
        "best_is_twin",
    )
    table = pq.read_table(io.BytesIO(blob), columns=list(columns))
    del blob
    keys = _pair_keys(proteins.codes(table["accession"]), terms.codes(table["go_id"]))
    order = np.argsort(keys, kind="stable")
    ordered = keys[order]
    last = np.r_[ordered[1:] != ordered[:-1], True] if ordered.size else np.zeros(0, bool)
    rows = order[last]
    picked = table.take(pa.array(rows))
    return _Evidence(
        keys=ordered[last],
        rows=np.arange(rows.size, dtype=np.int64),
        donors=proteins.codes(picked["best_donor"].cast(pa.string())),
        md5=[None if m is None else str(m) for m in picked["best_donor_md5"].to_pylist()],
        fident=np.asarray(
            pc.fill_null(picked["best_fident"].cast(pa.float64()), _NO_VALUE).to_numpy(
                zero_copy_only=False
            ),
            dtype=np.float64,
        ),
        alnlen=np.asarray(
            pc.fill_null(picked["best_alnlen"].cast(pa.int64()), _NO_VALUE).to_numpy(
                zero_copy_only=False
            ),
            dtype=np.int64,
        ),
        twin=np.asarray(
            pc.fill_null(picked["best_is_twin"].cast(pa.bool_()), False).to_numpy(
                zero_copy_only=False
            ),
            dtype=bool,
        ),
    )


def neighbour_donor_columns(
    reader: AttributeReader,
    row: dict[str, Any],
    batch: tuple[np.ndarray, np.ndarray],
    vocabularies: tuple[Vocabulary, Vocabulary],
) -> np.ndarray:
    """Each row's closest donor (a protein code), -1 for a row its candidates do not name."""
    proteins, terms = batch
    protein_words, term_words = vocabularies
    targets = sorted({protein_words.values[int(c)] for c in np.unique(proteins)})
    best = _neighbour_donors(reader, row, targets)
    keys: list[int] = []
    donors: list[int] = []
    for (accession, go_id), donor in best.items():
        p, t = protein_words.code_of.get(accession), term_words.code_of.get(go_id)
        if p is not None and t is not None:
            keys.append((p << 32) | t)
            donors.append(protein_words.code(donor))
    found = np.asarray(keys, dtype=np.int64)
    order = np.argsort(found, kind="stable")
    return _lookup(found[order], np.asarray(donors, dtype=np.int64)[order], _pair_keys(*batch))


def inheriting_rows(
    batch: tuple[np.ndarray, np.ndarray, np.ndarray],
    has: np.ndarray,
    term_words: Vocabulary,
    ancestry: Any,
) -> np.ndarray:
    """For each row, the row whose donor it takes (:func:`inherited`'s rule, as columns).

    Itself when it names a donor; else, among its protein's rows that name one, the
    highest-scoring row whose term descends from its term (itself included, through
    the term's primaries), the smallest term on ties, then the first row; else -1.
    """
    proteins, terms, scores = batch
    n = proteins.shape[0]
    out = np.where(has, np.arange(n, dtype=np.int64), -1)
    missing = np.flatnonzero(~has)
    if missing.size == 0:
        return out
    donor_rows = np.flatnonzero(has & np.isin(proteins, proteins[missing]))
    if donor_rows.size == 0:
        return out
    where = ancestry.index()
    distinct, local = np.unique(terms, return_inverse=True)
    texts = [term_words.values[int(c)] for c in distinct]
    position = np.array([where.get(t, -1) for t in texts], dtype=np.int64)
    wanted = np.zeros(max(len(ancestry.terms), 1), dtype=bool)
    targets = position[np.unique(local[missing])]
    wanted[targets[targets >= 0]] = True
    spans: list[np.ndarray] = []
    for term in texts:
        found: set[int] = set()
        for primary in ancestry.primaries_of(term, where):
            found.update(int(j) for j in ancestry.ancestors[where[primary]])
        span = np.fromiter(sorted(found), dtype=np.int64, count=len(found))
        spans.append(span[wanted[span]] if span.size else span)
    lengths = np.array([s.size for s in spans], dtype=np.int64)
    flat = np.concatenate(spans) if spans else np.zeros(0, dtype=np.int64)
    offsets = np.concatenate(([0], np.cumsum(lengths)))
    per_row = lengths[local[donor_rows]]
    owner = np.repeat(donor_rows, per_row)
    starts = np.repeat(offsets[local[donor_rows]], per_row)
    step = np.arange(owner.size, dtype=np.int64) - np.repeat(
        np.concatenate(([0], np.cumsum(per_row)[:-1])), per_row
    )
    ancestor = flat[starts + step]
    width = np.int64(max(len(ancestry.terms), 1))
    rank = np.empty(len(texts), dtype=np.int64)
    rank[sorted(range(len(texts)), key=texts.__getitem__)] = np.arange(len(texts))
    key = proteins[owner].astype(np.int64) * width + ancestor
    order = np.lexsort((owner, rank[local[owner]], -scores[owner], key))
    key, owner = key[order], owner[order]
    first = np.r_[True, key[1:] != key[:-1]] if key.size else np.zeros(0, bool)
    term_at = position[local[missing]]
    asked = proteins[missing].astype(np.int64) * width + np.where(term_at >= 0, term_at, 0)
    taken = _lookup(key[first], owner[first], asked)
    out[missing] = np.where(term_at >= 0, taken, -1)
    return out


@dataclass
class AttributeWords:
    """The route and band values of a fit's rows, coded: a handful of strings each."""

    routes: Vocabulary = field(default_factory=Vocabulary)
    bands: Vocabulary = field(default_factory=Vocabulary)


class WindowAttributes:
    """One source's route and band on one window, read batch by batch as codes.

    The columns of :func:`row_attributes` (the same reads, the same values) without a
    Python object per row: a donor per row is a protein code, a band is read once per
    distinct (query, hit, record) and a route once per donor. What one read of the
    window refuses for the window's rows as a whole (rows naming no donor, targets
    without a placement) is counted over the batches and refused by :meth:`finish`.
    """

    def __init__(
        self,
        reader: AttributeReader,
        source: tuple[str, dict[str, Any] | None, Sequence[str]],
        vocabularies: tuple[Vocabulary, Vocabulary],
        words: AttributeWords,
    ) -> None:
        kind, row, strata = source
        self.reader = reader
        self.kind = kind
        self.row = row or {}
        self.route_declared = "route" in strata
        self.band_declared = "identity_band" in strata
        self.proteins, self.terms = vocabularies
        self.words = words
        self.undeclared = words.routes.code(UNDECLARED), words.bands.code(UNDECLARED)
        self._evidence: _Evidence | None = None
        self._missing_donors = 0
        self._missing_placement: set[str] = set()

    @property
    def read(self) -> bool:
        """Whether the fit declares a key read from the source (the route or the band)."""
        return self.route_declared or self.band_declared

    def columns(self, batch: tuple[np.ndarray, np.ndarray, np.ndarray]) -> tuple[np.ndarray, ...]:
        """Each row's route and band code; ``batch`` is the rows' proteins, terms and scores."""
        n = batch[0].shape[0]
        routes = np.full(n, self.undeclared[0], dtype=np.int32)
        bands = np.full(n, self.undeclared[1], dtype=np.int32)
        if not self.read:
            return routes, bands
        self._read_window()
        if n == 0:
            return routes, bands
        if self.kind in ("homology_vote", "nearest_neighbour"):
            read_routes, read_bands = self._donor_columns(batch)
        else:
            read_routes, read_bands = self._own_columns(batch[0])
        if self.route_declared:
            routes = read_routes
        if self.band_declared:
            bands = read_bands
        return routes, bands

    def finish(self) -> None:
        """Refuse what the window's rows lacked, as one read of the window does."""
        if self.read:
            self._read_window()
        if self._missing_donors:
            raise _refused_donors(self.row, self._missing_donors)
        if self._missing_placement:
            raise _refused_placement(self.reader.side.window.id, sorted(self._missing_placement))

    def _read_window(self) -> None:
        """What one read of the window reads whatever rows it holds, so that it refuses the same.

        A homology vote's evidence artifact (refused when the set records none) and, for
        a source without donors, the window's placements (refused for a window never
        placed): one read of the window reads them even when it holds no row.
        """
        if self.kind == "homology_vote":
            if self._evidence is None:
                self._evidence = homology_evidence(self.reader, self.row, self.proteins, self.terms)
        elif self.kind != "nearest_neighbour":
            self.reader.placement()

    def _per_protein(self, proteins: np.ndarray, values: dict[int, int]) -> np.ndarray:
        distinct, inverse = np.unique(proteins, return_inverse=True)
        return np.array([values[int(c)] for c in distinct], dtype=np.int32)[inverse]

    def _own_columns(self, proteins: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        distinct = [int(c) for c in np.unique(proteins)]
        names = {c: self.proteins.values[c] for c in distinct}
        if self.kind in ("own_annotations", "own_annotations_ranked"):
            members = self.reader.members(sorted(names.values()))
            route = {c: self.words.routes.code(members.route[names[c]]) for c in distinct}
        else:
            route = dict.fromkeys(distinct, self.words.routes.code(NO_ROUTE))
        placement = self.reader.placement()
        band: dict[int, int] = {}
        for c in distinct:
            found = placement.get(names[c])
            if found is None:
                self._missing_placement.add(names[c])
                band[c] = self.undeclared[1]
            else:
                band[c] = self.words.bands.code(band_of(found.identity))
        return self._per_protein(proteins, route), self._per_protein(proteins, band)

    def _donor_columns(
        self, batch: tuple[np.ndarray, np.ndarray, np.ndarray]
    ) -> tuple[np.ndarray, np.ndarray]:
        proteins, terms, _ = batch
        n = proteins.shape[0]
        record = np.full(n, -1, dtype=np.int64)
        if self._evidence is not None:
            evidence = self._evidence
            record = _lookup(evidence.keys, evidence.rows, _pair_keys(proteins, terms))
            donor = np.where(record >= 0, evidence.donors[np.maximum(record, 0)], -1)
        else:
            donor = neighbour_donor_columns(
                self.reader, self.row, (proteins, terms), (self.proteins, self.terms)
            )
        taken = inheriting_rows(batch, donor >= 0, self.terms, self.reader.side.ancestry)
        missing = int((taken < 0).sum())
        if missing or self._missing_donors:
            self._missing_donors += missing
            return np.zeros(n, dtype=np.int32), np.zeros(n, dtype=np.int32)
        donor, record = donor[taken], record[taken]
        return self._donor_routes_and_bands(proteins, donor, record)

    def _donor_routes_and_bands(
        self, proteins: np.ndarray, donor: np.ndarray, record: np.ndarray
    ) -> tuple[np.ndarray, np.ndarray]:
        reader, words = self.reader, self.proteins
        people = sorted(
            {words.values[int(c)] for c in np.unique(proteins)}
            | {words.values[int(c)] for c in np.unique(donor)}
        )
        members = reader.members(people)
        md5s = Vocabulary()
        none = -1

        def md5_code(value: str | None) -> int:
            return none if value is None else md5s.code(value)

        query = self._per_protein(
            proteins,
            {int(c): md5_code(members.md5.get(words.values[int(c)])) for c in np.unique(proteins)},
        )
        evidence = self._evidence
        if evidence is not None:
            used, at = np.unique(record, return_inverse=True)
            hit = np.array([md5_code(evidence.md5[int(r)]) for r in used], dtype=np.int32)[
                np.asarray(at).reshape(-1)
            ]
        else:
            by_donor = {
                int(c): md5_code(members.md5.get(words.values[int(c)])) for c in np.unique(donor)
            }
            hit = self._per_protein(donor, by_donor)
        if reader.identity == "global":
            reader.lengths(list(md5s.values))
        route_of = {int(c): words.values[int(c)] for c in np.unique(donor)}
        routes = self._per_protein(
            donor, {c: self.words.routes.code(members.route[name]) for c, name in route_of.items()}
        )
        if evidence is not None:
            found = (evidence.twin[record], evidence.fident[record], evidence.alnlen[record])
        else:
            zeros = np.zeros(query.shape[0])
            found = (zeros.astype(bool), zeros, zeros.astype(np.int64))
        bands = _bands(reader, self.words, md5s, (query, hit, *found), evidence is not None)
        return routes, bands


def _bands(
    reader: AttributeReader,
    words: AttributeWords,
    md5s: Vocabulary,
    parts: tuple[np.ndarray, ...],
    recorded: bool,
) -> np.ndarray:
    """Each row's band code, read once per distinct (query, hit, twin, identity, length).

    ``parts`` are the rows' query and hit sequence codes into ``md5s`` (-1 for none),
    then the best voter's twin flag, identity and alignment length, which a source
    that does not record its voters (``recorded`` false) leaves to the cut's hits.
    """
    table = np.rec.fromarrays(parts, names="query,hit,twin,fident,alnlen")
    distinct, inverse = np.unique(table, return_inverse=True)
    bands = np.empty(len(distinct), dtype=np.int32)
    for i, (query, hit, twin, fident, alnlen) in enumerate(distinct.tolist()):
        found = (
            {
                "best_is_twin": bool(twin),
                "best_fident": None if fident == _NO_VALUE else fident,
                "best_alnlen": None if alnlen == _NO_VALUE else alnlen,
            }
            if recorded
            else None
        )
        band = _donor_band(
            reader,
            None if query < 0 else md5s.values[query],
            None if hit < 0 else md5s.values[hit],
            found,
        )
        bands[i] = words.bands.code(band)
    return bands[np.asarray(inverse).reshape(-1)]


__all__ = [
    "AttributeWords",
    "WindowAttributes",
    "homology_evidence",
    "inheriting_rows",
    "neighbour_donor_columns",
]
