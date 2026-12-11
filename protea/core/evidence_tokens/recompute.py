"""The test of the same information: the trees' record-derived columns, recomputed from the tokens.

The copy-refine-generate reader is compared with the trees over the sources on the same
information (ADR-D69, design 1.3): the reader reads every column the trees read and the
records behind them as tokens. This module recomputes, from the tokens of the class
``same_as_trees`` and each sub-source's scores on the candidates, the columns the trees
derive from records (:data:`RECORD_DERIVED_COLUMNS`), with the trees' own functions:

- a sub-source's row reads its own record when it has one, and otherwise the record of its
  highest-scoring descendant row (:func:`~protea.core.operations._calibration_attribute_columns.inheriting_rows`,
  the rule the trees' export reads each row's evidence and donor with);
- the columns are then :func:`~protea.core.reranker_sources.features.source_features`'s.

A homology-vote sub-source's records are its homology tokens; a nearest neighbour's are its
neighbour tokens of the closest donor, one per (protein, term). The scores (calibrated and
raw columns) are read as columns and not recomputed. :func:`differences` compares the
recomputed columns with the trees' own, row by row: equal, or each difference counted with
its first rows, for the record of the test.

The contract's ``knn`` family is not among the trees' columns (the trees' export writes the
nine source families alone), so it is not recomputed here.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from protea_contracts import FEATURE_FAMILIES

from protea.core.evidence_tokens.links import codes_of, pair_keys
from protea.core.hierarchy_restoration import Ancestry
from protea.core.operations._calibration_attribute_columns import inheriting_rows
from protea.core.operations._calibration_rows import Vocabulary
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS
from protea.core.reranker_sources.encoding import as_floats
from protea.core.reranker_sources.features import (
    BANDS,
    DONOR_SOURCES,
    NO_ROUTE,
    ROUTES,
    DonorColumns,
    HomologyColumns,
    SourceRows,
    SourceRowsRefused,
    SubSource,
    _winner,
    source_features,
)

#: The families the trees derive from records, and the presence flags of every source.
RECORD_DERIVED_FAMILIES: tuple[str, ...] = (
    "source_presence",
    "source_channels",
    "homology_evidence",
    "donor_admission",
)
RECORD_DERIVED_COLUMNS: tuple[str, ...] = tuple(
    dict.fromkeys(
        [
            *(c for family in RECORD_DERIVED_FAMILIES for c in FEATURE_FAMILIES[family]),
            *(c for c in SOURCE_FEATURE_COLUMNS if c.startswith("present_")),
        ]
    )
)

#: The evidence columns a homology record carries, as :class:`HomologyColumns` names them.
HOMOLOGY_VALUES: tuple[str, ...] = tuple(HomologyColumns.__dataclass_fields__)

#: How many differing rows of a column the record names.
FIRST_ROWS = 5


@dataclass(frozen=True)
class CandidateScores:
    """A window's candidates and each sub-source's scores on them, in the stack's order.

    Row ``i`` is a candidate, column ``j`` the stack's ``j``-th sub-source: its calibrated
    probability where it proposes the candidate, and its restored raw score where its raw
    set keeps a row there (NaN where it keeps none). ``placement_band`` is each
    candidate's protein's placement band, a code into :data:`BANDS`.
    """

    accessions: np.ndarray
    go_ids: np.ndarray
    placement_band: np.ndarray
    calibrated: np.ndarray
    proposed: np.ndarray
    raw: np.ndarray

    def part(self, rows: slice) -> CandidateScores:
        """The candidates of ``rows``, a slice of whole proteins."""
        return CandidateScores(
            accessions=self.accessions[rows],
            go_ids=self.go_ids[rows],
            placement_band=self.placement_band[rows],
            calibrated=self.calibrated[rows],
            proposed=self.proposed[rows],
            raw=self.raw[rows],
        )


@dataclass(frozen=True)
class Records:
    """One sub-source's records, at most one per (protein, term), as its tokens hold them.

    ``raw_score`` is the sub-source's restored raw score at the record's (protein, term),
    NaN where its raw set keeps no row there; only records at kept rows are read.
    ``values`` holds the columns a row reads from its record: a homology vote's evidence
    (:data:`HOMOLOGY_VALUES`), and for a donor sub-source ``route`` and ``band`` as codes
    into :data:`ROUTES` and :data:`BANDS`. ``names_donor`` flags the records that name a
    donor (None: every one does): a homology vote's row reads its route and band from its
    own record only when that record names its best voter's protein, and otherwise from
    its highest-scoring descendant's that does, as the trees' donor columns read them.
    """

    accessions: np.ndarray
    go_ids: np.ndarray
    raw_score: np.ndarray
    values: Mapping[str, np.ndarray] = field(default_factory=dict)
    names_donor: np.ndarray | None = None


def _sorted_lookup(keys: np.ndarray, wanted: np.ndarray) -> np.ndarray:
    """The position of each of ``wanted`` among the sorted ``keys``, -1 where it is absent."""
    if keys.size == 0:
        return np.full(wanted.size, -1, dtype=np.int64)
    at = np.minimum(np.searchsorted(keys, wanted), keys.size - 1)
    return np.where(keys[at] == wanted, at, -1)


def read_records(
    scores: CandidateScores,
    column: int,
    records: Records,
    ancestry: Ancestry,
    donors_only: bool = False,
) -> np.ndarray:
    """For each candidate, the record sub-source ``column``'s row reads; -1 for none.

    A candidate where the raw set keeps no row reads none. One where it keeps a row reads
    the record at its own (protein, term) when there is one, and otherwise the record of
    its highest-scoring descendant row, as the trees' export reads it. With
    ``donors_only``, only the records that name a donor are read.
    """
    raw = scores.raw[:, column]
    with_row = np.flatnonzero(np.isfinite(raw))
    usable = np.isfinite(records.raw_score)
    if donors_only and records.names_donor is not None:
        usable &= np.asarray(records.names_donor, dtype=bool)
    held = np.flatnonzero(usable)
    proteins: dict[str, int] = {}
    terms: dict[str, int] = {}
    candidate_keys = pair_keys(
        codes_of(scores.accessions[with_row], proteins), codes_of(scores.go_ids[with_row], terms)
    )
    record_keys = pair_keys(
        codes_of(records.accessions[held], proteins), codes_of(records.go_ids[held], terms)
    )
    keys, first = np.unique(np.r_[record_keys, candidate_keys], return_index=True)
    values = np.r_[records.raw_score[held], raw[with_row]][first]
    has = np.isin(keys, record_keys)
    words = Vocabulary(values=list(terms), code_of=terms)
    taken = inheriting_rows((keys >> 32, keys & 0xFFFFFFFF, values), has, words, ancestry)
    order = np.argsort(record_keys, kind="stable")
    record_of_key = _sorted_lookup(record_keys[order], keys)
    record_of_row = np.where(record_of_key >= 0, held[order][np.maximum(record_of_key, 0)], -1)
    row = np.searchsorted(keys, candidate_keys)
    source = taken[row]
    out = np.full(raw.size, -1, dtype=np.int64)
    out[with_row] = np.where(source >= 0, record_of_row[np.maximum(source, 0)], -1)
    return out


def _taken(values: np.ndarray, read: np.ndarray, missing: float) -> np.ndarray:
    """``values`` at each read record, ``missing`` where a row reads none."""
    if not values.size:
        return np.full(read.size, missing)
    return np.where(read >= 0, values[np.maximum(read, 0)], missing)


@dataclass
class WinnerColumns:
    """The record-derived values each candidate's winning sub-source reads, filled as read.

    The trees read a homology vote's evidence on the rows where it wins among the homology
    votes, and a donor sub-source's route and band on the rows where it wins among the donor
    sub-sources (:func:`~protea.core.reranker_sources.features.source_features`). Each
    sub-source's records are read in turn, a slice of whole proteins at a time
    (:meth:`fill`), and only the rows it wins keep what they read, so a window holds one set
    of these columns whatever its stack. :meth:`recomputed` hands them to the trees' function
    as every sub-source's columns: it reads each sub-source's at the rows it wins alone.
    """

    homology_winner: np.ndarray
    donor_winner: np.ndarray
    evidence: dict[str, np.ndarray]
    route: np.ndarray
    band: np.ndarray

    @classmethod
    def of(cls, stack: Sequence[SubSource], scores: CandidateScores) -> WinnerColumns:
        """Empty columns and the winners of a window's candidates."""
        n = scores.accessions.shape[0]

        def winners(sources: frozenset[str]) -> np.ndarray:
            columns = [j for j, s in enumerate(stack) if s.source in sources]
            if not columns or n == 0:
                return np.full(n, -1, dtype=np.int64)
            anyone, winner, _ = _winner(scores.calibrated, scores.proposed, columns)
            return np.where(anyone, winner, -1)

        return cls(
            homology_winner=winners(frozenset({"homology_vote"})),
            donor_winner=winners(DONOR_SOURCES),
            evidence={name: np.full(n, np.nan) for name in HOMOLOGY_VALUES},
            route=np.full(n, -1, dtype=np.int64),
            band=np.full(n, -1, dtype=np.int64),
        )

    def fill(
        self,
        column: int,
        scores: CandidateScores,
        records: Records,
        ancestry: Ancestry,
        rows: slice = slice(None),
    ) -> None:
        """Read sub-source ``column``'s records for the candidates of ``rows`` where it wins."""
        part = scores.part(rows)
        start = rows.start or 0
        at = np.flatnonzero(self.homology_winner[rows] == column)
        if at.size and all(name in records.values for name in HOMOLOGY_VALUES):
            read = read_records(part, column, records, ancestry)[at]
            for name in HOMOLOGY_VALUES:
                values = np.asarray(records.values[name], dtype=np.float64)
                self.evidence[name][start + at] = _taken(values, read, np.nan)
        at = np.flatnonzero(self.donor_winner[rows] == column)
        if at.size and "route" in records.values:
            read = read_records(part, column, records, ancestry, donors_only=True)[at]
            route = np.asarray(records.values["route"], dtype=np.int64)
            band = np.asarray(records.values["band"], dtype=np.int64)
            self.route[start + at] = _taken(route, read, -1).astype(np.int64)
            self.band[start + at] = _taken(band, read, -1).astype(np.int64)

    def unread(self) -> np.ndarray:
        """The rows a donor sub-source wins whose route or band no record gave."""
        return (self.donor_winner >= 0) & ((self.route < 0) | (self.band < 0))

    def recomputed(
        self, stack: Sequence[SubSource], scores: CandidateScores
    ) -> dict[str, np.ndarray]:
        """The trees' source columns from the scores and the values read.

        A row whose winning donor sub-source read no record (:meth:`unread`), which the
        trees refuse, reads no route and its placement band here, so that the other columns
        are still compared; the export records how many there are. The information
        accretion is not a record's, and reads 0 here.
        """
        unread = self.unread()
        route = np.where(unread, ROUTES.index(NO_ROUTE), self.route)
        band = np.where(unread, scores.placement_band, self.band)
        evidence = HomologyColumns(**self.evidence)
        donors = DonorColumns(route=route, band=band)
        return source_features(
            SourceRows(
                sub_sources=tuple(stack),
                calibrated=scores.calibrated,
                proposed=scores.proposed,
                raw=scores.raw,
                placement_band=scores.placement_band,
                information_accretion=np.zeros(scores.proposed.shape[0]),
                homology={s.label: evidence for s in stack if s.source == "homology_vote"},
                donors={s.label: donors for s in stack if s.source in DONOR_SOURCES},
            )
        )


def recomputed_columns(
    stack: Sequence[SubSource],
    scores: CandidateScores,
    records: Mapping[str, Records],
    ancestry: Ancestry,
) -> dict[str, np.ndarray]:
    """The trees' source columns of a whole window from its scores and its records.

    ``records`` holds every homology-vote and donor sub-source's records, by label.
    """
    winners = WinnerColumns.of(stack, scores)
    for column, sub in enumerate(stack):
        if sub.source not in DONOR_SOURCES:
            continue
        if sub.label not in records:
            raise SourceRowsRefused(f"{sub.label}: a donor sub-source needs its records")
        winners.fill(column, scores, records[sub.label], ancestry)
    return winners.recomputed(stack, scores)


def differences(
    recomputed: Mapping[str, Any],
    reference: Mapping[str, np.ndarray],
    keys: Sequence[str] | np.ndarray,
) -> dict[str, dict[str, Any]]:
    """Each record-derived column that differs, with how many rows and the first of them.

    ``recomputed`` is :func:`recomputed_columns`' (categorical columns as strings);
    ``reference`` the trees' columns as their export holds them, every one a float (a
    categorical as its code); ``keys`` names each row for the record. Two missing values
    are equal; an empty result says every column is reproduced.
    """
    floats = as_floats(recomputed)
    found: dict[str, dict[str, Any]] = {}
    for column in RECORD_DERIVED_COLUMNS:
        mine = floats[column]
        theirs = np.asarray(reference[column], dtype=np.float64)
        same = (mine == theirs) | (np.isnan(mine) & np.isnan(theirs))
        if same.all():
            continue
        rows = np.flatnonzero(~same)
        found[column] = {
            "rows": int(rows.size),
            "first": [str(keys[int(i)]) for i in rows[:FIRST_ROWS]],
        }
    return found


def route_codes(routes: Sequence[str | None]) -> np.ndarray:
    """Route strings as codes into :data:`ROUTES`, -1 for none."""
    index: dict[str | None, int] = {route: at for at, route in enumerate(ROUTES)}
    return np.fromiter((index.get(r, -1) for r in routes), np.int64, count=len(routes))


def band_codes(bands: Sequence[str | None]) -> np.ndarray:
    """Band strings as codes into :data:`BANDS`, -1 for none."""
    index: dict[str | None, int] = {band: at for at, band in enumerate(BANDS)}
    return np.fromiter((index.get(b, -1) for b in bands), np.int64, count=len(bands))


__all__ = [
    "FIRST_ROWS",
    "HOMOLOGY_VALUES",
    "RECORD_DERIVED_COLUMNS",
    "RECORD_DERIVED_FAMILIES",
    "CandidateScores",
    "Records",
    "WinnerColumns",
    "band_codes",
    "differences",
    "read_records",
    "recomputed_columns",
    "route_codes",
]
