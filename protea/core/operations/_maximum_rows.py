"""The rows the identity gate combines: every sub-source's calibrated scores, side by side.

On a window, the union of the (protein, term) rows any sub-source proposes, each with
every sub-source's calibrated probability (zero where it proposes nothing), the row's
cell (the t0 category by aspect), its aspect and, for the comparators, its protein's
comparator features (:mod:`protea.core.operations._comparator_features`). A fit reads the
sub-sources' out-of-fold artifacts on its fitting windows; an apply reads their
calibrated sets on the window it applies to.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import numpy as np

from protea.core.calibration.calibration_stratum import cell_of
from protea.core.calibration.maximum import CombinationRows, SourceMatrix, subset_rows
from protea.core.operations._calibration_fit import THREE_LETTER_CODE_OF
from protea.core.operations._calibration_frame import WindowSide


@dataclass(frozen=True)
class SideBySide:
    """One window's rows: their proteins, terms and aspect codes, and the combination's input."""

    proteins: list[str]
    terms: list[str]
    aspects: list[str]
    rows: CombinationRows


def side_by_side(
    side: WindowSide,
    scores: Mapping[str, Mapping[tuple[str, str], float]],
    labels: Sequence[str],
    features: tuple[np.ndarray, np.ndarray] | None = None,
) -> SideBySide:
    """The union of the sub-sources' rows on ``side``'s window, one column per label.

    ``scores`` holds each label's ``(protein, term) -> probability``; rows whose term
    has no aspect in the window's ontology are left out. ``features`` is the per-row
    ``(IDbar, best e-value)``, given only after the rows are known (see :func:`with_features`).
    """
    keys = sorted({k for label in labels for k in scores[label] if k[1] in side.aspect_of})
    n, width = len(keys), len(labels)
    where = {key: i for i, key in enumerate(keys)}
    matrix = np.zeros((n, width), dtype=np.float64)
    proposed = np.zeros((n, width), dtype=bool)
    for j, label in enumerate(labels):
        found = [(where[key], value) for key, value in scores[label].items() if key in where]
        if found:
            at = np.fromiter((i for i, _ in found), dtype=np.int64, count=len(found))
            matrix[at, j] = np.fromiter((v for _, v in found), dtype=np.float64, count=len(found))
            proposed[at, j] = True
    proteins = [p for p, _ in keys]
    terms = [t for _, t in keys]
    aspects = [side.aspect_of[t] for t in terms]
    cells = np.array(
        [cell_of(side.t0.category(p, a), a) for p, a in zip(proteins, aspects, strict=True)],
        dtype=object,
    )
    idbar, evalue = features if features is not None else (np.zeros(n), np.full(n, np.inf))
    rows = CombinationRows(
        matrix=SourceMatrix(tuple(labels), matrix, proposed),
        cells=cells,
        aspects=np.array([THREE_LETTER_CODE_OF[a] for a in aspects], dtype=object),
        idbar=idbar,
        best_evalue=evalue,
    )
    return SideBySide(proteins, terms, aspects, rows)


@dataclass(frozen=True)
class CodedSideBySide:
    """One window's rows as a fit holds them: protein and term codes, aspect index, the input.

    The rows of :func:`side_by_side` in its order (by protein, then term), each a code
    into the fit's vocabularies (:class:`~protea.core.operations._calibration_fit.FitCodes`);
    a cell and an aspect are one shared string each, never one per row.
    """

    proteins: np.ndarray
    terms: np.ndarray
    aspects: np.ndarray
    rows: CombinationRows

    def subset(self, keep: np.ndarray) -> CodedSideBySide:
        """The rows at ``keep`` (indices or a mask)."""
        return CodedSideBySide(
            self.proteins[keep], self.terms[keep], self.aspects[keep], subset_rows(self.rows, keep)
        )


def _ranks(codes: np.ndarray, words: Sequence[str]) -> np.ndarray:
    """Each code's rank among ``codes``' distinct values by their strings' order."""
    distinct = np.unique(codes)
    order = sorted(range(distinct.size), key=lambda i: words[int(distinct[i])])
    rank = np.empty(distinct.size, dtype=np.int64)
    rank[order] = np.arange(distinct.size)
    return rank[np.searchsorted(distinct, codes)]


def coded_side_by_side(
    side: WindowSide,
    columns: Mapping[str, tuple[np.ndarray, np.ndarray, np.ndarray]],
    labels: Sequence[str],
    words: tuple[Sequence[str], Sequence[str]],
) -> CodedSideBySide:
    """:func:`side_by_side` from each label's rows as codes: ``(proteins, terms, scores)``.

    ``words`` are the protein and term vocabularies' strings. A label's repeated
    (protein, term) keeps its last score, as a mapping keeps it; rows whose term has
    no aspect in the window's ontology are left out; the union is ordered by protein
    then term, as the sorted keys of :func:`side_by_side` are.
    """
    protein_words, term_words = words
    aspect_index = {code: i for i, code in enumerate(THREE_LETTER_CODE_OF)}
    every = [columns[label] for label in labels]
    proteins = np.concatenate([c[0] for c in every]).astype(np.int64)
    terms = np.concatenate([c[1] for c in every]).astype(np.int64)
    distinct_terms = np.unique(terms)
    has_aspect = np.array([term_words[int(t)] in side.aspect_of for t in distinct_terms], bool)
    kept = has_aspect[np.searchsorted(distinct_terms, terms)] if terms.size else np.zeros(0, bool)
    proteins, terms = proteins[kept], terms[kept]
    spans = _spans([c[0].shape[0] for c in every])
    sizes = [int(kept[a:b].sum()) for a, b in spans]
    scores = [c[2][kept[a:b]] for c, (a, b) in zip(every, spans, strict=True)]
    order_key = (_ranks(proteins, protein_words) << 32) | _ranks(terms, term_words)
    keys, first = np.unique(order_key, return_index=True)
    n = keys.size
    matrix, proposed = _last_scores(order_key, keys, sizes, scores)
    row_proteins, row_terms = proteins[first], terms[first]
    distinct_t = np.unique(row_terms)
    aspect_of_term = np.array(
        [aspect_index[side.aspect_of[term_words[int(t)]]] for t in distinct_t], dtype=np.int8
    )
    aspects = aspect_of_term[np.searchsorted(distinct_t, row_terms)] if n else np.zeros(0, np.int8)
    codes = list(THREE_LETTER_CODE_OF)
    pair = (row_proteins << 2) | aspects.astype(np.int64)
    distinct_pairs, at = np.unique(pair, return_inverse=True)
    cell_text = np.empty(distinct_pairs.size, dtype=object)
    for i, value in enumerate(distinct_pairs.tolist()):
        protein, aspect = protein_words[value >> 2], codes[value & 3]
        cell_text[i] = cell_of(side.t0.category(protein, aspect), aspect)
    three = np.array([THREE_LETTER_CODE_OF[c] for c in codes], dtype=object)
    rows = CombinationRows(
        matrix=SourceMatrix(tuple(labels), matrix, proposed),
        cells=cell_text[np.asarray(at).reshape(-1)] if n else np.zeros(0, dtype=object),
        aspects=three[aspects] if n else np.zeros(0, dtype=object),
        idbar=np.zeros(n),
        best_evalue=np.full(n, np.inf),
    )
    return CodedSideBySide(row_proteins.astype(np.int32), row_terms.astype(np.int32), aspects, rows)


def _last_scores(
    order_key: np.ndarray, keys: np.ndarray, sizes: Sequence[int], scores: Sequence[np.ndarray]
) -> tuple[np.ndarray, np.ndarray]:
    """Each label's scores in its column of the union's rows (``keys``), a repeated
    row's last; and which cells a label proposed. ``order_key`` holds every label's
    rows one label after the other, ``sizes`` of them each."""
    matrix = np.zeros((keys.size, len(sizes)), dtype=np.float64)
    proposed = np.zeros((keys.size, len(sizes)), dtype=bool)
    start = 0
    for j, (size, values) in enumerate(zip(sizes, scores, strict=True)):
        mine = order_key[start : start + size]
        start += size
        at = np.searchsorted(keys, mine)
        last = np.unique(at[::-1], return_index=True)[1]
        picked = mine.size - 1 - last
        matrix[at[picked], j] = np.asarray(values, dtype=np.float64)[picked]
        proposed[at[picked], j] = True
    return matrix, proposed


def _spans(sizes: Sequence[int]) -> list[tuple[int, int]]:
    out, start = [], 0
    for size in sizes:
        out.append((start, start + size))
        start += size
    return out


def with_coded_features(
    found: CodedSideBySide, features: tuple[np.ndarray, np.ndarray]
) -> CodedSideBySide:
    """The same coded rows with their comparator features."""
    rows = found.rows
    return CodedSideBySide(
        found.proteins,
        found.terms,
        found.aspects,
        CombinationRows(rows.matrix, rows.cells, rows.aspects, features[0], features[1]),
    )


def with_features(found: SideBySide, features: tuple[np.ndarray, np.ndarray]) -> SideBySide:
    """The same rows with their comparator features."""
    rows = found.rows
    return SideBySide(
        found.proteins,
        found.terms,
        found.aspects,
        CombinationRows(rows.matrix, rows.cells, rows.aspects, features[0], features[1]),
    )


def stacked(parts: Sequence[SideBySide | CodedSideBySide]) -> CombinationRows:
    """Several windows' rows as one combination input."""
    labels = parts[0].rows.matrix.labels
    return CombinationRows(
        matrix=SourceMatrix(
            labels,
            np.vstack([p.rows.matrix.scores for p in parts]),
            np.vstack([p.rows.matrix.proposed for p in parts]),
        ),
        cells=np.concatenate([p.rows.cells for p in parts]),
        aspects=np.concatenate([p.rows.aspects for p in parts]),
        idbar=np.concatenate([p.rows.idbar for p in parts]),
        best_evalue=np.concatenate([p.rows.best_evalue for p in parts]),
    )


__all__ = [
    "CodedSideBySide",
    "SideBySide",
    "coded_side_by_side",
    "side_by_side",
    "stacked",
    "with_coded_features",
    "with_features",
]
