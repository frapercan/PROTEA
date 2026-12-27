"""The rows a calibration fit reads on its fitting windows, and what it keeps of its scores.

For every source and fitting window: the source's scores on the window's targets
(a set per window, or a lower level's out-of-fold artifact), made hierarchy-consistent
under the window's ancestry before anything is dropped; the rows of the window's
benchmark pairs kept as **scoring rows**; among them the **fitting rows**, without the
partial-knowledge known terms, the terms outside the terms of interest and the roots
(the rows the evaluator scores); each row's label (the term is among the pair's
gains), its stratum key (the t0 category, never the evaluator's) and its protein's
fold. Only a fit reads a window's truth, and only a fitting window's.

After the fit, each window's out-of-fold calibrated scores are restored under the
window's ancestry, kept as the out-of-fold artifact, and evaluated to declare the
thresholds (:mod:`protea.core.operations._calibration_records`).

**The rows are columns.** A source's rows are read window by window and batch by batch
(:mod:`protea.core.operations._calibration_rows`) and kept as integer codes and numbers
(:class:`ScoringColumns`): a row is its protein and term codes, its score (float64), its
fitting flag, its label and its stratum key's index, about 22 bytes, with no Python
object of its own. The keys are numbered in order of first appearance over the rows, as
a list of keys per row numbered them. The fit needs every window's rows at once (the
folds are drawn by protein over the windows, and a map pools every fold's rows), so the
frame holds every window's columns; everything after the fit (the out-of-fold scores,
their restoration, the out-of-fold artifact and the threshold's grid) is done one window
at a time, its restored rows kept as an :class:`ArtifactPiece` of codes.

**A finished piece is kept in files.** A piece is written to the fit's working folder as
soon as it is restored (:meth:`ArtifactPiece.spill`, 16 bytes a row: two int32 codes and
a float64 score) and read back from there, memory-mapped, when its window is evaluated
and when the artifact is written (:class:`SpilledPiece`), so a fit holds no finished
window of any source while it fits and evaluates the next ones. The fit's working folder
is the node's scratch folder (:func:`~protea.core.operations._method_node.scratch_root`):
on a node whose temporary folder is a tmpfs, files there are memory too.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa

from protea.core.calibration.artifacts import OUT_OF_FOLD_SCHEMA, out_of_fold_table
from protea.core.calibration.calibration_stratum import StratumKey, cell_of
from protea.core.calibration.folds import FoldAssignment
from protea.core.calibration.regime import SourceFrame
from protea.core.domain.aspect import Aspect
from protea.core.hierarchy_restoration import restore
from protea.core.operations._calibration_attribute_columns import AttributeWords
from protea.core.operations._calibration_frame import CalibrationRefused, FitWindow
from protea.core.operations._calibration_rows import ROWS_PER_BATCH, Vocabulary
from protea.core.t0_category import disagreement_table
from protea.core.term_frequency import ROOTS

#: An aspect code to the CAFA aspect a cell is spelled with.
THREE_LETTER_CODE_OF: dict[str, str] = {aspect.code: aspect.three_letter_code for aspect in Aspect}

#: The aspect codes, in the order a row's aspect is coded by.
ASPECT_CODES: tuple[str, ...] = tuple(THREE_LETTER_CODE_OF)

#: The partial-knowledge bucket of a benchmark pair, whose known terms are not fitted on.
_PARTIAL_KNOWLEDGE = "PK"


@dataclass
class FitCodes:
    """One fit's vocabularies: its proteins, its terms, its t0 categories, its routes and bands."""

    proteins: Vocabulary = field(default_factory=Vocabulary)
    terms: Vocabulary = field(default_factory=Vocabulary)
    categories: Vocabulary = field(default_factory=Vocabulary)
    words: AttributeWords = field(default_factory=AttributeWords)


def _pair_keys(proteins: np.ndarray, terms: np.ndarray) -> np.ndarray:
    return (np.asarray(proteins, dtype=np.int64) << 32) | np.asarray(terms, dtype=np.int64)


class WindowLookups:
    """What a window's rows are filtered, labelled and keyed by, per term code and per protein.

    Filled as codes appear: a term's aspect and whether the evaluator scores it (in the
    terms of interest, not a root); a protein's benchmark bucket and t0 category per
    aspect, and its gains and known terms as row keys.
    """

    def __init__(self, fit: FitWindow, codes: FitCodes, categories: Vocabulary) -> None:
        self.fit = fit
        self.codes = codes
        self.categories = categories
        self.buckets = Vocabulary()
        self._aspect = np.zeros(0, dtype=np.int8)
        self._scored = np.zeros(0, dtype=bool)

    def terms_of(self, terms: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """Each row's aspect index (-1 for a term without one) and whether its term is scored."""
        known = self._aspect.size
        size = len(self.codes.terms)
        if size > known:
            words = self.codes.terms.values[known:size]
            aspect_of, toi = self.fit.side.aspect_of, self.fit.toi
            index = {code: i for i, code in enumerate(ASPECT_CODES)}
            self._aspect = np.concatenate(
                (self._aspect, np.array([index.get(aspect_of.get(t), -1) for t in words], np.int8))
            )
            self._scored = np.concatenate(
                (self._scored, np.array([t in toi and t not in ROOTS for t in words], dtype=bool))
            )
        return self._aspect[terms], self._scored[terms]

    def proteins_of(self, proteins: np.ndarray) -> tuple[np.ndarray, ...]:
        """For each of ``proteins`` (distinct codes) and each aspect: the benchmark bucket's code
        (-1 outside the benchmark) and the t0 category's code; and the gains and the
        partial-knowledge known terms of the proteins as row keys."""
        fit, words = self.fit, self.codes
        bucket = np.full((proteins.size, len(ASPECT_CODES)), -1, dtype=np.int32)
        category = np.full((proteins.size, len(ASPECT_CODES)), -1, dtype=np.int32)
        gains: list[int] = []
        known: list[int] = []
        for i, code in enumerate(proteins.tolist()):
            name = words.proteins.values[code]
            for j, aspect in enumerate(ASPECT_CODES):
                found = fit.benchmark.get((name, aspect))
                if found is not None:
                    bucket[i, j] = self.buckets.code(found)
                    category[i, j] = self.categories.code(fit.side.t0.category(name, aspect).code)
            for into, terms in (
                (gains, fit.gains.get(name, ())),
                (known, fit.pk_known.get(name, ())),
            ):
                for term in terms:
                    t = words.terms.code_of.get(term)
                    if t is not None:
                        into.append((code << 32) | t)
        return bucket, category, np.asarray(gains, np.int64), np.asarray(known, np.int64)


@dataclass(frozen=True)
class ScoringColumns:
    """Scoring rows as columns: protein and term codes, aspect index, score, flags, t0 category."""

    proteins: np.ndarray
    terms: np.ndarray
    aspects: np.ndarray
    scores: np.ndarray
    fitting: np.ndarray
    labels: np.ndarray
    categories: np.ndarray

    @property
    def size(self) -> int:
        return int(self.proteins.shape[0])


def scoring_columns(lookups: WindowLookups, table: pa.Table) -> ScoringColumns:
    """A batch's restored rows kept on the window's benchmark pairs, with their flags.

    The rows of :func:`benchmark rows <scoring_columns>` in their order: a row is kept
    when its term has an aspect and its (protein, aspect) is a benchmark pair; it is a
    fitting row when its term is in the terms of interest, is not a root, and is not a
    partial-knowledge known term of its pair; its label is whether the term is among
    its protein's gains.
    """
    codes = lookups.codes
    proteins = codes.proteins.codes(table["protein_accession"])
    terms = codes.terms.codes(table["go_id"])
    scores = np.asarray(table["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
    aspects, scored = lookups.terms_of(terms)
    distinct, at = np.unique(proteins, return_inverse=True)
    bucket, category, gains, known = lookups.proteins_of(distinct)
    at = np.asarray(at).reshape(-1)
    pair_bucket = np.where(aspects >= 0, bucket[at, np.maximum(aspects, 0)], -1)
    rows = np.flatnonzero(pair_bucket >= 0)
    keys = _pair_keys(proteins[rows], terms[rows])
    partial = lookups.buckets.code_of.get(_PARTIAL_KNOWLEDGE, -2)
    held = (pair_bucket[rows] == partial) & np.isin(keys, known)
    return ScoringColumns(
        proteins=proteins[rows],
        terms=terms[rows],
        aspects=aspects[rows],
        scores=scores[rows],
        fitting=scored[rows] & ~held,
        labels=np.isin(keys, gains),
        categories=category[at[rows], aspects[rows]],
    )


def row_targets(
    lookups: WindowLookups, proteins: np.ndarray, terms: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Each row's label (0 or 1, float64), fitting flag and benchmark membership, rows as codes.

    The flags :func:`scoring_columns` keeps, read on every row: a row is inside the
    benchmark when its term has an aspect and its (protein, aspect) is a benchmark pair;
    it is a fitting row when it is inside, its term is scored and it is not a
    partial-knowledge known term of its pair; its label is whether the term is among
    its protein's gains.
    """
    aspects, scored = lookups.terms_of(terms)
    distinct, at = np.unique(proteins, return_inverse=True)
    bucket, _, gains, known = lookups.proteins_of(distinct)
    at = np.asarray(at).reshape(-1)
    pair_bucket = np.where(aspects >= 0, bucket[at, np.maximum(aspects, 0)], -1)
    inside = pair_bucket >= 0
    keys = _pair_keys(proteins, terms)
    partial = lookups.buckets.code_of.get(_PARTIAL_KNOWLEDGE, -2)
    held = (pair_bucket == partial) & np.isin(keys, known)
    return np.isin(keys, gains).astype(np.float64), inside & scored & ~held, inside


class StratumKeys:
    """One source's stratum keys, numbered in order of first appearance over its rows."""

    def __init__(self, label: str, channel: str, codes: FitCodes, categories: Vocabulary) -> None:
        self.label = label
        self.channel = channel
        self.codes = codes
        self.categories = categories
        self.keys: list[StratumKey] = []
        self.index_of: dict[StratumKey, int] = {}

    def indices(self, columns: ScoringColumns, routes: np.ndarray, bands: np.ndarray) -> np.ndarray:
        """Each row's key index; keys first seen here are numbered in row order."""
        composite = (
            (columns.categories.astype(np.int64) << 40)
            | (columns.aspects.astype(np.int64) << 36)
            | (routes.astype(np.int64) << 18)
            | bands.astype(np.int64)
        )
        if composite.size == 0:
            return np.zeros(0, dtype=np.int32)
        distinct, first, inverse = np.unique(composite, return_index=True, return_inverse=True)
        index = np.empty(distinct.size, dtype=np.int32)
        words = self.codes.words
        for i in np.argsort(first, kind="stable").tolist():
            value = int(distinct[i])
            key = StratumKey(
                self.categories.values[value >> 40],
                THREE_LETTER_CODE_OF[ASPECT_CODES[(value >> 36) & 0xF]],
                self.label,
                self.channel,
                words.routes.values[(value >> 18) & 0x3FFFF],
                words.bands.values[value & 0x3FFFF],
            )
            found = self.index_of.get(key)
            if found is None:
                found = self.index_of[key] = len(self.keys)
                self.keys.append(key)
            index[i] = found
        return index[np.asarray(inverse).reshape(-1)]


@dataclass
class WindowSpan:
    """One window's rows in a source's frame, and what reading them recorded."""

    fit: FitWindow
    start: int
    stop: int
    restoration: dict[str, int]
    pairs: set[tuple[str, str]]

    @property
    def window(self) -> str:
        return str(self.fit.window.id)


@dataclass
class SourceRows:
    """One source's scoring rows on every fitting window: the frame, each row's term, the spans."""

    frame: SourceFrame
    terms: np.ndarray
    windows: list[WindowSpan]


@dataclass
class SourceColumns:
    """One source's columns as they are read, batch after batch, before the frame joins them."""

    label: str
    keys: StratumKeys
    proteins: list[np.ndarray] = field(default_factory=list)
    terms: list[np.ndarray] = field(default_factory=list)
    scores: list[np.ndarray] = field(default_factory=list)
    fitting: list[np.ndarray] = field(default_factory=list)
    labels: list[np.ndarray] = field(default_factory=list)
    key_index: list[np.ndarray] = field(default_factory=list)
    windows: list[WindowSpan] = field(default_factory=list)
    rows: int = 0

    def add(self, columns: ScoringColumns, key_index: np.ndarray) -> None:
        self.proteins.append(columns.proteins)
        self.terms.append(columns.terms)
        self.scores.append(columns.scores)
        self.fitting.append(columns.fitting)
        self.labels.append(columns.labels)
        self.key_index.append(key_index)
        self.rows += columns.size

    def rows_of(self, folds: FoldAssignment, codes: FitCodes) -> SourceRows:
        """The frame the fit reads: every window's columns joined, each list freed as it joins.

        Each row's fold is its protein's (:meth:`FoldAssignment.fold_of`, read once per
        protein); every code is held in the smallest integer type its values fit in.
        """
        if self.rows == 0:
            raise CalibrationRefused(
                f"source {self.label!r} has no row in any benchmark pair of the fitting windows"
            )

        def joined(parts: list[np.ndarray], size: int | None = None) -> np.ndarray:
            out = np.concatenate(parts)
            parts.clear()
            return out.astype(np.min_scalar_type(max(size - 1, 0))) if size is not None else out

        proteins = joined(self.proteins, len(codes.proteins))
        terms = joined(self.terms, len(codes.terms))
        fold_of = folds.folds_of(codes.proteins.values)
        fold_type = np.min_scalar_type(max(int(fold_of.max(initial=0)), 0))
        frame = SourceFrame(
            label=self.label,
            keys=tuple(self.keys.keys),
            key_index=joined(self.key_index, len(self.keys.keys)),
            scores=joined(self.scores),
            folds=fold_of.astype(fold_type)[proteins],
            fitting=joined(self.fitting),
            labels=joined(self.labels),
            proteins=proteins,
        )
        return SourceRows(frame, terms, self.windows)


def coverage_record(rows: SourceRows) -> dict[str, Any]:
    """Per window, the share of a source's fitting rows in each channel, route and band.

    It reads the fitting flags, so a frame released after its fit is refused.
    """
    frame = rows.frame
    if frame.is_released:
        raise ValueError(f"{frame.label}: a released frame holds no fitting flags to cover")
    keys = frame.keys
    out: dict[str, Any] = {}
    for span in rows.windows:
        window = slice(span.start, span.stop)
        counts = np.bincount(
            frame.key_index[window][frame.fitting[window]], minlength=len(keys)
        ).tolist()
        present = [k for k, n in enumerate(counts) if n]
        fitting_rows = int(sum(counts))
        total = max(fitting_rows, 1)
        out[span.window] = {
            part: {
                value: sum(counts[k] for k in present if getattr(keys[k], part) == value) / total
                for value in sorted({getattr(keys[k], part) for k in present})
            }
            for part in ("channel", "route", "band")
        }
        out[span.window]["fitting_rows"] = fitting_rows
        out[span.window]["cells"] = sorted(
            {cell_of(keys[k].category, keys[k].aspect) for k in present}
        )
    return out


@dataclass(frozen=True)
class ArtifactPiece:
    """One source's restored out-of-fold rows on one window, as codes and scores.

    The rows are in the artifact's order within the piece (by accession, then term, as
    the restoration orders them); :meth:`tables` writes them as artifact rows.
    """

    window: str
    source: str
    fit: FitWindow
    proteins: np.ndarray
    terms: np.ndarray
    scores: np.ndarray

    @property
    def size(self) -> int:
        return int(self.proteins.shape[0])

    def spill(self, folder: Path) -> SpilledPiece:
        """The piece written to ``folder``, one ``.npy`` file per column, and read from there.

        ``folder`` is created; it must be the piece's own.
        """
        folder.mkdir(parents=True, exist_ok=True)
        for name in PIECE_COLUMNS:
            np.save(folder / f"{name}.npy", getattr(self, name), allow_pickle=False)
        return SpilledPiece(self.window, self.source, self.fit, folder, self.size)

    def scores_table(self, codes: FitCodes, start: int, stop: int) -> pa.Table:
        """Rows ``[start, stop)`` as a table of scores (``protein_accession``, ``go_id``, ``score``)."""
        return pa.table(
            {
                "protein_accession": codes.proteins.strings(self.proteins[start:stop]),
                "go_id": codes.terms.strings(self.terms[start:stop]),
                "score": pa.array(self.scores[start:stop], pa.float64()),
            }
        )

    def batches(self, codes: FitCodes) -> Iterator[pa.Table]:
        """The rows as tables of scores, in batches of whole proteins."""
        for start, stop in protein_spans(self.proteins, ROWS_PER_BATCH):
            yield self.scores_table(codes, start, stop)

    def tables(self, codes: FitCodes, folds: np.ndarray) -> Iterator[pa.Table]:
        """The rows as artifact rows (:func:`artifact_rows`'s columns), in batches.

        ``folds`` is each protein code's fold.
        """
        aspect_of = self.fit.side.aspect_of
        for start, stop in protein_spans(self.proteins, ROWS_PER_BATCH):
            terms = self.terms[start:stop]
            distinct, at = np.unique(terms, return_inverse=True)
            aspects = pa.array(
                [
                    THREE_LETTER_CODE_OF.get(aspect_of.get(codes.terms.values[t], ""), "")
                    for t in distinct.tolist()
                ],
                pa.string(),
            ).take(pa.array(np.asarray(at).reshape(-1)))
            n = stop - start
            yield pa.table(
                {
                    "window": pa.repeat(pa.scalar(self.window, pa.string()), n),
                    "accession": codes.proteins.strings(self.proteins[start:stop]),
                    "aspect": aspects,
                    "term": codes.terms.strings(terms),
                    "score": pa.array(self.scores[start:stop], pa.float64()),
                    "fold": pa.array(folds[self.proteins[start:stop]].astype(np.int16), pa.int16()),
                    "source": pa.repeat(pa.scalar(self.source, pa.string()), n),
                },
                schema=OUT_OF_FOLD_SCHEMA,
            )


#: The columns of an :class:`ArtifactPiece`, each one file of a :class:`SpilledPiece`.
PIECE_COLUMNS: tuple[str, ...] = ("proteins", "terms", "scores")


@dataclass(frozen=True)
class SpilledPiece:
    """An :class:`ArtifactPiece` kept in its folder: its columns memory-mapped when read.

    :meth:`batches` and :meth:`tables` read the piece's columns from their files for as
    long as they are iterated, so its rows are in memory only while it is read, and as
    file pages the kernel may drop.
    """

    window: str
    source: str
    fit: FitWindow
    folder: Path
    size: int

    def held(self) -> ArtifactPiece:
        """The piece, its columns memory-mapped from their files."""
        columns = [
            np.load(self.folder / f"{name}.npy", mmap_mode="r", allow_pickle=False)
            for name in PIECE_COLUMNS
        ]
        return ArtifactPiece(self.window, self.source, self.fit, *columns)

    def batches(self, codes: FitCodes) -> Iterator[pa.Table]:
        """:meth:`ArtifactPiece.batches`, read from the files."""
        yield from self.held().batches(codes)

    def tables(self, codes: FitCodes, folds: np.ndarray) -> Iterator[pa.Table]:
        """:meth:`ArtifactPiece.tables`, read from the files."""
        yield from self.held().tables(codes, folds)


def protein_spans(proteins: np.ndarray, rows: int) -> Iterator[tuple[int, int]]:
    """Consecutive ``[start, stop)`` spans of whole proteins of about ``rows`` rows each.

    ``proteins`` holds each protein's rows together (rows in protein order).
    """
    n = int(proteins.shape[0])
    if n == 0:
        return
    changes = np.flatnonzero(proteins[1:] != proteins[:-1]) + 1
    bounds = np.concatenate((changes, [n]))
    start = 0
    while start < n:
        at = int(np.searchsorted(bounds, start + rows, side="left"))
        stop = int(bounds[min(at, bounds.size - 1)])
        if stop <= start:
            stop = int(bounds[np.searchsorted(bounds, start, side="right")])
        yield start, stop
        start = stop


def restored_piece(
    fit: FitWindow,
    source: str,
    codes: FitCodes,
    rows: tuple[np.ndarray, np.ndarray, np.ndarray],
) -> ArtifactPiece:
    """A window's out-of-fold scores restored under its ancestry, batch by batch.

    ``rows`` are the window's scoring rows' protein and term codes, in protein order,
    and their out-of-fold scores. The restoration of each batch of whole proteins is
    the window's restoration of those proteins (:func:`~protea.core.hierarchy_restoration.restore`).
    """
    proteins, terms, scores = rows
    parts: list[tuple[np.ndarray, np.ndarray, np.ndarray]] = []
    for start, stop in protein_spans(proteins, ROWS_PER_BATCH):
        table = pa.table(
            {
                "protein_accession": codes.proteins.strings(proteins[start:stop]),
                "go_id": codes.terms.strings(terms[start:stop]),
                "score": pa.array(np.asarray(scores[start:stop], dtype=np.float64), pa.float64()),
            }
        )
        out = restore(table, fit.side.ancestry)
        parts.append(
            (
                codes.proteins.codes(out["protein_accession"]),
                codes.terms.codes(out["go_id"]),
                np.asarray(out["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
            )
        )
    joined = [np.concatenate([p[i] for p in parts]) if parts else np.zeros(0) for i in range(3)]
    return ArtifactPiece(
        window=str(fit.window.id),
        source=source,
        fit=fit,
        proteins=joined[0].astype(np.int32),
        terms=joined[1].astype(np.int32),
        scores=joined[2].astype(np.float64),
    )


def restored_windows(
    codes: FitCodes,
    kind: str,
    scored: tuple[np.ndarray, np.ndarray, Sequence[Any]],
    scores: np.ndarray,
    workdir: Path,
) -> list[SpilledPiece]:
    """One window at a time, its rows' out-of-fold scores restored and written to a file.

    ``scored`` is each stacked row's protein and term codes and each window's span. A
    window's restored scores are written as a piece of the out-of-fold artifact to
    ``workdir / "out_of_fold"``, as the calibrations keep theirs; nothing returned holds
    the rows.

    ``kind`` is the SOURCE every restored row carries: the kind of the fit being registered.
    Three mechanisms restore their rows here, the calibrated maximum, the stratum mixture and the
    router over its members, and a document and an artifact that name different kinds are refused
    by every reader that holds one to the other, so the kind cannot be a constant of any one
    caller's module.
    """
    proteins, terms, parts = scored
    pieces: list[SpilledPiece] = []
    for part in parts:
        window = slice(part.start, part.stop)
        piece = restored_piece(
            part.fit,
            kind,
            codes,
            (proteins[window], terms[window], scores[window]),
        )
        pieces.append(piece.spill(workdir / "out_of_fold" / str(part.fit.window.id)))
        del piece
    return pieces


def artifact_rows(fit: FitWindow, label: str, scores: pa.Table, folds: FoldAssignment) -> pa.Table:
    """A window's restored out-of-fold scores as rows of the out-of-fold artifact."""
    proteins = [str(p) for p in scores["protein_accession"].to_pylist()]
    terms = [str(t) for t in scores["go_id"].to_pylist()]
    aspects = [THREE_LETTER_CODE_OF.get(fit.side.aspect_of.get(t, ""), "") for t in terms]
    return out_of_fold_table(
        str(fit.window.id),
        label,
        (
            proteins,
            aspects,
            terms,
            np.asarray(scores["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
            folds.folds_of(proteins),
        ),
    )


def window_record(fit: FitWindow, covered: set[tuple[str, str]]) -> dict[str, Any]:
    """A fitting window's record: its pairs, the recall gap, the t0 categories' disagreement."""
    pairs = [(p, a, c) for (p, a), c in sorted(fit.benchmark.items())]
    return {
        "evaluation_set_id": str(fit.window.id),
        "benchmark_pairs": len(pairs),
        "pairs_without_a_candidate": len(set(fit.benchmark) - covered),
        "t0_category_disagreement": disagreement_table(fit.side.t0, pairs),
    }


__all__ = [
    "ASPECT_CODES",
    "PIECE_COLUMNS",
    "THREE_LETTER_CODE_OF",
    "ArtifactPiece",
    "FitCodes",
    "ScoringColumns",
    "SourceColumns",
    "SourceRows",
    "SpilledPiece",
    "StratumKeys",
    "WindowLookups",
    "WindowSpan",
    "artifact_rows",
    "coverage_record",
    "protein_spans",
    "restored_piece",
    "restored_windows",
    "row_targets",
    "scoring_columns",
    "window_record",
]
