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
from protea.core.calibration.maximum import CombinationRows, SourceMatrix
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


def with_features(found: SideBySide, features: tuple[np.ndarray, np.ndarray]) -> SideBySide:
    """The same rows with their comparator features."""
    rows = found.rows
    return SideBySide(
        found.proteins,
        found.terms,
        found.aspects,
        CombinationRows(rows.matrix, rows.cells, rows.aspects, features[0], features[1]),
    )


def stacked(parts: Sequence[SideBySide]) -> CombinationRows:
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


__all__ = ["SideBySide", "side_by_side", "stacked", "with_features"]
