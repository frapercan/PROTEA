"""Rung 8: the calibrated maximum and the three literature comparators, recalibrated per cell.

Every rule combines the sub-sources' calibrated probabilities (their readings, never
their raw scores) into one score per (protein, term):

- ``calibrated_maximum``, the recipe's rule: ``P = max`` over the sub-sources, with
  the winner and the runner-up recorded. Homology and embeddings both encode sequence
  similarity, so fusing them as independent evidence would be over-confident; the
  maximum is conservative.
- ``identity_weighted_mix``, InterLabelGO+'s literal: ``S = w S_neighbour + (1 - w)
  S_homology`` with ``w = alpha + (1 - alpha) exp(-k IDbar)``, ``alpha`` 0.33, ``k``
  3 and ``IDbar`` the mean of the protein's top five identities; the protein language
  model neighbour sits in the deep model's slot, rung 2b's vote in the alignment's.
- ``homology_then_neighbour_cascade``, Schutze et al.'s: the homology source for a
  protein whose best e-value is below 0.01, the neighbour otherwise.
- ``convex_mix_per_aspect``, DeepGOPlus's: ``alpha S_homology + (1 - alpha)
  S_neighbour`` with one ``alpha`` per aspect, fitted on the training folds as the
  grid value of the largest micro F over the rows.

A sub-source that proposes nothing for a (protein, term) contributes zero. Then
every rule's score is **recalibrated per cell** out of fold (an isotonic map per
cell fitted on the folds other than the row's, which needs no selection): the
maximum of calibrated probabilities is biased upward, and the recalibration, monotone
within a cell, gives the scale the threshold is declared on. A cell is one aspect of
one protein, so a per-cell map keeps every protein's hierarchy as it found it.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from protea.core.calibration.calibration_stratum import HOMOLOGY_VOTE, NEAREST_NEIGHBOUR
from protea.core.calibration.isotonic import StepFunction, fit_isotonic
from protea.core.calibration.nested import NestedFit, nested_cross_validated

#: The rules a calibrated maximum's fit names (B41): the recipe's, then the comparators.
RULES: tuple[str, ...] = (
    "calibrated_maximum",
    "identity_weighted_mix",
    "homology_then_neighbour_cascade",
    "convex_mix_per_aspect",
)
#: The rules that read one homology source and one neighbour source, and nothing else.
TWO_SOURCE_RULES: frozenset[str] = frozenset(RULES[1:])

#: InterLabelGO+'s definition constants, kept only in its comparator.
IDENTITY_MIX_ALPHA = 0.33
IDENTITY_MIX_K = 3.0
IDENTITY_MIX_TOP = 5
#: Schutze et al.'s e-value below which the homology source is read.
CASCADE_EVALUE = 0.01
#: The grid a convex mix's ``alpha`` is chosen on, and the thresholds its micro F is read at.
CONVEX_ALPHA_GRID: tuple[float, ...] = tuple(round(i / 100, 2) for i in range(101))
CONVEX_THRESHOLDS: tuple[float, ...] = tuple(round(i / 100, 2) for i in range(1, 100))


@dataclass(frozen=True)
class SourceMatrix:
    """The sub-sources' calibrated scores, one column each, zero where a source proposes nothing."""

    labels: tuple[str, ...]
    scores: np.ndarray
    proposed: np.ndarray

    def column(self, label: str) -> np.ndarray:
        return self.scores[:, self.labels.index(label)]


def maximum_of(matrix: SourceMatrix) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """``P = max`` per row, the winner's column and the runner-up's (-1 when one source proposes)."""
    ranked = np.where(matrix.proposed, matrix.scores, -1.0)
    order = np.argsort(-ranked, axis=1, kind="stable")
    winner = order[:, 0]
    rows = np.arange(ranked.shape[0])
    runner = order[:, 1] if ranked.shape[1] > 1 else np.full(ranked.shape[0], -1)
    if ranked.shape[1] > 1:
        runner = np.where(ranked[rows, runner] < 0, -1, runner)
    return np.clip(ranked[rows, winner], 0.0, 1.0), winner, runner


def top_identity_mean(identities: Sequence[float], top: int = IDENTITY_MIX_TOP) -> float:
    """IDbar: the mean of the ``top`` largest identities, over as many as there are (0 for none)."""
    ranked = sorted((float(v) for v in identities), reverse=True)[:top]
    return float(np.mean(ranked)) if ranked else 0.0


def identity_weighted_mix(
    neighbour: np.ndarray, homology: np.ndarray, idbar: np.ndarray
) -> np.ndarray:
    """InterLabelGO+'s ``w S_neighbour + (1 - w) S_homology``, ``w = a + (1 - a) exp(-k IDbar)``."""
    w = IDENTITY_MIX_ALPHA + (1.0 - IDENTITY_MIX_ALPHA) * np.exp(
        -IDENTITY_MIX_K * np.asarray(idbar, dtype=np.float64)
    )
    return w * neighbour + (1.0 - w) * homology


def cascade(neighbour: np.ndarray, homology: np.ndarray, best_evalue: np.ndarray) -> np.ndarray:
    """The homology source where the protein's best e-value is below 0.01, else the neighbour."""
    evalue = np.asarray(best_evalue, dtype=np.float64)
    return np.where(np.isfinite(evalue) & (evalue < CASCADE_EVALUE), homology, neighbour)


def convex_mix(neighbour: np.ndarray, homology: np.ndarray, alpha: np.ndarray) -> np.ndarray:
    """DeepGOPlus's ``alpha S_homology + (1 - alpha) S_neighbour``, ``alpha`` per row's aspect."""
    return alpha * homology + (1.0 - alpha) * neighbour


#: :data:`CONVEX_THRESHOLDS` as an ascending array, to count the rows each one keeps.
_CONVEX_THRESHOLD_ARRAY = np.asarray(CONVEX_THRESHOLDS, dtype=np.float64)


def _kept_and_hits(scores: np.ndarray, labels: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Per threshold of :data:`CONVEX_THRESHOLDS`, the rows with ``score >= tau`` and their positives.

    One pass, no sort: each row's count of thresholds at or below its score
    (``np.searchsorted``, the comparison ``score >= tau`` itself), tallied per
    count and summed from the top. A NaN score clears no threshold, as a sort
    puts it last. ``labels`` are 0 or 1 in float64, so every tally is exact.
    """
    cleared = np.searchsorted(_CONVEX_THRESHOLD_ARRAY, scores, side="right")
    cleared[np.isnan(scores)] = 0
    width = len(CONVEX_THRESHOLDS) + 1
    rows = np.bincount(cleared, minlength=width)
    hits = np.bincount(cleared, weights=labels, minlength=width)
    return np.cumsum(rows[::-1])[::-1][1:], np.cumsum(hits[::-1])[::-1][1:]


def best_micro_f(scores: np.ndarray, labels: np.ndarray) -> float:
    """The largest ``2 TP / (P + G)`` over :data:`CONVEX_THRESHOLDS`, over the rows given."""
    labels = np.asarray(labels, dtype=np.float64)
    positives = labels.sum()
    if positives == 0:
        return 0.0
    kept, hits = _kept_and_hits(np.asarray(scores), labels)
    return max(0.0, float(np.max(2.0 * hits / (kept + positives))))


def fit_convex_alpha(neighbour: np.ndarray, homology: np.ndarray, labels: np.ndarray) -> float:
    """The grid ``alpha`` of the largest row micro F, the smallest one on ties."""
    values = [
        best_micro_f(alpha * homology + (1.0 - alpha) * neighbour, labels)
        for alpha in CONVEX_ALPHA_GRID
    ]
    return float(CONVEX_ALPHA_GRID[int(np.argmax(values))])


@dataclass(frozen=True)
class CombinationRows:
    """The rows a rung-8 fit or apply combines: each row's sources, cell, aspect and comparator features."""

    matrix: SourceMatrix
    cells: np.ndarray
    aspects: np.ndarray
    idbar: np.ndarray
    best_evalue: np.ndarray


@dataclass(frozen=True)
class Combination:
    """A rule with what it fitted (a convex mix's ``alpha`` per aspect) and its per-cell maps."""

    rule: str
    alphas: dict[str, float]
    cell_maps: dict[str, StepFunction]
    labels_by_kind: dict[str, str] = field(default_factory=dict)

    def combine(self, rows: CombinationRows) -> np.ndarray:
        """The rule's score per row, before the per-cell recalibration."""
        return combined(self.rule, rows, self.labels_by_kind, self.alphas)

    def recalibrate(self, rows: CombinationRows, raw: np.ndarray) -> np.ndarray:
        """Each row's combined score through its cell's map; a cell never fitted keeps it."""
        out = np.asarray(raw, dtype=np.float64).copy()
        for cell in np.unique(rows.cells):
            mine = rows.cells == cell
            fitted = self.cell_maps.get(str(cell))
            if fitted is not None:
                out[mine] = fitted(out[mine])
        return out

    def __call__(self, rows: CombinationRows) -> np.ndarray:
        return self.recalibrate(rows, self.combine(rows))

    def document(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "labels_by_kind": dict(self.labels_by_kind),
            "alphas": dict(self.alphas),
            "cell_maps": {cell: m.document() for cell, m in sorted(self.cell_maps.items())},
        }

    @classmethod
    def from_document(cls, document: dict[str, Any]) -> Combination:
        return cls(
            rule=document["rule"],
            alphas={k: float(v) for k, v in document["alphas"].items()},
            cell_maps={
                cell: StepFunction.from_document(m) for cell, m in document["cell_maps"].items()
            },
            labels_by_kind=dict(document.get("labels_by_kind") or {}),
        )


def combined(
    rule: str, rows: CombinationRows, labels_by_kind: dict[str, str], alphas: dict[str, float]
) -> np.ndarray:
    """The rule's score per row.

    ``labels_by_kind`` names the columns of the ``homology_vote`` and the
    ``nearest_neighbour`` sub-sources a comparator reads.
    """
    if rule == "calibrated_maximum":
        return maximum_of(rows.matrix)[0]
    neighbour = rows.matrix.column(labels_by_kind[NEAREST_NEIGHBOUR])
    homology = rows.matrix.column(labels_by_kind[HOMOLOGY_VOTE])
    if rule == "identity_weighted_mix":
        return identity_weighted_mix(neighbour, homology, rows.idbar)
    if rule == "homology_then_neighbour_cascade":
        return cascade(neighbour, homology, rows.best_evalue)
    if rule == "convex_mix_per_aspect":
        alpha = np.array([alphas.get(str(a), 0.0) for a in rows.aspects], dtype=np.float64)
        return convex_mix(neighbour, homology, alpha)
    raise ValueError(f"unknown rule {rule!r}; the rules are {list(RULES)}")


def subset_rows(rows: CombinationRows, keep: np.ndarray) -> CombinationRows:
    """The rows at ``keep`` (indices or a mask)."""
    matrix = rows.matrix
    return CombinationRows(
        SourceMatrix(matrix.labels, matrix.scores[keep], matrix.proposed[keep]),
        rows.cells[keep],
        rows.aspects[keep],
        rows.idbar[keep],
        rows.best_evalue[keep],
    )


def fit_combination(
    rule: str, rows: CombinationRows, labels: np.ndarray, labels_by_kind: dict[str, str]
) -> Combination:
    """The rule fitted on ``rows`` (fitting rows only): its ``alpha`` per aspect and its cell maps."""
    alphas: dict[str, float] = {}
    if rule == "convex_mix_per_aspect":
        for aspect in np.unique(rows.aspects):
            mine = rows.aspects == aspect
            alphas[str(aspect)] = fit_convex_alpha(
                rows.matrix.column(labels_by_kind[NEAREST_NEIGHBOUR])[mine],
                rows.matrix.column(labels_by_kind[HOMOLOGY_VOTE])[mine],
                labels[mine],
            )
    raw = combined(rule, rows, labels_by_kind, alphas)
    maps = {
        str(cell): fit_isotonic(raw[rows.cells == cell], labels[rows.cells == cell])
        for cell in np.unique(rows.cells)
    }
    return Combination(
        rule=rule, alphas=alphas, cell_maps=maps, labels_by_kind=dict(labels_by_kind)
    )


@dataclass(frozen=True)
class CombinationFit:
    """The fold combinations, the full one, and every scoring row's out-of-fold score."""

    nested: NestedFit[Combination]
    out_of_fold: np.ndarray

    @property
    def full(self) -> Combination:
        return self.nested.full_model


def fit_out_of_fold(
    rule: str,
    rows: CombinationRows,
    target: tuple[np.ndarray, np.ndarray, np.ndarray],
    labels_by_kind: dict[str, str],
    count: int,
) -> CombinationFit:
    """Fit ``rule`` per outer fold on the fitting rows, and score each scoring row out of fold.

    ``target`` is ``(labels, folds, fitting)`` over the scoring rows.
    """
    labels, folds, fitting = target
    keep = np.flatnonzero(fitting)
    fit_rows, fit_labels, fit_folds = subset_rows(rows, keep), labels[keep], folds[keep]

    def fit(indices: np.ndarray, _: None) -> Combination:
        return fit_combination(
            rule, subset_rows(fit_rows, indices), fit_labels[indices], labels_by_kind
        )

    nested = nested_cross_validated(fit_folds, lambda _training: None, fit, count=count)
    out = nested.out_of_fold(folds, lambda model, idx: model(subset_rows(rows, idx)))
    return CombinationFit(nested=nested, out_of_fold=out)


def winner_shares(
    matrix: SourceMatrix, cells: np.ndarray, winner: np.ndarray
) -> dict[str, dict[str, float]]:
    """Per cell, the share of rows each sub-source wins under the maximum."""
    out: dict[str, dict[str, float]] = {}
    for cell in np.unique(cells):
        mine = winner[cells == cell]
        out[str(cell)] = {label: float((mine == i).mean()) for i, label in enumerate(matrix.labels)}
    return out


def runner_up_shares(
    matrix: SourceMatrix, cells: np.ndarray, runner: np.ndarray
) -> dict[str, dict[str, float]]:
    """Per cell, the share of rows each sub-source is runner-up in, by sub-source label."""
    return winner_shares(matrix, cells, runner)


def no_runner_up_shares(cells: np.ndarray, runner: np.ndarray) -> dict[str, float]:
    """Per cell, the share of rows only one sub-source proposes, so none is runner-up."""
    return {str(cell): float((runner[cells == cell] < 0).mean()) for cell in np.unique(cells)}


__all__ = [
    "CASCADE_EVALUE",
    "CONVEX_ALPHA_GRID",
    "CONVEX_THRESHOLDS",
    "IDENTITY_MIX_ALPHA",
    "IDENTITY_MIX_K",
    "IDENTITY_MIX_TOP",
    "RULES",
    "TWO_SOURCE_RULES",
    "Combination",
    "CombinationFit",
    "CombinationRows",
    "SourceMatrix",
    "best_micro_f",
    "cascade",
    "combined",
    "convex_mix",
    "fit_combination",
    "fit_convex_alpha",
    "fit_out_of_fold",
    "identity_weighted_mix",
    "maximum_of",
    "no_runner_up_shares",
    "runner_up_shares",
    "subset_rows",
    "top_identity_mean",
    "winner_shares",
]
