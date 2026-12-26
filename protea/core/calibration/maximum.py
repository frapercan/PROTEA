"""Rungs 8 and 11a: the calibrated maximum and the literature comparators, recalibrated per cell.

Every rule combines the sub-sources' calibrated probabilities (their readings, never
their raw scores) into one score per (protein, term):

- ``calibrated_maximum``, the recipe's rule: ``P = max`` over the sub-sources, with
  the winner and the runner-up recorded. Homology and embeddings both encode sequence
  similarity, so fusing them as independent evidence would be over-confident; the
  maximum is conservative. That reason has since been measured, and it holds for the
  case it names and not as a general rule: see ``consensus`` below.
- ``identity_weighted_mix``, InterLabelGO+'s literal: ``S = w S_neighbour + (1 - w)
  S_homology`` with ``w = alpha + (1 - alpha) exp(-k IDbar)``, ``alpha`` 0.33, ``k``
  3 and ``IDbar`` the mean of the protein's top five identities; the protein language
  model neighbour sits in the deep model's slot, rung 2b's vote in the alignment's.
- ``homology_then_neighbour_cascade``, Schutze et al.'s: the homology source for a
  protein whose best e-value is below 0.01, the neighbour otherwise.
- ``convex_mix_per_aspect``, DeepGOPlus's: ``alpha S_homology + (1 - alpha)
  S_neighbour`` with one ``alpha`` per aspect, fitted on the training folds as the
  grid value of the largest micro F over the rows.

The comparators of rung 11a, the trees over the sources, are GOLabeler's two ensembles
over its components' scores, read here over every sub-source's calibrated probability:

- ``weighted_vote_by_out_of_fold_average_precision``: ``S = sum_k x_k S_k / sum_k x_k``
  with ``x_k`` the sub-source's average precision on the rows of the row's aspect
  (GOLabeler weighs each component by its area under the precision-recall curve, per
  ontology), read from the sub-sources' out-of-fold probabilities and fitted on the
  training folds, as a convex mix's ``alpha`` is.
- ``consensus``: ``S = 1 - prod_k (1 - S_k)``, GOLabeler's ``1 - prod_k (1 - a S_k)``
  with its ``a`` at 1. This is the noisy-OR of the sub-sources read as independent
  evidence, and it is at or above the maximum on every row, for any scores in [0, 1]
  and any number of sub-sources, because dropping all but one factor leaves that
  source's own score. So it never predicts less than the maximum: it only adds mass,
  and the pooled estimator then prices that mass at the break-even bar, half the
  cell's own F. Whether the added mass clears that bar is a question about the
  sub-sources and not about the formula, and it was measured on the three fitting
  windows of 194 -> 211's frame, at 2,000 paired bootstrap replicates over the
  targets, with the same draw for both rules:

    * Against the champion plus a supervised head, the consensus wins at all three:
      +0.0029 at 160 -> 194 (95 % interval [+0.0008, +0.0053], positive in 99.7 % of
      replicates), +0.0058 at 177 -> 205 ([+0.0029, +0.0079], 100.0 %) and +0.0052 at
      194 -> 211 ([+0.0020, +0.0079], 100.0 %), as the flat mean of the nine cells.
    * Against the champion plus the alignment arm it is a coin, and must not be
      claimed: -0.0001, +0.0010 and +0.0034 at the same three windows, positive in 7,
      5 and 6 of the nine cells.

  The two arms separate exactly along the sentence that justifies the maximum. A
  supervised head's scores are a trained classifier's calibrated probabilities, which
  is what a noisy-OR assumes it is multiplying; the alignment arm's are bit scores
  pressed into [0, 1], and it encodes the same sequence similarity the champion
  already reads, so there is no independent evidence there to combine. On that pair the
  gain also sits where the graph gives it room: at every window the cells whose
  interval excludes zero are the biological-process ones, where several partly
  independent routes reach the same term, and molecular function, which is shallow
  and close to single-route, is a coin (LK/MFO -0.0004 at 160 -> 194 and +0.0002 at
  194 -> 211).

  The platform has since run the pair itself over the recipe's whole stack, which is
  the reading to prefer, because it is the platform's own pipeline and not two files
  combined beside it: one fit of 25 calibrated sub-sources under each rule, from the
  same out-of-fold artifacts, the same fold assignment and the same three fitting
  windows, read on one evaluation set. The consensus is 0.3958 against the maximum's
  0.3819, +0.0140, positive in 8 of 9 cells, and the same paired bootstrap puts it at
  +0.0132 with a 95 % interval of [+0.0064, +0.0202], positive in 100.0 % of 2,000
  replicates. That is nearly three times the two-arm gain, which is what a rule
  reading 25 partly independent sources should do against one that can only ever take
  the best single source.

  The aspect pattern does NOT carry over, and must not be generalised from either
  reading. Over the whole stack the cells whose interval excludes zero are LK/CCO
  (+0.0407) and LK/MFO (+0.0237), not the biological-process ones, and PK/MFO is the
  single negative cell (-0.0040). Which aspect the gain lands in is a property of the
  sub-sources combined and not of the rule; what holds across both readings is the
  sign, and that molecular function under PK is where it is weakest.

  One comparator is above the consensus on that same stack:
  ``weighted_vote_by_out_of_fold_average_precision`` reads 0.3998. It fits a weight
  per sub-source and aspect, so it needs the fold discipline a fitted rule needs,
  while the consensus fits nothing at all. That is the trade, and it is the author's
  to make.

  So the recipe keeps the maximum for sub-sources that read the same evidence, and
  the consensus is the rule to reach for where a sub-source carries evidence of its
  own AND states it as a calibrated probability. Neither is a parametrisation: both
  are parameter-free, and the choice between them is a statement about the
  sub-sources, which is why it is recorded here beside them.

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

#: The rules a calibrated maximum's fit names (B41): the recipe's, then rung 8's three
#: comparators, then rung 11a's two.
RULES: tuple[str, ...] = (
    "calibrated_maximum",
    "identity_weighted_mix",
    "homology_then_neighbour_cascade",
    "convex_mix_per_aspect",
    "weighted_vote_by_out_of_fold_average_precision",
    "consensus",
)
#: The rules that read one homology source and one neighbour source, and nothing else;
#: the maximum and rung 11a's comparators read every sub-source.
TWO_SOURCE_RULES: frozenset[str] = frozenset(
    ("identity_weighted_mix", "homology_then_neighbour_cascade", "convex_mix_per_aspect")
)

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


def average_precision(scores: np.ndarray, labels: np.ndarray) -> float:
    """The average precision of ``scores`` against ``labels``: ``sum_n (R_n - R_{n-1}) P_n``.

    ``n`` runs over the distinct scores from the highest; ``P_n`` and ``R_n`` are the
    precision and recall of the rows scoring at or above it, so tied rows enter
    together, as scikit-learn's ``average_precision_score`` reads them. 0 without a
    positive.
    """
    scores = np.asarray(scores, dtype=np.float64)
    labels = np.asarray(labels, dtype=np.float64)
    positives = float(labels.sum())
    if positives == 0:
        return 0.0
    order = np.argsort(-scores, kind="stable")
    ranked = scores[order]
    last = np.flatnonzero(np.r_[ranked[1:] != ranked[:-1], True])
    hits = np.cumsum(labels[order])[last]
    precision = hits / (last + 1)
    recall = hits / positives
    return float(np.sum(np.diff(recall, prepend=0.0) * precision))


def average_precisions_per_aspect(
    matrix: SourceMatrix, aspects: np.ndarray, labels: np.ndarray
) -> dict[str, dict[str, float]]:
    """Each sub-source's :func:`average_precision` on each aspect's rows, by aspect and label."""
    found: dict[str, dict[str, float]] = {}
    for aspect in np.unique(aspects):
        mine = aspects == aspect
        found[str(aspect)] = {
            label: average_precision(matrix.scores[mine, j], labels[mine])
            for j, label in enumerate(matrix.labels)
        }
    return found


def weighted_vote(
    matrix: SourceMatrix, aspects: np.ndarray, weights: dict[str, dict[str, float]]
) -> np.ndarray:
    """GOLabeler's ``sum_k x_k S_k / sum_k x_k``, ``x_k`` the sub-source's weight on the row's aspect.

    An aspect without weights, or whose weights sum to 0 (no positive row where they
    were fitted), votes 0. The sub-sources are added in their column order, never by a
    BLAS product, whose order of addition follows the machine's kernel: the vote is the
    same wherever it runs.
    """
    out = np.zeros(matrix.scores.shape[0], dtype=np.float64)
    for aspect in np.unique(aspects):
        found = weights.get(str(aspect), {})
        x = np.array([found.get(label, 0.0) for label in matrix.labels], dtype=np.float64)
        if x.sum() > 0:
            mine = np.flatnonzero(aspects == aspect)
            share = x / x.sum()
            vote = np.zeros(mine.size, dtype=np.float64)
            for j in range(share.size):
                vote += matrix.scores[mine, j] * share[j]
            out[mine] = vote
    return out


def consensus(matrix: SourceMatrix) -> np.ndarray:
    """GOLabeler's consensus ``1 - prod_k (1 - S_k)``; a sub-source proposing nothing adds nothing.

    The noisy-OR of the sub-sources read as independent evidence. A source that proposes
    nothing scores zero, which multiplies through as a factor of one, so it neither adds
    nor removes. For scores in [0, 1] this is at or above :func:`maximum_of` on every row,
    which is what makes it the rule that adds mass rather than the conservative one; the
    module docstring records at which sub-sources the added mass was measured to pay.
    """
    return 1.0 - np.prod(1.0 - matrix.scores, axis=1)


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
    """A rule with what it fitted and its per-cell maps.

    What a rule fits: a convex mix's ``alpha`` per aspect, a weighted vote's average
    precisions by aspect and sub-source (``average_precisions``).
    """

    rule: str
    alphas: dict[str, float]
    cell_maps: dict[str, StepFunction]
    labels_by_kind: dict[str, str] = field(default_factory=dict)
    average_precisions: dict[str, dict[str, float]] = field(default_factory=dict)

    def combine(self, rows: CombinationRows) -> np.ndarray:
        """The rule's score per row, before the per-cell recalibration."""
        return combined(self.rule, rows, self.labels_by_kind, self.alphas, self.average_precisions)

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
        """The combination as its weights hold it; only a weighted vote's holds its weights."""
        out: dict[str, Any] = {
            "rule": self.rule,
            "labels_by_kind": dict(self.labels_by_kind),
            "alphas": dict(self.alphas),
            "cell_maps": {cell: m.document() for cell, m in sorted(self.cell_maps.items())},
        }
        if self.rule == "weighted_vote_by_out_of_fold_average_precision":
            out["average_precisions"] = {
                aspect: dict(values) for aspect, values in sorted(self.average_precisions.items())
            }
        return out

    @classmethod
    def from_document(cls, document: dict[str, Any]) -> Combination:
        return cls(
            rule=document["rule"],
            alphas={k: float(v) for k, v in document["alphas"].items()},
            cell_maps={
                cell: StepFunction.from_document(m) for cell, m in document["cell_maps"].items()
            },
            labels_by_kind=dict(document.get("labels_by_kind") or {}),
            average_precisions={
                aspect: {label: float(v) for label, v in values.items()}
                for aspect, values in (document.get("average_precisions") or {}).items()
            },
        )


def combined(
    rule: str,
    rows: CombinationRows,
    labels_by_kind: dict[str, str],
    alphas: dict[str, float],
    average_precisions: dict[str, dict[str, float]] | None = None,
) -> np.ndarray:
    """The rule's score per row.

    ``labels_by_kind`` names the columns of the ``homology_vote`` and the
    ``nearest_neighbour`` sub-sources a two-source comparator reads; ``alphas`` are a
    convex mix's per aspect, ``average_precisions`` a weighted vote's weights by aspect
    and sub-source.
    """
    if rule == "calibrated_maximum":
        return maximum_of(rows.matrix)[0]
    if rule == "weighted_vote_by_out_of_fold_average_precision":
        return weighted_vote(rows.matrix, rows.aspects, average_precisions or {})
    if rule == "consensus":
        return consensus(rows.matrix)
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
    """The rule fitted on ``rows`` (fitting rows only): what it weighs by and its cell maps.

    A convex mix fits its ``alpha`` per aspect, a weighted vote each sub-source's
    average precision per aspect, both on these rows only.
    """
    alphas: dict[str, float] = {}
    precisions: dict[str, dict[str, float]] = {}
    if rule == "weighted_vote_by_out_of_fold_average_precision":
        precisions = average_precisions_per_aspect(rows.matrix, rows.aspects, labels)
    if rule == "convex_mix_per_aspect":
        for aspect in np.unique(rows.aspects):
            mine = rows.aspects == aspect
            alphas[str(aspect)] = fit_convex_alpha(
                rows.matrix.column(labels_by_kind[NEAREST_NEIGHBOUR])[mine],
                rows.matrix.column(labels_by_kind[HOMOLOGY_VOTE])[mine],
                labels[mine],
            )
    raw = combined(rule, rows, labels_by_kind, alphas, precisions)
    maps = {
        str(cell): fit_isotonic(raw[rows.cells == cell], labels[rows.cells == cell])
        for cell in np.unique(rows.cells)
    }
    return Combination(
        rule=rule,
        alphas=alphas,
        cell_maps=maps,
        labels_by_kind=dict(labels_by_kind),
        average_precisions=precisions,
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


def combination_records(
    fitted: CombinationFit, rows: CombinationRows, fitting: np.ndarray
) -> dict[str, Any]:
    """A fit's records: the full combination, the folds' alphas, each cell's shift, the winners.

    Read from the scoring rows ``rows`` (their fitting rows marked by ``fitting``), so a fit
    records them before its rows are dropped, wherever it runs.
    """
    full = fitted.full
    raw = full.combine(rows)
    recalibrated = full.recalibrate(rows, raw)
    shift = {}
    for cell in sorted({str(c) for c in rows.cells[fitting]}):
        mine = fitting & (rows.cells == cell)
        shift[cell] = {
            "rows": int(mine.sum()),
            "mean_before": float(raw[mine].mean()),
            "mean_after": float(recalibrated[mine].mean()),
        }
    out: dict[str, Any] = {
        "combination": full.document(),
        "outer_folds": [
            {
                "fold": f.fold,
                "alphas": f.model.alphas,
                "training_rows": f.training_rows,
                **(
                    {"average_precisions": f.model.average_precisions}
                    if full.rule == "weighted_vote_by_out_of_fold_average_precision"
                    else {}
                ),
            }
            for f in fitted.nested.fold_fits
        ],
        "shift_per_cell": shift,
    }
    if full.rule == "calibrated_maximum":
        _, winner, runner = maximum_of(rows.matrix)
        cells = rows.cells[fitting]
        out["winner_shares"] = winner_shares(rows.matrix, cells, winner[fitting])
        out["runner_up_shares"] = runner_up_shares(rows.matrix, cells, runner[fitting])
        out["no_runner_up_shares"] = no_runner_up_shares(cells, runner[fitting])
    return out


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
    "average_precision",
    "average_precisions_per_aspect",
    "best_micro_f",
    "cascade",
    "combination_records",
    "combined",
    "consensus",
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
    "weighted_vote",
    "winner_shares",
]
