"""Each evaluator cell's isotonic map of the trees' scores, so that a score reads as a probability.

The trees' scores are a ``binary`` booster's probabilities or a ``lambdarank`` booster's
unbounded ranking scores; either way they are mapped per cell (one aspect of one t0
category) by an isotonic map fitted on the fitting rows' out-of-fold scores and labels,
and the declared threshold is read on the mapped scores. A cell the fitting rows never
reach reads the map pooled over every cell. Fitted out of fold on the shared folds
(:func:`protea.core.calibration.nested.nested_cross_validated`): a fold's rows are mapped
by the maps of the other folds, and the full maps, which the apply reads, by every
fitting row.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np

from protea.core.calibration.isotonic import StepFunction, fit_isotonic
from protea.core.calibration.nested import NestedFit, nested_cross_validated

#: The key of the map pooled over every cell.
POOLED = "*"


@dataclass(frozen=True)
class CellMaps:
    """One isotonic map per cell, and the pooled map for a cell without one."""

    maps: dict[str, StepFunction]

    def __call__(self, scores: np.ndarray, cells: np.ndarray) -> np.ndarray:
        scores = np.asarray(scores, dtype=np.float64)
        cells = np.asarray(cells, dtype=object)
        out = np.empty(scores.shape[0], dtype=np.float64)
        for cell in sorted({str(c) for c in cells}):
            mine = cells == cell
            out[mine] = self.maps.get(cell, self.maps[POOLED])(scores[mine])
        return out

    def document(self) -> dict[str, Any]:
        return {cell: m.document() for cell, m in sorted(self.maps.items())}

    @classmethod
    def from_document(cls, document: dict[str, Any]) -> CellMaps:
        return cls({cell: StepFunction.from_document(m) for cell, m in document.items()})


def fit_cell_maps(scores: np.ndarray, labels: np.ndarray, cells: np.ndarray) -> CellMaps:
    """A map per cell the rows reach, and the pooled map, fitted on these rows."""
    scores = np.asarray(scores, dtype=np.float64)
    labels = np.asarray(labels, dtype=np.float64)
    cells = np.asarray(cells, dtype=object)
    maps = {
        cell: fit_isotonic(scores[cells == cell], labels[cells == cell])
        for cell in sorted({str(c) for c in cells})
    }
    maps[POOLED] = fit_isotonic(scores, labels)
    return CellMaps(maps)


def cell_maps_out_of_fold(
    scores: np.ndarray,
    labels: np.ndarray,
    cells: np.ndarray,
    folds: np.ndarray,
    fitting: np.ndarray,
    count: int,
) -> tuple[NestedFit[CellMaps], np.ndarray]:
    """The maps fitted per outer fold on the fitting rows, and every row mapped out of fold."""
    keep = np.flatnonzero(np.asarray(fitting, dtype=bool))
    folds = np.asarray(folds, dtype=np.int64)

    def fit(rows: np.ndarray, _: None) -> CellMaps:
        at = keep[rows]
        return fit_cell_maps(scores[at], labels[at], cells[at])

    nested = nested_cross_validated(folds[keep], lambda _training: None, fit, count=count)
    mapped = nested.out_of_fold(folds, lambda model, rows: model(scores[rows], cells[rows]))
    return nested, mapped


__all__ = ["POOLED", "CellMaps", "cell_maps_out_of_fold", "fit_cell_maps"]
