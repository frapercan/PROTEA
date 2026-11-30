"""What a flat grid is read for in a paired comparison, and the record that it was flat.

An arm whose every predicted term scores at or above the grid's top threshold
(the own annotations of the literature ladder score every term 1) holds the
same pooled masses at every threshold: one operating point. Its file is the
same bytes as the single-threshold table broadcast across the grid, which every
other caller of the grid loader refuses (``declare_operating_threshold``,
``read_operating_point``). The loader hands a flat file only to a reader that
asks for one, and this module is what ``compare_paired_panels`` does with it.

Re-selecting the threshold reads such a file faithfully: every resample's
maximum ties at every threshold and the evaluator's tie rule takes the lowest,
so the selection is replayed rather than skipped. What tells a real flat arm
from the broadcast table is what the evaluator published from the predictions,
which was never read from the file: the cell of the side's estimator, which the
parity control checks the file's maximum against, and the threshold that cell
was read at. A curve that ties at every threshold is read at the lowest one,
because cafaeval breaks a full tie that way (``idxmax`` over ascending tau).

The parity control alone would not do. It passes any slice within half a unit
of the cell's fourth decimal, which reaches about 1e-4 below the true maximum,
and a threshold beside the optimum is often that close. So a flat side is read
only where every panel it predicts anything on has its cell, and that cell
records the tie. Its best threshold, ``tau``, is the grid's lowest: that is where
the protein-mean F peaked, which is where the legacy table is cut, and every
cell carries it. Where the cell carries ``maxima`` (``evaluate_prediction_set``
writes it through ``annotate_maxima``, ties at the lowest threshold), the
estimator's own peak is the lowest threshold too. And where it records both,
the coverage at the threshold of the weighted micro F is the largest coverage
over the grid. A broadcast passes all three only when the arm's optimum already
sits at the lowest threshold, and it is then recorded as flat like any other.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from protea.core.operations._paired_panels_artifact import (
    VARIANT_ESTIMATORS,
    SettingGrid,
    ThresholdGridUnavailableError,
)
from protea.core.operations._paired_panels_bootstrap import FIXED
from protea.core.operations._paired_panels_panel import THREE_LETTER_CODE_TO_NAMESPACE, Side

if TYPE_CHECKING:  # pragma: no cover - typing only
    from protea.core.operations._paired_panels_payload import ComparePairedPanelsPayload

#: What a cell records of the coverage of the weighted micro F: the largest over
#: every threshold, and the one at the threshold the metric was read at. A curve
#: that ties at every threshold covers the same proteins at all of them.
_COVERAGE_PAIR: tuple[str, str] = ("coverage_w", "coverage_w_at_tau")

#: What to do when the file is the broadcast table rather than an arm with one
#: operating point; said in every refusal that may be facing one.
_PRODUCER_REMEDY = (
    "If the arm does not score every term it predicts at or above the top threshold, "
    "the file is the single-threshold table broadcast across the grid: write the "
    "reverse-cumulative curve per protein, as evaluate_prediction_set does."
)


def flat_grid(side: Side) -> dict[str, bool]:
    """Per setting, whether the side's file held one operating point at every threshold."""
    return {setting: grid.flat for setting, grid in side.grids.items()}


def _predicted_panels(side: Side, setting: str, panels: list[str]) -> list[str]:
    """The requested panels of ``setting`` the side predicts anything on.

    A namespace the side predicts nothing in is silent, not flat: it scores zero,
    is named downstream, and needs no cell.
    """
    out = []
    for key in panels:
        cell_setting, aspect = key.split(":")
        if cell_setting != setting:
            continue
        arrays = side.panel(setting, THREE_LETTER_CODE_TO_NAMESPACE[aspect])
        if arrays is not None and float(arrays.pred.sum()) > 0.0:
            out.append(key)
    return out


def _untied(side: Side, setting: str, lowest: float, metric: str, keys: list[str]) -> list[str]:
    """What each cell records in place of a tie at the lowest threshold, per panel.

    ``tau`` is where the protein-mean F peaked; ``maxima`` holds where each F
    variant peaked, ``metric`` (the comparison's estimator) among them.
    """
    found = []
    for key in keys:
        cell = side.stored_cell(setting, key.split(":")[1])
        tau = cell.get("tau")
        maxima = cell.get("maxima")
        peak = (maxima.get(metric) or {}).get("tau") if isinstance(maxima, dict) else None
        coverage = tuple(cell.get(name) for name in _COVERAGE_PAIR)
        if tau is None or round(float(tau), 4) != lowest:
            found.append(f"{key} at tau {tau}")
        elif isinstance(maxima, dict) and (peak is None or round(float(peak), 4) != lowest):
            found.append(f"{key} with maxima {metric} at tau {peak}")
        elif None not in coverage and coverage[0] != coverage[1]:
            found.append(f"{key} with coverage_w {coverage[0]} and coverage_w_at_tau {coverage[1]}")
    return found


def _refusal(side: Side, setting: str, grid: SettingGrid, p: ComparePairedPanelsPayload) -> str:
    """Why this flat setting cannot be read here, or an empty string when it can."""
    opening = (
        f"evaluation result {side.result_id}, setting {setting}: a flat grid, the same pooled "
        f"masses at every one of its {grid.meta.n_tau} thresholds in every namespace that "
        "predicts anything,"
    )
    if p.operating_point == FIXED:
        return (
            f"{opening} cannot be read at a fixed operating point. A fixed reading reports each "
            "arm under the declared threshold, and on such a file nothing can check that the "
            "number belongs to it: the published cell is the panel's maximum, which a flat file "
            "holds at every threshold, so the single-threshold table broadcast across the grid "
            "would be reported under a tau it was not read at. With "
            "operating_point='reselected_per_resample' the side is read beside its published "
            "cells and recorded as flat."
        )
    keys = _predicted_panels(side, setting, p.panels)
    metric = VARIANT_ESTIMATORS[grid.variant]
    missing = [key for key in keys if side.stored_metric(setting, key.split(":")[1]) is None]
    if missing:
        return (
            f"{opening} is read only beside its published cells, and the result row publishes "
            f"no {metric} for {missing}. That cell is the one number here not read from this "
            "file, and without it an arm that scores every term it predicts at or above the "
            f"top threshold ({float(grid.meta.tau_grid[-1])}) cannot be told from the "
            f"single-threshold table broadcast across the grid. {_PRODUCER_REMEDY} If it does, "
            "re-run evaluate_prediction_set, which publishes the cells beside the grid."
        )
    lowest = round(float(grid.meta.tau_grid[0]), 4)
    untied = _untied(side, setting, lowest, metric, keys)
    if untied:
        return (
            f"{opening} is read only where its evaluation recorded the tie, and it did not. A "
            f"curve that ties at every threshold is read at the lowest, {lowest}, because "
            "cafaeval breaks a full tie that way, and covers the same proteins at every "
            f"threshold; the cells published for it record {untied}. The evaluator scored a "
            "curve that moves, so this file is not that curve but the single-threshold table "
            "broadcast across the grid: write the reverse-cumulative curve per protein, as "
            "evaluate_prediction_set does."
        )
    return ""


def refuse_flat_grids(sides: tuple[Side, Side], p: ComparePairedPanelsPayload) -> None:
    """Read a flat side only re-selected, beside published cells that record the tie.

    Re-selected per resample, a flat side is read when every requested panel it
    predicts anything on carries the published cell of its estimator
    (``f_micro_w`` or ``f_micro``, :data:`VARIANT_ESTIMATORS`), and that cell's
    ``tau`` is the grid's lowest threshold, rounded as the cell is (cafaeval breaks
    a full tie by taking the lowest), as is the estimator's own peak in
    ``maxima`` where the cell carries it, with ``coverage_w`` equal to
    ``coverage_w_at_tau`` where it records both. The parity control then checks
    the file against the cell.

    A fixed operating point is refused. It reports each arm under the declared
    threshold, and on a flat file nothing can check that the number belongs to
    it: the published cell is the maximum, which a flat file holds at every
    threshold, so a broadcast slice would be reported under a threshold it was
    not read at, which is what an off-grid tau is refused for. No caller needs
    it either: a flat arm has no declared threshold of its own, because
    ``declare_operating_threshold`` refuses its grid.
    """
    for side in sides:
        for setting, grid in side.grids.items():
            reason = _refusal(side, setting, grid, p) if grid.flat else ""
            if reason:
                raise ThresholdGridUnavailableError(reason)


__all__ = ["flat_grid", "refuse_flat_grids"]
