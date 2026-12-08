"""What an apply step reads and writes: the window's declared targets and t0 side, its inputs.

An apply reads the fitted weights, the window it applies to (its declared target set
and its t0 side, never its groundtruth, its buckets or its t1 annotation set) and its
input sets on that window. It
scores every aspect of every target, since a method cannot know t1, and writes one
compact set per output, restored under the window's ancestry, named by the fitted
method and recording its inputs and what it read of each (:func:`input_counts`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
from sqlalchemy.orm import Session

from protea.core.calibration.calibration_stratum import UNDECLARED, StratumKey
from protea.core.method_write import DeclaredTargets
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import THREE_LETTER_CODE_OF
from protea.core.operations._calibration_frame import CalibrationRefused, WindowSide, apply_side
from protea.core.operations._calibration_rows import (
    AttributeReader,
    RestoredRows,
    restored,
    row_attributes,
    set_row,
    stored_scores,
)
from protea.core.operations._paired_panels_choice import is_guaranteed
from protea.infrastructure.orm.models.method.method import Method


@dataclass(frozen=True)
class ApplyContext:
    """One apply: the fit applied, the window and its targets, the method, and why there."""

    registered: records.Registered
    side: WindowSide
    declared: DeclaredTargets
    method: Method
    store: Any
    fitting_window_check: bool = False


def refuse_undeclared_fitting_window(document: dict[str, Any], window: str, declared: bool) -> None:
    """An apply on one of the fit's own fitting windows is a check against the fit, declared."""
    own = window in (document.get("fitting_windows") or ())
    if own and not declared:
        raise CalibrationRefused(
            f"window {window} is one of the fit's own fitting windows; an apply there checks the "
            "apply against its fit, and is declared as such (fitting_window_check)"
        )
    if declared and not own:
        raise CalibrationRefused(
            f"a fitting-window check applies a fit on one of its own fitting windows, and "
            f"window {window} is not one of {document.get('fitting_windows')}"
        )


def open_apply(
    session: Session,
    weights_id: str,
    window_id: str,
    kinds: Sequence[str],
    workdir: Path,
    fitting_window_check: bool = False,
) -> ApplyContext:
    """The fit's weights (verified), the window's t0 side on its declared targets, the method.

    An apply on one of the fit's own fitting windows is refused unless it declares
    itself a fitting-window check (:func:`refuse_undeclared_fitting_window`).
    """
    store = records.calibration_store()
    registered = records.read_fit(session, store, weights_id, kinds)
    refuse_undeclared_fitting_window(registered.document, str(window_id), fitting_window_check)
    side, declared = apply_side(session, window_id, workdir)
    method = records.fitted_method(session, registered)
    return ApplyContext(registered, side, declared, method, store, fitting_window_check)


def input_row(session: Session, side: WindowSide, set_id: str) -> dict[str, Any]:
    """An input set's whole row, refused unless it was written for the apply window's targets.

    The leakage guard is not asked here: an apply may write a set on any window,
    its own fitting windows included (to check it against its fit), and the
    evaluator's guard refuses to score it where it cannot be certified, following
    ``input_sets`` to every input. A set the coverage guarantee wrote, or computed
    from one, is refused: the guarantee is the recipe's last step, so nothing is
    applied after it.
    """
    row = set_row(session, set_id)
    window = (row.get("meta") or {}).get("evaluation_set_id")
    if window is not None and str(window) != str(side.window.id):
        raise CalibrationRefused(
            f"input set {set_id} was written for window {window}, not for {side.window.id}; an "
            "apply reads its inputs on the window it applies to"
        )
    if is_guaranteed(session, row):
        raise CalibrationRefused(
            f"input set {set_id} was completed by the coverage guarantee, or read a set it "
            "completed; the guarantee is the recipe's last step, and no step is applied after it"
        )
    return row


@dataclass(frozen=True)
class WindowInput:
    """An input's rows on the apply window, restored, with each row's aspect code."""

    rows: RestoredRows
    aspects: list[str]
    dropped: int


def window_input(session: Session, side: WindowSide, set_id: str) -> WindowInput:
    """The input's scores on the window's targets, restored; rows of no aspect left out."""
    rows = restored(stored_scores(session, set_id, side.targets), side)
    keep = [i for i, t in enumerate(rows.terms) if t in side.aspect_of]
    kept = RestoredRows(
        proteins=[rows.proteins[i] for i in keep],
        terms=[rows.terms[i] for i in keep],
        scores=rows.scores[keep],
        restoration=rows.restoration,
    )
    aspects = [side.aspect_of[t] for t in kept.terms]
    return WindowInput(kept, aspects, rows.size - len(keep))


def input_counts(data: WindowInput) -> dict[str, Any]:
    """What an apply read of one input, as its ``written_counts`` record it.

    ``rows_read`` is the input's stored rows on the window's targets. Before the map they
    are restored under the window's ancestry, and ``restoration_before_the_map`` records
    what that changed, in the keys a fit records per window for its own reads (a source
    entry's ``restoration``): ``rows_in``, the stored rows; ``rows_out``, the restored
    rows; ``raised``, the rows whose score rose to a descendant's; ``added``, the ancestors
    the input left out. A set that stores parents below their children raises rows, and a
    set of direct terms adds ancestors, so its raw reading understates what the apply maps.
    ``rows_without_an_aspect`` counts the restored rows left out because their term has no
    aspect on the window's snapshot.
    """
    return {
        "rows_read": data.rows.restoration.rows_in,
        "restoration_before_the_map": asdict(data.rows.restoration),
        "rows_without_an_aspect": data.dropped,
    }


@dataclass(frozen=True)
class KeyRule:
    """How a source's rows are keyed: its label, kind and channel, the strata and identity."""

    label: str
    kind: str
    channel: str | None
    strata: Sequence[str]
    identity: str


def input_keys(
    session: Session, ctx: ApplyContext, rule: KeyRule, row: dict[str, Any], data: WindowInput
) -> list[StratumKey]:
    """Each row's calibration stratum on the apply window, from its t0 side alone."""
    rows = data.rows
    routes = bands = [UNDECLARED] * rows.size
    if "route" in rule.strata or "identity_band" in rule.strata:
        reader = AttributeReader(session, ctx.side, rule.identity, ctx.store)
        found_routes, found_bands = row_attributes(reader, rule.kind, row, rows)
        routes = found_routes if "route" in rule.strata else routes
        bands = found_bands if "identity_band" in rule.strata else bands
    channel = rule.channel if "channel" in rule.strata and rule.channel else UNDECLARED
    return [
        StratumKey(
            ctx.side.t0.category(p, a).code, THREE_LETTER_CODE_OF[a], rule.label, channel, r, b
        )
        for p, a, r, b in zip(rows.proteins, data.aspects, routes, bands, strict=True)
    ]


def applied_rows(table: pa.Table, description: str, meta: dict[str, Any]) -> records.AppliedRows:
    """A restored table as the rows an applied set writes."""
    return records.AppliedRows(
        proteins=[str(p) for p in table["protein_accession"].to_pylist()],
        terms=[str(t) for t in table["go_id"].to_pylist()],
        scores=[float(s) for s in table["score"].to_pylist()],
        description=description,
        meta=meta,
    )


__all__ = [
    "ApplyContext",
    "KeyRule",
    "WindowInput",
    "applied_rows",
    "input_counts",
    "input_keys",
    "input_row",
    "open_apply",
    "refuse_undeclared_fitting_window",
    "window_input",
]
