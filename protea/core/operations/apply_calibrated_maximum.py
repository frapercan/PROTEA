"""Apply the identity gate (rung 8) to a window: one set from the calibrated sub-sources.

The inputs are the sub-sources' calibrated sets on the window, by the fit's labels:
each one applied from the calibration the fit read its out-of-fold artifact from (its
method pins those weights) under the label the fit read. The window is read through
its declared target set and its t0 side only. Every (target, term) any sub-source
proposes is combined by the fit's rule (with the comparators' e-values and identities read
from the homology source's evidence, for the comparators that read them), recalibrated
by the cell's map, restored under the window's ancestry and written as one compact set
named by the fitted method, recording every input. The set covers every knowledge
category one of its inputs covers (``covered_knowledge_categories``,
:mod:`protea.core.declared_coverage`, left out when that is all three). The coverage
guarantee is applied afterwards, to this set, as the recipe's last step.

Applies ``calibrated_maximum`` weights to a window. A job on ``protea.training``, of the
embedding-reranker family. Its inputs are the sub-sources' calibrated sets on the window,
each applied from the calibration the fit read for it (its method pins those weights) under
the label the fit read; any other set, and a set the coverage guarantee wrote, is
refused. Every (target, term) a sub-source proposes is combined by the fit's rule,
recalibrated by the cell's map, restored and written as one compact set recording every
input. The same identity gate on the same inputs and window again hands back the set the
running code wrote (``same_revision``) and applies again under other code
(``sets_not_reused``), as ``apply_regime_calibration`` does. Payload fields:
``calibration_weights_id``, ``evaluation_set_id``, ``inputs`` and ``fitting_window_check``,
as ``apply_regime_calibration``'s.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from protea.core.calibration.calibration_stratum import HOMOLOGY_VOTE
from protea.core.calibration.maximum import Combination
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import (
    ApplyContext,
    applied_rows,
    input_row,
    open_apply,
    window_input,
)
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import ApplyPayload
from protea.core.operations._calibration_provenance import refuse_unless_applied_from
from protea.core.operations._calibration_rows import AttributeReader, restored_scores
from protea.core.operations._comparator_features import comparator_features, per_row
from protea.core.operations._maximum_rows import side_by_side, with_features
from protea.core.utils import contract_payload, job_id_from_payload

#: The weights kind this operation applies.
KINDS: tuple[str, ...] = ("calibrated_maximum",)


def fit_entry(ctx: ApplyContext) -> dict[str, Any]:
    """The fit's document: its rule, its sub-sources and its records."""
    return dict(ctx.registered.document)


def homology_input(session: Session, ctx: ApplyContext, rows: dict[str, dict[str, Any]]) -> str:
    """The raw homology set behind the homology sub-source's calibrated input."""
    entry = fit_entry(ctx)
    label = entry["record"]["combination"]["labels_by_kind"][HOMOLOGY_VOTE]
    inputs = (rows[label].get("meta") or {}).get("input_sets") or {}
    if len(inputs) != 1:
        raise CalibrationRefused(
            f"the homology input {label!r} names {len(inputs)} inputs; the comparators read the one raw "
            "homology set it calibrated"
        )
    return str(next(iter(inputs.values())))


def combined_rows(
    session: Session, ctx: ApplyContext, inputs: dict[str, str]
) -> tuple[Any, dict[str, dict[str, Any]], int]:
    """Every input's calibrated rows side by side on the window, and the rows left out."""
    entry = fit_entry(ctx)
    rows: dict[str, dict[str, Any]] = {}
    scores: dict[str, dict[tuple[str, str], float]] = {}
    dropped = 0
    for label, set_id in sorted(inputs.items()):
        rows[label] = input_row(session, ctx.side, set_id)
        expected = entry["recipe"]["sub_sources"][label]
        refuse_unless_applied_from(
            session,
            rows[label],
            expected["out_of_fold_weights_id"],
            expected["label_in_weights"],
            what=f"input {label!r}",
        )
        data = window_input(session, ctx.side, set_id)
        dropped += data.dropped
        scores[label] = {
            (p, t): float(s)
            for p, t, s in zip(data.rows.proteins, data.rows.terms, data.rows.scores, strict=True)
        }
    found = side_by_side(ctx.side, scores, sorted(inputs))
    if entry["rule"] in ("identity_weighted_mix", "homology_then_neighbour_cascade"):
        reader = AttributeReader(session, ctx.side, "global", ctx.store)
        features = comparator_features(session, reader, homology_input(session, ctx, rows))
        found = with_features(found, per_row(features, found.proteins))
    return found, rows, dropped


class ApplyCalibratedMaximumOperation:
    """Apply a fitted identity gate to a window's calibrated sub-sources."""

    name = "apply_calibrated_maximum"
    description = (
        "Apply calibrated_maximum weights to a window: the sub-sources' calibrated sets on its "
        "declared targets combined by the fit's rule, recalibrated per cell, restored and written "
        "as one compact set named by the fitted method with its inputs recorded."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        weights = str(payload.get("calibration_weights_id", "?"))[:8]
        window = str(payload.get("evaluation_set_id", "?"))[:8]
        return f"identity gate {weights} on window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyPayload.model_validate(contract_payload(payload))
        with tempfile.TemporaryDirectory(prefix="protea_maximum_apply_") as tmp:
            ctx = open_apply(
                session,
                p.calibration_weights_id,
                p.evaluation_set_id,
                KINDS,
                Path(tmp),
                p.fitting_window_check,
            )
            entry = fit_entry(ctx)
            if sorted(p.inputs) != sorted(entry["recipe"]["sub_sources"]):
                raise CalibrationRefused(
                    f"the identity gate was fitted on sub-sources "
                    f"{sorted(entry['recipe']['sub_sources'])} "
                    f"and the apply names {sorted(p.inputs)}"
                )
            window = str(ctx.side.window.id)
            reuse = records.already_applied(session, ctx.method, window, ctx.declared, p.inputs)
            if reuse.reused is not None:
                return OperationResult(result=reuse.reuse_result())
            found, rows, dropped = combined_rows(session, ctx, p.inputs)
            combination = Combination.from_document(entry["record"]["combination"])
            table, moved = restored_scores(
                ctx.side, found.proteins, found.terms, combination(found.rows)
            )
        counts = {
            "targets": len(ctx.side.targets),
            "rows_combined": len(found.proteins),
            "rows_without_an_aspect": dropped,
            "restoration": moved,
            "rows": table.num_rows,
            "fitting_window_check": ctx.fitting_window_check,
        }
        description = (
            f"Identity gate {ctx.registered.document['name']} ({entry['rule']}) applied to window "
            f"{window}: {table.num_rows:,} rows from {len(rows)} calibrated sub-source(s)."
        )
        meta = {**records.input_record(rows), **records.coverage_record(rows)}
        meta["written_counts"] = counts
        pset = records.write_applied(
            session,
            ctx.method,
            ctx.side,
            ctx.declared,
            applied_rows(table, description, meta),
            job_id_from_payload(payload),
        )
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(ctx.method.id),
            **counts,
            **reuse.rerun_record(),
        }
        emit("apply_calibrated_maximum.done", reuse.rerun_message(), result, "info")
        return OperationResult(result=result)


__all__ = ["KINDS", "ApplyCalibratedMaximumOperation", "homology_input"]
