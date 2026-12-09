"""Apply a regime calibration (or an arm's reading) to a window: one calibrated set per source.

The window is read through its declared target set and its t0 side only (never its
groundtruth, its buckets or its t1 annotation set), so the apply writes the same rows
whether or not the window's truth can be reached. For each source of the fit, its
input set on the window (``inputs``, by the fit's labels) is read for every target
and every aspect, made hierarchy-consistent, keyed by its calibration stratum exactly
as the fit keyed it, mapped by the full model's map of its stratum, restored again
and written as a compact set named by the fitted method, recording the window
(``evaluation_set_id``), its input (``input_identities``, ``input_sets``) and what
was read and written (``written_counts``): the input's stored rows (``rows_read``),
what the restoration before the map raised and added (``restoration_before_the_map``)
and what the one after it moved (``restoration``), and the knowledge categories its input
declares it covers (``covered_knowledge_categories``, :mod:`protea.core.declared_coverage`),
copied when the input declares them. The leakage guard is the evaluator's:
it refuses to score the set where the fit or any input cannot be certified, following
``input_sets``.

It refuses an input that is not the arm the source was fitted on (a set of another
arm, or a calibrated input not applied from the lower level the fit read, under its
label), an input whose channel, route or band value no row of the fitting windows held
(feature coverage parity: a stratum value absent from the fitting windows has no map),
inputs that are not exactly the fit's sources, and a window without a declared target
set.
A row whose stratum combination the fit never saw is mapped by the source's own map
and counted. The same calibration on the same input and window again hands back the
set it wrote when the running code wrote it (the same ``code_revision`` and
``dependency_revisions``, ``same_revision`` in the result); under other code it is
applied again, and the result names the set it did not reuse (``sets_not_reused``).
An apply on one of the fit's own fitting windows is refused unless the payload declares
it a check against the fit (``fitting_window_check``), which ``written_counts`` records.

Applies ``regime_calibration`` weights to a window: one calibrated set per source. A job on
``protea.training``, of the embedding-reranker family. The window is read through its
declared target set (a toy window's sample, a full window's ``evaluation_targets`` set; a
window without one is refused) and its t0 side only, never its groundtruth, its buckets or
its t1 annotation set. Each input set is read for every target and every aspect, keyed by
its calibration stratum as the fit keyed it, mapped by the full model's map, restored and
written as a compact set named by the fitted method, with ``evaluation_set_id``,
``input_identities``, ``input_sets`` and ``written_counts``, and the input's declared
coverage (``covered_knowledge_categories``) when it declares one. A channel, route or band
value no row of the fitting windows held is refused; a stratum combination the fit never
saw is mapped by the source's own map and counted. A set of another arm than the one the
source was fitted on is refused (its sets at the fitting windows and the set given are
held to one arm), as is a calibrated input not applied from the lower level the fit read
under its label, and a set the coverage guarantee wrote. The same calibration on the
same input and window again hands back the set the running code wrote, and applies
again under other code (``sets_not_reused``). On one of the fit's own fitting windows the
apply is refused unless the payload declares it a check against the fit, which ``written_counts``
records; such a set is never scored there.

Payload fields: ``calibration_weights_id``, ``evaluation_set_id``, ``inputs`` (one set per
source of the fit, by its label) and ``fitting_window_check`` (false by default).
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from protea.core.calibration.regime import StrataMaps, apply_maps, seen_values, unseen_values
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.method_write import ReuseDecision
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import (
    ApplyContext,
    KeyRule,
    applied_rows,
    input_counts,
    input_keys,
    input_row,
    open_apply,
    window_input,
)
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import ApplyPayload
from protea.core.operations._calibration_provenance import (
    refuse_other_arms,
    refuse_unless_applied_from,
)
from protea.core.operations._calibration_rows import restored_scores
from protea.core.utils import contract_payload, job_id_from_payload

#: The weights kind this operation applies.
KINDS: tuple[str, ...] = ("regime_calibration",)


def refuse_other_inputs(document: dict[str, Any], inputs: dict[str, str]) -> None:
    """The inputs are the fit's sources, by label, each once."""
    labels = sorted(document.get("sources") or {})
    if sorted(inputs) != labels:
        raise CalibrationRefused(
            f"the calibration was fitted on sources {labels} and the apply names {sorted(inputs)}; "
            "an apply reads one set per source of its fit"
        )


def apply_one(
    session: Session, ctx: ApplyContext, label: str, set_id: str, job_id: Any, reuse: ReuseDecision
) -> dict[str, Any]:
    """One source's calibrated set on the window, written by the running code: ``reuse`` found
    none it wrote (``records.already_applied``), and the result names the sets it did not reuse."""
    document = ctx.registered.document
    window = str(ctx.side.window.id)
    row = input_row(session, ctx.side, set_id)
    entry = document["sources"][label]
    fit_inputs = entry["fit_inputs"]
    if fit_inputs.get("prediction_sets"):
        refuse_other_arms(
            session,
            {**fit_inputs["prediction_sets"], f"{window}:apply": set_id},
            what=f"source {label!r} on window {window}, with the sets it was fitted on",
        )
    else:
        refuse_unless_applied_from(
            session,
            row,
            fit_inputs["out_of_fold_weights_id"],
            fit_inputs["label_in_weights"],
            what=f"input {label!r}",
        )
    recipe = document["recipe"]
    rule = KeyRule(label, entry["kind"], entry.get("channel"), recipe["strata"], recipe["identity"])
    data = window_input(session, ctx.side, set_id)
    keys = input_keys(session, ctx, rule, row, data)
    maps = StrataMaps.from_document(entry["maps"])
    unseen = unseen_values(entry.get("stratum_values") or seen_values(maps.plan.keys), keys)
    if unseen:
        raise CalibrationRefused(
            f"source {label!r} on window {window} holds stratum values no row of the fitting "
            f"windows held ({unseen}); a value absent from the fitting windows has no map "
            "(feature coverage parity)"
        )
    calibrated, source_mapped = apply_maps(maps, keys, data.rows.scores)
    table, moved = restored_scores(ctx.side, data.rows.proteins, data.rows.terms, calibrated)
    counts = {
        "targets": len(ctx.side.targets),
        **input_counts(data),
        "rows_scored_by_the_source_map": source_mapped,
        "restoration": moved,
        "rows": table.num_rows,
        "fitting_window_check": ctx.fitting_window_check,
    }
    description = (
        f"Source {label} of regime calibration {document['name']} applied to window {window}: "
        f"{table.num_rows:,} calibrated rows over {len(ctx.side.targets):,} declared targets."
    )
    meta = {
        **records.input_record({label: row}),
        **records.coverage_record({label: row}),
        "written_counts": counts,
    }
    pset = records.write_applied(
        session, ctx.method, ctx.side, ctx.declared, applied_rows(table, description, meta), job_id
    )
    return {"prediction_set_id": str(pset.id), **counts, **reuse.rerun_record()}


class ApplyRegimeCalibrationOperation:
    """Apply a fitted regime calibration to a window's declared targets."""

    name = "apply_regime_calibration"
    description = (
        "Apply regime_calibration weights to a window: each source's input set on the window's "
        "declared targets, keyed by its calibration stratum from the window's t0 side alone, "
        "mapped, restored and written as one compact calibrated set per source, named by the "
        "fitted method with its inputs recorded."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        weights = str(payload.get("calibration_weights_id", "?"))[:8]
        window = str(payload.get("evaluation_set_id", "?"))[:8]
        return (
            f"calibration {weights} on window {window}, {len(payload.get('inputs') or {})} input(s)"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyPayload.model_validate(contract_payload(payload))
        with tempfile.TemporaryDirectory(prefix="protea_calibration_apply_") as tmp:
            ctx = open_apply(
                session,
                p.calibration_weights_id,
                p.evaluation_set_id,
                KINDS,
                Path(tmp),
                p.fitting_window_check,
            )
            refuse_other_inputs(ctx.registered.document, p.inputs)
            job_id = job_id_from_payload(payload)
            written: dict[str, Any] = {}
            notes: list[str] = []
            for label, set_id in sorted(p.inputs.items()):
                reuse = records.already_applied(
                    session, ctx.method, str(ctx.side.window.id), ctx.declared, {label: set_id}
                )
                if reuse.reused is not None:
                    written[label] = reuse.reuse_result()
                    continue
                written[label] = apply_one(session, ctx, label, set_id, job_id, reuse)
                note = reuse.rerun_message()
                if note:
                    notes.append(f"source {label}: {note}")
        result = {
            "weights_id": str(ctx.registered.weights.id),
            "method_id": str(ctx.method.id),
            "evaluation_set_id": str(ctx.side.window.id),
            "sets": written,
        }
        emit("apply_regime_calibration.done", "; ".join(notes) or None, result, "info")
        return OperationResult(result=result)


__all__ = ["KINDS", "ApplyRegimeCalibrationOperation", "apply_one", "refuse_other_inputs"]
