"""Fit the identity gate (rung 8): the calibrated maximum, or a literature comparator.

The sub-sources are read through their out-of-fold artifacts (each source names the
weights row of the calibration adopted for it, its regime calibration or its per-cell
reading, and the label inside it), on the fitting windows those artifacts were fitted
on and under the same fold assignment. On every fitting window's benchmark pairs, the
rule combines the sub-sources' calibrated probabilities
(:mod:`protea.core.calibration.maximum`): the recipe's maximum, with its winner and
runner-up recorded, or one of the three comparators (the identity-weighted mix and
the cascade read the homology source's evidence for their features). The combination is
recalibrated per cell out of fold on the shared folds (a convex mix's ``alpha`` per
aspect is fitted per fold too), restored under each window's ancestry, kept as the
out-of-fold artifact (its one source labelled by the weights kind, never by the fit's
name, so nothing hashed depends on the name) and pooled per cell into the declared
threshold.

The weights (kind ``calibrated_maximum``) carry the rule, the sources by weights and
label, the per-cell maps and their shift, the mix's ``alpha`` per fold and in full,
the share of rows each sub-source wins and is runner-up in per cell, the declared
block and the records of every fitting window. The coverage guarantee is not part of the fit: it is the
recipe's last step, applied to the maximum's applied set.

Fits the identity gate (rung 8) on the fitting windows and registers
``calibrated_maximum`` weights. A job on ``protea.training``, of the embedding-reranker
family. Its sources are the sub-sources' calibrated probabilities, each read through the
out-of-fold artifact of the calibration adopted for it (``out_of_fold_weights_id`` and
``label_in_weights``), fitted on the same windows under the same fold assignment. The rule
(:mod:`protea.core.calibration.maximum`) is the recipe's ``calibrated_maximum`` (the
maximum over the sub-sources, its winner and runner-up recorded) or a literature
comparator: ``identity_weighted_mix`` (InterLabelGO+), ``homology_then_neighbour_cascade``
(Schutze et al.) or ``convex_mix_per_aspect`` (DeepGOPlus), which read one
``homology_vote`` and one ``nearest_neighbour`` source (the combination's
``labels_by_kind``). The combination is recalibrated per cell out of fold on the shared
folds, restored, kept as the out-of-fold artifact (its one source labelled
``calibrated_maximum``, never by the fit's name, so the same maximum under another name is
one weights row and one method) and pooled into the declared threshold per cell. The
document records the per-cell maps and their shift, the mix's alpha per fold, and per
cell the share of rows each sub-source wins (``winner_shares``) and is runner-up in
(``runner_up_shares``), with the share only one sub-source proposes
(``no_runner_up_shares``). The identity-weighted mix reads ``IDbar``, the mean of the
target's five largest global identities over its hits held by a donor at the homology
arm's level (a twin at 1), and the cascade the best e-value of the homology vote's best
voters.

Payload fields: ``name``, ``fitting_windows``, ``sub_sources`` (each declared as a source of
``fit_regime_calibration``'s ``sources``, through ``out_of_fold_weights_id``; the document
keeps them as ``recipe.sub_sources``), ``rule``, ``folds``, ``information_accretion_set_ids``.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from sqlalchemy.orm import Session

from protea.core.calibration.artifacts import artifact_bytes, rows_of
from protea.core.calibration.calibration_stratum import HOMOLOGY_VOTE, NEAREST_NEIGHBOUR
from protea.core.calibration.maximum import (
    CombinationFit,
    fit_out_of_fold,
    maximum_of,
    no_runner_up_shares,
    runner_up_shares,
    subset_rows,
    winner_shares,
)
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import artifact_rows, window_record
from protea.core.operations._calibration_frame import (
    CalibrationRefused,
    FitWindow,
    Instance,
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._calibration_payload import FitCalibratedMaximumPayload
from protea.core.operations._calibration_rows import AttributeReader, restored_scores
from protea.core.operations._comparator_features import comparator_features, per_row
from protea.core.operations._maximum_rows import SideBySide, side_by_side, stacked, with_features
from protea.core.operations.fit_regime_calibration import LOWER_KINDS, LowerLevel, refuse_lower
from protea.core.term_frequency import ROOTS
from protea.core.utils import contract_payload

#: The weights kind this operation registers.
KIND = "calibrated_maximum"


def labels_by_kind(p: FitCalibratedMaximumPayload) -> dict[str, str]:
    """The labels of the homology and neighbour sub-sources a comparator reads, by kind."""
    by_kind = {s.kind: s.label for s in p.sub_sources}
    if p.rule == "calibrated_maximum":
        return {}
    return {kind: by_kind[kind] for kind in (HOMOLOGY_VOTE, NEAREST_NEIGHBOUR)}


def sub_sources(
    session: Session, store: Any, p: FitCalibratedMaximumPayload, instance: Instance
) -> dict[str, LowerLevel]:
    """Each sub-source's calibration, checked against this fit, and its out-of-fold rows."""
    found: dict[str, LowerLevel] = {}
    for source in p.sub_sources:
        lower = records.read_fit(
            session, store, str(source.fit_inputs.out_of_fold_weights_id), LOWER_KINDS
        )
        refuse_lower(lower, source, p.fitting_windows, instance)
        label = str(source.fit_inputs.label_in_weights)
        declared_kind = ((lower.document.get("sources") or {}).get(label) or {}).get("kind")
        if declared_kind is not None and declared_kind != source.kind:
            raise CalibrationRefused(
                f"source {source.label!r} is declared {source.kind!r} and its calibration fitted "
                f"{label!r} as {declared_kind!r}"
            )
        artifact = rows_of(records.out_of_fold_rows(store, lower), label)
        found[source.label] = LowerLevel(lower, artifact)
    return found


def window_scores(artifact: pa.Table, window: str) -> dict[tuple[str, str], float]:
    """One window's ``(accession, term) -> probability`` of a sub-source's artifact."""
    mine = artifact.filter(pc.equal(artifact["window"], window))
    return {
        (str(p), str(t)): float(s)
        for p, t, s in zip(
            mine["accession"].to_pylist(),
            mine["term"].to_pylist(),
            mine["score"].to_pylist(),
            strict=True,
        )
    }


@dataclass(frozen=True)
class MaximumContext:
    """What every step of one rung-8 fit reads, and what it records of each accretion set."""

    p: FitCalibratedMaximumPayload
    fits: list[FitWindow]
    instance: Instance
    subs: dict[str, LowerLevel]
    store: Any
    information_accretion_sets: dict[str, dict[str, Any]]


def homology_set(ctx: MaximumContext, window: str) -> str:
    """The homology sub-source's raw set on a fitting window, as its calibration recorded it."""
    label = labels_by_kind(ctx.p)[HOMOLOGY_VOTE]
    lower = ctx.subs[label]
    inner = str(next(s for s in ctx.p.sub_sources if s.label == label).fit_inputs.label_in_weights)
    inputs = (
        (lower.registered.document.get("sources") or {}).get(inner, {}).get("fit_inputs") or {}
    ).get("prediction_sets")
    if not inputs or window not in inputs:
        raise CalibrationRefused(
            f"the calibration of {label!r} read no raw set on window {window}, so the comparators' "
            "e-values and identities cannot be read"
        )
    return str(inputs[window])


def window_rows(session: Session, ctx: MaximumContext, fit: FitWindow) -> SideBySide:
    """One fitting window's rows side by side, within its benchmark pairs, with their features."""
    window = str(fit.window.id)
    labels = sorted(s.label for s in ctx.p.sub_sources)
    scores = {label: window_scores(ctx.subs[label].artifact, window) for label in labels}
    found = side_by_side(fit.side, scores, labels)
    if ctx.p.rule in ("identity_weighted_mix", "homology_then_neighbour_cascade"):
        reader = AttributeReader(session, fit.side, "global", ctx.store)
        features = comparator_features(session, reader, homology_set(ctx, window))
        found = with_features(found, per_row(features, found.proteins))
    return found


def targets_of(fit: FitWindow, found: SideBySide) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Each row's label, fitting flag and benchmark membership on a fitting window."""
    labels, fitting, inside = [], [], []
    for p, t, a in zip(found.proteins, found.terms, found.aspects, strict=True):
        category = fit.benchmark.get((p, a))
        inside.append(category is not None)
        labels.append(t in fit.gains.get(p, frozenset()))
        known = category == "PK" and t in fit.pk_known.get(p, frozenset())
        fitting.append(category is not None and t in fit.toi and t not in ROOTS and not known)
    return np.array(labels, float), np.array(fitting, bool), np.array(inside, bool)


def records_of(fitted: CombinationFit, rows: Any, fitting: np.ndarray) -> dict[str, Any]:
    """The fit's records: the full combination, the folds' alphas, each cell's shift, the winners."""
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
    out = {
        "combination": full.document(),
        "outer_folds": [
            {"fold": f.fold, "alphas": f.model.alphas, "training_rows": f.training_rows}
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


@dataclass(frozen=True)
class WindowPart:
    """One fitting window's rows, labels, fitting flags and folds."""

    fit: FitWindow
    found: SideBySide
    labels: np.ndarray
    fitting: np.ndarray
    folds: np.ndarray


def window_part(session: Session, ctx: MaximumContext, fit: FitWindow) -> WindowPart:
    """A fitting window's rows inside its benchmark pairs, with their labels and folds."""
    found = window_rows(session, ctx, fit)
    labels, fitting, inside = targets_of(fit, found)
    keep = np.flatnonzero(inside)
    kept = SideBySide(
        [found.proteins[i] for i in keep],
        [found.terms[i] for i in keep],
        [found.aspects[i] for i in keep],
        subset_rows(found.rows, keep),
    )
    return WindowPart(
        fit, kept, labels[keep], fitting[keep], ctx.instance.folds.folds_of(kept.proteins)
    )


def fit_rule(ctx: MaximumContext, parts: list[WindowPart], workdir: Path) -> tuple[Any, ...]:
    """The rule fitted out of fold, its scores restored per window, the thresholds declared."""
    rows = stacked([part.found for part in parts])
    labels = np.concatenate([part.labels for part in parts])
    fitting = np.concatenate([part.fitting for part in parts])
    folds = np.concatenate([part.folds for part in parts])
    fitted = fit_out_of_fold(
        ctx.p.rule, rows, (labels, folds, fitting), labels_by_kind(ctx.p), ctx.p.folds.count
    )
    scores: dict[str, pa.Table] = {}
    tables: list[pa.Table] = []
    start = 0
    for part in parts:
        end = start + len(part.found.proteins)
        table, _ = restored_scores(
            part.fit.side, part.found.proteins, part.found.terms, fitted.out_of_fold[start:end]
        )
        scores[str(part.fit.window.id)] = table
        tables.append(artifact_rows(part.fit, KIND, table, ctx.instance.folds))
        start = end
    pooled = records.declared_thresholds(ctx.fits, scores, workdir)
    return fitted, rows, fitting, records.threshold_document(pooled), tables


def document(ctx: MaximumContext, block: dict[str, Any], record: dict[str, Any]) -> dict[str, Any]:
    """The weights document of a rung-8 fit."""
    p, instance = ctx.p, ctx.instance
    sub_sources = {
        s.label: {
            "kind": s.kind,
            "out_of_fold_weights_id": str(s.fit_inputs.out_of_fold_weights_id),
            "label_in_weights": s.fit_inputs.label_in_weights,
        }
        for s in p.sub_sources
    }
    return {
        "version": "1",
        "kind": KIND,
        "name": p.name,
        "th_step": records.TH_STEP,
        "description": (
            f"Identity gate {p.name}: rule {p.rule} over {len(p.sub_sources)} calibrated "
            f"sub-source(s), recalibrated per cell out of fold on {len(ctx.fits)} fitting "
            f"window(s) under fold assignment {instance.folds.digest[:12]}; a threshold per cell."
        ),
        "recipe": {
            "calibration": "identity gate: a rule over calibrated sub-sources, recalibrated per cell",
            "rule": p.rule,
            "calibrator": "isotonic",
            "strata": ["cell"],
            "folds": {
                "count": p.folds.count,
                "seed": p.folds.seed,
                "digest": instance.folds.digest,
            },
            "fitting_windows": sorted(p.fitting_windows),
            "sub_sources": sub_sources,
        },
        "instance": {
            "release": instance.cut.release,
            "ontology_snapshot_id": str(instance.cut.ontology_snapshot_id),
        },
        "fitting_windows": sorted(p.fitting_windows),
        "information_accretion_sets": ctx.information_accretion_sets,
        "trained_on_annotation_set_id": str(instance.latest_window.new_annotation_set_id),
        "fold_assignment": instance.folds.record(),
        "read_weights": [
            {"id": str(sub.registered.weights.id), "sha256": sub.registered.weights.sha256}
            for sub in ctx.subs.values()
        ],
        **block,
        "rule": p.rule,
        "record": record,
    }


class FitCalibratedMaximumOperation:
    """Fit the calibrated maximum, or a comparator, over calibrated sub-sources."""

    name = "fit_calibrated_maximum"
    description = (
        "Fit the identity gate on the fitting windows (rung 8): the calibrated maximum over the "
        "sub-sources' out-of-fold calibrated probabilities, or one of the three literature "
        "comparators, recalibrated per cell out of fold on the shared folds; declares its "
        "threshold per cell and registers calibrated_maximum weights with the out-of-fold artifact."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return (
            f"{payload.get('name', '?')}: {payload.get('rule', 'calibrated_maximum')} over "
            f"{len(payload.get('sub_sources') or [])} sub-source(s)"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = FitCalibratedMaximumPayload.model_validate(contract_payload(payload))
        windows = fitting_windows(session, p.fitting_windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        subs = sub_sources(session, store, p, instance)
        with tempfile.TemporaryDirectory(prefix="protea_maximum_") as tmp:
            root = Path(tmp)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            ctx = MaximumContext(p, fits, instance, subs, store, accretion)
            parts = [window_part(session, ctx, fit) for fit in fits]
            fitted, rows, fitting, block, tables = fit_rule(ctx, parts, root / "grids")
            windows_record = [
                window_record(
                    part.fit, set(zip(part.found.proteins, part.found.aspects, strict=True))
                )
                for part in parts
            ]
        record = {**records_of(fitted, rows, fitting), "windows": windows_record}
        registered = records.register_fit(
            session, store, KIND, document(ctx, block, record), artifact_bytes(tables)
        )
        method = records.fitted_method(session, registered)
        result = {
            "weights_id": str(registered.weights.id),
            "sha256": registered.weights.sha256,
            "method_id": str(method.id),
            "method": method.short_name,
            "rule": p.rule,
            "declared_thresholds": {c: v["tau"] for c, v in block["declared_thresholds"].items()},
        }
        emit("fit_calibrated_maximum.done", None, result, "info")
        return OperationResult(result=result)


__all__ = ["KIND", "FitCalibratedMaximumOperation", "labels_by_kind", "sub_sources"]
