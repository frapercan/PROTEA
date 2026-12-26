"""Fit the router over the stratum mixture's members: per row, where the mixture is per stratum.

The mixture answers a (protein, term) with ``sum_m w[S(p, a), m] * c_m(p, t)``, one weight vector
per stratum applied to every row of that stratum alike. The router answers from the row's whole
member vector and the shape of that vector, so two rows of one stratum can be answered from
different members (:mod:`protea.core.stratum_router`, ADR-D76).

It reads its rows through the mixture's own window machinery, over the same members, the same
out-of-fold artifacts, the same fitting windows and the same fold assignment, so the two
mechanisms are read against each other and not against two different assemblies of the rows.

What it registers (kind ``stratum_router_weights``): one booster per fold, which make the
out-of-fold image the threshold per cell is declared on, and one over every fitting row, which is
what an apply reads; each stored as LightGBM model text under its own sha256, named in the
document with the fold it left out. The boosters name their columns, the members followed by the
shape of their vector, so an apply can refuse a model that does not read this fit's members in
this fit's order.

A job on ``protea.training``, of the embedding-reranker family. Payload fields: ``name``,
``fitting_windows``, ``members`` (each a ``label``, an ``out_of_fold_weights_id`` and a
``label_in_weights``), ``shape`` (``rounds``, ``learning_rate``, ``leaves``,
``minimum_rows_per_leaf``, ``feature_fraction``, ``bagging_fraction``, ``seed``), ``folds`` and
``information_accretion_set_ids``, and ``export_inputs``, which writes the rows the fit would fit
on and fits nothing. A cluster stage's fit is refused: there is no cluster script for the router,
and reading one back would hold it to an export no script wrote.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import numpy as np
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operations import _calibration_records as records
from protea.core.operations._boosters import stored_booster
from protea.core.operations._calibration_fit import (
    FitCodes,
    restored_windows,
    window_record,
)
from protea.core.operations._calibration_frame import (
    CalibrationRefused,
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._calibration_payload import FitStratumRouterPayload
from protea.core.operations._calibration_stage import ScoredWindows, Stage, stage_cuts
from protea.core.operations._method_node import scratch_root
from protea.core.operations.fit_regime_calibration import artifact_of, declared_thresholds
from protea.core.operations.fit_stratum_mixture import (
    MixtureContext,
    export_windows,
    member_levels,
    mixture_rows,
)
from protea.core.stratum_router import RouterFit, RouterShape, RouterUnfittable, fit_router
from protea.core.utils import contract_payload

#: The weights kind this operation registers.
KIND = "stratum_router_weights"

#: What a reader of the recipe is told the router does, in one line.
COMBINATION = (
    "router over calibrated members: each row answered from its whole member vector and the "
    "shape of that vector, one booster per fold for the out-of-fold image and one over every row"
)


def stage_options(p: FitStratumRouterPayload) -> dict[str, Any]:
    """What a stage's fit reads of the payload besides the rows: the folds' count, the shape of
    the boosters and the members' labels in the rows' column order."""
    return {
        "count": p.folds.count,
        "shape": p.shape.model_dump(),
        "members": sorted(m.label for m in p.members),
    }


def shape_of(p: FitStratumRouterPayload) -> RouterShape:
    """The payload's shape block as the pure fit takes it."""
    return RouterShape(
        rounds=p.shape.rounds,
        learning_rate=p.shape.learning_rate,
        leaves=p.shape.leaves,
        minimum_rows_per_leaf=p.shape.minimum_rows_per_leaf,
        feature_fraction=p.shape.feature_fraction,
        bagging_fraction=p.shape.bagging_fraction,
        seed=p.shape.seed,
    )


def routed_windows(
    session: Session, ctx: MixtureContext, shape: RouterShape
) -> tuple[ScoredWindows, RouterFit]:
    """The router fitted here on every window's rows, and what the windows are restored from.

    The rows go on return, once the fit and its record are made; the scores each row keeps are
    its OUT-OF-FOLD scores, from the booster that did not see its fold, which is the only image a
    threshold may be declared on.
    """
    rows = mixture_rows(session, ctx)
    inputs = rows.inputs
    # The mixture's loss masks the mass by `fitting` before keeping the rows that carry any
    # (protea.core.stratum_mixture.fit._fitting_rows), so a row the evaluator does not score, and
    # a partial-knowledge term the protein already held at t0, never enters a weight solve. The
    # router must read exactly those rows, or the two mechanisms are not read on the same ones,
    # which is the whole reason its rows come through this context.
    mass = np.where(
        np.asarray(inputs.fitting, dtype=bool), np.asarray(inputs.mass, dtype=np.float64), 0.0
    )
    try:
        fitted = fit_router(
            tuple(inputs.members),
            inputs.probabilities,
            inputs.labels,
            mass,
            inputs.folds,
            shape=shape,
        )
    except RouterUnfittable as exc:
        raise CalibrationRefused(str(exc)) from exc
    scores = fitted.out_of_fold(inputs.probabilities, inputs.folds)
    return ScoredWindows(rows.proteins, rows.terms, rows.parts, scores, fitted.record()), fitted


def boosters(store: Any, fitted: RouterFit) -> dict[str, Any]:
    """The model over every row and the per-fold models, each stored under its own sha256."""
    return {
        "full": stored_booster(store, KIND, fitted.full, {"rows_trained": fitted.rows_in_full}),
        "folds": [
            stored_booster(
                store,
                KIND,
                model,
                {"fold": fold, "rows_trained": fitted.rows_trained_per_fold[fold]},
            )
            for fold, model in sorted(fitted.models.items())
        ],
    }


def document(
    ctx: MixtureContext,
    p: FitStratumRouterPayload,
    stored: dict[str, Any],
    block: dict[str, Any],
    record: dict[str, Any],
) -> dict[str, Any]:
    """The weights document of a router fit, whose models are ``stored``."""
    instance = ctx.instance
    return {
        "version": "1",
        "kind": KIND,
        "name": p.name,
        "th_step": records.TH_STEP,
        "description": (
            f"Stratum router {p.name}: {len(stored['folds'])} boosters out of fold and one "
            f"over every row, reading {len(p.members)} calibrated members per row, fitted on "
            f"{len(ctx.fits)} fitting window(s) under fold assignment "
            f"{instance.folds.digest[:12]}; {record['rows_in_full']:,} fitting rows carrying "
            "information accretion; a threshold per cell."
        ),
        "recipe": {
            "combination": COMBINATION,
            "objective": "information-accretion weighted binary cross-entropy on the label",
            "columns": record["columns"],
            "shape": p.shape.model_dump(),
            "folds": {
                "count": p.folds.count,
                "seed": p.folds.seed,
                "digest": instance.folds.digest,
            },
            "fitting_windows": sorted(p.fitting_windows),
            "members": {
                m.label: {
                    "out_of_fold_weights_id": m.out_of_fold_weights_id,
                    "label_in_weights": m.label_in_weights,
                }
                for m in p.members
            },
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
            {"id": str(level.registered.weights.id), "sha256": level.registered.weights.sha256}
            for _, level in sorted(ctx.members.items())
        ],
        **block,
        "boosters": stored,
        "record": record,
    }


class FitStratumRouterOperation:
    """Fit the router over calibrated members on the fitting windows."""

    name = "fit_stratum_router"
    description = (
        "Fit the router on the fitting windows: each row answered from its whole member vector "
        "and the shape of that vector, a booster per fold for the out-of-fold image the "
        "threshold per cell is declared on and one over every row for an apply; registers "
        "stratum_router_weights with the out-of-fold artifact."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return (
            f"{payload.get('name', '?')}: a router over "
            f"{len(payload.get('members') or [])} member(s)"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = FitStratumRouterPayload.model_validate(contract_payload(payload))
        if p.fit_dir is not None or p.record_sha256 is not None:
            raise CalibrationRefused(
                "the router has no cluster script, so a cluster stage's fit cannot be read back "
                "and held to an export no script wrote; fit it on the platform"
            )
        windows = fitting_windows(session, p.fitting_windows)
        cuts = stage_cuts(session, p, windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        with tempfile.TemporaryDirectory(prefix="protea_stratum_router_", dir=scratch_root()) as t:
            root = Path(t)
            members = member_levels(session, store, p, instance, root / "lower")
            stage = Stage(self.name, KIND, p).holding(cuts, instance, stage_options)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            ctx = MixtureContext(p, fits, instance, members, store, accretion, FitCodes())
            if p.export_inputs:
                return stage.exported(export_windows(session, ctx, root, stage), emit)
            scored, fitted = routed_windows(session, ctx, shape_of(p))
            record = {
                **scored.record,
                "windows": [window_record(part.fit, part.pairs) for part in scored.parts],
            }
            stored = boosters(store, fitted)
            codes = (scored.proteins, scored.terms, scored.parts)
            pieces = restored_windows(ctx.codes, KIND, codes, scored.out_of_fold, root)
            del scored, codes
            block = declared_thresholds(pieces, ctx.codes, root / "grids")
            artifact = artifact_of(pieces, ctx.codes, instance.folds)
        written = stage.document(session, document(ctx, p, stored, block, record), artifact, emit)
        registered = records.register_fit(session, store, KIND, written, artifact)
        method = records.fitted_method(session, registered)
        result = {
            "weights_id": str(registered.weights.id),
            "sha256": registered.weights.sha256,
            "method_id": str(method.id),
            "method": method.short_name,
            "rounds": p.shape.rounds,
            "folds": len(stored["folds"]),
            "rows": record["rows_in_full"],
            "declared_thresholds": {c: v["tau"] for c, v in block["declared_thresholds"].items()},
        }
        emit("fit_stratum_router.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "COMBINATION",
    "KIND",
    "FitStratumRouterOperation",
    "boosters",
    "document",
    "routed_windows",
    "shape_of",
    "stage_options",
]
