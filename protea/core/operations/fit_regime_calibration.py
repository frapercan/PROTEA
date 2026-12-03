"""Fit a regime calibration (rung 7) or an arm's reading (rung 5) on the fitting windows.

Per source, an isotonic map per calibration stratum (the t0 category by aspect, the
sub-source, the channel, the route and the identity band, as ``strata`` declares),
with its merges chosen by nested cross-validation (:mod:`protea.core.calibration.regime`),
fitted out of fold on the benchmark pairs of the fitting windows (role ``training``)
under the instance's shared fold assignment. A reading of one arm is the same fit with
one source and ``strata: ["cell"]``.

Each source's out-of-fold calibrated scores are restored under each window's
ancestry, kept as the out-of-fold artifact, rendered and evaluated by the evaluator's
own code, and pooled per cell into the source's declared threshold. The weights
(kind ``regime_calibration``, a JSON document) carry, per source, the declared block,
the stratum tree before and after the merges with rows, positives and proteins, the
merges and the out-of-fold squared errors behind them, the step functions, the
Venn-Abers widths, the nested choices, the feature coverage per window and the
restoration counts; per window, the t0 category's disagreement with the evaluator's
and the pairs no source proposes for (the recall gap). The fitted method pins the
weights and every lower level it read, at the instance of its latest fitting window.

It refuses before fitting: a window that is not a fitting window, an
information-accretion set not computed on its window's graph or counted on a corpus
later than its start, an input set the leakage guard cannot certify on its window or
that read a corpus, a donor set or a photo later than its start, a source whose sets
are not one arm at the fitting windows, a lower level fitted on other windows or under
another fold assignment.

Fits a regime calibration (rung 7), or one arm's per-cell reading (rung 5: one source,
``strata: ["cell"]``), on the fitting windows, and registers ``regime_calibration``
weights. A job on ``protea.training``, of the embedding-reranker family.

Only windows of role ``training`` are read: their groundtruth (the gains of their
benchmark pairs, the partial-knowledge known terms), their terms of interest and their
t0 side. Each source's scores on each window's targets are made hierarchy-consistent, kept
on the window's benchmark pairs (the scoring rows) and, without the known terms, the terms
outside the terms of interest and the roots, fitted on (the fitting rows). Each row is keyed
by its calibration stratum (:mod:`protea.core.calibration.calibration_stratum`): the t0
category by aspect, the source, its channel, its best donor's admission route at the
window's photo (``no_donor`` for a source without donors) and its identity band (a
homology vote's best voter from its evidence; a neighbour's closest donor through the
cut's homology table; a target's placement for a source without donors; a row the
restoration added takes the donor of the descendant that raised it), as ``strata``
declares. The fold assignment is drawn by protein group over the instance's photos with
the declared seed (:mod:`protea.core.calibration.folds`) by every fit and checked against
the one the store keeps for the instance (named by the seed, the count and the photos'
manifests): a kept assignment that does not hash to its digest, or whose digest is not
the fresh draw's, is refused, and so is a photo without a manifest. Every input set is
certified by the leakage guard on its window, and every row it read beside its method
(its donor corpus, its donor set's photo, every photo its method pins) is dated by the
window's start; a source's sets at the fitting windows must be one arm
(:mod:`protea.core.operating_point.window_fields`); a lower level read through its
out-of-fold artifact must have been fitted on the same windows under the same
assignment.

Per source (:mod:`protea.core.calibration.regime`): for each outer fold, the merges are
chosen by a cross-validation inside the other folds (adjacent bands, then routes, then
channels, where a pooled isotonic map is no worse out of fold) and a map per final
stratum fitted on them scores the fold. A stratum without a positive or a negative row
in some outer fold's training folds (each taken whole: a fold's choice judges the four
folds its model trains on, the full choice every outer fold's) is then coarsened inside
its sub-source's cell, in the order of the design's section 3.10: merged with its
nearest band in the same channel and route (level ``forced_band``), else with every
stratum of its channel,
the routes pooled (``forced_route``), else with every stratum of its cell, the channels
pooled (``forced_channel``), each forced merge logged under its own level apart from the
Brier merges. Only a cell degenerate as one stratum takes the category step, joining the
same sub-source's whole cell in another category (no knowledge toward limited; limited
toward no knowledge, then partial; partial toward limited), and it is refused only when
no such cell exists in any direction it may take; a fold model that would be trained on no row is refused. The full maps
take their merges from a cross-validation over every fold. The out-of-fold calibrated scores are restored under each
window's ancestry, kept as the out-of-fold artifact (``window``, ``accession``, ``aspect``,
``term``, ``score``, ``fold``, ``source``), rendered and evaluated by the evaluator's own
code, and pooled per cell into the source's declared threshold.

The document records, per source, the declared block, the stratum tree before and after
the merges with rows, positives and proteins, the merges with the out-of-fold squared
errors behind them, the step functions, the Venn-Abers widths, the nested choices, the
feature coverage per window and the restoration counts; per window, the t0 category's
disagreement with the evaluator's and the benchmark pairs no source proposes for; and
each window's information-accretion set. The weights are registered as fitted on the
latest window's t1 corpus, once per content: the same calibration under another name is
the row already registered. The fitted method's code is fixed per weights kind with the
fit's content digest (``regime-calibration-<12 hex>``); it lives at the instance the
latest window ends at, names the fitting windows (role ``fit``) and pins its weights and
every lower level it read.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``name``
     - The weights' name (the fitted method's code is the kind with the content digest).
   * - ``fitting_windows``
     - The fitting windows (role ``training``).
   * - ``sources``
     - Each source: ``label``, ``kind`` (``own_annotations``, ``homology_vote``,
       ``nearest_neighbour``, ``prior``, ``own_annotations_ranked``, ``supervised_head``,
       ``count_map``), ``channel`` and ``fit_inputs`` (``prediction_sets``, one set per
       fitting window; or ``out_of_fold_weights_id`` with ``label_in_weights``).
   * - ``strata``
     - The stratum keys: ``cell`` always, and any of ``source``, ``channel``, ``route``,
       ``identity_band``.
   * - ``identity``
     - ``local`` (MMseqs2's ``fident``) or ``global`` (``nident / max(qlen, slen)``) for
       the identity band.
   * - ``calibrator``, ``merge``
     - ``isotonic``; ``adjacent_out_of_fold_brier``.
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``information_accretion_set_ids``
     - Per fitting window, the information-accretion set its out-of-fold grid is weighted
       by: computed on the window's own graph (its pivot) from a corpus dated at or
       before its start, or refused. The document records each set, and two candidates of
       a choice are comparable only under the same sets.
"""

from __future__ import annotations

import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import refuse_late_reads, refuse_uncertifiable_encoding
from protea.core.calibration.artifacts import artifact_bytes
from protea.core.calibration.calibration_stratum import UNDECLARED
from protea.core.calibration.folds import refuse_other_assignment
from protea.core.calibration.regime import RegimeFit, fit_source, seen_values
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import (
    SourceSlices,
    artifact_rows,
    attributes_of,
    benchmark_rows,
    coverage_record,
    covered_pairs,
    lower_level_rows,
    scoring_slice,
    window_record,
)
from protea.core.operations._calibration_frame import (
    CalibrationRefused,
    FitWindow,
    Instance,
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._calibration_payload import (
    FitRegimeCalibrationPayload,
    SourceDeclaration,
)
from protea.core.operations._calibration_provenance import refuse_other_arms
from protea.core.operations._calibration_records import document_labels
from protea.core.operations._calibration_rows import (
    AttributeReader,
    restored,
    restored_scores,
    set_row,
    stored_scores,
)
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The weights kind this operation registers.
KIND = "regime_calibration"

#: The kinds a lower level read through its out-of-fold artifact may be: a calibration,
#: the calibrated maximum, or the own-annotation ranker (a source of kind
#: ``own_annotations_ranked``).
LOWER_KINDS: tuple[str, ...] = ("regime_calibration", "calibrated_maximum", "own_annotation_ranker")


def certify_inputs(
    session: Session, sources: list[SourceDeclaration], windows: list[EvaluationSet]
) -> None:
    """Every input set may be scored on its fitting window, and a source's sets are one arm.

    A set's method is certified by the evaluator's guard, and every row it read beside
    its method (its donor corpus, its donor set's photo, every photo its method pins)
    is dated by the window's start. A source's sets at the fitting windows are one arm
    at several windows, so no set of another arm is pooled with them.
    """
    by_id = {str(w.id): w for w in windows}
    for source in sources:
        sets = source.fit_inputs.prediction_sets or {}
        for window, set_id in sets.items():
            pset = session.get(PredictionSet, uuid.UUID(set_id))
            if pset is None:
                raise CalibrationRefused(f"source {source.label!r}: set {set_id} is not stored")
            refuse_uncertifiable_encoding(session, pset, by_id[window])
            refuse_late_reads(session, pset, by_id[window])
        refuse_other_arms(session, sets, what=f"the sets of source {source.label!r}")


def refuse_lower(
    lower: records.Registered,
    source: SourceDeclaration,
    fitting_window_ids: list[str],
    instance: Instance,
) -> None:
    """A lower level is read only on its own fitting windows, folds and label."""
    document = lower.document
    what = f"the out-of-fold artifact of weights {lower.weights.id}"
    refuse_other_assignment(document.get("fold_assignment") or {}, instance.folds, what=what)
    if sorted(document.get("fitting_windows") or []) != sorted(fitting_window_ids):
        raise CalibrationRefused(
            f"{what} was fitted on windows {document.get('fitting_windows')}, and this fit reads "
            f"{fitting_window_ids}; a level reads the rows of its own fitting windows only"
        )
    labels = document_labels(document)
    if source.fit_inputs.label_in_weights not in labels:
        raise CalibrationRefused(
            f"{what} holds no source {source.fit_inputs.label_in_weights!r}; it holds {labels}"
        )


@dataclass(frozen=True)
class LowerLevel:
    """A lower level a source reads: its weights and document, and its out-of-fold rows."""

    registered: records.Registered
    artifact: pa.Table


def lower_levels(
    session: Session,
    store: Any,
    sources: list[SourceDeclaration],
    fitting_window_ids: list[str],
    instance: Instance,
) -> dict[str, LowerLevel]:
    """The lower levels the fit reads through their artifacts, checked against this fit."""
    found: dict[str, LowerLevel] = {}
    for source in sources:
        weights_id = source.fit_inputs.out_of_fold_weights_id
        if weights_id is None:
            continue
        lower = records.read_fit(session, store, weights_id, LOWER_KINDS)
        refuse_lower(lower, source, fitting_window_ids, instance)
        found[source.label] = LowerLevel(lower, records.out_of_fold_rows(store, lower))
    return found


@dataclass(frozen=True)
class FitContext:
    """What every step of one fit reads: its payload, windows, instance and lower levels.

    ``readers`` holds one attribute reader per window, shared by every source, so a
    cut's homology hits are streamed once per window; ``information_accretion_sets``
    what the fit records of each window's information-accretion set.
    """

    p: FitRegimeCalibrationPayload
    fits: list[FitWindow]
    instance: Instance
    lower: dict[str, LowerLevel]
    readers: dict[str, AttributeReader]
    information_accretion_sets: dict[str, dict[str, Any]]


def source_slices(session: Session, ctx: FitContext, source: SourceDeclaration) -> SourceSlices:
    """One source's scoring rows on every fitting window."""
    p = ctx.p
    slices = SourceSlices(source.label)
    channel = source.channel if "channel" in p.strata and source.channel else UNDECLARED
    for fit in ctx.fits:
        window = str(fit.window.id)
        reader = ctx.readers[window]
        row: dict[str, Any] | None = None
        if source.fit_inputs.prediction_sets is not None:
            set_id = source.fit_inputs.prediction_sets[window]
            row = set_row(session, set_id)
            rows = restored(stored_scores(session, set_id, fit.side.targets), fit.side)
        else:
            label = str(source.fit_inputs.label_in_weights)
            rows = lower_level_rows(ctx.lower[source.label].artifact, label, window, fit)
        kept = benchmark_rows(fit, rows)
        attributes = attributes_of(reader, source.kind, row, kept[0], p.strata)
        slices.slices.append(scoring_slice(fit, kept, attributes, (source.label, channel)))
    return slices


def source_document(
    source: SourceDeclaration, fitted: RegimeFit, slices: SourceSlices, thresholds: dict[str, Any]
) -> dict[str, Any]:
    """One source's entry of the weights document."""
    return {
        "kind": source.kind,
        "channel": source.channel,
        "fit_inputs": source.fit_inputs.model_dump(exclude_none=True),
        **thresholds,
        "maps": fitted.full.document(),
        "record": fitted.record,
        "coverage": coverage_record(slices),
        "stratum_values": seen_values(k for piece in slices.slices for k in piece.keys),
        "restoration": {s.window: s.restoration for s in slices.slices},
        "rows_scored_by_the_source_map": fitted.source_mapped,
    }


def fit_one(
    ctx: FitContext, source: SourceDeclaration, slices: SourceSlices, workdir: Path
) -> tuple[dict[str, Any], list[pa.Table]]:
    """One source fitted; its thresholds declared on its restored out-of-fold scores."""
    by_window = {str(f.window.id): f for f in ctx.fits}
    folds = ctx.instance.folds
    fitted = fit_source(slices.frame(folds), ctx.p.folds.count)
    scores: dict[str, pa.Table] = {}
    tables: list[pa.Table] = []
    start = 0
    for s in slices.slices:
        end = start + len(s.proteins)
        table, _ = restored_scores(
            by_window[s.window].side, s.proteins, s.terms, fitted.out_of_fold[start:end]
        )
        scores[s.window] = table
        tables.append(artifact_rows(by_window[s.window], source.label, table, folds))
        start = end
    pooled = records.declared_thresholds(ctx.fits, scores, workdir / source.label)
    return source_document(source, fitted, slices, records.threshold_document(pooled)), tables


def recipe(p: FitRegimeCalibrationPayload, instance: Instance) -> dict[str, Any]:
    """The fitted method's recipe: what two readings compared through their inputs share."""
    return {
        "calibration": "regime calibration: an isotonic map per calibration stratum, its merges "
        "nested in the shared folds",
        "calibrator": p.calibrator,
        "strata": list(p.strata),
        "identity": p.identity,
        "merge": p.merge,
        "folds": {"count": p.folds.count, "seed": p.folds.seed, "digest": instance.folds.digest},
        "fitting_windows": sorted(p.fitting_windows),
        "sources": [{"label": s.label, "kind": s.kind, "channel": s.channel} for s in p.sources],
    }


def document(ctx: FitContext, sources: dict[str, Any], windows: list[Any]) -> dict[str, Any]:
    """The weights document: the block every reader reads, the recipe and the records."""
    p, instance = ctx.p, ctx.instance
    out: dict[str, Any] = {
        "version": "1",
        "kind": KIND,
        "name": p.name,
        "th_step": records.TH_STEP,
        "description": (
            f"Regime calibration {p.name} of {len(p.sources)} source(s) on strata {p.strata}, "
            f"fitted out of fold on {len(ctx.fits)} fitting window(s) under fold assignment "
            f"{instance.folds.digest[:12]} (seed {p.folds.seed}); a threshold per source and cell."
        ),
        "recipe": recipe(p, instance),
        "instance": {
            "release": instance.cut.release,
            "ontology_snapshot_id": str(instance.cut.ontology_snapshot_id),
        },
        "fitting_windows": sorted(p.fitting_windows),
        "information_accretion_sets": ctx.information_accretion_sets,
        "trained_on_annotation_set_id": str(instance.latest_window.new_annotation_set_id),
        "fold_assignment": instance.folds.record(),
        "windows": windows,
        "read_weights": [
            {"id": str(lower.registered.weights.id), "sha256": lower.registered.weights.sha256}
            for lower in ctx.lower.values()
        ],
        "sources": sources,
    }
    if len(sources) == 1:
        only = next(iter(sources.values()))
        out["declared_thresholds"] = only["declared_thresholds"]
    return out


class FitRegimeCalibrationOperation:
    """Fit a regime calibration, or an arm's per-cell reading, on the fitting windows."""

    name = "fit_regime_calibration"
    description = (
        "Fit a regime calibration on the fitting windows (rungs 5 and 7): per source, an isotonic "
        "map per calibration stratum keyed by the t0 category, with merges nested in the shared "
        "folds, out of fold on the windows' benchmark pairs; declares each source's threshold per "
        "cell on its restored out-of-fold scores and registers regime_calibration weights with "
        "the out-of-fold artifact."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        sources = payload.get("sources") or []
        return (
            f"{payload.get('name', '?')}: {len(sources)} source(s) on strata "
            f"{payload.get('strata', [])}"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = FitRegimeCalibrationPayload.model_validate(contract_payload(payload))
        windows = fitting_windows(session, p.fitting_windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        certify_inputs(session, p.sources, windows)
        lower = lower_levels(session, store, p.sources, p.fitting_windows, instance)
        with tempfile.TemporaryDirectory(prefix="protea_calibration_") as tmp:
            root = Path(tmp)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            readers = {
                str(f.window.id): AttributeReader(session, f.side, p.identity, store) for f in fits
            }
            ctx = FitContext(p, fits, instance, lower, readers, accretion)
            slices = [source_slices(session, ctx, s) for s in p.sources]
            sources: dict[str, Any] = {}
            tables: list[pa.Table] = []
            for source, slice_set in zip(p.sources, slices, strict=True):
                sources[source.label], found = fit_one(ctx, source, slice_set, root / "grids")
                tables += found
                emit("fit_regime_calibration.source", None, {"label": source.label}, "info")
            windows_record = [
                window_record(f, covered_pairs(slices, str(f.window.id))) for f in fits
            ]
        registered = records.register_fit(
            session, store, KIND, document(ctx, sources, windows_record), artifact_bytes(tables)
        )
        method = records.fitted_method(session, registered)
        result = {
            "weights_id": str(registered.weights.id),
            "sha256": registered.weights.sha256,
            "method_id": str(method.id),
            "method": method.short_name,
            "fold_assignment_digest": instance.folds.digest,
            "sources": {
                label: {c: v["tau"] for c, v in entry["declared_thresholds"].items()}
                for label, entry in sources.items()
            },
        }
        emit("fit_regime_calibration.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "KIND",
    "LOWER_KINDS",
    "FitRegimeCalibrationOperation",
    "certify_inputs",
    "lower_levels",
    "recipe",
    "refuse_lower",
]
