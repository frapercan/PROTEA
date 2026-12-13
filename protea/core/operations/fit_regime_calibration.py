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
       ``count_map``, ``co_annotation``), ``channel`` and ``fit_inputs``
       (``prediction_sets``, one set per fitting window; or ``out_of_fold_weights_id``
       with ``label_in_weights``).
   * - ``strata``
     - The stratum keys: ``cell`` always, and any of ``source``, ``channel``, ``route``,
       ``identity_band``.
   * - ``identity``
     - ``local`` (MMseqs2's ``fident``) or ``global`` (``nident / max(qlen, slen)``) for
       the identity band.
   * - ``calibrator``, ``merge``
     - ``isotonic``; ``adjacent_out_of_fold_brier``.
   * - ``keep_raw_order_within_blocks``
     - False by default. True reads every fitted map keeping the raw order within its
       blocks: a score takes its block's level, moved inside a band centred on it by its
       place between the block's start and end, the band half the distance to the nearer
       neighbouring level wide on each side (:mod:`protea.core.calibration.isotonic`).
       The merges and the maps are the plain fit's; the maps record their block ends
       (``ends``), and the out-of-fold artifact, the declared thresholds and every apply
       read the maps so. The recipe records the key only when it is true.
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``information_accretion_set_ids``
     - Per fitting window, the information-accretion set its out-of-fold grid is weighted
       by: computed on the window's own graph (its pivot) from a corpus dated at or
       before its start, or refused. The document records each set, and two candidates of
       a choice are comparable only under the same sets.
   * - ``export_inputs``
     - False by default. True writes the rows the fit would fit on to the store for a
       cluster stage and fits nothing (:mod:`protea.core.calibration_files`); a fitting
       window that ends after cut 211 is refused before any of its truth is read.
   * - ``fit_dir``, ``record_sha256``
     - Together: a cluster stage's fit of this payload's export, read instead of fitted
       and held to the export the platform would write now
       (:doc:`/runbooks/calibration-fits-on-a-cluster`).
   * - ``reproduces_weights_id``
     - With ``fit_dir``: the read is refused, and nothing registered, unless its document
       and artifact are these weights', a fit made on the platform.
"""

from __future__ import annotations

import tempfile
import uuid
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import refuse_late_reads, refuse_uncertifiable_encoding
from protea.core.calibration.artifacts import ordered_artifact_bytes
from protea.core.calibration.calibration_stratum import UNDECLARED
from protea.core.calibration.folds import FoldAssignment, refuse_other_assignment
from protea.core.calibration.regime import RegimeFit, fit_source, seen_values
from protea.core.calibration_files.fits import (
    RegimeSourceFit,
    regime_held,
    regime_source_fit,
)
from protea.core.calibration_files.inputs import regime_table
from protea.core.calibration_files.served import regime_full_held
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.fit_files import FilesRefused
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_attribute_columns import WindowAttributes
from protea.core.operations._calibration_fit import (
    ASPECT_CODES,
    FitCodes,
    SourceColumns,
    SourceRows,
    SpilledPiece,
    StratumKeys,
    WindowLookups,
    WindowSpan,
    coverage_record,
    restored_piece,
    scoring_columns,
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
    protein_batches,
    set_row,
    stored_score_batches,
)
from protea.core.operations._calibration_stage import (
    InputsExport,
    Stage,
    refuse_other_rows,
    stage_cuts,
)
from protea.core.operations._method_node import scratch_root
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
    """A lower level a source reads: its weights and document, and its out-of-fold rows.

    The rows are the checked artifact, read one source and window at a time.
    """

    registered: records.Registered
    artifact: records.OutOfFoldRows


def lower_levels(
    session: Session,
    store: Any,
    sources: list[SourceDeclaration],
    fitting_window_ids: list[str],
    instance: Instance,
    folder: Path | None = None,
) -> dict[str, LowerLevel]:
    """The lower levels the fit reads through their artifacts, checked against this fit.

    With ``folder`` each artifact is streamed from the store into a file there under its
    sha256, once however many levels read it, and never held whole
    (:func:`~protea.core.operations._calibration_records.out_of_fold_artifact`).
    """
    found: dict[str, LowerLevel] = {}
    for source in sources:
        weights_id = source.fit_inputs.out_of_fold_weights_id
        if weights_id is None:
            continue
        lower = records.read_fit(session, store, weights_id, LOWER_KINDS)
        refuse_lower(lower, source, fitting_window_ids, instance)
        artifact = records.out_of_fold_artifact(store, lower, folder)
        found[source.label] = LowerLevel(lower, artifact)
    return found


@dataclass(frozen=True)
class FitContext:
    """What every step of one fit reads: its payload, windows, instance and lower levels.

    ``readers`` holds one attribute reader per window, shared by every source, so a
    cut's homology hits are streamed once per window; ``information_accretion_sets``
    what the fit records of each window's information-accretion set; ``codes`` the
    fit's vocabularies, which every source's rows are coded by.
    """

    p: FitRegimeCalibrationPayload
    fits: list[FitWindow]
    instance: Instance
    lower: dict[str, LowerLevel]
    readers: dict[str, AttributeReader]
    information_accretion_sets: dict[str, dict[str, Any]]
    codes: FitCodes


def lower_scores(lower: LowerLevel, label: str, window: str) -> pa.Table:
    """A lower level's out-of-fold rows of ``label`` on one window, as a table of scores."""
    mine = lower.artifact.rows(label, window)
    return pa.table(
        {"protein_accession": mine["accession"], "go_id": mine["term"], "score": mine["score"]}
    )


def _restoration(counts: list[Any]) -> dict[str, int]:
    return {
        "rows_in": sum(c.rows_in for c in counts),
        "rows_out": sum(c.rows_out for c in counts),
        "raised": sum(c.raised for c in counts),
        "added": sum(c.added for c in counts),
    }


def source_rows(session: Session, ctx: FitContext, source: SourceDeclaration) -> SourceRows:
    """One source's scoring rows on every fitting window, read as columns.

    Window by window and batch by batch of whole targets: a batch's scores (a set's
    stored scores, or a lower level's out-of-fold rows) are restored under the
    window's ancestry, kept on the window's benchmark pairs with their fitting flag,
    label, route and band, and keyed; a batch's rows are freed once its columns are
    kept. The restoration counts are the window's (a restoration counts per protein).
    """
    p = ctx.p
    codes = ctx.codes
    channel = source.channel if "channel" in p.strata and source.channel else UNDECLARED
    columns = SourceColumns(
        source.label, StratumKeys(source.label, channel, codes, codes.categories)
    )
    label = str(source.fit_inputs.label_in_weights)
    if source.fit_inputs.prediction_sets is None:
        ctx.lower[source.label].artifact.refuse_unless_held(label)
    for fit in ctx.fits:
        window = str(fit.window.id)
        row: dict[str, Any] | None = None
        if source.fit_inputs.prediction_sets is not None:
            set_id = source.fit_inputs.prediction_sets[window]
            row = set_row(session, set_id)
            batches = stored_score_batches(session, set_id, fit.side.targets)
        else:
            batches = protein_batches(lower_scores(ctx.lower[source.label], label, window))
        lookups = WindowLookups(fit, codes, codes.categories)
        attributes = WindowAttributes(
            ctx.readers[window],
            (source.kind, row, p.strata),
            (codes.proteins, codes.terms),
            codes.words,
        )
        start = columns.rows
        counts: list[Any] = []
        pairs: set[tuple[str, str]] = set()
        for batch in batches:
            restored, moved = restore_with_counts(batch, fit.side.ancestry)
            counts.append(moved)
            found = scoring_columns(lookups, restored)
            del restored
            routes, bands = attributes.columns((found.proteins, found.terms, found.scores))
            columns.add(found, columns.keys.indices(found, routes, bands))
            covered = np.unique(_pair_codes(found.proteins, found.aspects))
            pairs.update(
                (codes.proteins.values[int(c >> 2)], ASPECT_CODES[int(c & 3)]) for c in covered
            )
        attributes.finish()
        columns.windows.append(WindowSpan(fit, start, columns.rows, _restoration(counts), pairs))
    return columns.rows_of(ctx.instance.folds, codes)


def _pair_codes(proteins: np.ndarray, aspects: np.ndarray) -> np.ndarray:
    return (np.asarray(proteins, dtype=np.int64) << 2) | np.asarray(aspects, dtype=np.int64)


def source_document(
    source: SourceDeclaration,
    fitted: RegimeFit | RegimeSourceFit,
    rows: SourceRows,
    mapped: int,
    coverage: dict[str, Any],
) -> dict[str, Any]:
    """One source's entry of the weights document, but for its declared thresholds.

    ``coverage`` is the coverage record, read from the frame before it released its
    fitting flags.
    """
    return {
        "kind": source.kind,
        "channel": source.channel,
        "fit_inputs": source.fit_inputs.model_dump(exclude_none=True),
        "maps": fitted.full.document(),
        "record": fitted.record,
        "coverage": coverage,
        "stratum_values": seen_values(rows.frame.keys),
        "restoration": {span.window: span.restoration for span in rows.windows},
        "rows_scored_by_the_source_map": mapped,
    }


@dataclass(frozen=True)
class ScoredSource:
    """One source fitted, its document entry without its thresholds, and its windows' files."""

    entry: dict[str, Any]
    pieces: list[SpilledPiece]


def fit_one(
    ctx: FitContext,
    source: SourceDeclaration,
    rows: SourceRows,
    workdir: Path,
    cluster: RegimeSourceFit | None = None,
) -> ScoredSource:
    """One source fitted, and each window's rows scored out of fold, restored and written.

    The fit reads every window's rows (the folds span the windows), and the frame then
    releases its fitting flags and labels, which nothing after the fit reads. One
    window at a time, its rows are scored out of fold, restored and written as a piece
    of the out-of-fold artifact to ``workdir / "out_of_fold"``. Nothing returned holds
    the rows: once the caller drops them, the windows are evaluated from their files
    (:func:`declared_thresholds`). A cluster stage's fit of the source (``cluster``, held
    to these rows by :func:`cluster_source`) is read instead of fitted: its full model,
    its record and each window's out-of-fold scores, and everything after them is the same.
    """
    fitted: RegimeFit | RegimeSourceFit
    if cluster is None:
        fitted = fit_source(
            rows.frame,
            ctx.p.folds.count,
            keep_raw_order_within_blocks=ctx.p.keep_raw_order_within_blocks,
        )
    else:
        fitted = cluster
    coverage = coverage_record(rows)
    rows.frame = rows.frame.released()
    if isinstance(fitted, RegimeFit):
        fitted = replace(fitted, frame=rows.frame)
    pieces: list[SpilledPiece] = []
    mapped = 0
    for span in rows.windows:
        values, taken = fitted.scores_of(span.start, span.stop)
        mapped += taken
        window = slice(span.start, span.stop)
        piece = restored_piece(
            span.fit,
            source.label,
            ctx.codes,
            (rows.frame.proteins[window], rows.terms[window], values),
        )
        del values
        pieces.append(piece.spill(workdir / "out_of_fold" / source.label / span.window))
        del piece
    return ScoredSource(source_document(source, fitted, rows, mapped, coverage), pieces)


def stage_options(p: FitRegimeCalibrationPayload) -> dict[str, Any]:
    """What a cluster stage's fit of a source reads of the payload besides the rows."""
    return {"count": p.folds.count, "keep_raw_order_within_blocks": p.keep_raw_order_within_blocks}


def export_sources(
    session: Session, ctx: FitContext, store: Any, root: Path, stage: Stage
) -> dict[str, Any]:
    """Every source's scoring rows written as a cluster stage's export, one source at a time;
    the job's result (:class:`~protea.core.operations._calibration_stage.InputsExport`)."""
    export = InputsExport(root / "export")
    for index, source in enumerate(ctx.p.sources):
        rows = source_rows(session, ctx, source)
        entry = {
            "label": source.label,
            "keys": [key.text() for key in rows.frame.keys],
            "windows": [
                {"window": span.window, "start": span.start, "stop": span.stop}
                for span in rows.windows
            ],
        }
        export.add(regime_table(rows.frame), f"source-{index}.parquet", entry)
        del rows
    return export.finish(store, ctx.p, stage.expected, ctx.instance)


def cluster_source(
    stage: Stage, index: int, source: SourceDeclaration, rows: SourceRows
) -> RegimeSourceFit | None:
    """The cluster stage's fit of the ``index``-th source, held to the rows read now; None for
    a fit made here. What the read checked (the rows reproduced from the folds' maps, the
    largest gap) goes to the stage, by source.

    Refused unless the export's file of the source is these rows (its label, its keys, each
    window's span and its file written again), the fit scored every row, its models trained
    on the rows the folds give and they give the stored scores of the first rows of every
    outer fold in each window, and the full model it serves is fitted on the rows' fitting
    rows (:func:`~protea.core.calibration_files.served.regime_full_held`).
    """
    fit = stage.cluster
    if fit is None:
        return None
    unit = fit.manifest["units"][index]
    spans = [
        {"window": span.window, "start": span.start, "stop": span.stop} for span in rows.windows
    ]
    keys = [key.text() for key in rows.frame.keys]
    if (
        unit.get("label") != source.label
        or unit.get("keys") != keys
        or unit.get("windows") != spans
    ):
        raise CalibrationRefused(
            f"the cluster fit in {fit.folder} read source {unit.get('label')!r} with other keys "
            f"or windows than the platform reads for {source.label!r} now"
        )
    refuse_other_rows(fit, index, regime_table(rows.frame))
    try:
        read = regime_source_fit(fit, index)
        bounds = [(span.start, span.stop) for span in rows.windows]
        checked = regime_held(read, rows.frame, stage.p.folds.count, bounds)
        checked["served_model_largest_gap"] = regime_full_held(read, rows.frame)
    except FilesRefused as refused:
        raise CalibrationRefused(
            f"the cluster fit in {fit.folder}, source {source.label!r}: {refused}"
        ) from refused
    stage.checked.setdefault("sources", {})[source.label] = checked
    return read


def declared_thresholds(
    pieces: list[SpilledPiece], codes: FitCodes, workdir: Path
) -> dict[str, Any]:
    """A source's declared thresholds: each window's pieces evaluated from their files.

    Each window's restored out-of-fold scores are evaluated to the window's panels (its
    grid under ``workdir / <window>``), which the declared thresholds pool.
    """
    panels = {
        piece.window: records.window_panels(piece.fit, piece.batches(codes), workdir)
        for piece in pieces
    }
    return records.threshold_document(records.pooled_thresholds(panels))


def artifact_of(pieces: list[SpilledPiece], codes: FitCodes, folds: FoldAssignment) -> bytes:
    """The out-of-fold artifact's bytes from every source's pieces, written in the artifact's order.

    The pieces are read from their files one at a time.
    """
    fold_of = folds.folds_of(codes.proteins.values)
    ordered = sorted(pieces, key=lambda piece: (piece.source, piece.window))
    return ordered_artifact_bytes(
        table for piece in ordered for table in piece.tables(codes, fold_of)
    )


def recipe(p: FitRegimeCalibrationPayload, instance: Instance) -> dict[str, Any]:
    """The fitted method's recipe: what two readings compared through their inputs share.

    ``keep_raw_order_within_blocks`` is recorded only when it is true, so a fit that does
    not keep the raw order writes the recipe it wrote before the option existed.
    """
    out: dict[str, Any] = {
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
    if p.keep_raw_order_within_blocks:
        out["keep_raw_order_within_blocks"] = True
    return out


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
        cuts = stage_cuts(session, p, windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        certify_inputs(session, p.sources, windows)
        with tempfile.TemporaryDirectory(prefix="protea_calibration_", dir=scratch_root()) as tmp:
            root = Path(tmp)
            folder = root / "lower"
            lower = lower_levels(session, store, p.sources, p.fitting_windows, instance, folder)
            stage = Stage(self.name, KIND, p).holding(cuts, instance, stage_options)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            readers = {
                str(f.window.id): AttributeReader(session, f.side, p.identity, store) for f in fits
            }
            ctx = FitContext(p, fits, instance, lower, readers, accretion, FitCodes())
            if p.export_inputs:
                return stage.exported(export_sources(session, ctx, store, root, stage), emit)
            sources: dict[str, Any] = {}
            pieces: list[SpilledPiece] = []
            covered: dict[str, set[tuple[str, str]]] = {str(f.window.id): set() for f in fits}
            for index, source in enumerate(p.sources):
                rows = source_rows(session, ctx, source)
                for span in rows.windows:
                    covered[span.window] |= span.pairs
                read = cluster_source(stage, index, source, rows)
                scored = fit_one(ctx, source, rows, root, read)
                # The source's rows go before its windows are evaluated from their files.
                del rows
                thresholds = declared_thresholds(
                    scored.pieces, ctx.codes, root / "grids" / source.label
                )
                sources[source.label] = {**scored.entry, **thresholds}
                pieces += scored.pieces
                emit("fit_regime_calibration.source", None, {"label": source.label}, "info")
            windows_record = [window_record(f, covered[str(f.window.id)]) for f in fits]
            artifact = artifact_of(pieces, ctx.codes, instance.folds)
        written = stage.document(session, document(ctx, sources, windows_record), artifact, emit)
        registered = records.register_fit(session, store, KIND, written, artifact)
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
    "artifact_of",
    "certify_inputs",
    "declared_thresholds",
    "lower_levels",
    "recipe",
    "refuse_lower",
    "source_rows",
]
