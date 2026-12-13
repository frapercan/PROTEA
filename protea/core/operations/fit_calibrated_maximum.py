"""Fit the identity gate (rung 8): the calibrated maximum, or a comparator of rung 8 or 11a.

The sub-sources are read through their out-of-fold artifacts (each source names the
weights row of the calibration adopted for it, its regime calibration or its per-cell
reading, and the label inside it), on the fitting windows those artifacts were fitted
on and under the same fold assignment. On every fitting window's benchmark pairs, the
rule combines the sub-sources' calibrated probabilities
(:mod:`protea.core.calibration.maximum`): the recipe's maximum, with its winner and
runner-up recorded, or one of rung 8's three comparators (the identity-weighted mix and
the cascade read the homology source's evidence for their features) or rung 11a's two (a
weighted vote by each sub-source's out-of-fold average precision per aspect, and the
consensus). The combination is recalibrated per cell out of fold on the shared folds (a
convex mix's ``alpha`` per aspect and a weighted vote's average precisions are fitted per
fold too), restored under each window's ancestry, kept as the
out-of-fold artifact (its one source labelled by the weights kind, never by the fit's
name, so nothing hashed depends on the name) and pooled per cell into the declared
threshold.

The weights (kind ``calibrated_maximum``) carry the rule, the sources by weights and
label, the per-cell maps and their shift, the mix's ``alpha`` and the vote's average
precisions per fold and in full, the share of rows each sub-source wins and is runner-up in per cell, the declared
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
``labels_by_kind``), or one of rung 11a's, GOLabeler's ensembles over every sub-source:
``weighted_vote_by_out_of_fold_average_precision`` (each sub-source weighted by its
average precision on the training folds' rows of the row's aspect, read from its
out-of-fold probabilities; the combination's ``average_precisions``) or ``consensus``
(``1 - prod_k (1 - S_k)``). The combination is recalibrated per cell out of fold on the shared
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
keeps them as ``recipe.sub_sources``), ``rule``, ``folds``, ``information_accretion_set_ids``,
and those of a fit through a cluster stage, as ``fit_regime_calibration`` takes them:
``export_inputs`` (one file per fitting window), ``fit_dir`` with ``record_sha256``, and
``reproduces_weights_id``.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
from sqlalchemy.orm import Session

from protea.core.calibration.calibration_stratum import HOMOLOGY_VOTE, NEAREST_NEIGHBOUR
from protea.core.calibration.maximum import (
    TWO_SOURCE_RULES,
    CombinationFit,
    CombinationRows,
    combination_records,
    fit_out_of_fold,
)
from protea.core.calibration_files.fits import (
    combination_fit,
    combination_held,
    combination_training_held,
    rows_of_other_folds,
)
from protea.core.calibration_files.inputs import FEATURE_RULES, maximum_table
from protea.core.calibration_files.served import ServedCombination
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.fit_files import FilesRefused
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import (
    ASPECT_CODES,
    FitCodes,
    SpilledPiece,
    WindowLookups,
    restored_piece,
    row_targets,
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
from protea.core.operations._calibration_payload import FitCalibratedMaximumPayload
from protea.core.operations._calibration_rows import AttributeReader
from protea.core.operations._calibration_stage import (
    InputsExport,
    RowsCheck,
    ScoredWindows,
    Stage,
    row_folds,
    stage_cuts,
)
from protea.core.operations._comparator_features import (
    ComparatorFeatures,
    comparator_features,
    per_row,
)
from protea.core.operations._maximum_rows import (
    CodedSideBySide,
    coded_side_by_side,
    stacked,
    with_coded_features,
)
from protea.core.operations._method_node import scratch_root
from protea.core.operations._window_batches import window_batches
from protea.core.operations.fit_regime_calibration import (
    LOWER_KINDS,
    LowerLevel,
    artifact_of,
    declared_thresholds,
    refuse_lower,
)
from protea.core.utils import contract_payload

#: The weights kind this operation registers.
KIND = "calibrated_maximum"


def labels_by_kind(p: FitCalibratedMaximumPayload) -> dict[str, str]:
    """The labels of the homology and neighbour sub-sources a two-source comparator reads, by kind."""
    by_kind = {s.kind: s.label for s in p.sub_sources}
    if p.rule not in TWO_SOURCE_RULES:
        return {}
    return {kind: by_kind[kind] for kind in (HOMOLOGY_VOTE, NEAREST_NEIGHBOUR)}


def sub_sources(
    session: Session,
    store: Any,
    p: FitCalibratedMaximumPayload,
    instance: Instance,
    folder: Path | None = None,
) -> dict[str, LowerLevel]:
    """Each sub-source's calibration, checked against this fit, and its out-of-fold artifact.

    The artifact is read one window at a time (:func:`sub_source_columns`): with ``folder``
    from the file it was streamed to there, under its sha256, and never held whole, or else
    from its checked bytes; a calibration that holds no row of the label the sub-source
    names is refused here.
    """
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
        artifact = records.out_of_fold_artifact(store, lower, folder)
        artifact.refuse_unless_held(label)
        found[source.label] = LowerLevel(lower, artifact)
    return found


@dataclass(frozen=True)
class MaximumContext:
    """What every step of one rung-8 fit reads, and what it records of each accretion set.

    ``codes`` holds the fit's vocabularies, which every window's rows are coded by.
    """

    p: FitCalibratedMaximumPayload
    fits: list[FitWindow]
    instance: Instance
    subs: dict[str, LowerLevel]
    store: Any
    information_accretion_sets: dict[str, dict[str, Any]]
    codes: FitCodes


def sub_source_columns(
    ctx: MaximumContext, label: str, window: str
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """One sub-source's out-of-fold rows on one window: protein and term codes, probabilities."""
    inner = str(next(s for s in ctx.p.sub_sources if s.label == label).fit_inputs.label_in_weights)
    mine = ctx.subs[label].artifact.rows(inner, window)
    return (
        ctx.codes.proteins.codes(mine["accession"]),
        ctx.codes.terms.codes(mine["term"]),
        np.asarray(mine["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
    )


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


def coded_features(
    features: ComparatorFeatures, proteins: np.ndarray, words: Sequence[str]
) -> tuple[np.ndarray, np.ndarray]:
    """Each row's protein's comparator features (:func:`per_row`), read once per protein."""
    distinct, at = np.unique(proteins, return_inverse=True)
    idbar, evalue = per_row(features, [words[int(code)] for code in distinct])
    at = np.asarray(at).reshape(-1)
    return idbar[at], evalue[at]


def window_rows(session: Session, ctx: MaximumContext, fit: FitWindow) -> CodedSideBySide:
    """One fitting window's rows side by side, as codes, with their features."""
    window = str(fit.window.id)
    labels = sorted(s.label for s in ctx.p.sub_sources)
    columns = {label: sub_source_columns(ctx, label, window) for label in labels}
    words = (ctx.codes.proteins.values, ctx.codes.terms.values)
    found = coded_side_by_side(fit.side, columns, labels, words)
    del columns
    if ctx.p.rule in ("identity_weighted_mix", "homology_then_neighbour_cascade"):
        reader = AttributeReader(session, fit.side, "global", ctx.store)
        features = comparator_features(session, reader, homology_set(ctx, window))
        found = with_coded_features(found, coded_features(features, found.proteins, words[0]))
    return found


@dataclass(frozen=True)
class WindowPart:
    """One fitting window's span of the stacked rows, and the benchmark pairs its rows cover."""

    fit: FitWindow
    start: int
    stop: int
    pairs: set[tuple[str, str]]


@dataclass(frozen=True)
class MaximumRows:
    """Every fitting window's rows inside its benchmark pairs, stacked in window order.

    The combination's input, each row's protein and term codes, label (0 or 1),
    fitting flag and fold, and each window's span.
    """

    rows: CombinationRows
    proteins: np.ndarray
    terms: np.ndarray
    labels: np.ndarray
    fitting: np.ndarray
    folds: np.ndarray
    parts: list[WindowPart]


def kept_rows(
    ctx: MaximumContext, lookups: WindowLookups, found: CodedSideBySide
) -> tuple[CodedSideBySide, np.ndarray, np.ndarray, set[tuple[str, str]]]:
    """The rows of ``found`` inside the window's benchmark pairs, with their labels and
    fitting flags, and the benchmark pairs they cover."""
    codes = ctx.codes
    label, fits, inside = row_targets(lookups, found.proteins, found.terms)
    keep = np.flatnonzero(inside)
    kept = found.subset(keep)
    covered = np.unique((kept.proteins.astype(np.int64) << 2) | kept.aspects.astype(np.int64))
    pairs = {(codes.proteins.values[int(c >> 2)], ASPECT_CODES[int(c & 3)]) for c in covered}
    return kept, label[keep], fits[keep], pairs


def window_part(
    session: Session, ctx: MaximumContext, fit: FitWindow, start: int
) -> tuple[CodedSideBySide, np.ndarray, np.ndarray, WindowPart]:
    """One fitting window's rows inside its benchmark pairs, as codes, with their labels and
    fitting flags, and the window's span of the stacked rows, from ``start``."""
    lookups = WindowLookups(fit, ctx.codes, ctx.codes.categories)
    kept, label, fits, pairs = kept_rows(ctx, lookups, window_rows(session, ctx, fit))
    return kept, label, fits, WindowPart(fit, start, start + len(kept.proteins), pairs)


@dataclass(frozen=True)
class BatchRows:
    """A batch of a window's rows inside its benchmark pairs, as :func:`window_part` gives
    them, with each row's fold, and the benchmark pairs they cover."""

    kept: CodedSideBySide
    label: np.ndarray
    fits: np.ndarray
    folds: np.ndarray
    pairs: set[tuple[str, str]]


#: The bytes a side-by-side row takes in a batch past its sub-sources' columns, and per
#: sub-source: its score and flag, side by side, in the file's table and in the file's row
#: group (:mod:`~protea.core.operations._window_batches`).
ROW_BYTES = 160
SUB_SOURCE_BYTES = 36


def window_in_batches(
    session: Session, ctx: MaximumContext, fit: FitWindow, folder: Path
) -> Iterator[BatchRows]:
    """One fitting window's rows inside its benchmark pairs, a batch of whole proteins at a
    time (:func:`~protea.core.operations._window_batches.window_batches`): the batches, one
    after the other, are the rows :func:`window_part` gives, in its order.

    The sub-sources' rows are written to ``folder`` grouped by batch, and the folder goes
    once the window is read; the comparator features are read once for the window.
    """
    window = str(fit.window.id)
    labels = sorted(s.label for s in ctx.p.sub_sources)
    inner = {s.label: str(s.fit_inputs.label_in_weights) for s in ctx.p.sub_sources}
    codes = ctx.codes
    words = (codes.proteins.values, codes.terms.values)

    def read(label: str, columns: Sequence[str], dictionary: Sequence[str]) -> Any:
        return ctx.subs[label].artifact.batches(inner[label], window, columns, dictionary)

    row_bytes = ROW_BYTES + SUB_SOURCE_BYTES * len(labels)
    batches = window_batches(read, labels, (codes.proteins, codes.terms), row_bytes, folder)
    features = None
    if ctx.p.rule in FEATURE_RULES:
        reader = AttributeReader(session, fit.side, "global", ctx.store)
        features = comparator_features(session, reader, homology_set(ctx, window))
    lookups = WindowLookups(fit, codes, codes.categories)
    for batch in range(batches.count):
        found = coded_side_by_side(fit.side, batches.columns(batch), labels, words)
        if features is not None:
            found = with_coded_features(found, coded_features(features, found.proteins, words[0]))
        kept, label, fits, pairs = kept_rows(ctx, lookups, found)
        del found
        folds = row_folds(ctx.instance, words[0], kept.proteins)
        yield BatchRows(kept, label, fits, folds, pairs)
    shutil.rmtree(folder, ignore_errors=True)


def maximum_rows(session: Session, ctx: MaximumContext) -> MaximumRows:
    """Each fitting window's rows inside its benchmark pairs, with their targets, stacked.

    A window's rows are kept as codes and its combination input stacked as soon as
    every window is read; each row's fold is its protein's, read once per protein.
    """
    found: list[CodedSideBySide] = []
    labels: list[np.ndarray] = []
    fitting: list[np.ndarray] = []
    parts: list[WindowPart] = []
    start = 0
    for fit in ctx.fits:
        kept, label, fits, part = window_part(session, ctx, fit, start)
        found.append(kept)
        labels.append(label)
        fitting.append(fits)
        parts.append(part)
        start = part.stop
    proteins = np.concatenate([part.proteins for part in found])
    fold_of = ctx.instance.folds.folds_of(ctx.codes.proteins.values)
    return MaximumRows(
        rows=stacked(found),
        proteins=proteins,
        terms=np.concatenate([part.terms for part in found]),
        labels=np.concatenate(labels),
        fitting=np.concatenate(fitting),
        folds=fold_of[proteins],
        parts=parts,
    )


def stage_options(p: FitCalibratedMaximumPayload) -> dict[str, Any]:
    """What a cluster stage's fit reads of the payload besides the rows: the folds' count,
    the rule, the sub-sources' labels in the rows' column order, the two-source rules'
    labels by kind and whether the rows carry the comparator features."""
    return {
        "count": p.folds.count,
        "rule": p.rule,
        "labels": sorted(s.label for s in p.sub_sources),
        "labels_by_kind": labels_by_kind(p),
        "features": p.rule in FEATURE_RULES,
    }


def export_windows(
    session: Session, ctx: MaximumContext, root: Path, stage: Stage
) -> dict[str, Any]:
    """Every fitting window's rows written as a cluster stage's export, one window at a time
    and, in it, a batch of whole proteins at a time (:func:`window_in_batches`); the job's
    result."""
    export = InputsExport(root / "export")
    features = ctx.p.rule in FEATURE_RULES
    for index, fit in enumerate(ctx.fits):
        name = f"window-{index}.parquet"
        stream = export.stream(name)
        for rows in window_in_batches(session, ctx, fit, root / "batches"):
            stream.add(maximum_table(rows.kept.rows, (rows.label, rows.folds, rows.fits), features))
        export.written(stream, name, {"window": str(fit.window.id)})
    return export.finish(ctx.store, ctx.p, stage.expected, ctx.instance)


def fitted_windows(session: Session, ctx: MaximumContext) -> ScoredWindows:
    """The rule fitted here on every window's rows, and what the windows are restored from.

    The fit's records are read from the rows before they go; the windows read each row's
    codes and out-of-fold score only, so the combination input, the labels, the folds and
    the fitting flags are dropped on return.
    """
    rows = maximum_rows(session, ctx)
    fitted, record = fit_rule(ctx, rows)
    return ScoredWindows(rows.proteins, rows.terms, rows.parts, fitted.out_of_fold, record)


def cluster_windows(
    session: Session, ctx: MaximumContext, stage: Stage, scratch: Path
) -> ScoredWindows:
    """The cluster stage's fit, held to the windows' rows as the platform reads them now, one
    window at a time and, in it, a batch of whole proteins at a time; what the read checked
    goes to the stage.

    Refused unless every window's file is these rows (written again, it hashes as the
    export's), each fold's combination trained on the other folds' fitting rows and gives
    the stored scores of each window's first rows of every outer fold, the combination it
    serves maps each cell as fitted on its rows (:class:`~.served.ServedCombination`), and
    the fit scored every row.
    """
    fit = stage.cluster
    if fit is None:
        raise CalibrationRefused("no cluster fit was read")
    try:
        read = combination_fit(fit)
        served = ServedCombination(read, fit.manifest["options"])
    except FilesRefused as refused:
        raise CalibrationRefused(str(refused)) from refused
    features, count = ctx.p.rule in FEATURE_RULES, ctx.p.folds.count
    proteins: list[np.ndarray] = []
    terms: list[np.ndarray] = []
    parts: list[WindowPart] = []
    held = np.zeros(count, dtype=np.int64)
    reproduced, gap, start = 0, 0.0, 0
    try:
        for index, window in enumerate(ctx.fits):
            check, taken = RowsCheck(fit, index), {}
            part = WindowPart(window, start, start, set())
            for rows in window_in_batches(session, ctx, window, scratch / "batches"):
                check.add(
                    maximum_table(rows.kept.rows, (rows.label, rows.folds, rows.fits), features)
                )
                found, largest = combination_held(read, rows.kept.rows, rows.folds, start, taken)
                served.add(rows.kept.rows, rows.label, rows.fits)
                reproduced, gap = reproduced + found, max(gap, largest)
                held += np.bincount(rows.folds[rows.fits], minlength=count)[:count]
                proteins.append(rows.kept.proteins)
                terms.append(rows.kept.terms)
                part.pairs.update(rows.pairs)
                start += len(rows.kept.proteins)
            check.close()
            parts.append(replace(part, stop=start))
        combination_training_held(read, rows_of_other_folds(held))
        served_gap = served.held()
    except FilesRefused as refused:
        raise CalibrationRefused(f"the cluster fit in {fit.folder}: {refused}") from refused
    if read.out_of_fold.shape[0] != start:
        raise CalibrationRefused(
            f"the cluster fit in {fit.folder} scored {read.out_of_fold.shape[0]} rows, and the "
            f"windows hold {start}"
        )
    stage.checked.update(reproduced_rows=reproduced, largest_gap=gap)
    stage.checked["served_model_largest_gap"] = served_gap
    out_of_fold = np.asarray(read.out_of_fold, dtype=np.float64)
    return ScoredWindows(
        np.concatenate(proteins), np.concatenate(terms), parts, out_of_fold, read.record
    )


def fit_rule(
    ctx: MaximumContext, stacked_rows: MaximumRows
) -> tuple[CombinationFit, dict[str, Any]]:
    """The rule fitted out of fold on the stacked rows, and the fit's records.

    The records are read from the rows before the windows are scored, so the rows'
    combination input, labels, folds and fitting flags may be dropped once they are.
    """
    fitted = fit_out_of_fold(
        ctx.p.rule,
        stacked_rows.rows,
        (stacked_rows.labels, stacked_rows.folds, stacked_rows.fitting),
        labels_by_kind(ctx.p),
        ctx.p.folds.count,
    )
    return fitted, combination_records(fitted, stacked_rows.rows, stacked_rows.fitting)


def restored_windows(
    ctx: MaximumContext,
    scored: tuple[np.ndarray, np.ndarray, Sequence[WindowPart]],
    out_of_fold: np.ndarray,
    workdir: Path,
) -> list[SpilledPiece]:
    """One window at a time, its rows' out-of-fold scores restored and written to a file.

    ``scored`` is each stacked row's protein and term codes and each window's span. A
    window's restored scores are written as a piece of the out-of-fold artifact to
    ``workdir / "out_of_fold"``; nothing returned holds the rows.
    """
    proteins, terms, parts = scored
    pieces: list[SpilledPiece] = []
    for part in parts:
        window = slice(part.start, part.stop)
        piece = restored_piece(
            part.fit, KIND, ctx.codes, (proteins[window], terms[window], out_of_fold[window])
        )
        pieces.append(piece.spill(workdir / "out_of_fold" / str(part.fit.window.id)))
        del piece
    return pieces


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
        "sub-sources' out-of-fold calibrated probabilities, or a literature comparator (rung "
        "8's three, rung 11a's two), recalibrated per cell out of fold on the shared folds; "
        "declares its threshold per cell and registers calibrated_maximum weights with the "
        "out-of-fold artifact."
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
        cuts = stage_cuts(session, p, windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        with tempfile.TemporaryDirectory(prefix="protea_maximum_", dir=scratch_root()) as tmp:
            root = Path(tmp)
            subs = sub_sources(session, store, p, instance, root / "lower")
            stage = Stage(self.name, KIND, p).holding(cuts, instance, stage_options)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            ctx = MaximumContext(p, fits, instance, subs, store, accretion, FitCodes())
            if p.export_inputs:
                return stage.exported(export_windows(session, ctx, root, stage), emit)
            if stage.cluster is not None:
                scored = cluster_windows(session, ctx, stage, root / "check")
            else:
                scored = fitted_windows(session, ctx)
            windows_record = [window_record(part.fit, part.pairs) for part in scored.parts]
            record = {**scored.record, "windows": windows_record}
            # The windows read each row's codes and out-of-fold score only, and the codes and
            # scores go before the windows are evaluated from their files.
            codes = (scored.proteins, scored.terms, scored.parts)
            pieces = restored_windows(ctx, codes, scored.out_of_fold, root)
            del scored, codes
            block = declared_thresholds(pieces, ctx.codes, root / "grids")
            artifact = artifact_of(pieces, ctx.codes, instance.folds)
        written = stage.document(session, document(ctx, block, record), artifact, emit)
        registered = records.register_fit(session, store, KIND, written, artifact)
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


__all__ = [
    "KIND",
    "ROW_BYTES",
    "SUB_SOURCE_BYTES",
    "BatchRows",
    "FitCalibratedMaximumOperation",
    "MaximumRows",
    "cluster_windows",
    "export_windows",
    "fitted_windows",
    "kept_rows",
    "labels_by_kind",
    "maximum_rows",
    "stage_options",
    "sub_source_columns",
    "sub_sources",
    "window_in_batches",
    "window_part",
]
