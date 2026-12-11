"""Fit the stratum mixture on the fitting windows: weights per stratum over calibrated members.

The members are read through their out-of-fold artifacts: each member names the
calibration whose artifact holds its calibrated, restored probabilities on the fitting
windows (``out_of_fold_weights_id``) and its label there (``label_in_weights``), fitted
on the same windows under the same fold assignment; a member without a calibration of
its own is given a regime calibration with the cell as its only key before the fit, so
every member is read as a probability. On every fitting window's benchmark pairs the
members' rows are put side by side (0 where a member wrote none), each row keyed by its
stratum at t0 (:mod:`protea.core.stratum_mixture.table`): its t0 category and aspect,
then the identity band of its protein's closest truth member and its length band, both
read from the window's placement, the placement every reading is stratified on.

The weights (:mod:`protea.core.stratum_mixture.fit`) are fitted out of fold on the
fitting windows pooled, nested in the shared folds: on the simplex per stratum, by the
information-accretion weighted cross-entropy of the mixed score (the accretion of each
row's term on its window), pulled toward the parent stratum's with a strength chosen in
inner folds, a child stratum kept only when it lowers the inner-fold loss against
inheriting its parent's. Each row's out-of-fold mixed score is restored under its
window's ancestry, kept as the out-of-fold artifact (its one source labelled by the
weights kind, never by the fit's name) and pooled per cell into the declared threshold.

The weights (kind ``stratum_mixture_weights``) carry the members by weights and label,
the table (every stratum's key, level, decision, weights at nine decimals, fitting rows,
information-accretion mass and pooled inner-loss gain, with the strength chosen) and
its sha256 over canonical bytes, the nested record, the declared block and the records
of every fitting window; the table is also written as parquet beside them. The method
they make is ``stratum-mixture-<digest>``, of the embedding-reranker family, explaining
each row it writes, pinned to the weights and to every member's calibration it read.

Fits the stratum mixture on the fitting windows and registers ``stratum_mixture_weights``.
A job on ``protea.training``, of the embedding-reranker family. Payload fields: ``name``,
``fitting_windows``, ``members`` (each a ``label``, an ``out_of_fold_weights_id`` and a
``label_in_weights``), ``weighting`` (``simplex``, or ``one_member_per_stratum`` for the
selector, a diagnostic read on the fitting windows only), ``folds`` and
``information_accretion_set_ids``, and those of a fit through a cluster stage, as
``fit_regime_calibration`` takes them: ``export_inputs`` (one file per fitting window, the
leaf paths in the manifest), ``fit_dir`` with ``record_sha256``, and ``reproduces_weights_id``.
"""

from __future__ import annotations

import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import refuse_other_assignment
from protea.core.calibration_files.fits import (
    MixtureSample,
    mixture_fit,
    mixture_held,
    mixture_sample,
)
from protea.core.calibration_files.inputs import mixture_table
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.fit_files import FilesRefused, plain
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
from protea.core.operations._calibration_payload import FitStratumMixturePayload, MixtureMember
from protea.core.operations._calibration_stage import (
    InputsExport,
    ScoredWindows,
    Stage,
    refuse_other_rows,
    row_folds,
    stage_cuts,
)
from protea.core.operations._maximum_rows import CodedSideBySide, coded_side_by_side
from protea.core.operations._method_node import scratch_root
from protea.core.operations.fit_regime_calibration import (
    LOWER_KINDS,
    LowerLevel,
    artifact_of,
    declared_thresholds,
)
from protea.core.strata import homology_band_for, length_band_for
from protea.core.stratum_mixture import (
    LEVELS,
    RULE_VERSION,
    MixtureFit,
    MixtureInputs,
    MixtureUnfittable,
    fit_mixture,
)
from protea.core.stratum_mixture.table import IDENTITY_BANDS, LENGTH_BANDS, MixtureTable
from protea.core.stratum_mixture.table import Path as LeafPath
from protea.core.utils import contract_payload
from protea.core.window_placement import WindowNotPlacedError, placement_of_window
from protea.infrastructure.orm.models.method.method import Method, MethodPin

#: The weights kind this operation registers.
KIND = "stratum_mixture_weights"


def refuse_member(
    lower: records.Registered, member: MixtureMember, windows: list[str], instance: Instance
) -> None:
    """A member's calibration is read only on its own fitting windows, folds and label."""
    document = lower.document
    what = f"the out-of-fold artifact of weights {lower.weights.id}"
    refuse_other_assignment(document.get("fold_assignment") or {}, instance.folds, what=what)
    if sorted(document.get("fitting_windows") or []) != sorted(windows):
        raise CalibrationRefused(
            f"{what} was fitted on windows {document.get('fitting_windows')}, and this fit reads "
            f"{windows}; a member is read on the mixture's own fitting windows only"
        )
    labels = records.document_labels(document)
    if member.label_in_weights not in labels:
        raise CalibrationRefused(
            f"{what} holds no source {member.label_in_weights!r}; it holds {labels}"
        )


def member_levels(
    session: Session, store: Any, p: FitStratumMixturePayload, instance: Instance
) -> dict[str, LowerLevel]:
    """Each member's calibration, checked against this fit, and its out-of-fold artifact."""
    found: dict[str, LowerLevel] = {}
    for member in p.members:
        lower = records.read_fit(session, store, member.out_of_fold_weights_id, LOWER_KINDS)
        refuse_member(lower, member, p.fitting_windows, instance)
        artifact = records.out_of_fold_artifact(store, lower)
        artifact.refuse_unless_held(member.label_in_weights)
        found[member.label] = LowerLevel(lower, artifact)
    return found


def member_method(session: Session, registered: records.Registered) -> str | None:
    """The first method that applies a member's calibration: it pins the weights in its role."""
    role = records.method_name_of_kind(str(registered.weights.kind))
    found = session.execute(
        select(Method.id)
        .join(MethodPin, MethodPin.method_id == Method.id)
        .where(MethodPin.sha256 == registered.weights.sha256, MethodPin.role == role)
        .order_by(Method.created_at, Method.id)
        .limit(1)
    ).scalar_one_or_none()
    return None if found is None else str(found)


def information_accretion(path: str | None) -> dict[str, float]:
    """A window's information accretion by term, as the evaluator parses its file."""
    if path is None:
        raise CalibrationRefused("a fitting window is read with its information accretion")
    out: dict[str, float] = {}
    with open(path) as handle:
        for line in handle:
            parts = line.split()
            if len(parts) == 2:
                out[parts[0]] = float(parts[1])
    return out


@dataclass(frozen=True)
class MixtureContext:
    """What every step of one mixture fit reads, and what it records of each accretion set."""

    p: FitStratumMixturePayload
    fits: list[FitWindow]
    instance: Instance
    members: dict[str, LowerLevel]
    store: Any
    information_accretion_sets: dict[str, dict[str, Any]]
    codes: FitCodes

    @property
    def labels(self) -> list[str]:
        """The members' labels in the table's column order."""
        return sorted(self.members)


def member_columns(
    ctx: MixtureContext, label: str, window: str
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """One member's out-of-fold rows on one window: protein and term codes, probabilities."""
    inner = next(m for m in ctx.p.members if m.label == label).label_in_weights
    mine = ctx.members[label].artifact.rows(inner, window)
    return (
        ctx.codes.proteins.codes(mine["accession"]),
        ctx.codes.terms.codes(mine["term"]),
        np.asarray(mine["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
    )


@dataclass(frozen=True)
class WindowPart:
    """One fitting window's span of the stacked rows, and the benchmark pairs its rows cover."""

    fit: FitWindow
    start: int
    stop: int
    pairs: set[tuple[str, str]]


@dataclass(frozen=True)
class MixtureRows:
    """Every fitting window's rows inside its benchmark pairs, stacked in window order."""

    inputs: MixtureInputs
    proteins: np.ndarray
    terms: np.ndarray
    parts: list[WindowPart]


class _Paths:
    """The leaf paths seen so far, numbered in order of first appearance."""

    def __init__(self) -> None:
        self.paths: list[LeafPath] = []
        self.index: dict[LeafPath, int] = {}

    def code(self, path: LeafPath) -> int:
        found = self.index.get(path)
        if found is None:
            found = self.index[path] = len(self.paths)
            self.paths.append(path)
        return found


def window_paths(
    session: Session, ctx: MixtureContext, fit: FitWindow, kept: CodedSideBySide, paths: _Paths
) -> np.ndarray:
    """Each row's leaf path on its window: the cell, then its protein's bands in the placement."""
    window = str(fit.window.id)
    try:
        placement = placement_of_window(session, window)
    except WindowNotPlacedError as exc:
        raise CalibrationRefused(str(exc)) from exc
    distinct, at = np.unique(kept.proteins, return_inverse=True)
    bands = np.zeros((distinct.size, 2), dtype=np.int64)
    for i, code in enumerate(distinct.tolist()):
        accession = ctx.codes.proteins.values[int(code)]
        placed = placement.get(accession)
        if placed is None:
            raise CalibrationRefused(
                f"target {accession} of window {window} has no placement, so its stratum has no "
                "identity or length band; the mixture reads the bands the readings are cut by"
            )
        bands[i, 0] = IDENTITY_BANDS.index(homology_band_for(placed.identity).value)
        bands[i, 1] = LENGTH_BANDS.index(length_band_for(placed.residues).value)
    at = np.asarray(at).reshape(-1)
    cells, cell_at = np.unique(kept.rows.cells.astype(str), return_inverse=True)
    composite = (
        (np.asarray(cell_at).reshape(-1).astype(np.int64) << 16)
        | (bands[at, 0] << 8)
        | bands[at, 1]
    )
    values, inverse = np.unique(composite, return_inverse=True)
    codes = np.empty(values.size, dtype=np.int64)
    for i, value in enumerate(values.tolist()):
        category, aspect = str(cells[value >> 16]).split(":")
        codes[i] = paths.code(
            (category, aspect, IDENTITY_BANDS[(value >> 8) & 0xFF], LENGTH_BANDS[value & 0xFF])
        )
    return codes[np.asarray(inverse).reshape(-1)]


@dataclass(frozen=True)
class MixtureWindow:
    """One fitting window's rows inside its benchmark pairs, as the mixture reads them: the
    members' probabilities, each row's protein and term codes, leaf path, label, fitting
    flag and information accretion."""

    probabilities: np.ndarray
    proteins: np.ndarray
    terms: np.ndarray
    path: np.ndarray
    label: np.ndarray
    fitting: np.ndarray
    mass: np.ndarray


def window_part(
    session: Session, ctx: MixtureContext, fit: FitWindow, start: int, paths: _Paths
) -> tuple[MixtureWindow, WindowPart]:
    """One fitting window's rows with their targets and keys, and its span of the stacked
    rows, from ``start``; its rows' leaf paths are numbered in ``paths``, across windows."""
    codes = ctx.codes
    labels = ctx.labels
    words = (codes.proteins.values, codes.terms.values)
    window = str(fit.window.id)
    columns = {label: member_columns(ctx, label, window) for label in labels}
    rows = coded_side_by_side(fit.side, columns, labels, words)
    del columns
    label, fits, inside = row_targets(
        WindowLookups(fit, codes, codes.categories), rows.proteins, rows.terms
    )
    keep = np.flatnonzero(inside)
    kept = rows.subset(keep)
    del rows
    accretion = information_accretion(fit.inputs.ia_path)
    distinct_terms, term_at = np.unique(kept.terms, return_inverse=True)
    term_mass = np.array(
        [accretion.get(words[1][int(t)], 0.0) for t in distinct_terms.tolist()],
        dtype=np.float64,
    )
    found = MixtureWindow(
        probabilities=kept.rows.matrix.scores,
        proteins=kept.proteins.astype(np.int64),
        terms=kept.terms.astype(np.int64),
        path=window_paths(session, ctx, fit, kept, paths),
        label=label[keep],
        fitting=fits[keep],
        mass=term_mass[np.asarray(term_at).reshape(-1)] if keep.size else np.zeros(0),
    )
    covered = np.unique((kept.proteins.astype(np.int64) << 2) | kept.aspects.astype(np.int64))
    pairs = {(codes.proteins.values[int(c >> 2)], ASPECT_CODES[int(c & 3)]) for c in covered}
    return found, WindowPart(fit, start, start + int(keep.size), pairs)


def mixture_rows(session: Session, ctx: MixtureContext) -> MixtureRows:
    """Each fitting window's rows inside its benchmark pairs with their targets and keys, stacked."""
    paths = _Paths()
    found: list[MixtureWindow] = []
    parts: list[WindowPart] = []
    start = 0
    for fit in ctx.fits:
        window, part = window_part(session, ctx, fit, start, paths)
        found.append(window)
        parts.append(part)
        start = part.stop
    proteins = np.concatenate([w.proteins for w in found])
    fold_of = ctx.instance.folds.folds_of(ctx.codes.proteins.values)
    inputs = MixtureInputs(
        members=tuple(ctx.labels),
        probabilities=np.vstack([w.probabilities for w in found]),
        paths=list(paths.paths),
        path_of_row=np.concatenate([w.path for w in found]),
        labels=np.concatenate([w.label for w in found]),
        fitting=np.concatenate([w.fitting for w in found]),
        mass=np.concatenate([w.mass for w in found]),
        folds=fold_of[proteins],
    )
    return MixtureRows(inputs, proteins, np.concatenate([w.terms for w in found]), parts)


def stage_options(p: FitStratumMixturePayload) -> dict[str, Any]:
    """What a cluster stage's fit reads of the payload besides the rows: the folds' count,
    the weighting and the members' labels in the rows' column order."""
    return {
        "count": p.folds.count,
        "weighting": p.weighting,
        "members": sorted(m.label for m in p.members),
    }


def window_table(ctx: MixtureContext, window: MixtureWindow) -> pa.Table:
    """A window's rows as an export's file holds them."""
    folds = row_folds(ctx.instance, ctx.codes.proteins.values, window.proteins)
    return mixture_table(
        window.probabilities, window.path, (window.label, folds, window.fitting), window.mass
    )


def export_windows(
    session: Session, ctx: MixtureContext, root: Path, stage: Stage
) -> dict[str, Any]:
    """Every fitting window's rows written as a cluster stage's export, one window at a time,
    and the leaf paths their rows name; the job's result."""
    export = InputsExport(root / "export")
    paths = _Paths()
    start = 0
    for index, fit in enumerate(ctx.fits):
        window, part = window_part(session, ctx, fit, start, paths)
        export.add(
            window_table(ctx, window), f"window-{index}.parquet", {"window": str(fit.window.id)}
        )
        start = part.stop
        del window
    leaves = {"paths": [list(path) for path in paths.paths]}
    return export.finish(ctx.store, ctx.p, stage.expected, ctx.instance, leaves)


def fitted_windows(session: Session, ctx: MixtureContext) -> ScoredWindows:
    """The mixture fitted here on every window's rows, and what the windows are restored from:
    the rows go on return, once the fit, its record and its table are made."""
    rows = mixture_rows(session, ctx)
    fitted, scores = fit_table(ctx, rows)
    return ScoredWindows(
        rows.proteins, rows.terms, rows.parts, scores, fitted.record(), fitted.table()
    )


def cluster_windows(
    session: Session, ctx: MixtureContext, stage: Stage, scratch: Path
) -> ScoredWindows:
    """The cluster stage's fit, held to the windows' rows as the platform reads them now, one
    window at a time; what the read checked goes to the stage.

    Refused unless every window's file is these rows (written again, it hashes as the
    export's) and the export's leaf paths are theirs, the table's root counts their fitting
    rows, each fold's weights give the stored scores of the first rows of every outer fold,
    and the fit scored every row.
    """
    fit = stage.cluster
    if fit is None:
        raise CalibrationRefused("no cluster fit was read")
    try:
        read = mixture_fit(fit)
    except FilesRefused as refused:
        raise CalibrationRefused(str(refused)) from refused
    paths = _Paths()
    proteins: list[np.ndarray] = []
    terms: list[np.ndarray] = []
    parts: list[WindowPart] = []
    samples: list[MixtureSample] = []
    fitting_rows, start = 0, 0
    try:
        for index, window_fit in enumerate(ctx.fits):
            window, part = window_part(session, ctx, window_fit, start, paths)
            table = window_table(ctx, window)
            refuse_other_rows(fit, index, table, scratch)
            folds = np.asarray(table.column("fold").to_numpy(), dtype=np.int64)
            samples.append(
                mixture_sample(start, folds, window.probabilities, window.path, ctx.p.folds.count)
            )
            fitting_rows += int(np.count_nonzero(window.fitting))
            proteins.append(window.proteins)
            terms.append(window.terms)
            parts.append(part)
            start = part.stop
            del window, table, folds
        if plain(fit.manifest.get("paths")) != [list(path) for path in paths.paths]:
            raise FilesRefused("its export names other leaf paths than the windows' rows have")
        reproduced, gap = mixture_held(read, paths.paths, samples, fitting_rows)
    except FilesRefused as refused:
        raise CalibrationRefused(f"the cluster fit in {fit.folder}: {refused}") from refused
    if read.out_of_fold.shape[0] != start:
        raise CalibrationRefused(
            f"the cluster fit in {fit.folder} scored {read.out_of_fold.shape[0]} rows, and the "
            f"windows hold {start}"
        )
    stage.checked.update(reproduced_rows=reproduced, largest_gap=gap)
    out_of_fold = np.asarray(read.out_of_fold, dtype=np.float64)
    return ScoredWindows(
        np.concatenate(proteins), np.concatenate(terms), parts, out_of_fold, read.record, read.table
    )


def fit_table(ctx: MixtureContext, stacked: MixtureRows) -> tuple[MixtureFit, np.ndarray]:
    """The mixture fitted out of fold on the stacked rows, and each row's out-of-fold score."""
    inputs = stacked.inputs
    try:
        fitted = fit_mixture(inputs, count=ctx.p.folds.count, weighting=ctx.p.weighting)
    except MixtureUnfittable as exc:
        raise CalibrationRefused(str(exc)) from exc
    return fitted, fitted.out_of_fold(inputs.path_of_row, inputs.folds, inputs.probabilities)


def restored_windows(
    ctx: MixtureContext,
    scored: tuple[np.ndarray, np.ndarray, Sequence[WindowPart]],
    scores: np.ndarray,
    workdir: Path,
) -> list[SpilledPiece]:
    """One window at a time, its rows' out-of-fold mixed scores restored and written to a file.

    ``scored`` is each stacked row's protein and term codes and each window's span. A
    window's restored scores are written as a piece of the out-of-fold artifact to
    ``workdir / "out_of_fold"``, as the calibrations keep theirs; nothing returned holds
    the rows.
    """
    proteins, terms, parts = scored
    pieces: list[SpilledPiece] = []
    for part in parts:
        window = slice(part.start, part.stop)
        piece = restored_piece(
            part.fit,
            KIND,
            ctx.codes,
            (proteins[window], terms[window], scores[window]),
        )
        pieces.append(piece.spill(workdir / "out_of_fold" / str(part.fit.window.id)))
        del piece
    return pieces


def table_header(ctx: MixtureContext, methods: dict[str, str | None]) -> dict[str, Any]:
    """What the table's parquet rendering says it was fitted on."""
    return {
        "rule_version": RULE_VERSION,
        "levels": list(LEVELS),
        "weighting": ctx.p.weighting,
        "members": {
            m.label: {
                "out_of_fold_weights_id": m.out_of_fold_weights_id,
                "label_in_weights": m.label_in_weights,
                "weights_sha256": ctx.members[m.label].registered.weights.sha256,
                "method_id": methods[m.label],
            }
            for m in ctx.p.members
        },
        "fold_assignment_digest": ctx.instance.folds.digest,
        "fitting_windows": sorted(ctx.p.fitting_windows),
        "code_revision": code_revision(),
    }


def table_key(sha256: str) -> str:
    """Where a table's parquet rendering is stored: under the weights kind, by its sha256."""
    return f"model-weights/{KIND}/table-{sha256}.parquet"


def document(
    ctx: MixtureContext, table: MixtureTable, block: dict[str, Any], record: dict[str, Any]
) -> dict[str, Any]:
    """The weights document of a mixture fit, whose weights are ``table``."""
    p, instance = ctx.p, ctx.instance
    members = {
        m.label: {
            "out_of_fold_weights_id": m.out_of_fold_weights_id,
            "label_in_weights": m.label_in_weights,
        }
        for m in p.members
    }
    return {
        "version": "1",
        "kind": KIND,
        "name": p.name,
        "th_step": records.TH_STEP,
        "description": (
            f"Stratum mixture {p.name}: {p.weighting} weights per stratum over {len(p.members)} "
            f"calibrated members, fitted out of fold on {len(ctx.fits)} fitting window(s) under "
            f"fold assignment {instance.folds.digest[:12]}; {int(table.nodes[0].rows):,} fitting "
            "rows; a threshold per cell."
        ),
        "recipe": {
            "combination": (
                "stratum mixture: weights per stratum over calibrated members, pulled toward the "
                "parent stratum's and kept by inner folds"
            ),
            "objective": "information-accretion weighted cross-entropy",
            "weighting": p.weighting,
            "levels": list(LEVELS),
            "rule_version": RULE_VERSION,
            "folds": {
                "count": p.folds.count,
                "seed": p.folds.seed,
                "digest": instance.folds.digest,
            },
            "fitting_windows": sorted(p.fitting_windows),
            "members": members,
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
        "table": table.document(),
        "table_sha256": table.sha256,
        "table_artifact": {"uri": table_key(table.sha256)},
        "record": record,
    }


def put_table(
    store: Any, ctx: MixtureContext, table: MixtureTable, methods: dict[str, str | None]
) -> None:
    """The table's parquet rendering, written once under its sha256: a rebuild keeps the first."""
    key = table_key(table.sha256)
    if store.exists(key):
        return
    store.put(key, table.parquet(table_header(ctx, methods), methods))


class FitStratumMixtureOperation:
    """Fit the stratum mixture over calibrated members on the fitting windows."""

    name = "fit_stratum_mixture"
    description = (
        "Fit the stratum mixture on the fitting windows: weights per stratum at t0 (t0 category "
        "and aspect, identity band, length band) over the members' out-of-fold calibrated "
        "probabilities, pulled toward the parent stratum's and kept by inner folds; declares its "
        "threshold per cell and registers stratum_mixture_weights with the out-of-fold artifact."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return (
            f"{payload.get('name', '?')}: {payload.get('weighting', 'simplex')} over "
            f"{len(payload.get('members') or [])} member(s)"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = FitStratumMixturePayload.model_validate(contract_payload(payload))
        windows = fitting_windows(session, p.fitting_windows)
        cuts = stage_cuts(session, p, windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        members = member_levels(session, store, p, instance)
        stage = Stage(self.name, KIND, p).holding(cuts, instance, stage_options)
        with tempfile.TemporaryDirectory(
            prefix="protea_stratum_mixture_", dir=scratch_root()
        ) as tmp:
            root = Path(tmp)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            ctx = MixtureContext(p, fits, instance, members, store, accretion, FitCodes())
            if p.export_inputs:
                return stage.exported(export_windows(session, ctx, root, stage), emit)
            if stage.cluster is not None:
                scored = cluster_windows(session, ctx, stage, root / "check")
            else:
                scored = fitted_windows(session, ctx)
            windows_record = [window_record(part.fit, part.pairs) for part in scored.parts]
            table, record = scored.table, {**scored.record, "windows": windows_record}
            # The windows read each row's codes and out-of-fold score only: they go once they
            # are restored, and the scores are evaluated and written from their files.
            codes = (scored.proteins, scored.terms, scored.parts)
            pieces = restored_windows(ctx, codes, scored.out_of_fold, root)
            del scored, codes
            block = declared_thresholds(pieces, ctx.codes, root / "grids")
            artifact = artifact_of(pieces, ctx.codes, instance.folds)
        written = stage.document(session, document(ctx, table, block, record), artifact, emit)
        registered = records.register_fit(session, store, KIND, written, artifact)
        methods = {
            label: member_method(session, level.registered) for label, level in members.items()
        }
        put_table(store, ctx, table, methods)
        method = records.fitted_method(session, registered)
        table = registered.document["table"]
        children = [node for node in table["nodes"] if node["level"] > 0]
        result = {
            "weights_id": str(registered.weights.id),
            "sha256": registered.weights.sha256,
            "method_id": str(method.id),
            "method": method.short_name,
            "weighting": p.weighting,
            "table_sha256": registered.document["table_sha256"],
            "strength": table["strength"],
            "strata": len(children),
            "kept_strata": sum(1 for node in children if node["kept"]),
            "declared_thresholds": {c: v["tau"] for c, v in block["declared_thresholds"].items()},
        }
        emit("fit_stratum_mixture.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "KIND",
    "FitStratumMixtureOperation",
    "MixtureRows",
    "MixtureWindow",
    "cluster_windows",
    "export_windows",
    "fitted_windows",
    "information_accretion",
    "member_levels",
    "member_method",
    "mixture_rows",
    "refuse_member",
    "stage_options",
    "table_key",
    "window_part",
    "window_table",
]
