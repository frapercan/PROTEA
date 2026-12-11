"""Fit the stratum mixture on the fitting windows: weights per stratum over calibrated members.

The members are read through their out-of-fold artifacts: each member names the fit
whose artifact holds its out-of-fold scores on the fitting windows
(``out_of_fold_weights_id``) and its label there (``label_in_weights``), fitted on the
same windows under the same fold assignment: a regime calibration, the calibrated
maximum, the own-annotation ranker or the trees over the sources (:data:`MEMBER_KINDS`).
A calibration's, the maximum's and the trees' artifacts hold probabilities restored
under each window's ancestry; the ranker's holds its fold models' restored scores. The
fit reads whatever scores an artifact holds: the recipe gives a member without a
calibration of its own a regime calibration with the cell as its only key before the
fit, so every member is read as a probability. On every
fitting window's benchmark pairs the members' rows are put side by side (0 where a
member wrote none), each row keyed by its stratum at t0
(:mod:`protea.core.stratum_mixture.table`): its t0 category and aspect, then the
identity band of its protein's closest truth member and its length band, both read
from the window's placement, the placement every reading is stratified on.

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
of every fitting window; the table is also written as parquet beside them. The declared
block's cells are the mixture's fitting-window image, on which ``pick_on_fitting_windows``
picks a mixture's members among mixtures that differ in them alone (``mixture_members``).
The method they make is ``stratum-mixture-<digest>``, of the embedding-reranker family,
explaining each row it writes, pinned to the weights and to every member's calibration it
read.

Fits the stratum mixture on the fitting windows and registers ``stratum_mixture_weights``.
A job on ``protea.training``, of the embedding-reranker family. Payload fields: ``name``,
``fitting_windows``, ``members`` (each a ``label``, an ``out_of_fold_weights_id`` and a
``label_in_weights``), ``weighting`` (``simplex``, or ``one_member_per_stratum`` for the
selector, a diagnostic read on the fitting windows only), ``folds`` and
``information_accretion_set_ids``.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import refuse_other_assignment
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult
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
from protea.core.stratum_mixture.table import IDENTITY_BANDS, LENGTH_BANDS
from protea.core.stratum_mixture.table import Path as LeafPath
from protea.core.utils import contract_payload
from protea.core.window_placement import WindowNotPlacedError, placement_of_window
from protea.infrastructure.orm.models.method.method import Method, MethodPin

#: The weights kind this operation registers.
KIND = "stratum_mixture_weights"

#: The kinds a member's weights may be: a lower level's (``LOWER_KINDS``: a regime
#: calibration, the calibrated maximum, the own-annotation ranker) or the trees over the
#: sources' (rung 11a). The trees' out-of-fold artifact holds their scores mapped per cell by
#: maps fitted out of fold and restored under each window's ancestry, under one label, their
#: kind, as the calibrated maximum's holds its own; their document records the fitting
#: windows and the fold assignment a member is checked against. They are a member of the
#: mixture, and not a lower level of a calibration, of a maximum or of another stack.
MEMBER_KINDS: tuple[str, ...] = (*LOWER_KINDS, "reranker_over_sources")


def refuse_member(
    lower: records.Registered, member: MixtureMember, windows: list[str], instance: Instance
) -> None:
    """A member's fit is read only on its own fitting windows, folds and label."""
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
    """Each member's fit, checked against this fit, and its out-of-fold artifact."""
    found: dict[str, LowerLevel] = {}
    for member in p.members:
        lower = records.read_fit(session, store, member.out_of_fold_weights_id, MEMBER_KINDS)
        refuse_member(lower, member, p.fitting_windows, instance)
        artifact = records.out_of_fold_artifact(store, lower)
        artifact.refuse_unless_held(member.label_in_weights)
        found[member.label] = LowerLevel(lower, artifact)
    return found


def member_method(session: Session, registered: records.Registered) -> str | None:
    """The first method that applies a member's fit: it pins the weights in its kind's role."""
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


def mixture_rows(session: Session, ctx: MixtureContext) -> MixtureRows:
    """Each fitting window's rows inside its benchmark pairs with their targets and keys, stacked."""
    codes = ctx.codes
    labels = ctx.labels
    words = (codes.proteins.values, codes.terms.values)
    paths = _Paths()
    found: dict[str, list[np.ndarray]] = {
        k: [] for k in ("probabilities", "proteins", "terms", "path", "label", "fitting", "mass")
    }
    parts: list[WindowPart] = []
    start = 0
    for fit in ctx.fits:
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
        found["probabilities"].append(kept.rows.matrix.scores)
        found["proteins"].append(kept.proteins.astype(np.int64))
        found["terms"].append(kept.terms.astype(np.int64))
        found["path"].append(window_paths(session, ctx, fit, kept, paths))
        found["label"].append(label[keep])
        found["fitting"].append(fits[keep])
        found["mass"].append(
            term_mass[np.asarray(term_at).reshape(-1)] if keep.size else np.zeros(0)
        )
        covered = np.unique((kept.proteins.astype(np.int64) << 2) | kept.aspects.astype(np.int64))
        pairs = {(codes.proteins.values[int(c >> 2)], ASPECT_CODES[int(c & 3)]) for c in covered}
        parts.append(WindowPart(fit, start, start + int(keep.size), pairs))
        start += int(keep.size)
    proteins = np.concatenate(found["proteins"])
    fold_of = ctx.instance.folds.folds_of(codes.proteins.values)
    inputs = MixtureInputs(
        members=tuple(labels),
        probabilities=np.vstack(found["probabilities"]),
        paths=list(paths.paths),
        path_of_row=np.concatenate(found["path"]),
        labels=np.concatenate(found["label"]),
        fitting=np.concatenate(found["fitting"]),
        mass=np.concatenate(found["mass"]),
        folds=fold_of[proteins],
    )
    return MixtureRows(inputs, proteins, np.concatenate(found["terms"]), parts)


def fit_table(ctx: MixtureContext, stacked: MixtureRows) -> tuple[MixtureFit, np.ndarray]:
    """The mixture fitted out of fold on the stacked rows, and each row's out-of-fold score."""
    inputs = stacked.inputs
    try:
        fitted = fit_mixture(inputs, count=ctx.p.folds.count, weighting=ctx.p.weighting)
    except MixtureUnfittable as exc:
        raise CalibrationRefused(str(exc)) from exc
    return fitted, fitted.out_of_fold(inputs.path_of_row, inputs.folds, inputs.probabilities)


def restored_windows(
    ctx: MixtureContext, stacked: MixtureRows, scores: np.ndarray, workdir: Path
) -> list[SpilledPiece]:
    """One window at a time, its rows' out-of-fold mixed scores restored and written to a file.

    A window's restored scores are written as a piece of the out-of-fold artifact to
    ``workdir / "out_of_fold"``, as the calibrations keep theirs; nothing returned holds
    the rows.
    """
    pieces: list[SpilledPiece] = []
    for part in stacked.parts:
        window = slice(part.start, part.stop)
        piece = restored_piece(
            part.fit,
            KIND,
            ctx.codes,
            (stacked.proteins[window], stacked.terms[window], scores[window]),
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
    ctx: MixtureContext, fitted: MixtureFit, block: dict[str, Any], record: dict[str, Any]
) -> dict[str, Any]:
    """The weights document of a mixture fit."""
    p, instance = ctx.p, ctx.instance
    table = fitted.table()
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
    store: Any, ctx: MixtureContext, fitted: MixtureFit, methods: dict[str, str | None]
) -> None:
    """The table's parquet rendering, written once under its sha256: a rebuild keeps the first."""
    table = fitted.table()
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
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        members = member_levels(session, store, p, instance)
        with tempfile.TemporaryDirectory(
            prefix="protea_stratum_mixture_", dir=scratch_root()
        ) as tmp:
            root = Path(tmp)
            fits = [
                fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                for w in windows
            ]
            ctx = MixtureContext(p, fits, instance, members, store, accretion, FitCodes())
            rows = mixture_rows(session, ctx)
            windows_record = [window_record(part.fit, part.pairs) for part in rows.parts]
            fitted, scores = fit_table(ctx, rows)
            # The windows read each row's codes and out-of-fold score only: the rows go once
            # they are restored, and the scores are evaluated and written from their files.
            pieces = restored_windows(ctx, rows, scores, root)
            del rows, scores
            block = declared_thresholds(pieces, ctx.codes, root / "grids")
            artifact = artifact_of(pieces, ctx.codes, instance.folds)
        record = {**fitted.record(), "windows": windows_record}
        registered = records.register_fit(
            session, store, KIND, document(ctx, fitted, block, record), artifact
        )
        methods = {
            label: member_method(session, level.registered) for label, level in members.items()
        }
        put_table(store, ctx, fitted, methods)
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
    "MEMBER_KINDS",
    "FitStratumMixtureOperation",
    "MixtureRows",
    "information_accretion",
    "member_levels",
    "member_method",
    "mixture_rows",
    "refuse_member",
    "table_key",
]
