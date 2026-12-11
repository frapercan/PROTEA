"""The window an evidence-token export reads: its candidates, their scores and the trees' columns.

The rows are the trees' (rung 11a), read by the trees' own functions
(:mod:`protea.core.operations._reranker_source_rows`), so that the tokens are aligned with
the trees' export row for row:

- **on a fitting window** (``mode`` ``fit``), the trees' export named by its job and its
  manifest's sha256 is rebuilt as it ran: its stack, its windows, its instance, and the
  window's candidates from each sub-source's out-of-fold rows inside the benchmark pairs, in
  the canonical order. The export's own file of the window is read back and must hold the
  same rows; its record-derived columns are the reference the recomputation is held to.
- **on the read window** (``mode`` ``apply``), the candidates are the union of the stack's
  calibrated sets on the window's declared targets, in every aspect, each set checked as the
  trees' apply checks its inputs (applied from the calibration the export read for its
  label) and its raw set the one it calibrated. Nothing reads the window's truth; the
  reference is the trees' columns, computed by the trees' function on the same rows.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_verified_to_file
from protea.core.contracts.operation import EmitFn
from protea.core.evidence_tokens.recompute import RECORD_DERIVED_COLUMNS
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import input_row
from protea.core.operations._calibration_fit import (
    ASPECT_CODES,
    FitCodes,
    WindowLookups,
    row_targets,
)
from protea.core.operations._calibration_frame import (
    CalibrationRefused,
    FitWindow,
    WindowSide,
    _end_release,
    apply_side,
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._calibration_provenance import refuse_unless_applied_from
from protea.core.operations._calibration_rows import AttributeReader
from protea.core.operations._evidence_token_reads import trees_export_payload
from protea.core.operations._maximum_rows import CodedSideBySide, coded_side_by_side
from protea.core.operations._reranker_source_rows import (
    RawFrame,
    RawInput,
    aspect_rows,
    benchmark_rows,
    calibrated_columns,
    candidate_features,
    canonical_order,
    raw_input,
    stack_sub_sources,
)
from protea.core.operations.export_reranker_dataset_from_sources import (
    MANIFEST as TREES_MANIFEST,
)
from protea.core.operations.export_reranker_dataset_from_sources import (
    ExportRerankerDatasetPayload,
    dataset_key_for,
)
from protea.core.operations.fit_calibrated_maximum import MaximumContext, sub_sources, window_rows
from protea.core.operations.fit_regime_calibration import LowerLevel
from protea.core.operations.fit_reranker_over_sources import read_manifest
from protea.core.reranker_sources.encoding import as_floats
from protea.core.reranker_sources.features import SubSource
from protea.core.row_alignment import lookup_by
from protea.core.utils import contract_payload


@dataclass(frozen=True)
class TreesExport:
    """The trees' export the tokens follow: its payload, its manifest and where it lives."""

    payload: ExportRerankerDatasetPayload
    manifest: dict[str, Any]
    prefix: str
    job_id: str

    @property
    def stack(self) -> tuple[SubSource, ...]:
        return stack_sub_sources(self.payload.sub_sources, self.payload.feature_sources)

    def kinds(self) -> dict[str, str]:
        """Each sub-source's kind, by label."""
        return {s.label: s.kind for s in self.payload.sub_sources}


@dataclass(frozen=True)
class TokenWindow:
    """One window as the export reads it.

    ``rows`` are the candidates in the canonical order, ``codes`` the vocabularies their
    codes index, ``raw_inputs`` each sub-source's raw input on the window, ``reference``
    the trees' record-derived columns on the rows (floats, a categorical as its code) and
    ``fit`` the fitting window's staged truth (None on the read window).
    """

    side: WindowSide
    codes: FitCodes
    frame: RawFrame
    export: TreesExport
    rows: CodedSideBySide
    raw_inputs: dict[str, RawInput]
    reference: dict[str, np.ndarray]
    fit: FitWindow | None = None

    @property
    def accessions(self) -> np.ndarray:
        return np.asarray(self.codes.proteins.values, dtype=object)[self.rows.proteins]

    @property
    def go_ids(self) -> np.ndarray:
        return np.asarray(self.codes.terms.values, dtype=object)[self.rows.terms]

    @property
    def aspects(self) -> np.ndarray:
        return np.array([ASPECT_CODES[int(a)] for a in self.rows.aspects], dtype=object)


def trees_export(session: Session, job_id: str, manifest_sha256: str) -> TreesExport:
    """The trees' export a job wrote, its manifest verified against ``manifest_sha256``."""
    payload = ExportRerankerDatasetPayload.model_validate(
        contract_payload(trees_export_payload(session, job_id))
    )
    windows = fitting_windows(session, payload.fitting_windows)
    release = _end_release(session, windows[-1])
    prefix = dataset_key_for(release, manifest_sha256, "").rstrip("/")
    store = records.calibration_store()
    if not store.exists(f"{prefix}/{TREES_MANIFEST}"):
        raise CalibrationRefused(
            f"the store holds no trees' export at {prefix}: {manifest_sha256} names no "
            f"manifest of job {job_id}'s export"
        )
    return TreesExport(payload, read_manifest(store, prefix), prefix, str(job_id))


def _reference_file(store: Any, export: TreesExport, window: str, workdir: Path) -> Any:
    """The export's file of ``window``: its keys and the trees' record-derived columns."""
    name = f"window-{window}.parquet"
    entry = export.manifest["files"].get(name)
    if entry is None:
        raise CalibrationRefused(f"the trees' export {export.prefix} holds no file of {window}")
    path = fetch_verified_to_file(
        store, f"{export.prefix}/{name}", entry["sha256"], workdir / name, f"the export's {name}"
    )
    columns = ["accession", "aspect", "go_id", *RECORD_DERIVED_COLUMNS]
    return pq.read_table(path, columns=columns)


def _same_rows(window: TokenWindow, table: Any) -> None:
    """Refuse when the export's file and the rows read here are not the same rows, in order."""
    for column, mine in (
        ("accession", window.accessions),
        ("aspect", window.aspects),
        ("go_id", window.go_ids),
    ):
        theirs = np.asarray(table[column].to_numpy(zero_copy_only=False), dtype=object)
        if theirs.shape != mine.shape or not (theirs == mine).all():
            raise CalibrationRefused(
                f"the trees' export holds other rows on window {window.side.window.id} than "
                f"this revision reads ({theirs.size} against {mine.size}, column {column}); "
                "the tokens follow the export's rows"
            )


def fit_token_window(
    session: Session, export: TreesExport, window_id: str, workdir: Path, emit: EmitFn
) -> TokenWindow:
    """A fitting window of the trees' export, read as the export read it."""
    p = export.payload
    if window_id not in p.fitting_windows:
        raise CalibrationRefused(
            f"window {window_id} is not one of the trees' export's fitting windows "
            f"{sorted(p.fitting_windows)}; the read window is exported in mode apply"
        )
    windows = fitting_windows(session, p.fitting_windows)
    accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
    store = records.calibration_store()
    instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
    stack_payload = p.stack()
    subs = sub_sources(session, store, stack_payload, instance)
    fits = [
        fit_window(session, w, workdir / str(w.id), accretion[str(w.id)]["id"], emit)
        for w in windows
    ]
    codes = FitCodes()
    ctx = MaximumContext(stack_payload, fits, instance, subs, store, accretion, codes)
    fit = next(f for f in fits if str(f.window.id) == window_id)
    found = window_rows(session, ctx, fit)
    lookups = WindowLookups(fit, codes, codes.categories)
    _, _, inside = row_targets(lookups, found.proteins, found.terms)
    kept = found.subset(np.flatnonzero(inside))
    rows = kept.subset(canonical_order(codes, kept))
    lowers: dict[str, LowerLevel] = {}
    raw_inputs = {
        s.label: raw_input(session, ctx, s.label, window_id, lowers) for s in p.sub_sources
    }
    reader = AttributeReader(session, fit.side, "global", store)
    frame = RawFrame(codes, fit.side, reader, benchmark_rows(lookups))
    table = _reference_file(store, export, window_id, workdir)
    window = TokenWindow(fit.side, codes, frame, export, rows, raw_inputs, {}, fit)
    _same_rows(window, table)
    reference = {
        c: np.asarray(table[c].to_numpy(zero_copy_only=False), np.float64)
        for c in RECORD_DERIVED_COLUMNS
    }
    return TokenWindow(fit.side, codes, frame, export, rows, raw_inputs, reference, fit)


def _applied_inputs(
    session: Session, export: TreesExport, side: WindowSide, inputs: dict[str, str]
) -> dict[str, tuple[str, RawInput]]:
    """Each calibrated set and its raw set, refused unless the export's stack reads it so."""
    entries = lookup_by(
        export.manifest["stack"], lambda e: e["label"], context="the trees' export's stack"
    )
    if sorted(inputs) != sorted(entries):
        raise CalibrationRefused(
            f"the trees' export reads sub-sources {sorted(entries)} and the rows name "
            f"{sorted(inputs)}"
        )
    found: dict[str, tuple[str, RawInput]] = {}
    for label, set_id in sorted(inputs.items()):
        row = input_row(session, side, set_id)
        entry = entries[label]
        refuse_unless_applied_from(
            session,
            row,
            entry["out_of_fold_weights_id"],
            entry["label_in_weights"],
            what=f"input {label!r}",
        )
        raw = (row.get("meta") or {}).get("input_sets") or {}
        if len(raw) != 1:
            raise CalibrationRefused(
                f"input {label!r} ({set_id}) records {len(raw)} input sets; its raw scores and "
                "records are read from the one raw set it calibrated"
            )
        found[label] = (set_id, RawInput(entry["kind"], str(next(iter(raw.values())))))
    return found


def apply_token_window(
    session: Session, export: TreesExport, window_id: str, inputs: dict[str, str], workdir: Path
) -> TokenWindow:
    """The read window's candidates from the stack's calibrated sets, reading no truth."""
    side, _ = apply_side(session, window_id, workdir)
    store = records.calibration_store()
    found = _applied_inputs(session, export, side, inputs)
    codes = FitCodes()
    labels = sorted(found)
    columns = {
        label: calibrated_columns(session, codes, side, found[label][0])[0] for label in labels
    }
    words = (codes.proteins.values, codes.terms.values)
    every = coded_side_by_side(side, columns, labels, words)
    del columns
    rows = every.subset(canonical_order(codes, every))
    reader = AttributeReader(session, side, "global", store)
    frame = RawFrame(codes, side, reader, aspect_rows(codes, side))
    raw_inputs = {label: found[label][1] for label in labels}
    trees = as_floats(candidate_features(session, frame, export.stack, raw_inputs, rows, {}))
    reference = {c: trees[c] for c in RECORD_DERIVED_COLUMNS}
    del trees
    return TokenWindow(side, codes, frame, export, rows, raw_inputs, reference)


__all__ = [
    "TokenWindow",
    "TreesExport",
    "apply_token_window",
    "fit_token_window",
    "trees_export",
]
