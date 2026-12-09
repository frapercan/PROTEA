"""Apply the trees over the sources (rung 11a) to a window: one set from the stack's calibrated sets.

The inputs are the stack's sub-sources' calibrated sets on the window, by the fit's labels:
each one applied from the calibration the export read its out-of-fold artifact from (its
method pins those weights) under the label the export read. The window is read through its
declared target set and its t0 side only, never its truth (design 2.6). Its candidates are
the union of the inputs' rows on its targets, in every aspect, and their source columns are
computed by the function the export computes them with
(:func:`~protea.core.operations._reranker_source_rows.candidate_features`): from each
calibrated set, from the raw set it calibrated (the raw score, the homology vote's evidence,
the donors' admission), from the window's placement and from its information-accretion
table, a table of its own graph counted on a corpus dated at or before its start, of the
evidence regime and cohort the fitting windows' tables were. The full model scores the
candidates, each cell's full isotonic map reads a score as a probability, and the scores
are restored under the window's ancestry and written as one compact set named by the fitted
method, recording its inputs, the table and each column's coverage on the window, and
covering every knowledge category one of its inputs covers (``covered_knowledge_categories``,
:mod:`protea.core.declared_coverage`, left out when that is all three).

Applies ``reranker_over_sources`` weights to a window. A job on ``protea.training``, of the
embedding-reranker family. Its inputs are the stack's calibrated sets on the window, each
applied from the calibration the fit's export read for it under the label it read; any
other set, and a set the coverage guarantee wrote, is refused. The same trees on the same
inputs, table and window again hand back the set the running code wrote
(``same_revision``) and apply again under other code (``sets_not_reused``), as
``apply_calibrated_maximum`` does. Payload fields: ``calibration_weights_id``,
``evaluation_set_id``, ``inputs`` and ``fitting_window_check``, as
``apply_calibrated_maximum``'s, and ``information_accretion_set_id``, the window's table.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa
from protea_contracts import compute_feature_schema_sha
from pydantic import field_validator
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.method_write import ReuseDecision, decide_reuse_on_window
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import (
    ApplyContext,
    applied_rows,
    input_row,
    open_apply,
)
from protea.core.operations._calibration_fit import FitCodes
from protea.core.operations._calibration_frame import (
    CalibrationRefused,
    information_accretion_sets,
)
from protea.core.operations._calibration_payload import ApplyPayload, _uuid
from protea.core.operations._calibration_provenance import refuse_unless_applied_from
from protea.core.operations._calibration_rows import AttributeReader, restored_scores
from protea.core.operations._evaluation_artifacts import resolve_ia_file
from protea.core.operations._method_node import scratch_root
from protea.core.operations._reranker_source_rows import (
    AppliedCandidates,
    CalibratedInput,
    RawFrame,
    RawInput,
    applied_candidates,
    aspect_rows,
)
from protea.core.operations.fit_reranker_over_sources import KIND, full_maps
from protea.core.operations.predict_go_terms._ia_feature import load_ia_map
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS, SOURCE_FEATURE_FAMILIES
from protea.core.reranker_sources.encoding import as_floats
from protea.core.reranker_sources.features import SubSource
from protea.core.reranker_sources.trainer import predict_in_batches
from protea.core.row_alignment import lookup_by
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

#: The weights kind this operation applies.
KINDS: tuple[str, ...] = (KIND,)


class ApplyRerankerOverSourcesPayload(ApplyPayload, frozen=True):
    """An apply of the trees: an apply's fields and the window's information-accretion set."""

    information_accretion_set_id: str

    @field_validator("information_accretion_set_id")
    @classmethod
    def _accretion(cls, value: str) -> str:
        return _uuid(value, "an id")


def stack_of(document: dict[str, Any]) -> tuple[tuple[SubSource, ...], dict[str, dict[str, Any]]]:
    """The stack the fit's export read, in its declared order, and each sub-source's entry."""
    entries = list((document.get("recipe") or {}).get("stack") or ())
    if not entries:
        raise CalibrationRefused("the trees' weights record no stack, so no input can be read")
    stack = tuple(SubSource(e["label"], e["source"], e["channel"]) for e in entries)
    return stack, lookup_by(entries, lambda e: e["label"], context="the trees' stack")


def stack_inputs(
    session: Session, ctx: ApplyContext, entries: dict[str, dict[str, Any]], inputs: dict[str, str]
) -> tuple[dict[str, CalibratedInput], dict[str, dict[str, Any]]]:
    """Each input's calibrated set and raw set, refused unless the fit's export read it so.

    A calibrated set is read on the apply window (:func:`input_row`), applied from the
    calibration whose out-of-fold artifact the export read for its label, under the label
    the export read; its raw set is the one input it records.
    """
    if sorted(inputs) != sorted(entries):
        raise CalibrationRefused(
            f"the trees were fitted on sub-sources {sorted(entries)} and the apply names "
            f"{sorted(inputs)}"
        )
    found: dict[str, CalibratedInput] = {}
    rows: dict[str, dict[str, Any]] = {}
    for label, set_id in sorted(inputs.items()):
        rows[label] = input_row(session, ctx.side, set_id)
        entry = entries[label]
        refuse_unless_applied_from(
            session,
            rows[label],
            entry["out_of_fold_weights_id"],
            entry["label_in_weights"],
            what=f"input {label!r}",
        )
        raw = (rows[label].get("meta") or {}).get("input_sets") or {}
        if len(raw) != 1:
            raise CalibrationRefused(
                f"input {label!r} ({set_id}) records {len(raw)} input sets; its raw scores, "
                "evidence and donors are read from the one raw set it calibrated"
            )
        found[label] = CalibratedInput(
            set_id, RawInput(entry["kind"], str(next(iter(raw.values()))))
        )
    return found, rows


def accretion_table(
    session: Session, ctx: ApplyContext, set_id: str, workdir: Path
) -> tuple[dict[str, Any], dict[str, float]]:
    """The window's information-accretion set, checked, and its table.

    Refused unless the window may read it (its own pivot, a corpus dated at or before its
    start: :func:`information_accretion_sets`) and unless it is of the evidence regime
    and cohort of the tables the fitting windows' columns were read with.
    """
    window = ctx.side.window
    record = information_accretion_sets(session, [window], {str(window.id): set_id})[str(window.id)]
    fitted = (ctx.registered.document.get("information_accretion_sets") or {}).values()
    kinds = {(e.get("evidence_regime"), e.get("cohort")) for e in fitted}
    if kinds and (record["evidence_regime"], record["cohort"]) not in kinds:
        raise CalibrationRefused(
            f"accretion set {set_id} is of evidence regime {record['evidence_regime']!r} and "
            f"cohort {record['cohort']!r}; the fitting windows' columns were read with tables of "
            f"{sorted(kinds, key=str)}"
        )
    snapshot = session.get(OntologySnapshot, window.pivot_snapshot_id)
    path = resolve_ia_file(str(workdir), snapshot, None, lambda *_a, **_k: None, session, set_id)
    if path is None:
        raise CalibrationRefused(f"accretion set {set_id} resolves to no table")
    return record, load_ia_map(path)


def full_booster(store: Any, document: dict[str, Any]) -> lgb.Booster:
    """The full model the fit stored, verified by its sha256, refused unless it reads these columns."""
    families = list(SOURCE_FEATURE_FAMILIES)
    recorded = (((document.get("run") or {}).get("features")) or {}).get("feature_schema_sha")
    if recorded != compute_feature_schema_sha(families):
        raise CalibrationRefused(
            f"the trees were fitted on feature schema {recorded}, and this revision computes the "
            f"source columns of schema {compute_feature_schema_sha(families)}"
        )
    entry = document["boosters"]["full"]
    body = fetch_and_verify(store, entry["uri"], entry["sha256"], "the trees' full model")
    booster = lgb.Booster(model_str=body.decode())
    if booster.feature_name() != list(SOURCE_FEATURE_COLUMNS):
        raise CalibrationRefused("the trees' full model does not read the source columns in order")
    return booster


def feature_matrix(found: AppliedCandidates) -> np.ndarray:
    """The source columns as the trees read them: floats, a categorical as its code."""
    floats = as_floats(found.features)
    if not found.rows.proteins.size:
        return np.zeros((0, len(SOURCE_FEATURE_COLUMNS)), dtype=np.float64)
    return np.column_stack([floats[c] for c in SOURCE_FEATURE_COLUMNS])


def column_coverage(matrix: np.ndarray) -> dict[str, float]:
    """Each column's share of rows with a value, as the fit records it per fitting window."""
    if matrix.shape[0] == 0:
        return dict.fromkeys(SOURCE_FEATURE_COLUMNS, 0.0)
    held = np.mean(~np.isnan(matrix), axis=0)
    return {c: round(float(v), 6) for c, v in zip(SOURCE_FEATURE_COLUMNS, held, strict=True)}


def read_candidates(
    session: Session,
    ctx: ApplyContext,
    stack: tuple[SubSource, ...],
    inputs: dict[str, CalibratedInput],
    information_accretion: dict[str, float],
) -> AppliedCandidates:
    """The window's candidates with the stack's source columns, read from its t0 side alone."""
    codes = FitCodes()
    frame = RawFrame(
        codes,
        ctx.side,
        AttributeReader(session, ctx.side, "global", ctx.store),
        aspect_rows(codes, ctx.side),
    )
    return applied_candidates(session, frame, stack, inputs, information_accretion)


def scored_window(
    session: Session,
    ctx: ApplyContext,
    stack: tuple[SubSource, ...],
    inputs: dict[str, CalibratedInput],
    information_accretion: dict[str, float],
) -> tuple[pa.Table, dict[str, Any]]:
    """The window's candidates scored by the full model, mapped per cell and restored.

    With the counts the set records: the declared targets, the candidates, each input's
    rows, what the restoration moved, the rows written, each column's coverage and the
    fitting window check.
    """
    document = dict(ctx.registered.document)
    found = read_candidates(session, ctx, stack, inputs, information_accretion)
    matrix = feature_matrix(found)
    scores = predict_in_batches(full_booster(ctx.store, document), matrix)
    mapped = full_maps(document)(scores, found.rows.rows.cells)
    table, moved = restored_scores(
        ctx.side, found.accessions.tolist(), found.terms.tolist(), mapped
    )
    counts = {
        "targets": len(ctx.side.targets),
        "candidates": int(matrix.shape[0]),
        "inputs": found.inputs,
        "restoration": moved,
        "rows": table.num_rows,
        "column_coverage": column_coverage(matrix),
        "fitting_window_check": ctx.fitting_window_check,
    }
    return table, counts


def already_applied_with_accretion(
    session: Session, ctx: ApplyContext, inputs: dict[str, str], accretion_id: str
) -> ReuseDecision:
    """What these trees already wrote on the window from these inputs and this table, as a reuse.

    :func:`~protea.core.operations._calibration_records.already_applied` with the
    information-accretion set beside the inputs: another table gives other columns.
    """

    def same_request(pset: Any) -> bool:
        meta = pset.meta or {}
        table = (meta.get("information_accretion_set") or {}).get("id")
        return dict(meta.get("input_sets") or {}) == inputs and table == accretion_id

    window = str(ctx.side.window.id)
    return decide_reuse_on_window(session, ctx.method.id, window, ctx.declared, same_request)


class ApplyRerankerOverSourcesOperation:
    """Apply fitted trees over the sources to a window's calibrated sub-sources."""

    name = "apply_reranker_over_sources"
    description = (
        "Apply reranker_over_sources weights to a window: the stack's calibrated sets on its "
        "declared targets read as candidates with the source columns the export computes, scored "
        "by the full model, mapped per cell, restored and written as one compact set named by the "
        "fitted method with its inputs recorded."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        weights = str(payload.get("calibration_weights_id", "?"))[:8]
        window = str(payload.get("evaluation_set_id", "?"))[:8]
        return f"trees over the sources {weights} on window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyRerankerOverSourcesPayload.model_validate(contract_payload(payload))
        with tempfile.TemporaryDirectory(prefix="protea-trees-apply-", dir=scratch_root()) as tmp:
            ctx = open_apply(
                session,
                p.calibration_weights_id,
                p.evaluation_set_id,
                KINDS,
                Path(tmp),
                p.fitting_window_check,
            )
            stack, entries = stack_of(dict(ctx.registered.document))
            inputs, rows = stack_inputs(session, ctx, entries, dict(p.inputs))
            accretion, table_of = accretion_table(
                session, ctx, p.information_accretion_set_id, Path(tmp)
            )
            reuse = already_applied_with_accretion(session, ctx, dict(p.inputs), accretion["id"])
            if reuse.reused is not None:
                return OperationResult(result=reuse.reuse_result())
            table, counts = scored_window(session, ctx, stack, inputs, table_of)
        document = ctx.registered.document
        description = (
            f"Trees over the sources {document['name']} ({document['recipe']['objective']}) "
            f"applied to window {ctx.side.window.id}: {table.num_rows:,} rows from {len(stack)} "
            "calibrated sub-source(s)."
        )
        meta = {
            **records.input_record(rows),
            **records.coverage_record(rows),
            "information_accretion_set": accretion,
            "written_counts": counts,
        }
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
            **{k: v for k, v in counts.items() if k not in ("inputs", "column_coverage")},
            **reuse.rerun_record(),
        }
        emit("apply_reranker_over_sources.done", reuse.rerun_message(), result, "info")
        return OperationResult(result=result)


__all__ = [
    "KINDS",
    "ApplyRerankerOverSourcesOperation",
    "ApplyRerankerOverSourcesPayload",
    "accretion_table",
    "already_applied_with_accretion",
    "column_coverage",
    "feature_matrix",
    "full_booster",
    "read_candidates",
    "scored_window",
    "stack_inputs",
    "stack_of",
]
