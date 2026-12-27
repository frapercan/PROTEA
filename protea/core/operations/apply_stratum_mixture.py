"""Apply the stratum mixture to a window: one explained set from the members' calibrated sets.

The inputs are the members' calibrated sets on the window, by the fit's labels: each
one applied from the fit the mixture read its out-of-fold artifact from (a calibration,
the own-annotation ranker or the trees over the sources), its method pinning those
weights as the weights it applied, and a regime calibration's set applied under the
label the fit read. The window is read through its
declared target set, its t0 side and its placement only. Every (target, term) a member
proposes is mixed by the weights of its stratum (the deepest node of the table on the
protein's path in the term's aspect), restored under the window's ancestry and written
as one compact set named by the fitted method, recording every input and covering every
knowledge category one of them covers (``covered_knowledge_categories``,
:mod:`protea.core.declared_coverage`, left out when that is all three).

Each written row is explained on request, not stored: the protein's stratum in the
aspect, the level whose weights mixed it, those weights and the row's top contributing
member (none for a row the restoration raised or added), as
:func:`protea.core.stratum_mixture.row_explanation` says it. The facts behind every row,
each member's probability among them, are kept as one parquet whose uri and sha256 the
set's ``evidence_artifact`` records, with the sha256 of the mixture's code that explained
them (:data:`~protea.core.explainers.stratum_mixture.MIXTURE_CODE_SHA256`) in its schema
metadata; :func:`protea.core.explainers.stratum_mixture.explain_target` recomputes a
protein's explanations from that parquet and the pinned table, equal to the ones this
operation stored per row in ``prediction_explanation`` before. The coverage guarantee is
applied afterwards, as the recipe's last step.

:func:`member_rows` and :class:`Explained` are imported from here by
:mod:`protea.core.operations.apply_stratum_router`, and that coupling is DELIBERATE: the
two mechanisms must assemble a window's members one way, as the router's fit assembles
its rows through this mixture's own fit context. Copying either of them there to
"decouple" the two applies would be the drift the import exists to prevent.

Applies ``stratum_mixture_weights`` to a window. A job on ``protea.training``, of the
embedding-reranker family. Weights of the one-member-per-stratum selector are a
diagnostic and are applied only as a fitting-window check. The same mixture on the same
inputs and window again hands back the set the running code wrote (``same_revision``)
and applies again under other code (``sets_not_reused``), as
``apply_regime_calibration`` does. Payload fields: ``calibration_weights_id``,
``evaluation_set_id``, ``inputs`` and ``fitting_window_check``, as
``apply_regime_calibration``'s.
"""

from __future__ import annotations

import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.explainers.stratum_mixture import MIXTURE_CODE_KEY, MIXTURE_CODE_SHA256
from protea.core.method_write import store_evidence
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import (
    ApplyContext,
    applied_rows,
    input_row,
    open_apply,
    window_input,
)
from protea.core.operations._calibration_fit import THREE_LETTER_CODE_OF
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import ApplyPayload
from protea.core.operations._calibration_provenance import refuse_unless_applied_from
from protea.core.operations._calibration_rows import restored_scores
from protea.core.operations._maximum_rows import SideBySide, side_by_side
from protea.core.stratum_mixture import (
    SIMPLEX,
    Mixed,
    MixtureTable,
    key_text,
    mixed_scores,
    row_explanation,
)
from protea.core.stratum_mixture.table import Path as LeafPath
from protea.core.stratum_mixture.table import leaf_path
from protea.core.utils import contract_payload, job_id_from_payload
from protea.core.window_placement import WindowNotPlacedError, placement_of_window

#: The weights kind this operation applies.
KINDS: tuple[str, ...] = ("stratum_mixture_weights",)


def member_rows(
    session: Session, ctx: ApplyContext, inputs: dict[str, str]
) -> tuple[SideBySide, dict[str, dict[str, Any]], int]:
    """Every member's calibrated rows side by side on the window, and the rows left out."""
    members = ctx.registered.document["recipe"]["members"]
    rows: dict[str, dict[str, Any]] = {}
    scores: dict[str, dict[tuple[str, str], float]] = {}
    dropped = 0
    for label, set_id in sorted(inputs.items()):
        rows[label] = input_row(session, ctx.side, set_id)
        expected = members[label]
        refuse_unless_applied_from(
            session,
            rows[label],
            expected["out_of_fold_weights_id"],
            expected["label_in_weights"],
            what=f"member {label!r}",
        )
        data = window_input(session, ctx.side, set_id)
        dropped += data.dropped
        scores[label] = {
            (p, t): float(s)
            for p, t, s in zip(data.rows.proteins, data.rows.terms, data.rows.scores, strict=True)
        }
    return side_by_side(ctx.side, scores, sorted(inputs)), rows, dropped


@dataclass(frozen=True)
class RowPaths:
    """Each row's leaf path, as an index into the distinct paths, and each pair's path."""

    paths: list[LeafPath]
    path_of_row: np.ndarray
    path_of_pair: dict[tuple[str, str], int]


def row_paths(session: Session, ctx: ApplyContext, found: SideBySide) -> RowPaths:
    """Each row's leaf: its cell on the t0 side, its protein's bands in the window's placement."""
    window = str(ctx.side.window.id)
    try:
        placement = placement_of_window(session, window)
    except WindowNotPlacedError as exc:
        raise CalibrationRefused(str(exc)) from exc
    paths: list[LeafPath] = []
    index: dict[LeafPath, int] = {}
    pair_path: dict[tuple[str, str], int] = {}
    codes = np.empty(len(found.proteins), dtype=np.int64)
    for i, (protein, aspect, cell) in enumerate(
        zip(found.proteins, found.aspects, found.rows.cells, strict=True)
    ):
        pair = (protein, THREE_LETTER_CODE_OF[aspect])
        known = pair_path.get(pair)
        if known is None:
            placed = placement.get(protein)
            if placed is None:
                raise CalibrationRefused(
                    f"target {protein} of window {window} has no placement, so its stratum has "
                    "no identity or length band"
                )
            category = str(cell).split(":")[0]
            path = leaf_path(category, pair[1], placed.identity, placed.residues)
            known = index.get(path)
            if known is None:
                known = index[path] = len(paths)
                paths.append(path)
            pair_path[pair] = known
        codes[i] = known
    return RowPaths(paths, codes, pair_path)


@dataclass(frozen=True)
class Explained:
    """The written rows' explanations and the facts behind them."""

    payloads: list[dict[str, Any]]
    evidence: pa.Table


def explained_rows(
    table: MixtureTable,
    found: SideBySide,
    keys: RowPaths,
    mixed: Mixed,
    restored: pa.Table,
    aspect_of: dict[str, str],
) -> Explained:
    """Each restored row's explanation and evidence, in the restored table's order."""
    at = {(p, t): i for i, (p, t) in enumerate(zip(found.proteins, found.terms, strict=True))}
    node_of_path = [table.node_for(path) for path in keys.paths]
    proteins = [str(p) for p in restored["protein_accession"].to_pylist()]
    terms = [str(t) for t in restored["go_id"].to_pylist()]
    scores = np.asarray(restored["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
    columns: dict[str, list[Any]] = {name: [] for name in EVIDENCE_TYPES}
    payloads: list[dict[str, Any]] = []
    matrix = found.rows.matrix.scores
    for protein, term, score in zip(proteins, terms, scores.tolist(), strict=True):
        path_index = keys.path_of_pair[(protein, THREE_LETTER_CODE_OF[aspect_of[term]])]
        path = keys.paths[path_index]
        node = node_of_path[path_index]
        row = at.get((protein, term))
        mixed_score = None if row is None else float(mixed.scores[row])
        top = None if row is None else int(mixed.top_members[row])
        said = row_explanation(table, path, node, mixed_score, score, top)
        payloads.append(said)
        for name, value in zip(
            EVIDENCE_TYPES,
            (
                protein,
                term,
                key_text(path),
                said["level"],
                said["top_member"],
                float(score),
                mixed_score,
                None if row is None else [float(v) for v in matrix[row]],
            ),
            strict=True,
        ):
            columns[name].append(value)
    evidence = pa.table(
        {name: pa.array(values, EVIDENCE_TYPES[name]) for name, values in columns.items()}
    ).replace_schema_metadata(
        {
            b"members": ",".join(table.members).encode(),
            MIXTURE_CODE_KEY: MIXTURE_CODE_SHA256.encode(),
        }
    )
    return Explained(payloads, evidence)


#: The columns of a mixture's evidence parquet: one row per written row.
EVIDENCE_TYPES: dict[str, pa.DataType] = {
    "accession": pa.string(),
    "go_id": pa.string(),
    "stratum": pa.string(),
    "level": pa.int8(),
    "top_member": pa.string(),
    "score": pa.float64(),
    "mixed_score": pa.float64(),
    "member_probabilities": pa.list_(pa.float64()),
}


def open_mixture(session: Session, p: ApplyPayload, workdir: Path) -> ApplyContext:
    """The apply's context, refusing the selector off its fitting windows and other members."""
    ctx = open_apply(
        session,
        p.calibration_weights_id,
        p.evaluation_set_id,
        KINDS,
        workdir,
        p.fitting_window_check,
    )
    recipe = ctx.registered.document["recipe"]
    if recipe["weighting"] != SIMPLEX and not ctx.fitting_window_check:
        raise CalibrationRefused(
            "the one-member-per-stratum selector is a diagnostic read on the fitting windows "
            "only; it is applied as a fitting-window check or not at all"
        )
    if sorted(p.inputs) != sorted(recipe["members"]):
        raise CalibrationRefused(
            f"the mixture was fitted on members {sorted(recipe['members'])} and the apply names "
            f"{sorted(p.inputs)}"
        )
    return ctx


@dataclass(frozen=True)
class MixedWindow:
    """One window mixed: the table, the members' rows, the restored set and its explanations."""

    ctx: ApplyContext
    table: MixtureTable
    found: SideBySide
    rows: dict[str, dict[str, Any]]
    dropped: int
    restored: pa.Table
    moved: dict[str, int]
    explained: Explained


def mix_window(session: Session, ctx: ApplyContext, inputs: dict[str, str]) -> MixedWindow:
    """The members' calibrated rows mixed by the table, restored and explained."""
    document = ctx.registered.document
    table = MixtureTable.from_document(document["table"])
    if table.sha256 != document["table_sha256"]:
        raise CalibrationRefused("the weights' table does not hash to the sha256 they record")
    found, rows, dropped = member_rows(session, ctx, inputs)
    if found.rows.matrix.labels != table.members:
        raise CalibrationRefused(
            f"the members' columns {list(found.rows.matrix.labels)} are not the table's "
            f"{list(table.members)}"
        )
    keys = row_paths(session, ctx, found)
    mixed = mixed_scores(table, found.rows.matrix.scores, keys.paths, keys.path_of_row)
    restored, moved = restored_scores(ctx.side, found.proteins, found.terms, mixed.scores)
    explained = explained_rows(table, found, keys, mixed, restored, ctx.side.aspect_of)
    return MixedWindow(ctx, table, found, rows, dropped, restored, moved, explained)


def written_counts(mixed: MixedWindow) -> dict[str, Any]:
    """What the set's meta and the job's result say of the rows written."""
    levels: dict[str, int] = {}
    for said in mixed.explained.payloads:
        levels[str(said["level"])] = levels.get(str(said["level"]), 0) + 1
    return {
        "targets": len(mixed.ctx.side.targets),
        "rows_mixed": len(mixed.found.proteins),
        "rows_without_an_aspect": mixed.dropped,
        "restoration": mixed.moved,
        "rows": mixed.restored.num_rows,
        "rows_by_level": dict(sorted(levels.items())),
        "fitting_window_check": mixed.ctx.fitting_window_check,
    }


def write_mixed(
    session: Session, mixed: MixedWindow, job_id: uuid.UUID | None
) -> tuple[Any, dict[str, Any]]:
    """The set and its evidence, and no explanation row: the set row and its counts."""
    ctx = mixed.ctx
    window = str(ctx.side.window.id)
    evidence = store_evidence(
        ctx.store,
        mixed.explained.evidence,
        method_name=ctx.method.short_name,
        evaluation_set_id=uuid.UUID(window),
    )
    counts = written_counts(mixed)
    description = (
        f"Stratum mixture {ctx.registered.document['name']} applied to window {window}: "
        f"{mixed.restored.num_rows:,} rows from {len(mixed.rows)} calibrated member(s), each "
        "explained by its stratum."
    )
    meta = {
        **records.input_record(mixed.rows),
        **records.coverage_record(mixed.rows),
        "written_counts": counts,
        "table_sha256": mixed.table.sha256,
        "evidence_artifact": evidence,
    }
    applied = applied_rows(mixed.restored, description, meta)
    pset = records.write_applied(session, ctx.method, ctx.side, ctx.declared, applied, job_id)
    return pset, counts


class ApplyStratumMixtureOperation:
    """Apply a fitted stratum mixture to a window's calibrated members."""

    name = "apply_stratum_mixture"
    description = (
        "Apply stratum_mixture_weights to a window: the members' calibrated sets on its declared "
        "targets mixed by each stratum's weights, restored and written as one compact set named "
        "by the fitted method, each row explained on request by its stratum, weights and top "
        "member."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        weights = str(payload.get("calibration_weights_id", "?"))[:8]
        window = str(payload.get("evaluation_set_id", "?"))[:8]
        return f"stratum mixture {weights} on window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyPayload.model_validate(contract_payload(payload))
        with tempfile.TemporaryDirectory(prefix="protea_stratum_mixture_apply_") as tmp:
            ctx = open_mixture(session, p, Path(tmp))
            window = str(ctx.side.window.id)
            reuse = records.already_applied(session, ctx.method, window, ctx.declared, p.inputs)
            if reuse.reused is not None:
                return OperationResult(result=reuse.reuse_result())
            mixed = mix_window(session, ctx, p.inputs)
        pset, counts = write_mixed(session, mixed, job_id_from_payload(payload))
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(ctx.method.id),
            **counts,
            "evidence_artifact": pset.meta["evidence_artifact"],
            **reuse.rerun_record(),
        }
        emit("apply_stratum_mixture.done", reuse.rerun_message(), result, "info")
        return OperationResult(result=result)


__all__ = [
    "EVIDENCE_TYPES",
    "KINDS",
    "ApplyStratumMixtureOperation",
    "MixedWindow",
    "explained_rows",
    "member_rows",
    "mix_window",
    "open_mixture",
    "row_paths",
    "write_mixed",
    "written_counts",
]
