"""Apply the router to a window: one set from the members' calibrated sets, answered per row.

The inputs are the members' calibrated sets on the window, by the fit's labels: each one applied
from the fit the router read its out-of-fold artifact from (a calibration, the own-annotation
ranker or the trees over the sources), its method pinning those weights as the weights it
applied, and a regime calibration's set applied under the label the fit read. The window is read
through its declared target set and its t0 side, and its placement NOT at all. Every (target,
term) a member proposes is answered from the row's WHOLE member vector by the booster the fit
trained over every fitting row, and NOT by a weighted mix, so two rows of one stratum can be
answered from different members; the hierarchy is restored after scoring and the set is written
as one compact set named by the fitted method, recording every input and covering every
knowledge category one of them covers (``covered_knowledge_categories``,
:mod:`protea.core.declared_coverage`, left out when that is all three).

**The router reads no stratum, so it reads no identity band and no length band**, which means it
writes a set on a window the mixture's apply refuses for want of a placement; a window can then
carry a router's set and no mixture's, and on that window the two mechanisms are not comparable.

Each written row is explained on request, not stored: the booster's input row, named (each
member's probability and the shape of that vector), the member whose probability was the largest
(none for a row the restoration raised or added) and the score the booster gave the row, as
:func:`protea.core.stratum_router.row_explanation` says it. The facts behind every row are kept
as one parquet whose uri and sha256 the set's ``evidence_artifact`` records, with the members,
the sha256 of the router's code that explained them
(:data:`~protea.core.explainers.stratum_router.ROUTER_CODE_SHA256`), the booster's sha256 and the
LightGBM version that scored the rows in its schema metadata;
:func:`protea.core.explainers.stratum_router.explain_target` recomputes a protein's explanations
from that parquet and the pinned booster, and adds what only a model can answer, the same row
scored again with one member muted. The coverage guarantee is applied afterwards, as the
recipe's last step.

``member_rows`` and ``Explained`` are imported from
:mod:`protea.core.operations.apply_stratum_mixture` and the coupling is DELIBERATE: the two
mechanisms must assemble a window's members one way, which is the same argument
``fit_stratum_router`` makes by reading its rows through the mixture's own fit context. Copying
either of them here to "decouple" the two applies would be the drift this import exists to
prevent.

Applies ``stratum_router_weights`` to a window. A job on ``protea.training``, of the
embedding-reranker family. The same router on the same inputs and window again hands back the set
the running code wrote (``same_revision``) and applies again under other code
(``sets_not_reused``), as ``apply_stratum_mixture`` does. Payload fields:
``calibration_weights_id``, ``evaluation_set_id``, ``inputs`` and ``fitting_window_check``, as
``apply_stratum_mixture``'s.
"""

from __future__ import annotations

import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.explainers.stratum_router import (
    BOOSTER_ARTIFACT,
    BOOSTER_KEY,
    LIGHTGBM_KEY,
    ROUTER_CODE_KEY,
    ROUTER_CODE_SHA256,
)
from protea.core.method_write import store_evidence
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import ApplyContext, applied_rows, open_apply
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import ApplyPayload
from protea.core.operations._calibration_rows import restored_scores
from protea.core.operations._maximum_rows import SideBySide
from protea.core.operations._method_node import scratch_root
from protea.core.operations.apply_stratum_mixture import Explained, member_rows
from protea.core.operations.fit_stratum_router import KIND
from protea.core.stratum_router import column_names, features, routed_scores, row_explanation
from protea.core.utils import contract_payload, job_id_from_payload

#: The weights kind this operation applies.
KINDS: tuple[str, ...] = (KIND,)

#: The columns of a router's evidence parquet: one row per written row. The mixture's
#: ``stratum`` and ``level`` are gone (no stratum is read and no weights exist to have a level),
#: its ``mixed_score`` is the ``routed_score`` and its ``top_member`` the ``leading_member``. The
#: shape summaries are NOT stored: they are :func:`features` of ``member_probabilities``, and
#: that function is row-wise, so they recompute exactly from what is.
EVIDENCE_TYPES: dict[str, pa.DataType] = {
    "accession": pa.string(),
    "go_id": pa.string(),
    "leading_member": pa.string(),
    "score": pa.float64(),
    "routed_score": pa.float64(),
    "member_probabilities": pa.list_(pa.float64()),
}


def fitted_members(document: dict[str, Any]) -> tuple[str, ...]:
    """The fit's members in the rows' column order, held to the document's own three statements.

    The record's members are the booster's columns in order, the recipe's members are what an
    apply names its inputs by, and the recipe's columns are what the booster says it reads; a
    document whose three do not agree is refused before a booster is touched.
    """
    members = tuple(str(label) for label in document["record"]["members"])
    recipe = tuple(sorted(document["recipe"]["members"]))
    if members != recipe:
        raise CalibrationRefused(
            f"the router's boosters read members {list(members)} and its recipe names "
            f"{list(recipe)}"
        )
    if list(column_names(members)) != list(document["recipe"]["columns"]):
        raise CalibrationRefused(
            f"the router's members {list(members)} do not give its recorded columns "
            f"{list(document['recipe']['columns'])}"
        )
    return members


def booster_entry(document: dict[str, Any]) -> dict[str, Any]:
    """The document's entry for the booster over every fitting row, which is the one applied.

    A per-fold booster is never applied: it exists to make the out-of-fold image a threshold is
    declared on, and a window the fit never saw has no fold, so none of them is the right model
    for its rows.
    """
    entry = (document.get("boosters") or {}).get("full")
    if not entry:
        raise CalibrationRefused(
            f"the router weights {document.get('name')!r} record no booster over every fitting "
            "row, so no window can be answered from them"
        )
    return dict(entry)


def full_booster(store: Any, entry: dict[str, Any], members: tuple[str, ...]) -> lgb.Booster:
    """The booster the fit stored, verified by its sha256, refused unless it reads these columns."""
    body = fetch_and_verify(
        store, entry["uri"], entry["sha256"], "the router's booster over every fitting row"
    )
    booster = lgb.Booster(model_str=body.decode())
    if booster.feature_name() != list(column_names(members)):
        raise CalibrationRefused(
            f"the router's booster reads {booster.feature_name()} and this fit's members in this "
            f"fit's order are {list(column_names(members))}"
        )
    return booster


def explained_rows(
    members: tuple[str, ...],
    found: SideBySide,
    columns: np.ndarray,
    routed: np.ndarray,
    restored: pa.Table,
    booster: str,
) -> Explained:
    """Each restored row's explanation and evidence, in the restored table's order.

    ``booster`` is the sha256 of the model that scored the rows, which the evidence records
    beside the members and the two versions, so an explainer reads a row against the model that
    wrote it and not merely against the one the weights now name.
    """
    at = {(p, t): i for i, (p, t) in enumerate(zip(found.proteins, found.terms, strict=True))}
    proteins = [str(p) for p in restored["protein_accession"].to_pylist()]
    terms = [str(t) for t in restored["go_id"].to_pylist()]
    scores = np.asarray(restored["score"].to_numpy(zero_copy_only=False), dtype=np.float64)
    written: dict[str, list[Any]] = {name: [] for name in EVIDENCE_TYPES}
    payloads: list[dict[str, Any]] = []
    matrix = found.rows.matrix.scores
    for protein, term, score in zip(proteins, terms, scores.tolist(), strict=True):
        row = at.get((protein, term))
        read = None if row is None else [float(v) for v in columns[row]]
        held = None if row is None else [float(v) for v in matrix[row]]
        routed_score = None if row is None else float(routed[row])
        # The members' probabilities are reported as the SET holds them and the shape summaries
        # as the booster saw them: the feature row's first entries are the same numbers in single
        # precision, and a reader comparing the payload with the evidence parquet it names as its
        # source would find them disagree in the seventh decimal on every row.
        said = row_explanation(members, read, routed_score, score, held)
        payloads.append(said)
        for name, value in zip(
            EVIDENCE_TYPES,
            (
                protein,
                term,
                said["leading_member"],
                float(score),
                routed_score,
                held,
            ),
            strict=True,
        ):
            written[name].append(value)
    evidence = pa.table(
        {name: pa.array(values, EVIDENCE_TYPES[name]) for name, values in written.items()}
    ).replace_schema_metadata(
        {
            b"members": ",".join(members).encode(),
            ROUTER_CODE_KEY: ROUTER_CODE_SHA256.encode(),
            BOOSTER_KEY: booster.encode(),
            LIGHTGBM_KEY: lgb.__version__.encode(),
        }
    )
    return Explained(payloads, evidence)


def open_router(session: Session, p: ApplyPayload, workdir: Path) -> ApplyContext:
    """The apply's context: the verified weights, the window's t0 side, the method, the store."""
    ctx = open_apply(
        session,
        p.calibration_weights_id,
        p.evaluation_set_id,
        KINDS,
        workdir,
        p.fitting_window_check,
    )
    recipe = ctx.registered.document["recipe"]
    if sorted(p.inputs) != sorted(recipe["members"]):
        raise CalibrationRefused(
            f"the router was fitted on members {sorted(recipe['members'])} and the apply names "
            f"{sorted(p.inputs)}"
        )
    return ctx


@dataclass(frozen=True)
class RoutedWindow:
    """One window routed: the booster read, the members' rows, the restored set and its rows."""

    ctx: ApplyContext
    members: tuple[str, ...]
    booster: dict[str, Any]
    found: SideBySide
    rows: dict[str, dict[str, Any]]
    dropped: int
    restored: pa.Table
    moved: dict[str, int]
    explained: Explained


def route_window(session: Session, ctx: ApplyContext, inputs: dict[str, str]) -> RoutedWindow:
    """The members' calibrated rows scored row by row by the booster, restored and explained."""
    document = ctx.registered.document
    members = fitted_members(document)
    found, rows, dropped = member_rows(session, ctx, inputs)
    if found.rows.matrix.labels != members:
        raise CalibrationRefused(
            f"the members' columns {list(found.rows.matrix.labels)} are not the fit's "
            f"{list(members)}"
        )
    entry = booster_entry(document)
    booster = full_booster(ctx.store, entry, members)
    # The one place a row's member vector becomes the booster's input, built by the fit's own
    # function so the apply cannot drift from it, and handed on as it is: every row is explained
    # from the same columns it was scored on.
    columns = features(found.rows.matrix.scores)
    routed = routed_scores(booster, columns)
    restored, moved = restored_scores(ctx.side, found.proteins, found.terms, routed)
    explained = explained_rows(members, found, columns, routed, restored, entry["sha256"])
    return RoutedWindow(ctx, members, entry, found, rows, dropped, restored, moved, explained)


def written_counts(routed: RoutedWindow) -> dict[str, Any]:
    """What the set's meta and the job's result say of the rows written."""
    leading: dict[str, int] = {}
    for said in routed.explained.payloads:
        name = said["leading_member"] or "no_leading_member"
        leading[name] = leading.get(name, 0) + 1
    return {
        "targets": len(routed.ctx.side.targets),
        "rows_routed": len(routed.found.proteins),
        "rows_without_an_aspect": routed.dropped,
        "restoration": routed.moved,
        "rows": routed.restored.num_rows,
        "rows_by_leading_member": dict(sorted(leading.items())),
        "fitting_window_check": routed.ctx.fitting_window_check,
    }


def write_routed(
    session: Session, routed: RoutedWindow, job_id: uuid.UUID | None
) -> tuple[Any, dict[str, Any]]:
    """The set and its evidence, and no explanation row: the set row and its counts."""
    ctx = routed.ctx
    window = str(ctx.side.window.id)
    evidence = store_evidence(
        ctx.store,
        routed.explained.evidence,
        method_name=ctx.method.short_name,
        evaluation_set_id=uuid.UUID(window),
    )
    counts = written_counts(routed)
    description = (
        f"Stratum router {ctx.registered.document['name']} applied to window {window}: "
        f"{routed.restored.num_rows:,} rows from {len(routed.rows)} calibrated member(s), each "
        "answered from its whole member vector."
    )
    meta = {
        **records.input_record(routed.rows),
        **records.coverage_record(routed.rows),
        "written_counts": counts,
        "input_artifacts": [
            {
                "name": BOOSTER_ARTIFACT,
                "uri": routed.booster["uri"],
                "sha256": routed.booster["sha256"],
            }
        ],
        "evidence_artifact": evidence,
    }
    applied = applied_rows(routed.restored, description, meta)
    pset = records.write_applied(session, ctx.method, ctx.side, ctx.declared, applied, job_id)
    return pset, counts


class ApplyStratumRouterOperation:
    """Apply a fitted router to a window's calibrated members, row by row."""

    name = "apply_stratum_router"
    description = (
        "Apply stratum_router_weights to a window: the members' calibrated sets on its declared "
        "targets scored row by row by the booster over every fitting row, restored and written "
        "as one compact set named by the fitted method, each row explained on request by the "
        "member vector it was answered from."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        weights = str(payload.get("calibration_weights_id", "?"))[:8]
        window = str(payload.get("evaluation_set_id", "?"))[:8]
        return f"stratum router {weights} on window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyPayload.model_validate(contract_payload(payload))
        prefix = "protea_stratum_router_apply_"
        with tempfile.TemporaryDirectory(prefix=prefix, dir=scratch_root()) as tmp:
            ctx = open_router(session, p, Path(tmp))
            window = str(ctx.side.window.id)
            reuse = records.already_applied(session, ctx.method, window, ctx.declared, p.inputs)
            if reuse.reused is not None:
                return OperationResult(result=reuse.reuse_result())
            routed = route_window(session, ctx, p.inputs)
        pset, counts = write_routed(session, routed, job_id_from_payload(payload))
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(ctx.method.id),
            **counts,
            "evidence_artifact": pset.meta["evidence_artifact"],
            **reuse.rerun_record(),
        }
        emit("apply_stratum_router.done", reuse.rerun_message(), result, "info")
        return OperationResult(result=result)


__all__ = [
    "EVIDENCE_TYPES",
    "KINDS",
    "ApplyStratumRouterOperation",
    "RoutedWindow",
    "booster_entry",
    "explained_rows",
    "fitted_members",
    "full_booster",
    "open_router",
    "route_window",
    "write_routed",
    "written_counts",
]
