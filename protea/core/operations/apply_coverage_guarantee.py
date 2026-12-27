"""The recipe's last step: raise each target's best unknown term to its cell's declared threshold.

Rule ``raise_best_unknown_term_to_declared_threshold``
(:mod:`protea.core.calibration.guarantee`), applied to the set of the recipe's final arm
on a window, read through the window's declared target set and t0 side only: per
target and aspect, the cell is the t0 category, the candidates leave out the roots, the
terms the protein's closed t0 experimental state holds and the terms not alive in the
t0 graph; when the best candidate is below the cell's declared threshold it is raised to
``g4`` (the smallest four-decimal value the evaluator counts at that threshold) and
flagged ``forced``, its ancestors raised with it; with no candidate, the reserve set's
best eligible term (the term frequency set) is forced instead and flagged ``reserve``.

It writes the delivered set: every input row, the raised and the forced ones, named by
the guarantee's method (pinned to the declared threshold's weights), covering what the
completed set covers and every setting a declared threshold names
(``covered_knowledge_categories``, :mod:`protea.core.declared_coverage`, left out when that
is all three, as it is when the final arm declares a threshold in every cell), recording both
inputs, the flags as its evidence artifact and the counts per cell. It writes no
explanations: an explained set's (the stratum mixture's) are read from the set it
completed, which its ``input_sets`` names, and are recomputed there on request
(:mod:`protea.core.explainers.stratum_mixture`) while that set's stored scores are the
ones it wrote. Every adoption comparison reads arms without
it; its own comparison (``coverage_guarantee_cost``) reads it against the set it
completed, through the direct gate on the fields the guarantee moves: its method and its
inputs (``method_id``, ``input_identities``) and, for a set of the trees,
``information_accretion_set``, the table the trees' apply weighted its columns by, which
the delivered set holds only inside its input's identity.

It stays the last step: the thresholds are those of a fit that can be the recipe's final
arm (the weights of the calibrated maximum, of the trees over the sources, of the
stratum mixture or of the router over the mixture's members, :data:`FINAL_KINDS`; which
of them is final is the recipe's choice),
the completed set must have been applied from those weights (its
method pins them as the weights it applied), and neither input may be a set the
guarantee wrote or computed from one, which every apply refuses as well.

The recipe's last step, rule ``raise_best_unknown_term_to_declared_threshold``
(:mod:`protea.core.calibration.guarantee`). A job on ``protea.training``, of the
embedding-reranker family. On a window's declared targets, read through its t0 side only,
each target's best term in each aspect (not a root, not in the protein's closed t0
experimental state, alive in the t0 graph) whose score, written with four decimals as the
evaluator reads it, is below its cell's declared threshold is raised to the smallest
four-decimal value the evaluator counts at that threshold and flagged ``forced``, its
ancestors raised with it; a target with no such term gets the reserve set's best eligible
term, flagged ``reserve``. Never to 1. A pair whose cell declares no threshold is counted
and left as it is. The delivered set holds every input row, the flags as its evidence
artifact and the counts overall and per cell; every adoption comparison reads arms
without it (nor any set computed from it), and its cost is its own comparison (role
``coverage_guarantee_cost``). It stays the last step: the thresholds are those of a fit
that can be the final arm (``calibrated_maximum``, ``reranker_over_sources`` or
``stratum_mixture_weights`` weights,
fitted on labels that end by the window's start), the completed set must have been
applied from them, and no apply reads a set it wrote.
The same guarantee of the same sets on the same window again hands back the delivered set
the running code wrote (``same_revision``) and applies again under other code
(``sets_not_reused``), as ``apply_regime_calibration`` does.

Payload fields: ``prediction_set_id`` (the combined set), ``evaluation_set_id``,
``declared_threshold_id`` (the combined arm's weights), ``reserve_prediction_set_id`` (the
term frequency set) and ``rule``.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import pyarrow as pa
from sqlalchemy.orm import Session

from protea.core.calibration.calibration_stratum import cell_of
from protea.core.calibration.guarantee import (
    FORCED,
    GUARANTEE_RULE,
    RESERVE,
    WRITTEN_DECIMALS,
    GuaranteeResult,
    TargetFacts,
    apply_guarantee,
)
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.method_write import store_evidence
from protea.core.operating_point import ReadAt, load_declared_threshold_for
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_apply import input_row, window_input
from protea.core.operations._calibration_frame import CalibrationRefused, WindowSide, apply_side
from protea.core.operations._calibration_payload import ApplyCoverageGuaranteePayload
from protea.core.t0_category import ASPECT_CODES
from protea.core.term_frequency import ROOTS
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.method.method import Method

#: The input labels the delivered set records, after the payload's fields.
INPUT_LABELS: tuple[str, str] = ("prediction_set", "reserve_prediction_set")

#: The weights a guarantee completes a set at: those of a fit that can be the recipe's
#: final arm, each declaring a threshold per cell on the scale of the sets applied from
#: it. The calibrated maximum; the trees over the sources, which rerank its stack; the
#: stratum mixture, which mixes the adopted arms; and the router over those same members,
#: which answers each row from its whole member vector instead of mixing it, and which a
#: recipe may therefore deliver as its final arm in the mixture's place (ADR-D76). A
#: sub-source's regime calibration is not a stack's last calibration.
FINAL_KINDS: tuple[str, ...] = (
    "calibrated_maximum",
    "reranker_over_sources",
    "stratum_mixture_weights",
    "stratum_router_weights",
)


def guarantee_spec(weights: Any, document: dict[str, Any]) -> MethodSpec:
    """The guarantee's method: the rule at the recipe's instance, pinned to its threshold."""
    instance = document.get("instance")
    if not instance:
        raise CalibrationRefused(
            f"weights {weights.id} ({weights.kind}) record no instance; the guarantee completes a "
            "fitted recipe's set at the threshold its fit declared"
        )
    return MethodSpec(
        family=Family.EMBEDDING_RERANKER,
        code=records.method_code("coverage_guarantee", records.content_digest(document)),
        instance=InstanceCut(int(instance["release"]), instance["ontology_snapshot_id"]),
        recipe={
            "step": "coverage guarantee, the recipe's last step",
            "rule": GUARANTEE_RULE,
            "candidates": "the set's terms of the aspect without the roots, the terms of the "
            "protein's closed t0 experimental state and the terms not alive in the t0 graph",
            "raise": f"the best candidate below its cell's threshold to the smallest "
            f"{WRITTEN_DECIMALS}-decimal value counted there, its ancestors with it",
            "reserve": "with no candidate, the reserve set's best eligible term, forced likewise",
            "cell": "the t0 category by aspect",
        },
        pins=(Pin("declared-threshold", weights.sha256, (f"model_weights:{weights.id}",)),),
        runtime="native",
        explains=False,
    )


def facts_of(side: WindowSide, taus: dict[str, float]) -> TargetFacts:
    """What the guarantee reads of the window's t0 side: every target's cell in every aspect."""
    alive = set(side.ancestry.terms)
    return TargetFacts(
        cell_of={
            (target, aspect): cell_of(side.t0.category(target, aspect), aspect)
            for target in side.targets
            for aspect in ASPECT_CODES
        },
        taus=taus,
        t0_state=side.t0_state,
        aspect_of={t: a for t, a in side.aspect_of.items() if t in alive},
        ancestors_of=side.ancestry.ancestors_of,
        roots=ROOTS,
    )


def scores_by_target(
    session: Session, side: WindowSide, set_id: str
) -> dict[str, dict[str, float]]:
    """A set's rows on the window's targets, by target and term."""
    data = window_input(session, side, set_id)
    out: dict[str, dict[str, float]] = {}
    for protein, term, score in zip(
        data.rows.proteins, data.rows.terms, data.rows.scores, strict=True
    ):
        out.setdefault(protein, {})[term] = float(score)
    return out


def flags_table(flags: dict[tuple[str, str], str]) -> pa.Table:
    """The delivered set's flagged rows: each forced or reserve (target, term)."""
    rows = sorted(flags.items())
    return pa.table(
        {
            "accession": pa.array([a for (a, _), _ in rows], pa.string()),
            "go_id": pa.array([t for (_, t), _ in rows], pa.string()),
            "flag": pa.array([f for _, f in rows], pa.string()),
        }
    )


def delivered_rows(
    done: GuaranteeResult, side: WindowSide, meta: dict[str, Any], weights_id: Any
) -> records.AppliedRows:
    """The delivered set's rows, every target's terms in order, with its counts and record."""
    proteins, terms, scores = [], [], []
    for target in side.targets:
        for term, score in sorted(done.rows[target].items()):
            proteins.append(target)
            terms.append(term)
            scores.append(score)
    return records.AppliedRows(
        proteins,
        terms,
        scores,
        description=(
            f"Coverage guarantee on window {side.window.id}: {done.counts[FORCED]} forced and "
            f"{done.counts[RESERVE]} reserve rows at the cells' declared thresholds of weights "
            f"{weights_id}."
        ),
        meta={**meta, "written_counts": {**done.counts, "rows": len(proteins)}},
    )


class ApplyCoverageGuaranteeOperation:
    """Complete a combined set so every target has a term at its cell's declared threshold."""

    name = "apply_coverage_guarantee"
    description = (
        "The recipe's last step: on a window's declared targets, raise each target's best term "
        "not known at t0 to the smallest four-decimal value counted at its cell's declared "
        "threshold (flagged forced), or force the reserve set's best eligible term (flagged "
        "reserve), reading the window's t0 side only; writes the delivered set."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        pset = str(payload.get("prediction_set_id", "?"))[:8]
        window = str(payload.get("evaluation_set_id", "?"))[:8]
        return f"coverage guarantee of set {pset} on window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyCoverageGuaranteePayload.model_validate(contract_payload(payload))
        store = records.calibration_store()
        with tempfile.TemporaryDirectory(prefix="protea_guarantee_") as tmp:
            side, declared = apply_side(session, p.evaluation_set_id, Path(tmp))
            result, said = self._apply(session, p, (side, declared, store), payload)
        emit("apply_coverage_guarantee.done", said, result, "info")
        return OperationResult(result=result)

    @staticmethod
    def _inputs(
        session: Session, p: ApplyCoverageGuaranteePayload, side: WindowSide
    ) -> dict[str, dict[str, Any]]:
        rows = {
            "prediction_set": input_row(session, side, p.prediction_set_id),
            "reserve_prediction_set": input_row(session, side, p.reserve_prediction_set_id),
        }
        window = (rows["prediction_set"].get("meta") or {}).get("evaluation_set_id")
        if window is not None and str(window) != str(side.window.id):
            raise CalibrationRefused(
                f"set {p.prediction_set_id} was applied on window {window}, not on "
                f"{side.window.id}; the guarantee completes a set on its own window"
            )
        return rows

    def _apply(
        self,
        session: Session,
        p: ApplyCoverageGuaranteePayload,
        opened: tuple[WindowSide, Any, Any],
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], str | None]:
        """The completed set's result, the one the running code wrote or a new one, and the
        message of the event that reports it."""
        side, declared, store = opened
        registered = records.read_fit(session, store, p.declared_threshold_id, FINAL_KINDS)
        spec = guarantee_spec(registered.weights, registered.document)
        method: Method = records.named_method(session, spec)
        inputs = {
            "prediction_set": p.prediction_set_id,
            "reserve_prediction_set": p.reserve_prediction_set_id,
        }
        reuse = records.already_applied(session, method, str(side.window.id), declared, inputs)
        if reuse.reused is not None:
            return reuse.reuse_result(), None
        rows = self._inputs(session, p, side)
        thresholds = load_declared_threshold_for(
            session,
            p.declared_threshold_id,
            store,
            ReadAt(rows["prediction_set"], str(side.window.id)),
        )
        done = apply_guarantee(
            scores_by_target(session, side, p.prediction_set_id),
            scores_by_target(session, side, p.reserve_prediction_set_id),
            side.targets,
            facts_of(side, dict(thresholds.taus)),
        )
        evidence = store_evidence(
            store,
            flags_table(done.flags),
            method_name=method.short_name,
            evaluation_set_id=side.window.id,
        )
        meta = {
            **records.input_record(rows),
            **records.guaranteed_coverage(rows["prediction_set"], thresholds.taus),
            "evidence_artifact": evidence,
        }
        applied = delivered_rows(done, side, meta, registered.weights.id)
        pset = records.write_applied(
            session, method, side, declared, applied, job_id_from_payload(payload)
        )
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            **applied.meta["written_counts"],
            **reuse.rerun_record(),
        }
        return result, reuse.rerun_message()


__all__ = [
    "FINAL_KINDS",
    "INPUT_LABELS",
    "ApplyCoverageGuaranteeOperation",
    "delivered_rows",
    "facts_of",
    "flags_table",
    "guarantee_spec",
]
