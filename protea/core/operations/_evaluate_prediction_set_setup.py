"""Setup-phase helpers extracted from ``evaluate_prediction_set``.

Holds the two ``NamedTuple`` bundles threaded through the run pipeline
plus the small functions that load the term universe and emit the
setup events. Living in a sibling keeps the operation file lean and
under the master-plan v3.2 §3 LOC budget.

Re-exported by ``evaluate_prediction_set`` for backwards compatibility.
"""

from __future__ import annotations

import hashlib
import os
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from sqlalchemy.orm import Session

from protea.core import earlier_names
from protea.core._truth_rules import SCORED_TERMS
from protea.core.contracts.operation import EmitFn
from protea.core.evaluation import EvaluationData
from protea.core.operations._evaluate_prediction_set_driver import EvaluatorRunContext
from protea.core.operations._evaluate_prediction_set_ia_frame import ia_frame
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.storage import ArtifactStore

if TYPE_CHECKING:  # pragma: no cover - typing only
    # Imported for the annotation alone. evaluate_prediction_set imports this module,
    # so a runtime import would close a cycle; `from __future__ import
    # annotations` already makes the annotation a string, which is why nothing
    # crashed and only the linter noticed the name was never bound.
    from protea.core.operations.evaluate_prediction_set import EvaluatePredictionSetPayload


#: The terms-of-interest rules, by the name a payload asks for them with.
#:
#: Which of the two a run uses is the window's, through its gain rule
#: (:data:`protea.core._truth_rules.SCORED_TERMS`); a request no longer names it.
#:
#: ``pivot_terms`` is what the platform did for every request until 2026-11-20
#: that did not ask otherwise.
#:
#: ``live_in_both_ends`` is the rule the lab's long window uses, and it differs
#: from the default twice over. It drops the obsolete, which the default keeps:
#: the pivot of the 211 -> 227 window carries 47,328 terms of which 3,770 are
#: obsolete, and cafaeval's own ``obo_parser`` excludes obsolete terms from the
#: graphs it builds, so the default hands the scorer a universe 3,770 terms
#: wider than anything it can score. And it consults BOTH ends rather than one:
#: a term obsolete by t1 is scored by the default as though it still existed.
#: On that window the two rules are 43,558 terms against 39,028.
TOI_RULES: tuple[str, ...] = ("pivot_terms", "live_in_both_ends")


class _EvalInputs(NamedTuple):
    """Validated entities + supporting data shared across the run pipeline."""

    eval_set_id: uuid.UUID
    pred_set_id: uuid.UUID
    eval_set: EvaluationSet
    pred_set: PredictionSet
    data: EvaluationData
    snapshot: OntologySnapshot
    pivot_snapshot_id: uuid.UUID
    toi_go_ids: list[str]
    #: Which rule produced ``toi_go_ids``. Carried so the setup event and the
    #: result can name it: a term universe reported without its rule leaves two
    #: runs scoring different quantities to be told apart by their counts.
    toi_rule: str = TOI_RULES[0]
    #: The settings the prediction set declares outside its coverage, checked to hold
    #: none of its rows (:mod:`._evaluate_prediction_set_coverage`): scored by no
    #: evaluator and recorded in the result. Empty for a set that declares nothing.
    outside_the_declared_coverage: tuple[str, ...] = ()


class _PipelineCtx(NamedTuple):
    """Bundle of run-pipeline inputs threaded through the tempdir block."""

    inputs: _EvalInputs
    result_id: uuid.UUID
    artifact_store: ArtifactStore


def _window_end_snapshots(session: Session, eval_set: EvaluationSet) -> tuple[uuid.UUID, uuid.UUID]:
    """The ontology each end's corpus was loaded under.

    Read from the two annotation sets and NOT from
    ``old_native_snapshot_id`` / ``new_native_snapshot_id``, which look like
    the obvious source and are the wrong one. Those two fields do two jobs:
    they say which graph closes each side, and they are the only other record
    of which ontologies the window spans. Asking for a closure under t0's
    graph alone means setting both of them to t0, which is a legitimate and
    supported request -- and it erases t1. On the 211 -> 227 validation window
    that was done, both fields read ``releases/2022-07-01``, and a rule
    reading them would silently degrade to the single-snapshot case while
    reporting that it had consulted two.

    The annotation sets carry their own ``ontology_snapshot_id``, fixed when
    the corpus was loaded and independent of any later closure choice, so they
    answer the question the fields were overloaded with. On that same window
    they read ``releases/2022-07-01`` and ``releases/2025-07-22``.
    """
    old_set = session.get(AnnotationSet, eval_set.old_annotation_set_id)
    new_set = session.get(AnnotationSet, eval_set.new_annotation_set_id)
    if old_set is None or new_set is None:
        raise ValueError(
            f"EvaluationSet {eval_set.id} names an AnnotationSet that is gone; "
            "the terms of interest cannot be resolved from its two ends"
        )
    return old_set.ontology_snapshot_id, new_set.ontology_snapshot_id


def _live_go_ids(session: Session, snapshot_id: uuid.UUID) -> set[str]:
    """The non-obsolete GO ids of one snapshot."""
    return {
        gid
        for (gid,) in session.query(GOTerm.go_id)
        .filter(
            GOTerm.ontology_snapshot_id == snapshot_id,
            GOTerm.is_obsolete.is_(False),
        )
        .all()
    }


def _load_terms_of_interest(
    session: Session,
    pivot_snapshot_id: uuid.UUID,
    eval_set: EvaluationSet | None = None,
    rule: str | None = None,
) -> list[str]:
    """The terms cafaeval's ``-toi`` restricts precision and recall to.

    ``pivot_terms`` (the default) returns every GO id under the pivot
    snapshot, obsolete ones included, which is what the platform has always
    sent. ``live_in_both_ends`` returns the ids that are non-obsolete in the
    ontology of BOTH ends of the window; see :data:`TOI_RULES` for what
    separates them and :func:`_window_end_snapshots` for where the two
    ontologies are read from.

    Sorted, so the file the run writes is a function of the rule and the
    window and not of a query plan. The unsorted version was harmless only
    because the consumer happens not to care.
    """
    rule = rule or TOI_RULES[0]
    if rule not in TOI_RULES:
        raise ValueError(f"unknown toi_rule {rule!r}; expected one of {TOI_RULES}")
    if rule == "pivot_terms":
        return sorted(
            gid
            for (gid,) in session.query(GOTerm.go_id)
            .filter(GOTerm.ontology_snapshot_id == pivot_snapshot_id)
            .all()
        )
    if eval_set is None:
        raise ValueError(
            f"toi_rule {rule!r} is a property of the window's two ends, so it "
            "cannot be resolved without the EvaluationSet"
        )
    old_snapshot, new_snapshot = _window_end_snapshots(session, eval_set)
    return sorted(_live_go_ids(session, old_snapshot) & _live_go_ids(session, new_snapshot))


def window_terms_of_interest(
    session: Session, eval_set: EvaluationSet, pivot_snapshot_id: uuid.UUID
) -> tuple[str, list[str]]:
    """The terms a window is scored over, and the rule that names them.

    The rule is the window's, :data:`~protea.core._truth_rules.SCORED_TERMS` of
    its gain rule, never the request's. A window that recorded how many terms
    of interest it has (LAFA's frame does, as ``stats["terms_of_interest"]``) is
    refused when the rule gives another number: the window and the evaluator
    would be describing two different measurements.
    """
    rule = SCORED_TERMS[eval_set.toi_rule]
    terms = _load_terms_of_interest(session, pivot_snapshot_id, eval_set, rule)
    recorded = (eval_set.stats or {}).get("terms_of_interest")
    if recorded is not None and int(recorded) != len(terms):
        raise ValueError(
            f"evaluation set {eval_set.id} records {recorded} terms of interest, and its "
            f"rule {rule!r} gives {len(terms)}: the window and the evaluator would score "
            "different terms"
        )
    return rule, terms


#: The population every result is scored over: all the window's targets, an
#: unpredicted one counted as a failure, as LAFA scores (decided on 2026-11-20).
POPULATION_RULE = "all_targets"


def population_record(data: EvaluationData) -> dict[str, Any]:
    """What a result records about the proteins it was scored over.

    The rule, and how many targets each category holds. With every target in
    the population, a method that predicts few of them shows it as coverage,
    beside the number, instead of being scored over the ones it predicted.
    """
    return {
        "rule": POPULATION_RULE,
        "targets": {"NK": len(data.nk), "LK": len(data.lk), "PK": len(data.pk)},
    }


def terms_of_interest_record(rule: str, terms: list[str], path: str) -> dict[str, Any]:
    """What a result records about the terms it was scored over.

    The rule, how many, and the sha256 of the file cafaeval read. The frame
    seal reads the rule from here, so a result says what it measured rather than
    what its request asked for.
    """
    return {
        "rule": rule,
        "terms": len(terms),
        "sha256": hashlib.sha256(Path(path).read_bytes()).hexdigest(),
    }


def _emit_evaluation_setup_events(emit: EmitFn, inputs: _EvalInputs) -> None:
    """Fire the ``start`` + ``delta_done`` events the UI gates on.

    Order matters: ``start`` first (so the UI can flip to running)
    then ``delta_done`` once the per-category counts are computed.
    """
    emit(
        "evaluate_prediction_set.start",
        None,
        {
            "evaluation_set_id": str(inputs.eval_set_id),
            "prediction_set_id": str(inputs.pred_set_id),
            "pivot_ontology_snapshot_id": str(inputs.pivot_snapshot_id),
            # Under its current name: a window built before the renaming stores the
            # earlier one (protea.core.earlier_names.WINDOW_MODES).
            "mode": earlier_names.current(
                earlier_names.WINDOW_MODES,
                str((inputs.eval_set.stats or {}).get("mode", "same_snapshot")),
            ),
            "obo_url": inputs.snapshot.obo_url,
            # Which rule produced the scored term universe, and how big it
            # came out. Two runs under different rules score different
            # quantities, so a run that does not say which one it used leaves
            # the difference to be guessed from the number.
            "toi_rule": inputs.toi_rule,
            "toi_terms": len(inputs.toi_go_ids),
        },
        "info",
    )
    emit(
        "evaluate_prediction_set.delta_done",
        None,
        {
            "nk_proteins": inputs.data.nk_proteins,
            "lk_proteins": inputs.data.lk_proteins,
            "pk_proteins": inputs.data.pk_proteins,
        },
        "info",
    )


class StagedInputs(NamedTuple):
    """What the staging step produced, named.

    It had no name, so the function that consumes it took eleven arguments and
    the size guard was right to object: a parameter list that long is usually a
    missing noun. These four values are exactly what staging writes or resolves,
    and nothing else in the pipeline produces them.
    """

    obo_path: str
    ia_path: str | None
    gt_paths: dict[str, str]
    toi_path: str


def bundle_run_context(
    p: EvaluatePredictionSetPayload,
    ctx: _PipelineCtx,
    artifacts_root: Path,
    staged: StagedInputs,
    emit: EmitFn,
) -> EvaluatorRunContext:
    """Name what was staged, and nothing else.

    Every field here is a value the staging step already produced, so this
    is the one place where a caller can see the whole cafaeval input surface
    at once, including the three frame markers that have to travel with the
    grid artefact or two runs under different frames publish as a method
    difference.
    """
    inputs = ctx.inputs
    return EvaluatorRunContext(
        artifacts_root=artifacts_root,
        obo_path=staged.obo_path,
        nk_path=staged.gt_paths["nk"],
        lk_path=staged.gt_paths["lk"],
        pk_path=staged.gt_paths["pk"],
        pk_known_path=staged.gt_paths["pk_known"],
        ia_path=staged.ia_path,
        toi_path=staged.toi_path,
        shared_pred_dir=os.path.join(str(artifacts_root), "predictions"),
        ontology_snapshot_id=str(inputs.snapshot.id),
        evaluation_set_id=str(inputs.eval_set_id),
        information_accretion_frame=ia_frame(p, staged.ia_path, emit),
        th_step=p.th_step,
        score_reading=p.score_reading,
        max_terms=p.max_terms,
        outside_the_declared_coverage=inputs.outside_the_declared_coverage,
    )
