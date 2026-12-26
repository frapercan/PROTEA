"""Score a prediction set on a window with the CAFA evaluator, cell by cell.

| **How to invoke this:** see *Run a CAFA evaluation* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``EvaluationSet``, ``EvaluationResult`` (see *Evaluation* in :doc:`/architecture/data_model`).
| **Protocol:** :doc:`/architecture/evaluation` for the NK/LK/PK semantics.

Runs the ``cafaeval`` evaluator against NK, LK, and PK ground-truth settings
for a given ``EvaluationSet`` × ``PredictionSet`` pair. Persists an
``EvaluationResult`` row with per-namespace Fmax, precision, recall, τ, and
coverage for each setting.

It scores what a method stored and nothing else: the prediction set's
``method_score``, read as it is. Scoring a transfer method's candidates,
cutting them to a depth, reranking them, grafting InterPro onto them and
honouring the bank's denials are the method's work, done when it predicts and
written in its prediction set's record (:doc:`/architecture/scoring`). A set
that stores candidates without scores is refused before anything is staged.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``evaluation_set_id``
     - *(required)*
     - UUID of the ``EvaluationSet`` to evaluate against.
   * - ``prediction_set_id``
     - *(required)*
     - UUID of the ``PredictionSet`` whose stored scores are evaluated.
   * - ``ia_file``
     - ``null``
     - Path to an Information Accretion (IA) TSV file (two columns:
       ``go_id``, ``ia_value``). When provided, ``cafaeval`` weights each
       GO term by its IC so rare, specific terms count more than common,
       easy-to-predict ones. Without this file ``cafaeval`` runs with
       uniform IC=1, which inflates Fmax. For CAFA6 evaluations use the
       ``IA_cafa6.tsv`` file shipped with the benchmark.

Retired in the closure (steps 4 and 5, 2026-11-20 and 21), with where the work
happens now. A payload that still carries one of these with a value is refused
with the pointer; one that carries it empty asked for nothing and is accepted.

- ``scoring_config_id``, ``max_distance``, ``max_k_position``,
  ``max_sequence_rank``: ``score_prediction_set`` takes the configuration and
  the cut, and stores the scores as a set of their own.
- ``reranker_id_nk``, ``reranker_id_lk``, ``reranker_id_pk``, ``rerankers``:
  a reranker runs when the method predicts, and its score is stored as the
  row's ``method_score``.
- ``interpro_graft`` and its files and weight: the InterPro BP graft runs when
  predicting, on top of a reranker, and the record says so.
- ``softprop``: the platform no longer propagates scores; a method that
  propagates its scores stores them propagated.
- ``toi_file``, ``toi_rule``: the terms of interest are the window's. The
  evaluator scores over the terms its gain rule names, and records the rule,
  the count and the file's sha256 on the result.
- ``restrict_gt_to_predicted``: the population is the window's. Every target
  counts, an unpredicted one as a failure, with coverage beside the number, as
  LAFA scores, and the result records it as ``results.population``. A request
  that passed ``false`` asked for exactly that and is accepted.

.. rubric:: Execution flow

.. code-block:: text

   1. load EvaluationSet + PredictionSet + OntologySnapshot from DB, and read the
      set's declared coverage (refused when malformed)
   2. compute_evaluation_data(): same delta as generate_evaluation_set; a setting the
      set declares outside its coverage is checked to hold none of its rows
   3. download OBO file from snapshot.obo_url to a temp directory
   4. write ground-truth TSVs, the window's whole truth: gt_NK.tsv, gt_LK.tsv,
      gt_PK.tsv, pk_known_terms.tsv, and the window's terms of interest
   5. write predictions in CAFA format (protein, go_id and score, separated by tabs): the
      stored method_score of the delta proteins, as stored, at four decimals
   6. session.commit(): releases DB connection before cafaeval forks workers
   7. for each setting in (NK, LK, PK) the set covers:
      a. NK pass: cafa_eval(obo, predictions/, gt_NK.tsv)
      b. LK pass: cafa_eval(obo, predictions/, gt_LK.tsv)
      c. PK pass: cafa_eval(obo, predictions/, gt_PK.tsv, exclude=pk_known_terms.tsv)
      d. parse per-namespace Fmax / precision / recall / τ / coverage
      e. write cafaeval outputs (the curve, the best tables) and the
         per-protein grid into the staging directory
   8. store them through the configured ``ArtifactStore``: the run's own
      files under ``eval_artifacts/<result>/``, each window input once under
      ``eval_inputs/<sha256>`` (skipped when another result already stored
      those bytes), and the prediction file nowhere: its sha256 is recorded
      and a copy is rebuilt from the prediction set when one is asked for
   9. INSERT EvaluationResult row with results dict (NK → {BPO, MFO, CCO}),
      beside the terms of interest, the population it was scored over and the
      settings outside the set's declared coverage
   10. return OperationResult(result={evaluation_result_id, results})

.. rubric:: What a result stores

``results.artifacts`` records every file the run staged, in three kinds
(``protea.core.operations._evaluation_inputs``):

- ``keys`` and ``sha256``: the files only the run produces, stored under the
  result's own prefix: each setting's ``evaluation_all.tsv``, its
  ``evaluation_best_*.tsv`` tables and its ``per_protein_grid.parquet``.
  Deleting the result deletes these.
- ``shared_inputs``: the window's inputs (``gt_NK.tsv``, ``gt_LK.tsv``,
  ``gt_PK.tsv``, ``pk_known_terms.tsv``, ``terms_of_interest.txt``), each the
  same bytes for every result on the window, so each stored once under
  ``eval_inputs/<sha256>``; the record maps the path under the result to the
  key and the sha256. Deleting a result never deletes them.
- ``rebuilt_on_demand``: the prediction file, ``predictions/predictions.tsv``,
  not stored: its bytes are the set's stored scores as the run read them, and
  its sha256 is recorded so a rebuilt copy can be checked.

``artifacts.zip`` and the route for one recorded file read each file from the
store when it is there and otherwise rebuild it through the writer that
staged it, refusing (``409``) a rebuilt file whose sha256 differs from the
recorded one. Until 2026-11-30 every result stored all of them under its own
prefix, with ``known_terms.tsv`` (read by nothing; the window serves its known
terms from its truth) and a single-threshold ``per_protein.parquet`` beside the
grid; on the development store those copies were 49.45 GB of 51.07 GB.
``scripts/delete_rebuildable_evaluation_inputs.py`` deletes the ones it can
prove rebuildable, read only unless ``--delete`` is given.

.. rubric:: A set's declared coverage

A set may declare the knowledge categories it writes rows for, in its ``meta`` under
``covered_knowledge_categories`` (:mod:`protea.core.declared_coverage`): co-annotation
writes no row for a target without knowledge, and declares limited and partial
knowledge. A setting outside the declaration is scored nowhere, once the set is shown to
hold no row on its targets (a (protein, aspect) of its truth, by the pivot's aspects; a
row there fails the job and names the count): no evaluator runs for it, no file is
written for it, and ``results.knowledge_categories_outside_the_declared_coverage``
records, per setting, its knowledge category, its targets and where the declaration was
read (the set and its meta key). A setting the set covers that scores nothing still
fails the job. A set that declares nothing covers all three settings, and its result is
what it always was, without the key. A declaration that is not a non-empty list of
distinct knowledge categories is refused before anything is computed.

.. rubric:: PK known-terms

For the PK pass, ``pk_known_terms.tsv`` is passed to ``cafa_eval`` as the
``-known`` (``exclude``) argument. This file contains all experimental
annotations from the *old* snapshot for PK proteins in the relevant namespace.
``cafaeval`` uses this to exclude known annotations from scoring; methods
that simply repeat prior annotations receive no credit for PK predictions.

.. rubric:: SIGTERM handling

``cafaeval`` uses Python ``multiprocessing.Pool`` internally. Before each
``cafa_eval()`` call, the operation temporarily resets ``SIGTERM`` and
``SIGINT`` handlers to defaults so that forked pool workers can be terminated
cleanly. The original handlers are restored afterwards.
"""

from __future__ import annotations

import os
import tempfile
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import refuse_uncertifiable_encoding
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.declared_coverage import OUTSIDE_THE_DECLARED_COVERAGE
from protea.core.evaluation import load_evaluation_data_for_set
from protea.core.ia import PROPAGATE_RELATIONS, strongly_connected_components
from protea.core.operations import _evaluate_prediction_set_artifacts as _artifacts
from protea.core.operations import _evaluate_prediction_set_coverage as _coverage
from protea.core.operations import _evaluate_prediction_set_data_helpers as _data
from protea.core.operations import _evaluate_prediction_set_summary as _summary
from protea.core.operations._band_guard import refuse_if_the_band_is_foreign
from protea.core.operations._evaluate_prediction_set_driver import (
    EvaluatorRunContext,
    evaluate_all_settings,
)

# Re-exports for backwards compatibility with existing imports.
# Helpers live in ``_evaluate_prediction_set_helpers`` so this file can stay close
# to the master-plan v3.2 §3 LOC ceiling (<800).
from protea.core.operations._evaluate_prediction_set_helpers import (  # noqa: F401
    _NS_LABELS,
    _NS_SHORT,
    _NUMERIC_ORM_COLS,
    ResultRow,
    _patch_query_known_features,
    _record_from_pred,
    artifacts_record,
    build_result_row,
    eval_artifact_key,
    verified_inputs_record,
)
from protea.core.operations._evaluate_prediction_set_payload import EvaluatePredictionSetPayload
from protea.core.operations._evaluate_prediction_set_scale import read_and_report
from protea.core.operations._evaluate_prediction_set_setup import (  # noqa: F401
    StagedInputs,
    _emit_evaluation_setup_events,
    _EvalInputs,
    _PipelineCtx,
    bundle_run_context,
    population_record,
    terms_of_interest_record,
    window_terms_of_interest,
)
from protea.core.operations._evaluation_artifacts import (
    resolve_ia_file,
    resolve_obo,
)
from protea.core.operations._evaluation_inputs import (
    StoredEvaluationFiles,
    store_evaluation_files,
)
from protea.core.operations._holdout_guard import Claim, refuse_if_it_reads_the_holdout
from protea.core.operations._method_score_predictions import refuse_unless_scored
from protea.core.operations.seal_evaluation_frames import seal_one
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import ArtifactStore, get_artifact_store

#: The keys of a result that are not settings: what was uploaded, the terms and
#: the population the settings were scored over, and the settings the set declares
#: outside its coverage, which were not scored.
_NOT_SETTINGS: tuple[str, ...] = (
    "artifacts",
    "terms_of_interest",
    "population",
    OUTSIDE_THE_DECLARED_COVERAGE,
)

#: The leakage role a result takes from its window's role when the request names
#: none. A frame's fitting (``training``) and selection (``validation``) windows
#: feed selection, as ADR-D40's ``valid`` does; ADR-D40's ``test`` and the
#: held-out test (``held_out_test``) are tests. A role not listed derives nothing,
#: and the result is left unstamped.
DERIVED_LEAKAGE_ROLES: dict[str, str] = {
    "valid": "select",
    "test": "test",
    "training": "select",
    "validation": "select",
    "held_out_test": "test",
}


def _refuse_a_cyclic_snapshot(session: Session, snapshot: Any, emit: EmitFn) -> None:
    """Refuse a snapshot whose True Path Rule edges close a cycle, by name.

    cafaeval cannot score one. ``Graph.top_sort`` is Kahn's algorithm and raises
    ``Exception("The sparse matrix doesn't represent an acyclic graph")`` from
    inside ``Graph.__init__``, so the run dies while parsing the OBO, with a
    message that names neither the snapshot nor a term. Reproduced on the real
    file: ``obo_parser`` on ``releases/2024-06-10`` raises exactly that.

    This says which snapshot and which terms, and says it BEFORE a 31 MB
    download and a ground-truth write. It does not fix anything: condensing the
    cycle for scoring is a separate decision, and until it is taken a cyclic
    snapshot has no score. What it stops is an operator reading an opaque
    exception and looking for the fault in the predictions.

    The check runs against the relationship table rather than the OBO because
    the answer is the same and the table is already indexed by snapshot: no
    parse, no download. ``compute_information_accretion`` CONDENSES the same
    cycles rather than refusing them, because an IA over a condensed component
    is well defined (PR #1011) while a cafaeval traversal order is not yet.
    """
    components = strongly_connected_components(_parent_edges(session, snapshot.id))
    if not components:
        return
    terms = sorted(t for comp in components for t in comp)
    emit(
        "evaluate_prediction_set.cyclic_snapshot",
        None,
        {
            "snapshot_id": str(snapshot.id),
            "obo_version": snapshot.obo_version,
            "components": len(components),
            "terms": terms,
        },
        "error",
    )
    raise ValueError(
        f"ontology snapshot {snapshot.id} ({snapshot.obo_version}) has "
        f"{len(components)} True Path Rule cycle(s) over {len(terms)} terms "
        f"({', '.join(terms[:8])}); cafaeval's top_sort cannot order it, so "
        f"this transition cannot be scored. The IA of the same snapshot CAN be "
        f"computed: compute_information_accretion condenses the cycles."
    )


def _parent_edges(session: Session, snapshot_id: Any) -> dict[str, set[str]]:
    """``child -> {parent}`` over the True Path Rule edges of one snapshot."""
    rows = session.execute(
        text(
            "select c.go_id, p.go_id "
            "from go_term_relationship r "
            "join go_term c on c.id = r.child_go_term_id "
            "join go_term p on p.id = r.parent_go_term_id "
            "where r.ontology_snapshot_id = :s and r.relation_type in :rels"
        ).bindparams(bindparam("rels", expanding=True)),
        {"s": snapshot_id, "rels": list(PROPAGATE_RELATIONS)},
    )
    parents: dict[str, set[str]] = defaultdict(set)
    for child, parent in rows:
        parents[child].add(parent)
    return dict(parents)


class EvaluatePredictionSetOperation:
    """Runs the CAFA evaluator against NK, LK and PK settings.

    It scores what a method stored and nothing else: the prediction set's
    ``method_score``, read as it is. Scoring candidates, reranking them,
    cutting them to a depth or filtering them is the method's work, done when
    it predicts (``score_prediction_set``, a reranker at prediction time) and
    written in its record; a set that stores candidates without scores is
    refused before anything is staged.

    Steps:

    1. Load ``EvaluationSet`` and ``PredictionSet`` from DB.
    2. Compute evaluation data (delta NK/LK + known terms) with full
       NOT propagation.
    3. Download the OBO file from the ontology snapshot URL.
    4. Resolve the Information Accretion (IA) file: if ``ia_file`` is set
       in the payload, use that path directly; otherwise, if the
       ``OntologySnapshot`` has an ``ia_url``, download it to a temporary
       file; if neither is set, cafaeval runs with uniform IC=1. IA weights
       make rare GO terms count more than common ones and are recommended
       for publishable evaluations.
    5. Write temp files: the ground truth of NK, LK and PK, PK's known
       terms, the terms of interest, and the method's stored scores (CAFA
       format).
    6. Call ``cafa_eval`` for each setting (NK, LK, PK).
    7. Parse per-namespace Fmax / precision / recall / coverage from
       results.
    8. Store what the run produced under the result's prefix, and each
       window input once under its content's key; the prediction file is
       not stored, and is rebuilt from the set when asked for
       (:mod:`._evaluation_inputs`).
    9. Persist an ``EvaluationResult`` row with all metrics.
    """

    name = "evaluate_prediction_set"
    description = (
        "Run the CAFA evaluator (NK/LK/PK) against an EvaluationSet using a "
        "PredictionSet, optionally weighted by Information Accretion."
    )

    def summarize_payload(self, payload: dict[str, Any], *, session: Session | None = None) -> str:
        return _summary.summarize_payload(payload or {}, session)

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = EvaluatePredictionSetPayload.model_validate(contract_payload(payload))
        inputs = self._load_evaluation_inputs(session, p, emit)
        self._stamp_window_role(inputs.eval_set, p.window_role, emit)
        # Before the pipeline: a leakage role the window refuses is refused
        # before anything is staged or scored.
        provenance = self._build_eval_provenance(p, inputs.eval_set)
        # Pre-generate result_id so the artifact-store prefix matches the DB row.
        result_id = uuid.uuid4()
        artifact_store = get_artifact_store(load_settings(Path(__file__).resolve().parents[3]))
        ctx = _PipelineCtx(inputs=inputs, result_id=result_id, artifact_store=artifact_store)
        results = self._run_evaluation_pipeline(session, p, ctx, emit)
        eval_result = build_result_row(
            ResultRow(
                result_id=result_id,
                inputs=inputs,
                payload=payload,
                results=results,
                provenance=provenance,
            )
        )
        session.add(eval_result)
        session.flush()
        frame_seal = seal_one(session, result_id, emit)
        outside = inputs.outside_the_declared_coverage
        emit(
            "evaluate_prediction_set.done",
            None,
            {
                "evaluation_result_id": str(result_id),
                "frame_digest": frame_seal,
                "settings_evaluated": [k for k in results if k not in _NOT_SETTINGS],
                **({"settings_outside_the_declared_coverage": list(outside)} if outside else {}),
                "artifacts_prefix": f"eval_artifacts/{result_id}/",
                "artifacts_count": len((results.get("artifacts") or {}).get("keys") or []),
            },
            "info",
        )
        return OperationResult(result={"evaluation_result_id": str(result_id), "results": results})

    @staticmethod
    def _load_evaluation_inputs(
        session: Session, p: EvaluatePredictionSetPayload, emit: EmitFn
    ) -> _EvalInputs:
        """Validate eval/pred set FKs, compute the delta data, resolve the
        pivot snapshot + terms-of-interest, and emit the start / delta_done
        events that downstream listeners use to gate progress UI."""
        eval_set_id = uuid.UUID(p.evaluation_set_id)
        pred_set_id = uuid.UUID(p.prediction_set_id)
        eval_set = session.get(EvaluationSet, eval_set_id)
        if eval_set is None:
            raise ValueError(f"EvaluationSet {eval_set_id} not found")
        pred_set = session.get(PredictionSet, pred_set_id)
        if pred_set is None:
            raise ValueError(f"PredictionSet {pred_set_id} not found")
        refuse_if_it_reads_the_holdout(
            session,
            eval_set.new_annotation_set_id,
            claim=Claim(p.holdout_waiver, p.prospective_declaration),
            old_annotation_set_id=eval_set.old_annotation_set_id,
            context="scoring at",
            emit=emit,
        )
        refuse_uncertifiable_encoding(session, pred_set, eval_set)
        # Before anything is staged: the evaluator reads stored scores, so a
        # set of candidates without them is refused by name, with the step
        # that scores them, rather than failing deep in the writer.
        refuse_unless_scored(session, pred_set_id)
        # Before anything is computed too: a coverage declaration the evaluator
        # cannot read is refused by name (protea.core.declared_coverage).
        outside = _coverage.settings_outside(pred_set)

        emit("evaluate_prediction_set.computing_delta", None, {}, "info")
        data, pivot_snapshot_id = load_evaluation_data_for_set(session, eval_set)
        snapshot = session.get(OntologySnapshot, pivot_snapshot_id)
        if snapshot is None:
            raise ValueError(f"Pivot OntologySnapshot {pivot_snapshot_id} not found")
        toi_rule, toi_go_ids = window_terms_of_interest(session, eval_set, pivot_snapshot_id)
        inputs = _EvalInputs(
            eval_set_id=eval_set_id,
            pred_set_id=pred_set_id,
            eval_set=eval_set,
            pred_set=pred_set,
            data=data,
            snapshot=snapshot,
            pivot_snapshot_id=pivot_snapshot_id,
            toi_go_ids=toi_go_ids,
            toi_rule=toi_rule,
            outside_the_declared_coverage=outside,
        )
        _emit_evaluation_setup_events(emit, inputs)
        if data.delta_proteins == 0:
            raise ValueError("No delta proteins found; cannot evaluate")
        _coverage.refuse_rows_outside(session, pred_set, data, pivot_snapshot_id, outside, emit)
        return inputs

    @staticmethod
    def _stamp_window_role(eval_set: EvaluationSet, window_role: str | None, emit: EmitFn) -> None:
        """Stamp ``window_role`` onto the EvaluationSet when the payload carries
        one and the set is not already bound. Non-destructive: an existing
        window_role is never overwritten (use generate_evaluation_set's rebind
        path for that). Persisted by the no-op commit in the eval pipeline."""
        if window_role is None or eval_set.window_role is not None:
            return
        eval_set.window_role = window_role
        emit(
            "evaluate_prediction_set.window_role_stamped",
            None,
            {"evaluation_set_id": str(eval_set.id), "window_role": window_role},
            "info",
        )

    @staticmethod
    def _build_eval_provenance(
        p: EvaluatePredictionSetPayload, eval_set: EvaluationSet
    ) -> tuple[str | None, str | None, str | None, dict[str, bool] | None]:
        """Resolve the four EvaluationResult provenance markers (slice
        F-METHOD-EVAL-SURFACE) from the payload:

        - ``leakage_role``: explicit, else derived from the (now possibly
          stamped) EvaluationSet ``window_role`` (:data:`DERIVED_LEAKAGE_ROLES`:
          the fitting and selection windows of a frame, and ADR-D40's 'valid',
          feed selection; ADR-D40's 'test' and the held-out test are tests). A
          result on the held-out test is a test whatever the request says, so a
          request for another leakage role is refused: the role is what keeps
          the result out of every fit and selection.
        - ``arms_enabled``: as the caller labels the method, or None. It is no
          longer derived: the evaluator runs no arm, and what the method ran is
          in its prediction set's record.
        """
        leakage_role = p.leakage_role
        if eval_set.window_role == "held_out_test" and leakage_role not in (None, "test"):
            raise ValueError(
                f"evaluation set {eval_set.id} is a held-out test (window_role "
                f"'held_out_test'), so its results carry the leakage role 'test'; the "
                f"request asked for {leakage_role!r}, which would let a fit or a selection "
                "read them"
            )
        if leakage_role is None:
            leakage_role = DERIVED_LEAKAGE_ROLES.get(eval_set.window_role or "")
        return p.frame, p.temporal_window, leakage_role, p.arms_enabled

    def _run_evaluation_pipeline(
        self,
        session: Session,
        p: EvaluatePredictionSetPayload,
        ctx: _PipelineCtx,
        emit: EmitFn,
    ) -> dict[str, Any]:
        """Stage cafaeval inputs in a tempdir, run the per-setting evaluator,
        upload artifacts, return the merged results dict (with ``artifacts``)."""
        with tempfile.TemporaryDirectory(prefix="protea_evaluation_") as tmpdir:
            artifacts_root = Path(tmpdir) / "artifacts"
            artifacts_root.mkdir(parents=True, exist_ok=True)
            run_data = self._stage_evaluator_inputs(session, p, ctx, artifacts_root, emit)
            # No-op commit: releases the DB connection back to the pool before
            # cafaeval forks worker processes via multiprocessing.Pool. Forked
            # children would otherwise inherit SQLAlchemy connection-pool
            # locks, causing an indefinite deadlock on first use. commit()
            # (vs session.close()) keeps ORM objects so BaseWorker can still
            # update job.status after execute().
            session.commit()
            results = evaluate_all_settings(ctx=run_data, emit=emit)
            self._record_outside(results, ctx.inputs)
            stored = self._upload_artifacts(ctx.artifact_store, ctx.result_id, artifacts_root, emit)
            # The ontology and the accretion table were verified by digest as they
            # were resolved; the result has to say WHICH ones, or a figure cannot
            # name what propagated and what weighted it (verified_inputs_record).
            ia_set = (
                session.get(InformationAccretionSet, uuid.UUID(p.information_accretion_set_id))
                if p.information_accretion_set_id
                else None
            )
            results["artifacts"] = artifacts_record(
                stored.owned,
                stored.shared_inputs,
                stored.rebuilt_on_demand,
                verified_inputs_record(ctx.inputs.snapshot, ia_set),
            )
            results["terms_of_interest"] = terms_of_interest_record(
                ctx.inputs.toi_rule, ctx.inputs.toi_go_ids, run_data.toi_path
            )
            results["population"] = population_record(ctx.inputs.data)
            # How the scores were read before cafaeval thresholded them (ADR-D55,
            # section 6) and on which grid: two results of one scored set can
            # differ in these alone, and the record has to say which is which.
            results["reading"] = {"score_reading": p.score_reading, "th_step": p.th_step}
            return results

    @staticmethod
    def _record_outside(results: dict[str, Any], inputs: _EvalInputs) -> None:
        """Record each setting the set declares outside its coverage; nothing when none is.

        Under its own key, never as a setting: a reader that finds no metrics for a
        setting reads this key before it reads a failure (protea.core.declared_coverage).
        """
        if inputs.outside_the_declared_coverage:
            results[OUTSIDE_THE_DECLARED_COVERAGE] = _coverage.outside_record(
                inputs.pred_set_id, inputs.data, inputs.outside_the_declared_coverage
            )

    def _stage_evaluator_inputs(
        self,
        session: Session,
        p: EvaluatePredictionSetPayload,
        ctx: _PipelineCtx,
        artifacts_root: Path,
        emit: EmitFn,
    ) -> EvaluatorRunContext:
        """Download OBO and IA, restrict the ground truth, write its files.

        The bundling is separate. The docstring used to join the two with an
        "and", which is usually where a method has two jobs: staging touches the
        filesystem and the store, and bundling only names what was staged.
        """
        inputs = ctx.inputs
        _refuse_a_cyclic_snapshot(session, inputs.snapshot, emit)
        tmpdir = str(artifacts_root.parent)
        obo_path = resolve_obo(tmpdir, inputs.snapshot, emit)
        ia_path = self._resolve_and_gate_ia(tmpdir, inputs.snapshot, p, emit, session)
        data = inputs.data
        gt_paths = _data.write_ground_truth_files(artifacts_root, data)
        toi_path = self._write_terms_of_interest(artifacts_root, inputs.toi_go_ids, emit)

        delta_proteins = set(data.nk) | set(data.lk) | set(data.pk)
        emit(
            "evaluate_prediction_set.writing_predictions",
            None,
            {"delta_proteins": len(delta_proteins)},
            "info",
        )
        self._write_shared_prediction_file(session, ctx, artifacts_root, delta_proteins)
        # Read once, here: every setting reads this file.
        read_and_report(
            os.path.join(str(artifacts_root), "predictions", "predictions.tsv"),
            reading=p.score_reading,
            th_step=p.th_step,
            label="shared",
            emit=emit,
        )
        return bundle_run_context(
            p,
            ctx,
            artifacts_root,
            StagedInputs(obo_path, ia_path, gt_paths, toi_path),
            emit,
        )

    @staticmethod
    def _write_terms_of_interest(artifacts_root: Path, toi_go_ids: list[str], emit: EmitFn) -> str:
        """Write the window's terms of interest where cafaeval and the artifacts read them."""
        toi_path = os.path.join(str(artifacts_root), "terms_of_interest.txt")
        _data.write_terms_of_interest(toi_path, toi_go_ids, emit=emit)
        return toi_path

    @staticmethod
    def _write_shared_prediction_file(
        session: Session,
        ctx: _PipelineCtx,
        artifacts_root: Path,
        delta_proteins: set[str],
    ) -> None:
        """Write the one predictions.tsv every setting reads: the stored scores."""
        pred_dir = os.path.join(str(artifacts_root), "predictions")
        os.makedirs(pred_dir, exist_ok=True)
        _artifacts.write_predictions(
            session,
            _artifacts.WritePredictionsContext(
                pred_set_id=ctx.inputs.pred_set_id,
                delta_proteins=delta_proteins,
                path=os.path.join(pred_dir, "predictions.tsv"),
            ),
        )

    @staticmethod
    def _resolve_and_gate_ia(
        tmpdir: str,
        snapshot: OntologySnapshot,
        p: EvaluatePredictionSetPayload,
        emit: EmitFn,
        session: Session | None = None,
    ) -> str | None:
        """Resolve the IA table and apply the band guard to it, in that order."""
        ia_path = resolve_ia_file(
            tmpdir,
            snapshot,
            p.ia_file,
            emit,
            session,
            p.information_accretion_set_id,
        )
        # The guard gets the SOURCE, not the tempfile: a downloaded copy is
        # always called ia.tsv and would tokenise to that. A set pinned by id is
        # checked by the content sha256 its row records (the digest
        # resolve_ia_from_set has just verified the bytes against), and its
        # canonical key, which still resolves the rows pinned before the digest.
        refuse_if_the_band_is_foreign(
            p.band,
            snapshot,
            p.ia_file,
            emit,
            session=session,
            ia_set_id=p.information_accretion_set_id,
        )
        return ia_path

    @staticmethod
    def _upload_artifacts(
        artifact_store: ArtifactStore,
        result_id: uuid.UUID,
        artifacts_root: Path,
        emit: EmitFn,
    ) -> StoredEvaluationFiles:
        """Store what the run staged, each kind of file where it belongs.

        The run's own files go under the result's prefix, each window input once
        under its content's key, and the prediction file nowhere: its digest is
        recorded and a copy is rebuilt from the set when one is asked for
        (:mod:`._evaluation_inputs`). Every digest is read from the file before
        the upload, so the record names the bytes written.
        """
        stored = store_evaluation_files(artifact_store, result_id, artifacts_root)
        emit(
            "evaluate_prediction_set.artifacts_uploaded",
            None,
            {
                "count": len(stored.owned),
                "prefix": f"eval_artifacts/{result_id}/",
                "shared_inputs": len(stored.shared_inputs),
                "shared_inputs_written": stored.shared_inputs_written,
                "rebuilt_on_demand": sorted(stored.rebuilt_on_demand),
            },
            "info",
        )
        return stored

    # Backwards-compat shims: tests patch and call these names. The bodies
    # live in ``_evaluate_prediction_set_artifacts``; these instance methods delegate so
    # ``mock.patch.object(op, "_download_obo")`` and direct
    # ``self.op._download_obo(...)`` invocations continue to work.

    def _download_obo(self, url: str, dest: str) -> None:
        _artifacts.download_obo(url, dest)

    def _download_tsv(self, url: str, dest: str) -> None:
        _artifacts.download_tsv(url, dest)

    def _write_gt(self, annotations: dict[str, set[str]], path: str) -> None:
        _artifacts.write_gt(annotations, path)

    def _write_predictions(self, *args: Any, **kwargs: Any) -> None:
        _artifacts.write_predictions(*args, **kwargs)

    def _parse_results(self, dfs_best: dict) -> dict[str, Any]:
        return _artifacts.parse_results(dfs_best)
