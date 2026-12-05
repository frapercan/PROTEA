"""``PredictGOTermsBatchOperation`` and its execute-time helper context types.

Extracted from the monolithic ``predict_go_terms.py`` as part of T2B.6.
T2B.4 then lifted the reranker scoring path out of the
``_RerankerMixin`` hierarchy into the compositive
:class:`protea.core.operations.predict_go_terms._reranker_scorer.RerankerScorer`,
so the orchestrator now collaborates with the scorer through a
constructor-injected instance instead of through MRO.

F2C.5c (the orchestrator collapse) moves the unified-pool, aspect-
separated, post-KNN, and chunked-publish bulk-logic helpers out into
sibling modules (:mod:`._unified_path`, :mod:`._aspect_helpers`,
:mod:`._post_knn_pipeline`, :mod:`._store`). The orchestrator keeps
short delegate methods so existing unit tests that ``patch.object`` on
:class:`PredictGOTermsBatchOperation` keep working without churn, while
the class itself drops well below the master plan §3 500-LOC ceiling.

Runs the KNN + GO transfer pipeline for one batch of query proteins. As
of F2C.5 the heavy lifting is delegated to
``protea_method.pipeline.predict()`` (``protea-method >= 0.2.0``); the
in-tree adapter ``protea.core.operations._predict_go_terms_adapter``
re-derives PROTEA-only fields from the ``PredictDiagnostics`` the
unified path returns.

1. Loads query embeddings from the DB.
2. Resolves the reference cache (process-level float16 array; loaded from disk
   at ``data/ref_cache/<embedding_config>__<annotation_set>_*.npy`` if present,
   otherwise streamed from PostgreSQL in chunks of 2 000 rows and persisted).
3. Calls ``protea_method.pipeline.predict()`` with
   ``return_diagnostics=True``: per-aspect KNN search via numpy or
   FAISS (``Flat`` / ``IVFFlat`` / ``HNSW``) using the configured metric
   (``cosine`` or ``l2``), neighbour vote accumulation, and optional
   ancestor expansion live in the pure inference library.
4. The PROTEA adapter walks ``neighbors_by_aspect`` and
   ``go_map_by_aspect`` to attach ``prediction_set_id``,
   ``ref_protein_accession``, ``qualifier``, ``evidence_code`` plus the
   legacy re-ranker aggregates (``k_position``, ``go_term_frequency``,
   ``ref_annotation_density``, ``neighbor_distance_std``,
   ``neighbor_vote_fraction``). Optional alignment features (NW/SW via
   ``parasail``) and taxonomic features (``ete3`` NCBITaxa) are
   computed on top, plus the ``v6_features`` shim
   (``enrich_v6_features``) when ``compute_v6_features=true``.
5. Records every neighbour the search returned for each query, per ranked list
   (an aspect, or ``*`` for the one list of a unified search), in
   ``prediction_neighbourhood``: the lists the vote tally walked, nearest first,
   with each neighbour's accession, distance and rank in distinct sequences,
   written before any candidate is dropped and in one ``INSERT ... ON CONFLICT
   DO NOTHING`` per batch (``_neighbourhood_record``). The batch's transaction
   commits before its store messages are published, so the record of every
   query is stored before the last chunk can close the job. The receipt says
   ``neighbourhoods_recorded``; the event ``predict_go_terms_batch.neighbourhoods``
   and the batch's result (``neighbourhoods_recorded``) count the records written.
6. Drops what the bank denies about each query (:mod:`protea.core.denials`).
   A neighbour all of whose candidates are denied stays in the record, which the
   similarity-weighted vote divides by (:doc:`/architecture/scoring`).
7. Publishes a ``StorePredictions`` message to ``protea.predictions.write``.

GPU is not required: KNN search runs on CPU unless a FAISS GPU index is
configured at process startup. The re-ranker (``booster``) is applied
*after* ancestor expansion by the injected
:class:`~protea.core.operations.predict_go_terms._reranker_scorer.RerankerScorer`
collaborator (T2B.4), not inside ``protea_method.pipeline.predict``,
so the historical scoring order remains bit-exact.
"""

from __future__ import annotations

import time
import uuid
from typing import Any, NamedTuple
from uuid import UUID

import numpy as np
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core.code_revision import (
    ForeignRevisionError,
    code_revision,
    dependency_conflicts,
    dependency_revisions,
    is_identifying,
    revisions_conflict,
)
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.feature_enricher import enrich_v6_features
from protea.core.operations._predict_go_terms_adapter import (
    AdapterResult,
    call_pipeline_predict,
)
from protea.core.operations.predict_go_terms import (
    _aspect_helpers as _aspect,
)
from protea.core.operations.predict_go_terms import (
    _fused_cosine as _fused,
)
from protea.core.operations.predict_go_terms import (
    _post_knn_pipeline as _post_knn,
)
from protea.core.operations.predict_go_terms import (
    _residue_words as _words,
)
from protea.core.operations.predict_go_terms import (
    _store as _store_mod,
)
from protea.core.operations.predict_go_terms import (
    _stored_sparse,
)
from protea.core.operations.predict_go_terms import (
    _unified_path as _unified,
)
from protea.core.pca_cache import _load_or_fit_pca_state
from protea.core.utils import contract_payload
from protea.core.vector_storage import is_sparse

# The unified-pool and post-KNN paths delegate to ``call_pipeline_predict``,
# ``_load_or_fit_pca_state``, and ``enrich_v6_features``. Re-export those
# symbols on this module so existing unit tests that patch the legacy
# ``protea.core.operations.predict_go_terms._batch_op.<name>`` paths keep
# working without churn (F2C.5c compatibility).
__all__ = (
    "PredictGOTermsBatchOperation",
    "_load_or_fit_pca_state",
    "call_pipeline_predict",
    "enrich_v6_features",
)
from protea.core.operations._neighbourhood_record import record_neighbourhoods
from protea.core.operations._parent_guard import parent_cancelled
from protea.core.operations.predict_go_terms._batch_op_feature import _FeatureLoadingMixin
from protea.core.operations.predict_go_terms._batch_op_reference import _ReferenceMixin
from protea.core.operations.predict_go_terms._common import (
    AspectSeparatedKnnContext,
    PredictGOTermsBatchPayload,
    _UnifiedPredictContext,
)
from protea.core.operations.predict_go_terms._reranker_scorer import RerankerScorer
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig


class _BatchExecCtx(NamedTuple):
    """Static identifiers for one ``PredictGOTermsBatchOperation.execute`` call."""

    p: PredictGOTermsBatchPayload
    parent_job_id: UUID
    prediction_set_id: uuid.UUID
    embedding_config_id: uuid.UUID
    annotation_set_id: uuid.UUID


class _QueryBatch(NamedTuple):
    """Per-batch query inputs used by KNN dispatch + v6 enrichment."""

    valid_accessions: list[str]
    query_embeddings: np.ndarray


class _KnnResult(NamedTuple):
    """KNN dispatch outcome shared between v6 enrichment and ancestor expansion.

    Carries the query batch alongside the predictions so the v6 enrichment
    helper can reuse it without an extra parameter, and every neighbour the
    search returned (``_neighbourhood_record``), which the batch records before
    any candidate is dropped.
    """

    prediction_dicts: list[dict[str, Any]]
    v6_ctx: dict[str, Any] | None
    query_batch: _QueryBatch
    neighbourhoods: tuple[dict[str, Any], ...] = ()


class PredictGOTermsBatchOperation(
    _ReferenceMixin,
    _FeatureLoadingMixin,
):
    """CPU batch worker: KNN search + GO annotation transfer for one query chunk.

    Reference embeddings and their GO annotations are loaded from DB on
    first access and cached at the process level (_REF_CACHE).  Subsequent
    batch messages reuse the cached reference without any DB round-trip.

    Result is published to ``protea.predictions.write`` for bulk DB
    insertion. The reranker scoring path is delegated to an injected
    :class:`RerankerScorer` collaborator (T2B.4). The unified-pool,
    aspect-separated, post-KNN and chunked-publish helpers live in
    sibling modules (F2C.5c orchestrator collapse).
    """

    name = "predict_go_terms_batch"
    description = (
        "CPU child job: KNN search and GO annotation transfer for one query "
        "chunk; result is forwarded to store_predictions."
    )

    def __init__(self, reranker_scorer: RerankerScorer | None = None) -> None:
        self._reranker_scorer = reranker_scorer or RerankerScorer(
            attach_aspect=self._attach_go_term_aspect,
            attach_category=self._attach_query_category,
        )

    def _attach_query_category(
        self,
        session: Session,
        annotation_set_id: uuid.UUID,
        prediction_dicts: list[dict[str, Any]],
    ) -> dict[str, int]:
        """Assign each candidate a CAFA category from the protein's t0 known terms.

        Bound here (not on the scorer) so the category loader reuses this op's
        ``_load_annotations_for`` chunked annotation reader, matching how
        ``_attach_go_term_aspect`` is injected.
        """
        from protea.core.operations.predict_go_terms._category_dispatch import (
            attach_query_category,
        )

        return attach_query_category(self, session, annotation_set_id, prediction_dicts)

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        p = payload or {}
        n = len(p.get("query_accessions") or [])
        return f"n={n}" if n else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = PredictGOTermsBatchPayload.model_validate(contract_payload(payload))
        ctx = _BatchExecCtx(
            p=p,
            parent_job_id=UUID(p.parent_job_id),
            prediction_set_id=uuid.UUID(p.prediction_set_id),
            embedding_config_id=uuid.UUID(p.embedding_config_id),
            annotation_set_id=uuid.UUID(p.annotation_set_id),
        )
        if self._should_skip_for_parent(session, ctx.parent_job_id, emit):
            return OperationResult(result={"skipped": True})
        self._refuse_foreign_revision(session, ctx, emit)

        ref_data, knn_result, t0 = self._search(session, ctx, emit)
        if knn_result is None:
            return OperationResult(result={"predictions": 0})
        valid_accessions = knn_result.query_batch.valid_accessions
        recorded = self._record_neighbourhoods(session, ctx, knn_result, emit)

        prediction_dicts, reranker_stats = self._run_post_knn_pipeline(
            session, ctx, knn_result, ref_data, emit
        )

        self._emit_done(
            emit,
            valid_accessions=valid_accessions,
            prediction_dicts=prediction_dicts,
            reranker_stats=reranker_stats,
            started_at=t0,
        )
        store_messages = self._chunked_publish(
            parent_job_id=ctx.parent_job_id,
            prediction_set_id=ctx.prediction_set_id,
            prediction_dicts=prediction_dicts,
        )
        self._count_batch_done(session, ctx.parent_job_id, emit)
        return OperationResult(
            result={
                "predictions": len(prediction_dicts),
                "store_chunks": len(store_messages),
                "neighbourhoods_recorded": recorded,
            },
            publish_operations=store_messages,
        )

    @staticmethod
    def _count_batch_done(session: Session, parent_job_id: UUID, emit: EmitFn) -> None:
        """Atomically bump ``meta.batches_completed`` on the parent; never close it.

        THE WRITE STAGE CLOSES THE JOB (ADR-D60, phase 3). This stage used to
        mark the parent ``SUCCEEDED`` when the last batch was COMPUTED
        (FIX-PREDICT-COORD-CLAIM, 2026-06-01), while that batch's predictions
        were still on their way to ``store_predictions``: the job read as done
        with rows not yet written, or with a write that later failed. The
        closing now happens where the rows land: each batch's final chunk
        advances ``progress_current`` in ``store_predictions``
        (:func:`protea.core.contracts.parent_progress.update_parent_progress`),
        and the parent closes when it reaches ``progress_total``, the number of
        batches. The reason the batch stage took over then (a NULL counter that
        ``NULL + 1`` could never advance) was fixed in that function on
        2026-11-08. This count stays, for whoever reads how far the computing got.
        """
        row = session.execute(
            text(
                "UPDATE job SET meta = jsonb_set("
                "  COALESCE(meta, '{}'::jsonb),"
                "  '{batches_completed}',"
                "  to_jsonb(COALESCE((meta->>'batches_completed')::int, 0) + 1)"
                ") "
                "WHERE id = :pid "
                "RETURNING (meta->>'batches_completed')::int AS done, "
                "          (meta->>'expected_batches')::int AS expected, "
                "          COALESCE((meta->>'batches_completed')::int, 0)"
                "            >= COALESCE((meta->>'expected_batches')::int, 2147483647)"
                "            AS all_computed"
            ),
            {"pid": parent_job_id},
        ).first()
        if row is not None and row.all_computed:
            emit(
                "predict_go_terms.batches_computed",
                None,
                {"batches_completed": row.done, "expected_batches": row.expected},
                "info",
            )

    @staticmethod
    def _refuse_foreign_revision(session: Session, ctx: _BatchExecCtx, emit: EmitFn) -> None:
        """Refuse to write into a set that different code opened.

        Two comparisons, because the repository commit does not identify the
        code: PROTEA pins six sibling packages by git commit, and a node can
        hold the right tree with a stale sibling whose version string did not
        move, which is exactly what happened on 2026-08-29.

        Each comparison is one-sided on purpose. A conflict is only declared
        when both sides name something that can be checked out again, so a
        dirty tree, a checkout without git, or an installer that left no
        witness never fails a batch. It emits a warning instead, because
        "cannot be verified" and "verified equal" have to be different words in
        the job stream: the run this guard exists for reported success, and a
        guard that quietly passed when it could not look would have reported
        success too.
        """
        stored = session.execute(
            text("SELECT meta FROM prediction_set WHERE id = :sid"),
            {"sid": ctx.prediction_set_id},
        ).scalar()
        # Anything that is not an object carries no revision, which includes a
        # set that is not there. Reading the keys here rather than in SQL keeps
        # the two questions this asks in one place.
        meta = stored if isinstance(stored, dict) else {}
        recorded_revision = meta.get("code_revision")
        recorded_deps = meta.get("dependency_revisions")
        running_revision = code_revision()
        differing = dependency_conflicts(recorded_deps, dependency_revisions())

        if revisions_conflict(recorded_revision, running_revision) or differing:
            fields = {
                "recorded": recorded_revision,
                "running": running_revision,
                "dependencies": {k: list(v) for k, v in differing.items()},
            }
            emit("predict_go_terms_batch.foreign_revision", None, fields, "error")
            raise ForeignRevisionError(
                _foreign_revision_message(
                    ctx.prediction_set_id, recorded_revision, running_revision, differing
                )
            )

        if not (is_identifying(recorded_revision) and is_identifying(running_revision)):
            emit(
                "predict_go_terms_batch.revision_unverifiable",
                None,
                {"recorded": recorded_revision, "running": running_revision},
                "warning",
            )
        elif not recorded_deps:
            # The repository matched, so the set is not foreign, but it was
            # opened before dependency commits were recorded and a stale
            # sibling here would be invisible.
            emit(
                "predict_go_terms_batch.dependencies_unverifiable",
                None,
                {"recorded": recorded_revision},
                "warning",
            )

    @staticmethod
    def _should_skip_for_parent(session: Session, parent_job_id: UUID, emit: EmitFn) -> bool:
        """Skip the batch only if its parent Job was cancelled.

        A FAILED parent is warned about and the batch runs: the reaper fails a
        coordinator that waits for its batches, and skipping on FAILED discarded
        their work with no dead letter (#1095, #1096).
        """
        return parent_cancelled(session, str(parent_job_id), emit, "predict_go_terms_batch")

    def _search(
        self, session: Session, ctx: _BatchExecCtx, emit: EmitFn
    ) -> tuple[Any, _KnnResult | None, float]:
        """The batch's pool, its neighbours and their votes, and when the search began.

        A configuration of the standardised residue words searches the sequences by their
        exact cosine (:mod:`._residue_words`), and one stored sparse its stored vectors
        (:mod:`._stored_sparse`, ADR-D72), and a fused exact cosine adds its components'
        exact cosines by weight (:mod:`._fused_cosine`, ADR-D73); none searches one pool of
        dense vectors, and each search begins once its pool and its queries are read, as any
        other's begins once its pool and its queries' vectors are loaded before the KNN path
        runs. None for the neighbours when no query can be searched or the pool is empty.
        """
        config = session.get(EmbeddingConfig, ctx.embedding_config_id)
        if _words.is_residue_words(config):
            knn_result, started = _words.run_residue_words_path(self, session, ctx, emit)
            return None, knn_result, started
        if _fused.is_fused(config):
            knn_result, started = _fused.run_fused_path(self, session, ctx, emit)
            return None, knn_result, started
        if is_sparse(config):
            knn_result, started = _stored_sparse.run_stored_sparse_path(self, session, ctx, emit)
            return None, knn_result, started
        ref_data = self._ensure_reference_cache(session, ctx, emit)
        query_embeddings, valid_accessions = self._load_query_embeddings(
            session, ctx.p.query_accessions, ctx.embedding_config_id, ctx.p, emit
        )
        if not query_embeddings.size:
            return ref_data, None, time.perf_counter()
        started = time.perf_counter()
        query_batch = _QueryBatch(
            valid_accessions=valid_accessions, query_embeddings=query_embeddings
        )
        return ref_data, self._run_knn_path(session, ctx, query_batch, ref_data, emit), started

    def _run_knn_path(
        self,
        session: Session,
        ctx: _BatchExecCtx,
        query_batch: _QueryBatch,
        ref_data: Any,
        emit: EmitFn,
    ) -> _KnnResult | None:
        """Dispatch the KNN path: aspect-separated vs unified-pool.

        Returns ``None`` for the unified path when the reference pool is
        empty (caller short-circuits with a no-op result).
        """
        if ctx.p.aspect_separated_knn:
            return self._run_aspect_separated_path(session, ctx, query_batch, ref_data)
        return self._run_unified_path(session, ctx, query_batch, ref_data, emit)

    @staticmethod
    def _record_neighbourhoods(
        session: Session, ctx: _BatchExecCtx, knn_result: _KnnResult, emit: EmitFn
    ) -> int:
        """Record every neighbour the search returned, before any candidate is dropped.

        A neighbour all of whose candidates the post-KNN steps drop (each a
        denial of the query) stays in its query's neighbourhood, which the
        similarity-weighted vote divides by. Written in this batch's
        transaction, which commits before the write stage gets the candidates.
        """
        recorded = record_neighbourhoods(session, ctx.prediction_set_id, knn_result.neighbourhoods)
        emit("predict_go_terms_batch.neighbourhoods", None, {"recorded": recorded}, "info")
        return recorded

    def _emit_done(
        self,
        emit: EmitFn,
        *,
        valid_accessions: list[str],
        prediction_dicts: list[dict[str, Any]],
        reranker_stats: dict[str, Any] | None,
        started_at: float,
    ) -> None:
        """Emit the per-batch ``done`` audit event."""
        done_fields: dict[str, Any] = {
            "queries": len(valid_accessions),
            "predictions": len(prediction_dicts),
            "elapsed_seconds": time.perf_counter() - started_at,
        }
        if reranker_stats is not None:
            done_fields["reranker"] = reranker_stats
        emit("predict_go_terms_batch.done", None, done_fields, "info")

    # ------------------------------------------------------------------
    # Delegate methods: keep the public surface stable for unit tests
    # that ``patch.object`` these names, while the bulk logic lives in
    # the sibling helper modules (F2C.5c orchestrator collapse).
    # ------------------------------------------------------------------

    def _run_unified_path(
        self,
        session: Session,
        ctx: _BatchExecCtx,
        query_batch: _QueryBatch,
        ref_data: Any,
        emit: EmitFn,
    ) -> _KnnResult | None:
        return _unified.run_unified_path(self, session, ctx, query_batch, ref_data, emit)

    def _run_aspect_separated_path(
        self,
        session: Session,
        ctx: _BatchExecCtx,
        query_batch: _QueryBatch,
        ref_data: Any,
    ) -> _KnnResult:
        return _aspect.run_aspect_separated_path(self, session, ctx, query_batch, ref_data)

    def _run_aspect_separated_knn(
        self,
        session: Session,
        ctx: AspectSeparatedKnnContext,
    ) -> tuple[
        list[dict[str, Any]],
        dict[str, list[list[tuple[str, float]]]],
        dict[str, dict[str, list[dict[str, Any]]]],
        dict[tuple[str, str], dict[str, Any]],
        tuple[dict[str, Any], ...],
    ]:
        return _aspect.run_aspect_separated_knn(self, session, ctx)

    def _unified_predict_via_pipeline(
        self,
        session: Session,
        ctx: _UnifiedPredictContext,
    ) -> AdapterResult:
        return _unified.unified_predict_via_pipeline(self, session, ctx)

    def _unified_load_annotations(
        self,
        session: Session,
        ctx: _UnifiedPredictContext,
        sequence_keys: dict[str, str] | None = None,
    ) -> tuple[dict[str, list[dict[str, Any]]], set[str]]:
        return _unified.unified_load_annotations(self, session, ctx, sequence_keys)

    def _unified_load_pair_inputs(
        self,
        session: Session,
        ctx: _UnifiedPredictContext,
        unique_neighbors: set[str],
    ) -> tuple[
        dict[str, str],
        dict[str, str],
        dict[str, int | None],
        dict[str, int | None],
    ]:
        return _unified.unified_load_pair_inputs(self, session, ctx, unique_neighbors)

    def _run_post_knn_pipeline(
        self,
        session: Session,
        ctx: _BatchExecCtx,
        knn_result: _KnnResult,
        ref_data: Any,
        emit: EmitFn,
    ) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        return _post_knn.run_post_knn_pipeline(self, session, ctx, knn_result, ref_data, emit)

    def _apply_v6_features(
        self,
        session: Session,
        ctx: _BatchExecCtx,
        knn_result: _KnnResult,
        ref_data: Any,
        emit: EmitFn,
    ) -> None:
        _post_knn.apply_v6_features(self, session, ctx, knn_result, ref_data, emit)

    def _expand_to_ancestors(
        self,
        session: Session,
        p: PredictGOTermsBatchPayload,
        prediction_dicts: list[dict[str, Any]],
        emit: EmitFn,
    ) -> list[dict[str, Any]]:
        return _post_knn.expand_to_ancestors(self, session, p, prediction_dicts, emit)

    def _stamp_go_ids(
        self,
        session: Session,
        prediction_dicts: list[dict[str, Any]],
    ) -> dict[int, str]:
        return _post_knn.stamp_go_ids(session, prediction_dicts)

    def _resolve_synthetic_fks(
        self,
        session: Session,
        prediction_dicts: list[dict[str, Any]],
        int_to_str: dict[int, str],
        snapshot_id: uuid.UUID,
    ) -> list[dict[str, Any]]:
        return _post_knn.resolve_synthetic_fks(session, prediction_dicts, int_to_str, snapshot_id)

    def _chunked_publish(
        self,
        *,
        parent_job_id: UUID,
        prediction_set_id: uuid.UUID,
        prediction_dicts: list[dict[str, Any]],
    ) -> list[tuple[str, dict[str, Any]]]:
        return _store_mod.chunked_publish(
            parent_job_id=parent_job_id,
            prediction_set_id=prediction_set_id,
            prediction_dicts=prediction_dicts,
        )


def _foreign_revision_message(
    prediction_set_id: uuid.UUID,
    recorded: str | None,
    running: str | None,
    differing: dict[str, tuple[str, str]],
) -> str:
    """Name every difference, because the operator has to fix all of them.

    A message that stopped at the repository would send someone to check out a
    commit they already have.
    """
    parts = [f"prediction set {prediction_set_id} was opened by other code"]
    if recorded != running:
        parts.append(f"protea: opened by {recorded}, this worker runs {running}")
    for name, (was, now) in sorted(differing.items()):
        parts.append(f"{name}: opened by {was}, this worker runs {now}")
    return "; ".join(parts)
