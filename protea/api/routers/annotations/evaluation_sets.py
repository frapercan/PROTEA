"""Evaluation-set endpoints: generate / list / get / delete + GT TSV streams + delta FASTA + run-cafa."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sqlalchemy.orm import Session, sessionmaker

from protea.api.deps import get_amqp_url, get_session_factory
from protea.api.roles import ROLE_OPERATOR, require_role
from protea.core.operations.evaluate_prediction_set import EvaluatePredictionSetPayload
from protea.core.operations.generate_evaluation_set import GenerateEvaluationSetPayload
from protea.infrastructure.queue.publisher import publish_job
from protea.infrastructure.session import session_scope
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import get_artifact_store
from protea.services.annotations_service import (
    AnnotationsServiceError,
    EntityNotFoundError,
    HoldoutArtifactError,
    assert_evaluation_set_exists,
    delete_evaluation_set_collect_keys,
    fetch_information_accretion_tsv,
    get_evaluation_set_data,
    iter_delta_proteins_fasta,
    list_evaluation_sets_data,
    list_information_accretion_sets_data,
)
from protea.services.jobs_service import (
    InvalidJobPayloadError,
    dispatch_validated_job,
    enqueue_job,
)

from ._common import EVALUATIONS_QUEUE, JOBS_QUEUE, stream_groundtruth

#: Settings root, as the storage factory wants it.
_ROOT = Path(__file__).resolve().parents[4]

router = APIRouter()


@router.post(
    "/evaluation-sets/generate",
    summary="Queue a generate_evaluation_set job",
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def generate_evaluation_set(
    body: dict[str, Any],
    factory: sessionmaker[Session] = Depends(get_session_factory),
    amqp_url: str = Depends(get_amqp_url),
) -> dict[str, Any]:
    """Queue a job that computes the CAFA delta between two annotation sets.

    Applies experimental evidence filtering, NOT-qualifier propagation through
    the GO DAG, and classifies delta proteins into NK/LK.  Stats are stored in
    a new EvaluationSet row; ground-truth TSVs are streamed on demand.
    """
    try:
        return dispatch_validated_job(
            factory,
            amqp_url,
            body,
            GenerateEvaluationSetPayload,
            operation="generate_evaluation_set",
            queue_name=JOBS_QUEUE,
        )
    except InvalidJobPayloadError as exc:
        raise HTTPException(status_code=422, detail=exc.errors) from exc


@router.get("/evaluation-sets", summary="List evaluation sets")
def list_evaluation_sets(
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """List all evaluation sets, newest first."""
    with session_scope(factory) as session:
        return list_evaluation_sets_data(session)


@router.delete(
    "/evaluation-sets/{eval_id}",
    summary="Delete an evaluation set",
    status_code=204,
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def delete_evaluation_set(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> None:
    """Delete an evaluation set and all its results, cascading to EvaluationResult
    rows and removing their artifact-store objects (ground-truth + per-result
    cafaeval outputs)."""
    from protea.core.evaluation import groundtruth_key_for
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    try:
        with session_scope(factory) as session:
            result_keys = delete_evaluation_set_collect_keys(session, eval_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    project_root = Path(__file__).resolve().parents[4]
    store = get_artifact_store(load_settings(project_root))
    store.delete(groundtruth_key_for(eval_id))
    for key in result_keys:
        store.delete(key)


@router.get("/evaluation-sets/{eval_id}", summary="Get evaluation set details")
def get_evaluation_set(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Fetch a single evaluation set with its NK / LK / PK delta counts.

    The response carries the OLD/NEW snapshot fingerprints used to derive
    the delta plus the cached protein-category histogram. Returns ``404``
    if the id is unknown.
    """
    try:
        with session_scope(factory) as session:
            return get_evaluation_set_data(session, eval_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/evaluation-sets/{eval_id}/ground-truth-NK.tsv",
    response_class=StreamingResponse,
    summary="Download NK ground truth (CAFA format)",
)
def download_gt_nk(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Download No-Knowledge ground truth: delta proteins with zero prior experimental annotations."""
    return stream_groundtruth(factory, eval_id, "nk", "ground_truth_NK.tsv")


@router.get(
    "/evaluation-sets/{eval_id}/ground-truth-LK.tsv",
    response_class=StreamingResponse,
    summary="Download LK ground truth (CAFA format)",
)
def download_gt_lk(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Download Limited-Knowledge ground truth: delta proteins with prior experimental annotations."""
    return stream_groundtruth(factory, eval_id, "lk", "ground_truth_LK.tsv")


@router.get(
    "/evaluation-sets/{eval_id}/ground-truth-PK.tsv",
    response_class=StreamingResponse,
    summary="Download PK ground truth (CAFA format)",
)
def download_gt_pk(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Download Partial-Knowledge ground truth: proteins that gained new terms in a
    namespace where they already had experimental annotations at t0."""
    return stream_groundtruth(factory, eval_id, "pk", "ground_truth_PK.tsv")


@router.get(
    "/evaluation-sets/{eval_id}/known-terms.tsv",
    response_class=StreamingResponse,
    summary="Download known-terms from OLD annotation set (for CAFA PK evaluation)",
)
def download_known_terms(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Download ALL experimental annotations from the OLD set. Pass as ``-known`` to enable PK scoring."""
    return stream_groundtruth(factory, eval_id, "known", "known_terms.tsv")


@router.get(
    "/evaluation-sets/{eval_id}/delta-proteins.fasta",
    response_class=StreamingResponse,
    summary="Download delta proteins as FASTA",
)
def download_delta_fasta(
    eval_id: UUID,
    category: str = Query(
        default="all", description="Which proteins to include: `nk`, `lk`, or `all` (default)."
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Download the amino-acid sequences of delta proteins (NK and/or LK) as FASTA.

    Header format: ``>ACCESSION entry_name OS=organism OX=taxonomy_id (NK|LK)``
    """
    try:
        with session_scope(factory) as session:
            lines = iter_delta_proteins_fasta(session, eval_id, category)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return StreamingResponse(
        iter(lines),
        media_type="text/plain",
        headers={"Content-Disposition": f'attachment; filename="delta_proteins_{category}.fasta"'},
    )


@router.post(
    "/evaluation-sets/{eval_id}/run",
    summary="Queue an evaluate_prediction_set job",
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def evaluate_prediction_set(
    eval_id: UUID,
    body: dict[str, Any],
    factory: sessionmaker[Session] = Depends(get_session_factory),
    amqp_url: str = Depends(get_amqp_url),
) -> dict[str, Any]:
    """Queue a job that runs the CAFA evaluator (NK / LK / PK) for a prediction set.

    Body must contain ``prediction_set_id`` and may carry the frame and label
    fields of ``EvaluatePredictionSetPayload``. The evaluator scores the set's stored
    scores, so nothing here adds a scoring configuration: it used to attach the
    benchmark's baseline config to every run that named none, which the
    evaluator now refuses, and a set of candidates is scored first with
    ``score_prediction_set``.
    """
    body = {**body, "evaluation_set_id": str(eval_id)}
    try:
        EvaluatePredictionSetPayload.model_validate(body)
    except ValidationError as exc:
        # Without the context: a model-level refusal carries its ValueError there,
        # which JSON cannot hold, and the answer became a 500 instead of this 422.
        raise HTTPException(
            status_code=422, detail=exc.errors(include_url=False, include_context=False)
        ) from exc

    try:
        with session_scope(factory) as session:
            assert_evaluation_set_exists(session, eval_id)
            job_id = enqueue_job(
                session,
                operation="evaluate_prediction_set",
                queue_name=EVALUATIONS_QUEUE,
                payload=body,
            )
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    publish_job(amqp_url, EVALUATIONS_QUEUE, job_id)
    return {"id": str(job_id), "status": "queued"}


# ── Information Accretion ────────────────────────────────────────────────────


@router.get(
    "/information-accretion-sets",
    summary="List Information Accretion tables",
)
def list_information_accretion_sets(
    ontology_snapshot_id: UUID | None = Query(
        default=None, description="Only tables computed on this ontology snapshot."
    ),
    source_version: str | None = Query(
        default=None, description="Only tables whose corpus is this release, e.g. `220`."
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """The IA tables on record, newest first.

    The two filters are what makes "the IA of cut r" a lookup instead of a scan,
    which matters because a rolling frame asks that question once per cut.

    Tables computed on a release past the board's mark are NOT listed. They are
    not hidden to be tidy: these routes answer to whoever holds a key, and an IA
    table is as much a fact about its release as the ground truth is.
    """
    with session_scope(factory) as session:
        return list_information_accretion_sets_data(
            session,
            ontology_snapshot_id=ontology_snapshot_id,
            source_version=source_version,
        )


@router.get(
    "/information-accretion-sets/{ia_set_id}/ia.tsv",
    response_class=StreamingResponse,
    summary="Download an Information Accretion table",
)
def download_information_accretion_tsv(
    ia_set_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """The IA table's bytes, checked against the hash its row records.

    The check is the same one ``_evaluation_artifacts`` makes before scoring
    against a table: a download that skipped it would hand out the single copy
    nobody validated, and the caller could not tell. A drifted artefact answers
    409 rather than a file.
    """
    try:
        with session_scope(factory) as session:
            data = fetch_information_accretion_tsv(
                session, ia_set_id, store=get_artifact_store(load_settings(_ROOT))
            )
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except HoldoutArtifactError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except AnnotationsServiceError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return StreamingResponse(
        iter([data]),
        media_type="text/tab-separated-values",
        headers={"Content-Disposition": f'attachment; filename="IA-{ia_set_id}.tsv"'},
    )
