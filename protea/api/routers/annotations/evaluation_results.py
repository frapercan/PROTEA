"""Evaluation-result endpoints: list, one result, metrics, artifacts, one artifact, delete."""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session, sessionmaker

from protea.api.deps import get_session_factory
from protea.api.roles import ROLE_OPERATOR, require_role
from protea.core.domain.aspect import ASPECT_THREE_LETTER_CODES
from protea.core.operations._evaluation_inputs import EvaluationFileUnavailable
from protea.infrastructure.session import session_scope
from protea.services.annotations_service import (
    EntityNotFoundError,
    delete_eval_result_collect_keys,
    get_eval_result_artifact,
    get_eval_result_with_files,
    get_eval_result_with_keys,
    get_evaluation_result_data,
    iter_file_then_remove,
    iter_served_file,
    list_evaluation_results_data,
    list_paired_comparisons_data,
    locate_evaluation_artifact,
    render_evaluation_metrics_tsv,
    window_summary_data,
    write_evaluation_artifacts_zip,
)

router = APIRouter()

#: How each kind of file an evaluation writes is served; anything else is bytes.
_ARTIFACT_MEDIA_TYPES = {
    ".tsv": "text/tab-separated-values",
    ".txt": "text/plain",
    ".parquet": "application/vnd.apache.parquet",
}


@router.get(
    "/evaluation-sets/{eval_id}/results/{result_id}/metrics.tsv",
    summary="Download evaluation metrics as TSV",
)
def download_evaluation_metrics(
    eval_id: UUID,
    result_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Stream the per-aspect metrics table for one evaluation result.

    Renders the cafaeval-style summary (Fmax, Smin, AUPRC) as TSV with one
    row per CAFA aspect (``BPO``/``MFO``/``CCO``). Returns ``404`` if the
    ``(eval_id, result_id)`` pair does not match.
    """
    try:
        with session_scope(factory) as session:
            result, _ = get_eval_result_with_keys(session, eval_id, result_id)
            return StreamingResponse(
                render_evaluation_metrics_tsv(result, ASPECT_THREE_LETTER_CODES),
                media_type="text/tab-separated-values",
                headers={"Content-Disposition": f'attachment; filename="metrics_{result_id}.tsv"'},
            )
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


def _write_zip_of_result(
    factory: sessionmaker[Session], eval_id: UUID, result_id: UUID, workdir: Path
) -> Path:
    """The zip of every file one result recorded, written under ``workdir``, or an HTTP error."""
    try:
        with session_scope(factory) as session:
            result, files = get_eval_result_with_files(session, eval_id, result_id)
            if not files:
                raise HTTPException(status_code=404, detail="No artifacts found for this result")
            return write_evaluation_artifacts_zip(session, result, files, workdir)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except EvaluationFileUnavailable as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get(
    "/evaluation-sets/{eval_id}/results/{result_id}/artifacts.zip",
    summary="Download all cafaeval artifacts for an evaluation result as a zip",
)
def download_evaluation_artifacts(
    eval_id: UUID,
    result_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Stream every file one evaluation result recorded as a ZIP, built on demand.

    The entries are the paths the evaluator wrote: the cafaeval outputs and the
    per-protein grid of each setting, read from the store, and the inputs the run
    read. The window's inputs are read from the one copy every result on the
    window shares; the prediction file, which a result written since 2026-11-30
    does not store, is rebuilt from the prediction set through the writer that
    staged it, and so is an input whose stored copy is gone. Returns ``409``,
    naming the file and both digests, when a rebuilt file's sha256 is not the one
    the result recorded, and ``404`` if the result is unknown or recorded no files.
    """
    workdir = Path(tempfile.mkdtemp(prefix="protea_artifacts_zip_"))
    try:
        bundle = _write_zip_of_result(factory, eval_id, result_id, workdir)
    except BaseException:
        shutil.rmtree(workdir, ignore_errors=True)
        raise
    return StreamingResponse(
        iter_file_then_remove(bundle, workdir),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="artifacts_{result_id}.zip"'},
    )


@router.get(
    "/evaluation-sets/{eval_id}/results/{result_id}/artifacts/{relpath:path}",
    summary="Download one file an evaluation result wrote",
)
def download_evaluation_artifact(
    eval_id: UUID,
    result_id: UUID,
    relpath: str,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Stream one file the result recorded, by its path under the result.

    ``relpath`` is the path the evaluator wrote, such as
    ``PK/evaluation_best_f_micro_w.tsv``, the file a cell's ``f_micro_w`` and
    ``cov_w`` are read from, or ``gt_PK.tsv``, an input the run read. When the
    result recorded the file's sha256, the ``X-Recorded-SHA256`` header carries
    it: the sha256 of the body is that value, or the stored bytes are not the
    ones the figures were read from. A file the store does not hold, such as the
    prediction file of a result written since 2026-11-30, is rebuilt through the
    writer that staged it, and refused with ``409`` when its sha256 differs from
    the recorded one. Returns ``404`` when the result does not belong to
    ``eval_id`` or recorded no file at ``relpath``.
    """
    try:
        with session_scope(factory) as session:
            result, recorded = get_eval_result_artifact(session, eval_id, result_id, relpath)
            served = locate_evaluation_artifact(session, result, recorded)
    except EntityNotFoundError as exc:
        detail = (
            f"result {result_id} recorded no file {relpath!r}"
            if exc.entity == "EvaluationArtifact"
            else str(exc)
        )
        raise HTTPException(status_code=404, detail=detail) from exc
    except EvaluationFileUnavailable as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    name = PurePosixPath(relpath)
    headers = {"Content-Disposition": f'attachment; filename="{name.name}"'}
    if served.sha256 is not None:
        headers["X-Recorded-SHA256"] = served.sha256
    return StreamingResponse(
        iter_served_file(served),
        media_type=_ARTIFACT_MEDIA_TYPES.get(name.suffix, "application/octet-stream"),
        headers=headers,
    )


@router.get(
    "/evaluation-sets/{eval_id}/results",
    summary="List evaluation results for an evaluation set",
)
def list_evaluation_results(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """List every cafaeval result row attached to one evaluation set.

    Each row carries the prediction-set / scoring-config / reranker
    triple used to produce it plus the cached metrics summary, so the UI
    benchmark matrix can render without per-row drilldowns. Returns
    ``404`` if the evaluation set itself is missing.

    Its ``arm`` is the window summary's own, read by ``window_arms`` from the
    same query: the model, the scoring and the method, and with them the depth,
    the reading, who left with the query, which annotations could be donated and
    through which channels, and the space the search ran in. It carried only the
    first three until 2026-11-30, which named 26 arms of this window's 341 and
    left the row's id as the only thing telling two of them apart.
    """
    try:
        with session_scope(factory) as session:
            return list_evaluation_results_data(session, eval_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/evaluation-sets/{eval_id}/results/{result_id}",
    summary="Get one evaluation result of an evaluation set",
)
def get_evaluation_result(
    eval_id: UUID,
    result_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """One result row, as the list of the set's results serves each of its rows.

    The window page reads the set's results from its summary and asks for one
    result's whole record (the files it wrote with their sha256, its provenance,
    the code revision that evaluated it) when a reader opens that result.
    Returns ``404`` when the result is unknown or belongs to another set.
    """
    try:
        with session_scope(factory) as session:
            return get_evaluation_result_data(session, eval_id, result_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/evaluation-sets/{eval_id}/paired-comparisons",
    summary="List the paired comparisons of an evaluation set's results",
)
def list_paired_comparisons(
    eval_id: UUID,
    axis: str | None = Query(
        None, description="With band: the stratum axis the comparisons were restricted to"
    ),
    band: str | None = Query(None, description="With axis: the band of that axis, e.g. >90"),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """The latest ``compare_paired_panels`` of each pair of the window's results.

    Over the whole panel, or, given ``axis`` and ``band`` together, restricted to
    that stratum. Each one names its job, the result under test and the baseline,
    the stratum, the method axis it declared, its operating point and resampling,
    and per panel the difference, its interval, the interval's method, the
    verdict, the number of paired proteins, the effect of interest and the
    smallest detectable effect. A simultaneous comparison adds its interval
    family, the per-panel level, the joint coverage it reached and the largest
    Monte Carlo error of a bound, with each panel's bound errors; one read at
    each arm's declared threshold adds the two weights ids and, under
    ``model_weights``, each one's kind and sha256. Returns ``422`` for half a
    stratum or one outside the closed vocabularies, ``404`` if the evaluation
    set is missing.
    """
    if (axis is None) != (band is None):
        raise HTTPException(
            status_code=422,
            detail="a stratum needs both its axis and its band; give neither for the whole panel",
        )
    stratum = {axis: band} if axis is not None and band is not None else None
    try:
        with session_scope(factory) as session:
            return list_paired_comparisons_data(session, eval_id, stratum)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get(
    "/evaluation-sets/{eval_id}/summary",
    summary="A window's results as its panel reads them",
)
def window_summary(
    eval_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Each result of the window with its arm's factors, its nine cells and its profiles.

    The arm is its model, scoring and method, how many neighbours it read, whether
    a target's own sequence could vote and how its scores were read. A cell is its
    f_micro_w, the threshold it peaks at, whether that threshold is the grid's
    edge and its targets. The profiles are the ones the stratification left on the
    result, ``None`` until it has run. One query for the whole window. Returns
    ``404`` if the evaluation set is missing.
    """
    try:
        with session_scope(factory) as session:
            return window_summary_data(session, eval_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.delete(
    "/evaluation-sets/{eval_id}/results/{result_id}",
    summary="Delete an evaluation result",
    status_code=204,
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def delete_evaluation_result(
    eval_id: UUID,
    result_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> None:
    """Delete one evaluation result row plus the files it stored under its own prefix.

    Two-step: the ORM cascade clears the DB row first (collecting the
    artifact keys); the artifact store ``delete()`` is then issued for
    each key outside the session so a network failure here does not
    leave the DB inconsistent. The window's inputs, stored once for every
    result that read them, are not the result's to delete and stay.
    Returns ``204`` on success, ``404`` if the result is unknown.
    """
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    try:
        with session_scope(factory) as session:
            keys = delete_eval_result_collect_keys(session, eval_id, result_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    project_root = Path(__file__).resolve().parents[4]
    store = get_artifact_store(load_settings(project_root))
    for key in keys:
        store.delete(key)
