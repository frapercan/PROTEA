from __future__ import annotations

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import func
from sqlalchemy.orm import Session, sessionmaker

from protea.api.auth.anon_quota import require_anon_quota
from protea.api.auth.audit import record_audit_event
from protea.api.bearer import BearerPrincipal
from protea.api.cache import cached, invalidate, refresh
from protea.api.deps import get_amqp_url, get_session_factory
from protea.api.roles import ROLE_OPERATOR, require_role
from protea.core import earlier_names, queues
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.api_key import ApiKey
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.user import User
from protea.infrastructure.queue.publisher import publish_job
from protea.infrastructure.session import session_scope
from protea.services.embeddings_service import (
    COMPACT_FORM,
    EXPLAINED_ROWS_DEFAULT,
    EntityNotFoundError,
    InvalidEmbeddingConfigError,
    InvalidUUIDFieldError,
    assert_prediction_set_exists,
    config_to_dict,
    delete_embedding_config_cascade,
    delete_prediction_set_cascade,
    describe_embedding_config,
    get_go_term_distribution_data,
    get_prediction_set_data,
    get_predictions_for_protein,
    iter_predictions_three_columns_tsv,
    iter_predictions_tsv,
    list_prediction_sets_data,
    list_proteins_in_prediction_set,
    prepare_three_column_export,
    stored_form,
    validate_embedding_config_body,
    validate_predict_request,
)
from protea.services.jobs_service import enqueue_job
from protea.services.residue_codes_service import residue_code_summaries, residue_source_sizes

router = APIRouter(prefix="/embeddings", tags=["embeddings"])

_OperatorPrincipal = Annotated[
    ApiKey | BearerPrincipal | None,
    Depends(require_role(ROLE_OPERATOR)),
]

_PREDICTIONS_QUEUE = queues.PREDICTIONS

PREDICTION_SETS_CACHE_KEY = "embeddings:prediction-sets"
PREDICTION_SETS_TTL_SECONDS = 300.0
EMBEDDING_CONFIGS_CACHE_KEY = "embeddings:configs"
EMBEDDING_CONFIGS_TTL_SECONDS = 300.0
RESIDUE_CODES_CACHE_KEY = "embeddings:residue-codes"
RESIDUE_CODES_TTL_SECONDS = 30.0
RESIDUE_SOURCES_CACHE_KEY = "embeddings:residue-codes:source-sizes"
RESIDUE_SOURCES_TTL_SECONDS = 3600.0


def _validate_embedding_config_body(body: dict[str, Any]) -> dict[str, Any]:
    """Translate :class:`InvalidEmbeddingConfigError` to HTTP 422.

    Thin shim over
    :func:`protea.services.embeddings_service.validate_embedding_config_body`
    so existing call sites in this router keep working unchanged.
    """
    try:
        return validate_embedding_config_body(body)
    except InvalidEmbeddingConfigError as exc:
        raise HTTPException(status_code=422, detail=exc.errors) from exc


def _config_to_dict(c: EmbeddingConfig, embedding_count: int | None = None) -> dict[str, Any]:
    """Backwards-compatible alias for ``embeddings_service.config_to_dict``."""
    return config_to_dict(c, embedding_count)


# ── Embedding Configs ─────────────────────────────────────────────────────────


def _compute_embedding_configs(
    factory: sessionmaker[Session],
) -> list[dict[str, Any]]:
    """Run the configs + per-config GROUP BY count and shape the payload.

    Sits at module scope (not nested inside the route handler) so the
    prewarm hook can share the exact same producer the route caches under.
    """
    with session_scope(factory) as session:
        rows = session.query(EmbeddingConfig).order_by(EmbeddingConfig.created_at.desc()).all()
        counts = {
            config_id: cnt
            for config_id, cnt in session.query(
                SequenceEmbedding.embedding_config_id,
                func.count(SequenceEmbedding.id),
            )
            .group_by(SequenceEmbedding.embedding_config_id)
            .all()
        }
        return [_config_to_dict(c, embedding_count=counts.get(c.id, 0)) for c in rows]


@router.get("/configs", summary="List embedding configs")
def list_embedding_configs(
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """List all embedding configurations with their stored embedding counts, newest first.

    The per-config GROUP BY over a 4M-row table is cached 5 minutes; new
    configs still appear immediately (they have 0 embeddings), only the
    counts are stale. Serves the last-known value when the recompute
    fails (DB blip, query timeout) so the page never blocks on a
    cold-cache 500.
    """
    return cached(
        EMBEDDING_CONFIGS_CACHE_KEY,
        EMBEDDING_CONFIGS_TTL_SECONDS,
        lambda: _compute_embedding_configs(factory),
        serve_stale_on_error=True,
    )


def prewarm_embedding_configs(
    factory: sessionmaker[Session],
) -> list[dict[str, Any]]:
    """Recompute and store ``embeddings:configs``; used by the app startup
    hook and the background refresh loop. Always bypasses the existing
    entry so the cache is refilled with fresh counts before the old TTL
    expires."""
    return refresh(
        EMBEDDING_CONFIGS_CACHE_KEY,
        EMBEDDING_CONFIGS_TTL_SECONDS,
        lambda: _compute_embedding_configs(factory),
    )


# ── Per-residue codes ─────────────────────────────────────────────────────────


def _compute_residue_source_sizes(factory: sessionmaker[Session]) -> dict[Any, int]:
    """The source corpus sizes: most of the cost, and a constant while a pass reads a frozen bank."""
    with session_scope(factory) as session:
        return residue_source_sizes(session)


def _compute_residue_codes(factory: sessionmaker[Session]) -> list[dict[str, Any]]:
    """Read the per-vocabulary summaries in one session; module scope so tests can patch it.

    The source sizes come from their own cache entry, kept an hour.
    """
    sizes = cached(
        RESIDUE_SOURCES_CACHE_KEY,
        RESIDUE_SOURCES_TTL_SECONDS,
        lambda: _compute_residue_source_sizes(factory),
        serve_stale_on_error=True,
    )
    with session_scope(factory) as session:
        return residue_code_summaries(session, sizes=sizes)


@router.get("/residue-codes", summary="Per-residue codes by residue vocabulary")
def list_residue_codes(
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """How far each residue vocabulary's codes reach over its source corpus (ADR-D51).

    One entry per ``residue-vocabulary`` configuration, newest first: sequences,
    residues and entries indexed in ``residue_code``, shards written, the first and
    the last write, the last hour's pace, the coverage of the source corpus, what is
    left of it and the hours that takes at that pace, and the job that wrote them.

    Every number is a count over rows. The answer is cached 30 seconds, so a page
    that polls it while a pass runs does not scan the index on every request, and
    the last value is served when a recompute fails. The source corpus sizes, most of
    the cost and constant while a pass reads a frozen bank, are cached an hour.
    """
    return cached(
        RESIDUE_CODES_CACHE_KEY,
        RESIDUE_CODES_TTL_SECONDS,
        lambda: _compute_residue_codes(factory),
        serve_stale_on_error=True,
    )


@router.post(
    "/configs",
    summary="Create an embedding config",
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def create_embedding_config(
    body: dict[str, Any],
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Create a new EmbeddingConfig that defines the model, layer selection, pooling strategy, and chunking.

    This config is referenced by `compute_embeddings` jobs and `predict_go_terms` jobs to ensure
    query and reference embeddings were produced under identical settings.
    """
    validated = _validate_embedding_config_body(body)

    with session_scope(factory) as session:
        # The two provenance ids are foreign keys, so an id that names nothing
        # would come back as a 500 from the constraint. Checked here, where
        # there is a session, rather than in the body validator, which has
        # none: a config that points at a missing cut is a 422.
        for field, model in (
            ("trained_on_annotation_set_id", AnnotationSet),
            ("derived_from_embedding_config_id", EmbeddingConfig),
        ):
            ident = validated.get(field)
            if ident is not None and session.get(model, UUID(str(ident))) is None:
                raise HTTPException(
                    status_code=422,
                    detail={"errors": [f"{field} names no {model.__name__}"]},
                )
        config = EmbeddingConfig(**validated)
        session.add(config)
        session.flush()
        result = _config_to_dict(config)

    return result


@router.get("/configs/{config_id}", summary="Get embedding config details")
def get_embedding_config(
    config_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Retrieve a single EmbeddingConfig with its total stored embedding count."""
    with session_scope(factory) as session:
        c = session.get(EmbeddingConfig, config_id)
        if c is None:
            raise HTTPException(status_code=404, detail="EmbeddingConfig not found")

        embedding_count = (
            session.query(func.count(SequenceEmbedding.id))
            .filter(SequenceEmbedding.embedding_config_id == config_id)
            .scalar()
        )

        return _config_to_dict(c, embedding_count=embedding_count)


@router.delete(
    "/configs/{config_id}",
    summary="Delete an embedding config",
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def delete_embedding_config(
    config_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Delete an EmbeddingConfig and cascade-delete all linked embeddings, prediction sets, and predictions."""
    try:
        with session_scope(factory) as session:
            return delete_embedding_config_cascade(session, config_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.patch(
    "/configs/{config_id}",
    summary="Correct an embedding config's description",
)
def describe_embedding_config_route(
    config_id: UUID,
    body: dict[str, Any],
    principal: _OperatorPrincipal,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Correct the sentence that says what a configuration's vectors are; never its name or recipe.

    The body is ``{"description": "<a sentence>"}``, a non-empty string. The short descriptor
    ``display_name`` is a name and is never rewritten; a recipe field is refused because the id
    is derived from the recipe, so another recipe is another configuration; every other field,
    and a null, is refused too (422). A real correction writes one ``embedding_config_describe``
    row to the audit log in the same transaction, with the description before and after and the
    credential that made it, so the correction and its record are committed together or not at
    all (ADR-D37 and ADR-D58, notes of 2026-12-04). A body that changes nothing writes none.
    """
    try:
        with session_scope(factory) as session:
            config, change = describe_embedding_config(session, config_id, body)
            if change:
                actor, credential = _credential(session, principal)
                record_audit_event(
                    session,
                    "embedding_config_describe",
                    actor_id=actor,
                    embedding_config_id=str(config_id),
                    credential=credential,
                    description=change,
                )
    except InvalidEmbeddingConfigError as exc:
        raise HTTPException(status_code=422, detail=exc.errors) from exc
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if change:
        invalidate(EMBEDDING_CONFIGS_CACHE_KEY)
    return config


def _credential(
    session: Session, principal: ApiKey | BearerPrincipal | None
) -> tuple[UUID | None, dict[str, str]]:
    """The user behind a request, when there is one, and how the audit row names its credential.

    A session's token carries a ``jti`` and names its user in ``sub``: that user is the actor
    when the row exists. A key belongs to no user, so the row names the key by name and prefix,
    whether it came as a key or as the bearer token exchanged for one, whose ``sub`` is the
    key's id. Any other bearer is named by its subject. With authentication off there is no
    credential, and the row says so rather than naming nobody.
    """
    if principal is None:
        return None, {"kind": "none", "reason": "authentication is disabled"}
    if isinstance(principal, ApiKey):
        return None, _named_key("api_key", principal)
    subject = _uuid_or_none(principal.sub)
    if "jti" in principal.claims:
        if subject is not None and session.get(User, subject) is not None:
            return subject, {"kind": "session", "user_id": str(subject)}
        return None, {"kind": "session", "subject": principal.sub, "user": "not found"}
    key = session.get(ApiKey, subject) if subject is not None else None
    if key is not None:
        return None, _named_key("api_key_bearer", key)
    return None, {"kind": "bearer", "subject": principal.sub}


def _named_key(kind: str, key: ApiKey) -> dict[str, str]:
    return {"kind": kind, "name": key.name, "prefix": key.prefix}


def _uuid_or_none(text: str) -> UUID | None:
    try:
        return UUID(text)
    except ValueError:
        return None


# ── Predict ───────────────────────────────────────────────────────────────────


@router.post(
    "/predict",
    summary="Trigger GO term prediction",
    dependencies=[
        Depends(require_anon_quota),
    ],
)
def predict_go_terms(
    body: dict[str, Any],
    factory: sessionmaker[Session] = Depends(get_session_factory),
    amqp_url: str = Depends(get_amqp_url),
) -> dict[str, Any]:
    """Queue a `predict_go_terms` job that runs KNN-based GO term transfer.

    Open to anonymous callers under the IP-hash daily quota
    (`require_anon_quota`), mirroring `/annotate`, so the one-click
    annotation chain (annotate -> embeddings -> predict) completes for
    logged-out demo visitors. Authenticated callers bypass the anon gate.

    The coordinator partitions query proteins into batches, each dispatched to
    `protea.predictions.batch` workers for KNN search (numpy or FAISS) + GO annotation transfer.
    Results are written to a new `PredictionSet` via `protea.predictions.write` workers.

    Required body fields: `embedding_config_id`, `annotation_set_id`, `ontology_snapshot_id`.
    Optional: `query_set_id` (FASTA upload), `limit_per_entry`, `distance_threshold`,
    `batch_size`, `search_backend`. Feature-engineering flags default to True:
    `compute_alignments`, `compute_taxonomy`, `compute_reranker_features` all run
    unless explicitly set to false. `aspect_separated_knn` defaults to true
    (one KNN index per GO aspect to guarantee BPO/MFO/CCO coverage even when
    unified nearest neighbours carry only one aspect).
    """

    try:
        with session_scope(factory) as session:
            validate_predict_request(session, body)
            job_id = enqueue_job(
                session,
                operation="predict_go_terms",
                queue_name=_PREDICTIONS_QUEUE,
                payload=body,
            )
    except InvalidUUIDFieldError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    publish_job(amqp_url, _PREDICTIONS_QUEUE, job_id)
    return {"id": str(job_id), "status": "queued"}


# ── Prediction Sets ───────────────────────────────────────────────────────────


def _compute_prediction_sets(
    factory: sessionmaker[Session],
) -> list[dict[str, Any]]:
    """Run the prediction-sets DISTINCT-over-JOIN and shape the payload.

    Sits at module scope (not nested inside the route handler) so the
    prewarm hook can share the exact same producer the route caches under.
    """
    with session_scope(factory) as session:
        return list_prediction_sets_data(session)


@router.get("/prediction-sets", summary="List prediction sets")
def list_prediction_sets(
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """List the 100 most recent prediction sets, cached 5 min.

    The DISTINCT-over-JOIN against prediction_set + embedding_config +
    annotation_set + ontology_snapshot scans tens of millions of rows on
    cold cache (115s+ measured). The startup hook in ``protea.api.app``
    prewarms this key and a background task refreshes it before expiry
    so users never hit a cold path under normal operation. Serves the
    last-known value on producer failure to prevent a DB blip from
    surfacing as a 500.
    """
    return cached(
        PREDICTION_SETS_CACHE_KEY,
        PREDICTION_SETS_TTL_SECONDS,
        lambda: _compute_prediction_sets(factory),
        serve_stale_on_error=True,
    )


def prewarm_prediction_sets(
    factory: sessionmaker[Session],
) -> list[dict[str, Any]]:
    """Recompute and store ``embeddings:prediction-sets``; used by the app
    startup hook and the background refresh loop. Always bypasses the
    existing entry so the cache is refilled with fresh data before the
    old TTL expires."""
    return refresh(
        PREDICTION_SETS_CACHE_KEY,
        PREDICTION_SETS_TTL_SECONDS,
        lambda: _compute_prediction_sets(factory),
    )


@router.get(
    "/prediction-sets/resolve",
    summary="Resolve the newest prediction set for a query set + embedding config",
)
def resolve_prediction_set(
    query_set_id: UUID = Query(..., description="Query set the prediction was run over"),
    embedding_config_id: UUID = Query(..., description="Embedding config the prediction used"),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Cheap, uncached lookup of the most recent prediction set matching a
    ``(query_set_id, embedding_config_id)`` pair.

    The quick-annotate flow uses this to redirect straight to results the
    moment a predict job finishes. It deliberately bypasses
    ``list_prediction_sets`` (which is cached for 5 minutes and computed via
    an expensive DISTINCT-over-JOIN): a just-created set would not yet appear
    in that cached listing, which previously left the flow stuck on
    "redirecting" forever. This is a single indexed lookup on two foreign
    keys ordered by ``created_at``, so it stays fast and always current.
    """
    with session_scope(factory) as session:
        row = (
            session.query(PredictionSet)
            .filter(
                PredictionSet.query_set_id == query_set_id,
                PredictionSet.embedding_config_id == embedding_config_id,
            )
            .order_by(PredictionSet.created_at.desc())
            .first()
        )
        if row is None:
            raise HTTPException(
                status_code=404,
                detail="No prediction set exists yet for that query set and embedding config",
            )
        return {"id": str(row.id), "created_at": row.created_at.isoformat()}


@router.get("/prediction-sets/{set_id}", summary="Get prediction set details")
def get_prediction_set(
    set_id: UUID,
    per_protein: bool = Query(
        default=False,
        description="Also return every protein's number of terms (``per_protein_counts``).",
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Retrieve a prediction set with its prediction and protein counts.

    The counts are the set's summary, counted on its first read and kept.
    ``per_protein_counts`` is ``None`` unless ``per_protein`` asks for it.
    ``stored_form`` names the form its rows are stored in: ``wide``, the
    neighbour-transfer rows ``predictions.tsv`` writes, or ``compact``, exported in
    three columns; ``None`` while the set holds no rows.
    """
    try:
        with session_scope(factory) as session:
            return get_prediction_set_data(session, set_id, per_protein=per_protein)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/prediction-sets/{set_id}/proteins", summary="List proteins in a prediction set")
def list_prediction_set_proteins(
    set_id: UUID,
    search: str | None = Query(
        default=None,
        description=(
            "Substring filter on protein accession; case-insensitive. "
            "Pairs with ``limit`` / ``offset`` for client-driven "
            "pagination."
        ),
    ),
    limit: int = Query(
        default=50,
        description="Max rows per page.",
    ),
    offset: int = Query(
        default=0,
        description="Offset into the alphabetically-ordered result set.",
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Paginated list of proteins in a prediction set with their predicted GO count, minimum distance,
    known annotation count, and how many predictions match known annotations (precision proxy)."""
    try:
        with session_scope(factory) as session:
            return list_proteins_in_prediction_set(
                session,
                prediction_set_id=set_id,
                search=search,
                limit=limit,
                offset=offset,
            )
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/prediction-sets/{set_id}/proteins/{accession}", summary="Get predictions for one protein"
)
def get_protein_predictions(
    set_id: UUID,
    accession: str,
    go_id: str | None = Query(
        None, description="Only this GO term's rows, e.g. GO:0003824; explained whatever its rank."
    ),
    top: int = Query(
        EXPLAINED_ROWS_DEFAULT,
        ge=0,
        le=10000,
        description=(
            "How many of the best rows by score to explain; the rest carry their scores "
            "with the status that says so."
        ),
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """Return the predicted GO terms of a protein in a prediction set, from either form.

    A candidate set's own rows come sorted by distance (nearest first), with GO term
    details plus optional alignment (NW/SW) and taxonomy fields when computed. A scored
    set's rows are its candidate set's with the scores it stored, and a compact set's
    (a native method's scores) one row per term with its stored score; both highest
    score first.

    Every row carries ``explanation``, ``explained_by`` (the explainer and the sha256 of
    the inputs it read) and ``explanation_status``: ``stored`` (written with the set),
    ``computed`` (recomputed on request from the inputs the set names, with a score
    equal to the stored one) or ``not available: <reason>``. A kind without an
    explainer answers scores only. The fields the route served before stay as they were.
    """
    try:
        with session_scope(factory) as session:
            return get_predictions_for_protein(
                session, prediction_set_id=set_id, accession=accession, go_id=go_id, top=top
            )
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/prediction-sets/{set_id}/go-terms", summary="GO term distribution in a prediction set"
)
def get_go_term_distribution(
    set_id: UUID,
    limit: int = Query(
        default=50,
        description=("Max number of top-N GO terms to return per aspect (``F``/``P``/``C``)."),
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Return the most frequently predicted GO terms grouped by aspect (F/P/C)
    and the total prediction counts per aspect."""
    try:
        with session_scope(factory) as session:
            return get_go_term_distribution_data(session, prediction_set_id=set_id, limit=limit)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/prediction-sets/{set_id}/predictions.tsv",
    summary="Download a set's neighbour-transfer rows as TSV; a compact set is exported in "
    "three columns",
    response_class=StreamingResponse,
)
def download_predictions_tsv(
    set_id: UUID,
    accession: str | None = Query(None, description="Filter to a single query protein accession"),
    aspect: str | None = Query(None, description="Filter by GO aspect: F, P, or C"),
    max_distance: float | None = Query(
        None, description="Only include predictions with distance ≤ this value"
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Stream a set's neighbour-transfer rows (``go_prediction``) as a tab-separated file.

    Each row is one (protein, GO term, reference protein) triple. Columns include
    embedding distance, GO term metadata, annotation fields, and optional alignment
    and taxonomy features (columns are present but empty when not computed).

    A set stored in the compact form (``prediction_score``: per protein, its terms and
    their scores, as ``score_prediction_set`` and the native methods write them) holds
    none of these rows. It is refused (409) with the route that exports its scores, in
    three columns, ``/v1/embeddings/prediction-sets/{set_id}/predictions-three-columns.tsv``.
    A set with no rows in either form answers the header line alone.

    Optional filters: ``accession``, ``aspect`` (F/P/C), ``max_distance``.

    The response streams rows directly from the database; suitable for large
    prediction sets without loading everything into memory.
    """
    try:
        with session_scope(factory) as _check:
            assert_prediction_set_exists(_check, set_id)
            form = stored_form(_check, set_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if form == COMPACT_FORM:
        three_columns = THREE_COLUMN_ROUTE.replace("{set_id}", str(set_id))
        raise HTTPException(
            status_code=409,
            detail=(
                f"prediction set {set_id} is stored in the {COMPACT_FORM} form: one "
                "prediction_score row per protein with its terms and their scores, and no "
                "neighbour-transfer rows (go_prediction), the only rows this export writes. "
                f"Its scores are exported in three columns: GET /v1{router.prefix}{three_columns}"
            ),
        )

    filename = f"predictions_{set_id}.tsv"
    return StreamingResponse(
        iter_predictions_tsv(
            factory,
            prediction_set_id=set_id,
            accession=accession,
            aspect=aspect,
            max_distance=max_distance,
        ),
        media_type="text/tab-separated-values",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


#: The route of a set's three-column export, and the route it had until 2026-11-30,
#: which still answers, marked deprecated (:data:`protea.core.earlier_names.ROUTES`).
THREE_COLUMN_ROUTE = "/prediction-sets/{set_id}/predictions-three-columns.tsv"
EARLIER_THREE_COLUMN_ROUTES: tuple[str, ...] = tuple(
    old for old, new in earlier_names.ROUTES.items() if new == THREE_COLUMN_ROUTE
)


@router.get(
    THREE_COLUMN_ROUTE,
    summary="Download predictions as three columns, the CAFA submission format",
    response_class=StreamingResponse,
)
@router.get(
    EARLIER_THREE_COLUMN_ROUTES[0],
    summary="Download predictions as three columns (the earlier route)",
    description="The route the three-column export had until 2026-11-30; it answers as "
    f"``{THREE_COLUMN_ROUTE}`` does.",
    response_class=StreamingResponse,
    deprecated=True,
)
def download_predictions_three_columns(
    set_id: UUID,
    eval_id: UUID | None = Query(
        None, description="Only the targets of this EvaluationSet (NK, LK and PK)."
    ),
    aspect: str | None = Query(None, description="Filter by GO aspect: F, P, or C"),
    max_distance: float | None = Query(
        None,
        description=(
            "Retired: a cut is the scoring step's (score_prediction_set). A request "
            "that names one is refused."
        ),
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> StreamingResponse:
    """Stream a set's stored scores as three columns: ``protein_accession\\tgo_id\\tscore``.

    The three columns are the CAFA submission format. The rows are the ones the evaluator writes for the set: its stored scores,
    ordered by protein and term, at four decimals, with nothing rescored on the
    way. A set of candidates without scores is refused (409): score it with
    ``score_prediction_set`` first.

    Pass ``eval_id`` to restrict the output to the window's targets, read from
    the window's own truth as the evaluator reads them.
    """
    from protea.core.scoring import MethodScoreMissing

    if max_distance is not None:
        raise HTTPException(
            status_code=422,
            detail=(
                "max_distance is retired here: the export streams a set's stored scores, "
                "and a cut is taken when the candidates are scored (score_prediction_set)."
            ),
        )
    try:
        with session_scope(factory) as _check:
            proteins = prepare_three_column_export(
                _check, prediction_set_id=set_id, eval_id=eval_id
            )
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except MethodScoreMissing as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    filename = f"predictions_three_columns_{set_id}.tsv"
    return StreamingResponse(
        iter_predictions_three_columns_tsv(
            factory, prediction_set_id=set_id, proteins=proteins, aspect=aspect
        ),
        media_type="text/tab-separated-values",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.delete(
    "/prediction-sets/{set_id}",
    summary="Delete a prediction set",
    dependencies=[Depends(require_role(ROLE_OPERATOR))],
)
def delete_prediction_set(
    set_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Delete a prediction set and all its GOPrediction rows."""
    try:
        with session_scope(factory) as session:
            return delete_prediction_set_cascade(session, set_id)
    except EntityNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
