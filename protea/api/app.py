# protea/api/app.py
from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from protea.api._thesis_pdf import thesis_pdf_path
from protea.api.bearer import assert_bearer_config
from protea.api.middleware import (
    HttpMetricsMiddleware,
    ResponseCompressionMiddleware,
    VisitorCounterMiddleware,
)
from protea.api.problem_details import (
    install_problem_openapi_schema,
    register_problem_handlers,
)
from protea.api.rate_limit import install_rate_limiter
from protea.api.routers import admin as admin_router
from protea.api.routers import annotate as annotate_router
from protea.api.routers import annotations as annotations_router
from protea.api.routers import auth_api_keys as auth_api_keys_router
from protea.api.routers import auth_login as auth_login_router
from protea.api.routers import auth_smtp as auth_smtp_router
from protea.api.routers import auth_user as auth_user_router
from protea.api.routers import components as components_router
from protea.api.routers import datasets as datasets_router
from protea.api.routers import embeddings as embeddings_router
from protea.api.routers import experiment_runs as experiment_runs_router
from protea.api.routers import explorations as explorations_router
from protea.api.routers import features as features_router
from protea.api.routers import graph as graph_router
from protea.api.routers import jobs as jobs_router
from protea.api.routers import jobs_availability as jobs_availability_router
from protea.api.routers import maintenance as maintenance_router
from protea.api.routers import metrics as metrics_router
from protea.api.routers import model_weights as model_weights_router
from protea.api.routers import proteins as proteins_router
from protea.api.routers import proteins_stats as proteins_stats_router
from protea.api.routers import query_sets as query_sets_router
from protea.api.routers import receipts as receipts_router
from protea.api.routers import registry as registry_router
from protea.api.routers import reranker_models as reranker_models_router
from protea.api.routers import scoring as scoring_router
from protea.api.routers import showcase as showcase_router
from protea.api.routers import stack as stack_router
from protea.api.routers import strata as strata_router
from protea.api.routers import stratum_members as stratum_members_router
from protea.api.routers import stratum_proteins as stratum_proteins_router
from protea.api.routers import support as support_router
from protea.api.routers.annotations.sets import (
    ANNOTATION_SETS_TTL_SECONDS,
    prewarm_annotation_sets,
)
from protea.api.routers.annotations.snapshots import (
    SNAPSHOTS_TTL_SECONDS,
    prewarm_snapshots,
)
from protea.api.routers.embeddings import (
    EMBEDDING_CONFIGS_TTL_SECONDS,
    PREDICTION_SETS_TTL_SECONDS,
    prewarm_embedding_configs,
    prewarm_prediction_sets,
)
from protea.api.routers.proteins import (
    PROTEIN_STATS_TTL_SECONDS,
    prewarm_protein_stats,
)
from protea.api.routers.proteins_stats import prewarm_all as prewarm_protein_stats_sections
from protea.core.code_revision import code_revision, is_identifying
from protea.core.operation_catalog import build_operation_registry
from protea.infrastructure.environment_check import exit_on_environment_mismatch
from protea.infrastructure.session import build_session_factory
from protea.infrastructure.settings import load_settings
from protea.infrastructure.telemetry import build_metric_registry, configure_telemetry

_API_DESCRIPTION = (
    "**PROTEA** — Protein Representation and Ontology-Term Enrichment Analysis.\n\n"
    "Manages the full pipeline from UniProt sequence ingestion through GPU embedding "
    "computation (ESM-2, ESM3c, T5) to KNN-based GO term prediction.\n\n"
    "All long-running operations are queued via RabbitMQ and tracked as `Job` rows "
    "with a full event audit trail. Use `GET /jobs/{id}/events` to stream real-time progress."
)

_OPENAPI_TAGS: list[dict[str, str]] = [
    {
        "name": "jobs",
        "description": "Job queue lifecycle — create, monitor, and cancel operations.",
    },
    {"name": "proteins", "description": "UniProt protein lookup and aggregate statistics."},
    {
        "name": "annotations",
        "description": "GO ontology snapshots, annotation sets, and GO subgraph queries.",
    },
    {
        "name": "embeddings",
        "description": "Embedding configs, GPU compute jobs, and prediction sets management.",
    },
    {
        "name": "query-sets",
        "description": "User-uploaded FASTA datasets for custom prediction queries.",
    },
    {
        "name": "maintenance",
        "description": "Housekeeping — identify and remove orphaned sequences or embeddings.",
    },
    {"name": "admin", "description": "Destructive admin operations (DB reset). Use with caution."},
    {
        "name": "scoring",
        "description": "Scoring configs, scored prediction export, and CAFA metrics.",
    },
    {"name": "support", "description": "Community thumbs-up and comments."},
    {
        "name": "annotate",
        "description": "One-click protein annotation — upload FASTA, auto-run the full pipeline.",
    },
    {
        "name": "datasets",
        "description": (
            "Frozen re-ranker datasets — enqueue export jobs, "
            "list/fetch registered dumps, resolve URIs for the lab."
        ),
    },
    {
        "name": "model-weights",
        "description": (
            "The registry of model weights (ADR-D54): residue vocabularies, learned "
            "encoders and the lab's other fitted files, registered by reference or "
            "uploaded in parts, with what uses each one."
        ),
    },
    {
        "name": "reranker-models",
        "description": (
            "Register lab-trained LightGBM boosters — multipart "
            "upload or by-reference import of artefacts already in MinIO."
        ),
    },
    {
        "name": "stack",
        "description": (
            "Cross-repository navigation: registry of the eight "
            "repositories that make up the PROTEA stack and a "
            "live aggregate of their open pull requests."
        ),
    },
    {
        "name": "experiment-runs",
        "description": (
            "Per-research-run narrative + provenance anchor "
            "(decision D11). Powers the F8b Experiments page and "
            "the F-EXP campaign tooling."
        ),
    },
    {
        "name": "auth",
        "description": (
            "API key lifecycle (T5.6a) — mint, list, revoke keys "
            "used to authenticate sensitive POSTs."
        ),
    },
    {
        "name": "metrics",
        "description": (
            "Prometheus scrape endpoint (T5.2). Returns process-level "
            "counters and histograms in the standard text exposition "
            "format for the platform Grafana and alerting stack."
        ),
    },
]

_ROUTER_MODULES = (
    annotate_router,
    auth_api_keys_router,
    auth_login_router,
    auth_smtp_router,
    auth_user_router,
    # Mount the GPU-availability route before the main jobs router so the
    # static ``/jobs/gpu-availability`` path resolves ahead of the
    # ``/jobs/{job_id}`` catch-all.
    jobs_availability_router,
    jobs_router,
    proteins_router,
    proteins_stats_router,
    annotations_router,
    embeddings_router,
    query_sets_router,
    maintenance_router,
    admin_router,
    scoring_router,
    showcase_router,
    receipts_router,
    strata_router,
    stratum_members_router,
    stratum_proteins_router,
    support_router,
    datasets_router,
    reranker_models_router,
    model_weights_router,
    explorations_router,
    registry_router,
    features_router,
    stack_router,
    experiment_runs_router,
    metrics_router,
    graph_router,
    components_router,
)

# T4.1 (D4 accepted 2026-05-06): version prefix for the public API.
# Mount every router under ``/v1/`` so OpenAPI exposes the canonical
# paths; keep an unprefixed alias hidden from the schema for the
# deprecation window so existing frontend / CLI traffic doesn't break.
# When the legacy aliases get retired, drop the second include_router
# call in ``_register_routers``.
_API_VERSION_PREFIX = "/v1"


def _register_middlewares(app: FastAPI, allowed_origins: tuple[str, ...]) -> None:
    """Wire up CORS, the visitor counter, the HTTP metrics and response compression.

    ``allowed_origins`` comes from ``Settings.allowed_origins`` (T5.5):
    env ``PROTEA_ALLOWED_ORIGINS`` > YAML ``cors.allowed_origins`` >
    built-in dev default. An empty tuple disables the CORS middleware
    entirely so a fronting proxy can own the policy.

    Wildcard handling: when the resolved list contains ``"*"`` the
    middleware is wired with ``allow_origins=["*"]`` and
    ``allow_credentials=False``. The CORS spec (Fetch §3.2.5) forbids
    credentials + wildcard, and Starlette already refuses to echo the
    wildcard when credentials are on, so we coerce explicitly to make
    the contract visible at registration time instead of at request time.

    Compression is added last, so it is the outermost layer and compresses the
    response the other middlewares have finished with
    (:mod:`protea.api.middleware.compression`).
    """
    if not allowed_origins:
        # Anonymous visitor counter — writes one row per GET into visitor_event
        # with a daily-rotated-salt hash instead of the IP. Powers the Grafana
        # "unique visitors" dashboard.
        app.add_middleware(VisitorCounterMiddleware)
        app.add_middleware(HttpMetricsMiddleware)
        app.add_middleware(ResponseCompressionMiddleware)
        return

    if "*" in allowed_origins:
        # Spec disallows credentials with wildcard; collapse to the
        # canonical permissive policy and turn cookies off.
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_credentials=False,
            allow_methods=["*"],
            allow_headers=["*"],
        )
    else:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(allowed_origins),
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )
    app.add_middleware(VisitorCounterMiddleware)
    app.add_middleware(HttpMetricsMiddleware)
    app.add_middleware(ResponseCompressionMiddleware)


def _declared_revision() -> str | None:
    """The coordinator sha the farm declares, or ``None`` if unanswerable.

    THE FAILURE THIS CLOSES was not an API that started on undeclared code.
    It was an API that served FIVE DAYS stale while the screen said nothing:
    the tree had moved, the process had not reloaded, and ``{"status": "ok"}``
    was true and useless. Staleness was invisible from outside, so nothing
    could alarm on it.

    WHY A REPORT AND NOT THE GUARD. The obvious fix is the revision guard the
    eight worker units carry in ``ExecStartPre``, and it was considered and
    left out: that guard refuses on a tree that is BEHIND, AHEAD, or merely
    DIRTY, and this fleet runs directly out of a working tree that is edited
    between runs. On the API it would mean that a reboot with uncommitted
    changes brings the public surface down, and with it the site, the
    frontend's data and the only way to enqueue a job. That trades an
    invisible fault for one that removes the platform. The reason is written
    here rather than in a commit message because the next person to reach for
    the guard should find it first.

    Read the way ``deploy/systemd/protea-guard-revision.sh`` reads it, from
    ``origin/main:plans/DECLARED-REVISION.txt`` of the agent-farm clone, so
    the two cannot disagree about what "declared" means. That ref is LOCAL
    and nothing in this process fetches it: a declaration merged seconds ago
    is not visible here until something fetches, which is why a mismatch is
    reported and never enforced.

    Returns ``None`` rather than raising or guessing: no clone, no git, no
    declaration line. The endpoint reports that as "cannot say", which is not
    agreement.
    """
    import subprocess

    farm = os.environ.get("AGENT_FARM_ROOT")
    if not farm:
        return None
    try:
        out = subprocess.run(
            ["git", "-C", farm, "show", "origin/main:plans/DECLARED-REVISION.txt"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    for line in out.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == "coordinator" and len(parts[1]) == 40:
            return parts[1]
    return None


#: Where ``scripts/deploy-docs.sh`` stamps the revision it built from. Inside
#: ``_static`` because Sphinx copies that directory verbatim and nothing else
#: in the build is guaranteed to survive a theme change.
_DOCS_STAMP = Path("docs") / "build" / "html" / "_static" / "protea-revision.txt"


def _docs_revision(project_root: Path) -> str | None:
    """The revision the SERVED documentation was built from, or ``None``.

    Read at request time rather than at startup, because a docs swap replaces
    the directory under a running process and a value cached at import would
    outlive it. ``None`` means the build carries no stamp, which is what every
    build made before this script existed looks like: it is not agreement and
    must not be reported as any.
    """
    try:
        crudo = (project_root / _DOCS_STAMP).read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return crudo if is_identifying(crudo) and len(crudo) == 40 else None


def _revisions(project_root: Path) -> dict[str, str | bool | None]:
    """The three revisions this instance can be asked about, and their agreement.

    ``revision_matches_declaration`` compares the code this process LOADED
    against the revision the fleet declares it is running, and
    ``docs_match_code`` compares the documentation this instance SERVES against
    that same loaded code. Both are ``None`` when the question cannot be
    answered, which is NOT ``True``: one reports an absent agent-farm clone, the
    other a build made before ``scripts/deploy-docs.sh`` stamped anything.

    The second field exists because its answer was no for five weeks and
    nothing said so. ``/health`` reported agreement with the declaration all
    along, truthfully, because that field is about the code; the documentation
    was a month behind and no field was about it.
    """
    served = code_revision()
    declared = _declared_revision()
    matches: bool | None = None
    if declared is not None and is_identifying(served):
        matches = served == declared
    docs = _docs_revision(project_root)
    docs_match: bool | None = None
    if docs is not None and is_identifying(served):
        docs_match = docs == served
    return {
        "code_revision": served,
        "declared_revision": declared,
        "revision_matches_declaration": matches,
        "docs_revision": docs,
        "docs_match_code": docs_match,
    }


def _register_health_endpoints(app: FastAPI, factory, settings, project_root: Path) -> None:
    @app.get("/health", tags=["health"])
    def health_check() -> dict[str, str | bool | None]:
        """Liveness, and WHICH REVISIONS THIS INSTANCE SERVES.

        See :func:`_revisions` for what each field answers and why a
        ``None`` there must never be read as agreement.
        """
        return {"status": "ok", **_revisions(project_root)}

    @app.get("/health/ready", tags=["health"])
    def readiness_check() -> dict[str, str]:
        """Readiness probe — verifies database, RabbitMQ, and (if configured) MinIO.

        The artifact-store check is load-bearing: ``POST /datasets`` and
        ``/reranker-models/import`` silently misbehave if MinIO is
        configured but unreachable (``Dataset`` rows would be written
        against the local filesystem). Failing readiness here keeps
        docker / k8s from routing traffic until the store is back.
        """
        from sqlalchemy import text

        from protea.infrastructure.session import session_scope

        with session_scope(factory) as session:
            session.execute(text("SELECT 1"))

        import pika

        try:
            conn = pika.BlockingConnection(pika.URLParameters(settings.amqp_url))
            conn.close()
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"RabbitMQ unreachable: {exc}") from exc

        if (settings.storage_backend or "local").lower() == "minio":
            from protea.infrastructure.storage import get_artifact_store
            from protea.infrastructure.storage.factory import ArtifactStoreUnavailable

            try:
                get_artifact_store(settings)
            except ArtifactStoreUnavailable as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc

        return {"status": "ready"}


def _register_routers(app: FastAPI) -> None:
    """Mount each router under ``/v1/`` (canonical) and at the root path
    (deprecated alias hidden from OpenAPI).

    The dual-include strategy lets existing clients keep hitting the
    unprefixed routes during the deprecation window while the OpenAPI
    schema only advertises the versioned paths. Health endpoints stay
    at the root by convention (handled by ``_register_health_endpoints``).
    """
    for module in _ROUTER_MODULES:
        app.include_router(module.router, prefix=_API_VERSION_PREFIX)
        # Legacy alias — same routes mounted at ``/`` so frontends and
        # CLIs that haven't been updated keep working. ``include_in_schema``
        # off so OpenAPI / Swagger only surface the canonical ``/v1`` paths.
        app.include_router(module.router, include_in_schema=False)


def _mount_sibling_docs(app: FastAPI, docs_build_root: Path) -> None:
    for repo_dir in sorted(p for p in docs_build_root.iterdir() if p.is_dir()):
        if repo_dir.name == "html":
            continue
        html_dir = repo_dir / "html"
        if (html_dir / "index.html").exists():
            app.mount(
                f"/docs/{repo_dir.name}",
                StaticFiles(directory=html_dir, html=True),
                name=f"docs-{repo_dir.name}",
            )


def _register_thesis_pdf(app: FastAPI, project_root: Path) -> None:
    """Serve the thesis PDF from a stable, env-overridable path.

    Decouples the PDF from the frontend build: the file is read at request
    time from :func:`thesis_pdf_path`, so overwriting it at the mounted path
    (``PROTEA_THESIS_PDF_PATH``) updates what the app distributes with no
    rebuild and no restart. The frontend proxies ``/thesis.pdf`` here.
    """

    @app.get("/thesis.pdf", include_in_schema=False)
    def _thesis_pdf() -> FileResponse:
        path = thesis_pdf_path(project_root)
        if path is None:
            raise HTTPException(status_code=404, detail="thesis PDF not available")
        return FileResponse(path, media_type="application/pdf", filename="thesis.pdf")


def _mount_static_assets(app: FastAPI, project_root: Path) -> None:
    # Canonical Sphinx output is `docs/build/html/` (produced by
    # `make html` / `sphinx-build -M html`). Fall back to
    # `docs/build/` when the canonical layout is absent and the
    # flat layout (produced by `sphinx-build -b html src dst`)
    # is present instead, so a deploy with either build flavour
    # serves the docs.
    docs_build_root = project_root / "docs" / "build"
    canonical = docs_build_root / "html"
    sphinx_build: Path | None = None
    if (canonical / "index.html").exists():
        sphinx_build = canonical
    elif (docs_build_root / "index.html").exists():
        sphinx_build = docs_build_root
    if sphinx_build is not None:
        app.mount("/sphinx", StaticFiles(directory=sphinx_build, html=True), name="sphinx")

    if docs_build_root.exists():
        _mount_sibling_docs(app, docs_build_root)


# Refresh cached aggregates one minute before their TTL so the cache is
# never cold from a user's perspective; cold computes take tens of
# seconds (proteins:stats: 30s+, embeddings:prediction-sets: 115s+,
# annotations:sets: 6s+) and overshoot the ngrok 30s upstream deadline.
def _refresh_interval(ttl: float) -> float:
    return max(60.0, ttl - 60.0)


_log = logging.getLogger(__name__)


# Each entry is (label, prewarm_callable, ttl_seconds). The label is used
# for both log messages and the asyncio task name so a hanging refresh
# loop is easy to spot in `asyncio.all_tasks()`. Add new entries here when
# wiring a new cached aggregate that has a slow cold path.
def _prewarm_targets():
    return (
        ("proteins:stats", prewarm_protein_stats, PROTEIN_STATS_TTL_SECONDS),
        (
            "embeddings:prediction-sets",
            prewarm_prediction_sets,
            PREDICTION_SETS_TTL_SECONDS,
        ),
        ("embeddings:configs", prewarm_embedding_configs, EMBEDDING_CONFIGS_TTL_SECONDS),
        ("annotations:snapshots", prewarm_snapshots, SNAPSHOTS_TTL_SECONDS),
        ("annotations:sets", prewarm_annotation_sets, ANNOTATION_SETS_TTL_SECONDS),
        ("proteins:stats:sections", prewarm_protein_stats_sections, 600),
    )


async def _safe_prewarm(label: str, fn, factory) -> None:  # noqa: ANN001
    try:
        await asyncio.to_thread(fn, factory)
    except Exception as exc:  # pragma: no cover - logged for ops
        _log.warning("%s prewarm failed: %s", label, exc)


#: The line the API logs at start when the prewarm is switched off. A warning,
#: not an info line, because nothing in this process gives its own loggers a
#: handler: uvicorn configures only its own, so an info line from this module
#: never reaches the journal, and this one is what an operator checks after a
#: deploy.
PREWARM_OFF_MESSAGE = (
    "API prewarm is off (PROTEA_API_PREWARM_ENABLED=false): no cached aggregate is "
    "computed at start or refreshed on its time to live; each is computed when a "
    "request reads it"
)


def _build_lifespan(factory, *, prewarm_enabled: bool = True):  # noqa: ANN001 - sessionmaker factory, mocked in tests
    """The API's lifespan: one refresh loop per cached aggregate, or none at all.

    On (``Settings.api_prewarm_enabled``, the default), every target of
    :func:`_prewarm_targets` gets a task that computes it at start and again
    before its time to live runs out, for as long as the process runs. Off, no
    task starts, neither the first pass nor the refresh, and the lifespan logs
    :data:`PREWARM_OFF_MESSAGE` once. The switch exists for an instance with
    few readers over a large store: on the development store the prewarm kept
    Postgres busy for 16.5 CPU-hours in 16.9 hours while the API served two
    requests, because one of the statistics sections counts the GO terms of
    every protein in the newest annotation set (33.7 million rows there).
    """

    @asynccontextmanager
    async def _lifespan(_: FastAPI) -> AsyncIterator[None]:
        if not prewarm_enabled:
            _log.warning(PREWARM_OFF_MESSAGE)
            yield
            return
        targets = _prewarm_targets()

        async def _refresh_loop(label: str, fn, ttl: float) -> None:
            # First iteration is the initial prewarm; subsequent iterations
            # refresh on the TTL cadence. Both fire in the background so a
            # slow aggregate (cold count(DISTINCT) over millions of rows,
            # etc) never stalls uvicorn's port-bind. The cache is empty for
            # the first reader of a still-warming endpoint, but with
            # serve-stale-on-error wrappers in the routers no caller sees a
            # 500 in the meantime.
            await _safe_prewarm(label, fn, factory)
            interval = _refresh_interval(ttl)
            while True:
                await asyncio.sleep(interval)
                await _safe_prewarm(label, fn, factory)

        tasks = [
            asyncio.create_task(_refresh_loop(label, fn, ttl), name=f"{label}-refresh")
            for label, fn, ttl in targets
        ]
        # Let the event loop dispatch the just-created tasks before we hand
        # control to the application: a sub-millisecond yield so the prewarms are
        # already on their way when the first request arrives, with no
        # startup-latency cost.
        #
        # It used to say three ticks were "enough for to_thread to flip into its
        # executor, so the assert_called_once_with assertion holds". That made a
        # test's correctness depend on thread scheduling, and it failed in CI on
        # the LAST target of the list after passing twice locally. The test now
        # waits for the fact instead, and nothing here owes anything to it.
        for _tick in range(3):
            await asyncio.sleep(0)
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()

    return _lifespan


def create_app(project_root: Path | None = None) -> FastAPI:
    if project_root is None:
        project_root = Path(__file__).resolve().parents[2]

    settings = load_settings(project_root)
    # A dev API on a database or vhost that is not dev's exits 78 here.
    exit_on_environment_mismatch(settings)
    factory = build_session_factory(settings.db_url)

    # T5.6b: fail loudly when the bearer secret is missing in a
    # production-ish configuration so a misconfigured deployment cannot
    # silently 401 every authenticated request.
    assert_bearer_config()

    app = FastAPI(
        title="PROTEA API",
        version="0.1.0",
        description=_API_DESCRIPTION,
        contact={"name": "PROTEA Team", "email": "contact@protea.example.org"},
        openapi_tags=_OPENAPI_TAGS,
        lifespan=_build_lifespan(factory, prewarm_enabled=settings.api_prewarm_enabled),
    )
    app.state.session_factory = factory
    app.state.amqp_url = settings.amqp_url
    app.state.artifacts_dir = settings.artifacts_dir
    app.state.settings = settings
    app.state.operation_registry = build_operation_registry()
    # FARM-AUTH.7: expose quota limits so the dependency can read them
    # without importing the full Settings object.
    app.state.user_quota_per_day = settings.user_quota_per_day

    # T5.1a: boot OpenTelemetry before middlewares so FastAPI
    # instrumentation wraps the full middleware chain. Disabled by
    # default; opt in with PROTEA_OTEL_ENABLED=1. See
    # protea/infrastructure/telemetry.py for the env contract.
    app.state.telemetry = configure_telemetry(app)

    # T5.2: build the Prometheus collector registry so /v1/metrics
    # surfaces the five baseline metrics (jobs counter, job /
    # embeddings / predictions histograms, db pool gauge). Returns
    # None when the prometheus_client dependency is absent; the
    # router degrades to 503.
    app.state.metrics = build_metric_registry()

    _register_middlewares(app, settings.allowed_origins)
    # T5.6b: install the slowapi limiter BEFORE the router exception
    # handlers so the 429 handler resolves through the same RFC 7807
    # plumbing as the rest of the API.
    install_rate_limiter(app)
    register_problem_handlers(app)
    install_problem_openapi_schema(app)
    _register_health_endpoints(app, factory, settings, project_root)
    _register_routers(app)
    _register_thesis_pdf(app, project_root)
    _mount_static_assets(app, project_root)

    return app
