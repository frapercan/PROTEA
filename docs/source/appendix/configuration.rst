Configuration Reference
========================

PROTEA loads its configuration from two sources, merged in this order
(later entries win):

1. ``protea/config/system.yaml`` (file-based defaults)
2. Environment variables (runtime overrides)

YAML structure
--------------

.. code-block:: yaml

   database:
     url: postgresql+psycopg://user:pass@host:5432/dbname

   queue:
     amqp_url: amqp://guest:guest@localhost:5672/

   storage:
     artifacts_dir: storage/evaluation_artifacts   # cafaeval output
     backend: local                                 # "local" | "minio"
     root: storage/artifacts                        # local backend root
     minio:
       endpoint: localhost:9000
       bucket: protea
       access_key: minioadmin
       secret_key: minioadmin
       secure: false                                # true for HTTPS

   admin:
     token: protea-admin

Only ``database.url`` and ``queue.amqp_url`` are strictly required; the
``storage``, ``admin`` sections have working defaults. The file is loaded
by ``protea.infrastructure.settings.load_settings(project_root)`` at
startup.

The ``storage`` block drives the ``ArtifactStore`` abstraction described
in :doc:`/reference/infrastructure`. With ``backend: local`` (default)
all blobs land under ``storage/artifacts/`` on the API host. Setting
``backend: minio`` activates the S3-compatible path; requires the
``[storage]`` extra (``pip install 'protea[storage]'``) and a running
MinIO instance (see ``docker compose --profile storage up``). Paths
under ``storage.*`` are resolved relative to the project root when not
absolute.

Environment variable overrides
------------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Variable
     - Description
   * - ``PROTEA_DB_URL``
     - Overrides ``database.url``. Must be a valid SQLAlchemy connection
       string using the ``postgresql+psycopg`` driver.
   * - ``PROTEA_AMQP_URL``
     - Overrides ``queue.amqp_url``. Standard AMQP URL format.
   * - ``PROTEA_ENVIRONMENT``
     - The environment the process declares. ``test`` and ``dev`` relax the
       API rate limits to 9999/hour (:mod:`protea.api.rate_limit`). ``dev``
       also makes the API and every worker, the reaper included, refuse to
       start unless the database in ``PROTEA_DB_URL`` and the vhost in
       ``PROTEA_AMQP_URL`` are the two dev names below. The refusal is one
       line on stderr and exit status 78 (``EX_CONFIG``), so a unit with
       ``RestartPreventExitStatus=78`` stays down instead of restarting.
       Unset, or any other value, starts as before. Read by
       :mod:`protea.infrastructure.environment_check`.
   * - ``PROTEA_DEV_DATABASE_NAME``
     - The database a ``dev`` process must find in ``PROTEA_DB_URL``. A
       ``dbname`` query parameter counts over the path, as it does for the
       driver. Default ``protea_dev``.
   * - ``PROTEA_DEV_AMQP_VHOST``
     - The vhost a ``dev`` process must find in ``PROTEA_AMQP_URL``, read as
       pika reads it: a URL with no path means ``/``. Default
       ``protea-dev``.
   * - ``PROTEA_ARTIFACTS_DIR``
     - Overrides ``storage.artifacts_dir`` (the ``cafaeval`` artefacts
       directory used by ``evaluate_prediction_set``).
   * - ``PROTEA_STORAGE_BACKEND``
     - Overrides ``storage.backend``: ``local`` (default) or ``minio``.
   * - ``PROTEA_STORAGE_ROOT``
     - Overrides ``storage.root`` (local backend root directory).
   * - ``PROTEA_MINIO_ENDPOINT``
     - Overrides ``storage.minio.endpoint`` (e.g. ``localhost:9000``).
   * - ``PROTEA_MINIO_BUCKET``
     - Overrides ``storage.minio.bucket``.
   * - ``PROTEA_MINIO_ACCESS_KEY``
     - Overrides ``storage.minio.access_key``.
   * - ``PROTEA_MINIO_SECRET_KEY``
     - Overrides ``storage.minio.secret_key``.
   * - ``PROTEA_MINIO_SECURE``
     - Overrides ``storage.minio.secure``: truthy enables HTTPS.
   * - ``PROTEA_AUTHN_REQUIRED``
     - When ``false``, the authentication gate is disabled (useful for local
       development without minted API keys). Default is ``true``, so
       production deployments stay safe by accident. Accepted truthy values:
       ``1``, ``true``, ``yes``, ``on`` (case-insensitive).
   * - ``PROTEA_JWT_SECRET``
     - Shared HS256 secret used to sign and verify ``Authorization: Bearer
       <jwt>`` tokens (T5.6b). Must be set when ``PROTEA_AUTHN_REQUIRED=true``;
       the API process will refuse to start if the secret is absent and
       authentication is enabled. Minimum length: 32 bytes of randomness.
   * - ``PROTEA_RATELIMIT_JOBS``
     - slowapi rate-limit rule for ``POST /v1/jobs``. Default ``10/minute``.
       Accepts any slowapi syntax, e.g. ``"100/minute"`` or
       ``"1000/hour;200/minute"`` (T5.6b).
   * - ``PROTEA_RATELIMIT_DATASETS``
     - slowapi rate-limit rule for ``POST /v1/datasets``. Default
       ``5/minute`` (T5.6b).
   * - ``PROTEA_RATELIMIT_API_KEYS``
     - slowapi rate-limit rule for ``POST /v1/auth/api-keys``. Default
       ``5/hour`` (T5.6b).
   * - ``PROTEA_REF_CACHE_DIR``
     - Directory for the on-disk KNN reference cache (embedding +
       annotation matrices keyed by ``(embedding_config_id,
       annotation_set_id)`` and the donor policy, behind an epoch, ``e5``
       since a pool admits its donors through positive rows only). Defaults to
       ``data/ref_cache``. Nothing evicts it; the tuning switch
       ``reference_pool_disk_write`` stops the writes. Read by
       :mod:`protea.core.disk_cache`.
   * - ``PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR``
     - Folder that keeps the local copy of each knowledge presence store held in a remote
       artifact store (``s3://``), one folder per store, ``<mark>/<manifest sha256>``,
       fetched by the first reader that opens it, verified before it takes that name and again
       on every open. A store with a ``file://`` URI is read where it is. Defaults to
       ``data/knowledge_presence_cache`` under the checkout. Nothing evicts a store's copy; a
       folder deleted by hand is fetched again. A fetch's staging folder (``.fetching-*``)
       left by a killed process is removed by the next fetch once it is a day old. Read by
       :func:`protea.core.operations.load_knowledge_presence.store_folder`.
   * - ``PROTEA_KNOWLEDGE_TRANSITION_PROCESSES``
     - How many processes count a knowledge presence store's slices of proteins in
       ``measure_knowledge_transitions``, a positive whole number. Unset, the first slice
       runs alone and its memory peak sizes the processes for the rest: three quarters of the
       memory headroom (the tightest cgroup limit above the worker less what it holds, and the
       host's available memory) over that peak, never more than the usable cores (the CPU
       affinity bounded by every cgroup CPU quota). Read by
       :func:`protea.core.knowledge_presence.counts.processes_from_env`.
   * - ``PROTEA_EMBEDDING_BANK_DIR``
     - Folder holding the embedding bank's shards on this node, as the builder
       wrote them (``bank-<config>.json`` and ``vectors/<config>/shard-*.parquet``).
       When set, a reference pool missing from the disk cache reads its vectors
       from these shards, each verified against the manifest the store recorded
       in ``embedding_bank``, instead of streaming them from the store. Unset by
       default: the store streams them. Read by
       :mod:`protea.core.operations.predict_go_terms._bank_shards`.
   * - ``PROTEA_PCA_ARTIFACTS_DIR``
     - Directory for per-PLM PCA projection states (``.npz``) used to
       pre-compute the ``emb_pca`` feature family. Defaults to
       ``protea/artifacts/pca``. Read by :mod:`protea.core.pca_cache`.
   * - ``PROTEA_GITHUB_TOKEN``
     - GitHub token used by ``GET /stack/pulls`` to lift the
       unauthenticated 60 req/h rate limit to 5000 req/h. ``GITHUB_TOKEN``
       and ``GH_TOKEN`` are honoured as fallbacks (in that order). Any
       value is accepted as long as the GitHub REST API recognises it.
   * - ``PROTEA_METHOD_NUMPY_QUERY_CHUNK``
     - Per-chunk query count for the numpy KNN backend (forwarded to
       ``protea-method``). PROTEA auto-syncs this from
       ``OperationTuning.numpy_query_chunk`` (set via
       ``PROTEA_TUNING__OPERATION__NUMPY_QUERY_CHUNK`` or
       ``system.yaml``); set the env var directly only as an escape
       hatch; it short-circuits the tuning sync.
   * - ``PROTEA_ALLOWED_ORIGINS``
     - Comma-separated CORS allowlist for the FastAPI app (T5.5).
       Priority: this env var overrides ``cors.allowed_origins`` in
       ``system.yaml``, which in turn overrides the built-in default
       ``http://localhost:3000, http://127.0.0.1:3000,
       https://protea.ngrok.app``. Empty values are stripped; the
       resolved tuple is read by
       ``protea.api.app._register_middlewares`` at startup.
   * - ``PROTEA_API_PREWARM_ENABLED``
     - Whether the API keeps its cached aggregates warm: the protein
       statistics and their sections, the prediction sets, the embedding
       configurations, the ontology snapshots and the annotation sets.
       ``true`` (the default) starts one task per aggregate that computes it
       at start and again a minute before its time to live runs out, for as
       long as the process runs. ``false`` starts no such task, neither the
       first pass nor the refresh: each aggregate is computed when a request
       reads it, and the API logs one warning at start saying the prewarm is
       off. Meant for an instance with few readers over a large store, where
       the refresh costs more than it serves: one statistics section counts
       the GO terms of every protein in the newest annotation set. Read as a
       boolean (``true`` or ``false``, ``1`` or ``0``, ``yes`` or ``no``, ``on``
       or ``off``, in any case); any other value stops the API at start. Read
       by ``protea.api.app._build_lifespan`` through
       ``Settings.api_prewarm_enabled``.
   * - ``PROTEA_PAIR_FEATURE_WORKERS``
     - Number of parallel worker processes for pairwise alignment feature
       computation inside ``export_research_dataset`` (PR #421). Defaults
       to the host CPU count. Set to ``1`` to force serial execution
       (useful for debugging or memory-constrained hosts). Read by
       :mod:`protea.core._pair_feature_compute`.
   * - ``PROTEA_ALIGN_CACHE_DIR``
     - Directory for the persistent SQLite alignment cache used by
       ``export_research_dataset`` to avoid redundant NW/SW computations
       across K-slices of the same PLM (PR #421). Defaults to
       ``protea/artifacts/align_cache`` inside the project root. Set to
       an empty string to disable caching entirely. Read by
       :mod:`protea.core._pair_feature_compute`.
   * - ``PROTEA_SKIP_TAXONOMY_WARMUP``
     - ``1``, ``true`` or ``yes`` keeps the NCBI taxonomy warm-up out of
       worker startup. Without it the workers on ``protea.jobs``,
       ``protea.predictions.batch`` and ``protea.training`` load the
       taxonomy before they consume anything, which, with
       ``PROTEA_TAXONOMY_DB_PATH`` unset, downloads today's NCBI dump
       (about 100 MB) when ete3's file under ``$HOME`` is absent. Skipping
       only moves that load to the first taxonomy feature. Read by
       ``scripts/worker.py``.
   * - ``PROTEA_TAXONOMY_DB_PATH``
     - A declared ete3 taxonomy database (``taxa.sqlite``). Unset, ete3
       opens its default under ``$HOME`` and downloads the current NCBI
       dump when that file is absent or in a format it does not read. Set,
       that file is loaded as it is and never downloaded or rebuilt. A
       missing or unreadable file, or an interpreter that cannot import
       ete3, raises ``DeclaredTaxonomyUnavailable``, so the computation that
       asked for taxonomy fails instead of recording the pair as unrelated.
       Pointing it at a file that does not exist yet is how a deployment
       forbids the download before a taxonomy is declared. Read by
       :mod:`protea.core.feature_engineering`.

Frontend
--------

.. code-block:: bash

   # apps/web/.env.local
   NEXT_PUBLIC_API_URL=http://127.0.0.1:8000
   # NEXT_PUBLIC_FARM_API_URL=http://localhost:8801  # override only for non-standard deployments

``NEXT_PUBLIC_API_URL`` is the only variable required for normal
operation. It is injected at build time by Next.js and embedded in the
client bundle.

``NEXT_PUBLIC_FARM_API_URL`` overrides the farm dashboard API origin
when the Next.js app cannot reach it through the default same-origin
proxy (``/farm-api/*`` rewrites to ``http://localhost:8801`` server-side).
Setting this variable is only necessary in non-standard deployments where
the farm API runs on a different host or port (PR #443).

Integration test environment variables
---------------------------------------

The Docker-based integration test fixture is controlled by:

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Variable
     - Default
     - Description
   * - ``PROTEA_PG_IMAGE``
     - ``pgvector/pgvector:pg18`` (pinned by digest)
     - Docker image for the ephemeral Postgres container. The default is the
       image ``docker-compose.yml`` pins, tag and digest, which the integration
       workflow also runs.
   * - ``PROTEA_PG_USER``
     - ``protea``
     - Database user.
   * - ``PROTEA_PG_PASSWORD``
     - ``protea``
     - Database password.
   * - ``PROTEA_PG_DB``
     - ``protea_test``
     - Database name.
   * - ``PROTEA_PG_PORT``
     - ``15432``
     - Host port mapped to container port 5432.
   * - ``PROTEA_PG_TIMEOUT``
     - ``30``
     - Seconds to wait for Postgres readiness.

RabbitMQ management
-------------------

The RabbitMQ management UI is available at http://localhost:15672 (default
credentials ``guest`` / ``guest``). The ten PROTEA queues are:

.. list-table::
   :header-rows: 1

   * - Queue
     - Consumer
     - Operations
   * - ``protea.ping``
     - QueueConsumer
     - ``ping``
   * - ``protea.jobs``
     - QueueConsumer
     - ``insert_proteins``, ``fetch_uniprot_metadata``, ``load_ontology_snapshot``,
       ``load_goa_annotations``, ``load_quickgo_annotations``,
       ``generate_evaluation_set``
   * - ``protea.training``
     - QueueConsumer
     - ``export_research_dataset`` (serialised; GPU/RAM-intensive)
   * - ``protea.embeddings``
     - QueueConsumer
     - ``compute_embeddings`` coordinator (serialised, one at a time)
   * - ``protea.embeddings.batch``
     - OperationConsumer
     - ``compute_embeddings_batch``: GPU inference (ephemeral)
   * - ``protea.embeddings.write``
     - OperationConsumer
     - ``store_embeddings``: bulk pgvector insert (ephemeral)
   * - ``protea.embeddings.upload``
     - OperationConsumer
     - ``upload_residue_shard``: on the node with the card, puts spooled residue-code shards
       in the artifact store (ephemeral)
   * - ``protea.predictions``
     - QueueConsumer
     - ``predict_go_terms`` coordinator
   * - ``protea.predictions.batch``
     - OperationConsumer
     - ``predict_go_terms_batch``: KNN + GO transfer (ephemeral)
   * - ``protea.predictions.write``
     - OperationConsumer
     - ``store_predictions``: bulk GOPrediction insert (ephemeral)
   * - ``protea.evaluations``
     - QueueConsumer
     - ``evaluate_prediction_set``

Queues are declared at worker startup and survive broker restarts.

Tuning settings
---------------

PROTEA exposes throughput, retry policy and boundary limits through
``protea.config.tuning.TuningSettings`` (pydantic). Values are
resolved per call (defaults < ``tuning:`` section in
``protea/config/system.yaml`` < env vars).

Env var convention: ``PROTEA_TUNING__<group>__<field>``. Double
underscore is the path separator (matches pydantic-settings'
``env_nested_delimiter``) so it never collides with single
underscores inside field names.

Categories are derived from ``docs/CONFIG_INVENTORY.md`` (T-CONF.1
of master plan revision 3) and migrated incrementally in T-CONF.2.

QueueTuning
~~~~~~~~~~~

RabbitMQ publisher and consumer policy.

.. list-table::
   :widths: 30 12 58
   :header-rows: 1

   * - Field
     - Default
     - Purpose
   * - ``publisher_max_attempts``
     - 12
     - Reintentos máximos al publicar a RabbitMQ. 12 attempts cubren ~4 min de broker downtime con backoff exponencial cap a 30s.
   * - ``publisher_base_delay``
     - 1.0
     - Backoff inicial publisher en segundos. Multiplica x2 por intento.
   * - ``oom_max_retries``
     - 5
     - Reintentos al hit CUDA OOM en GPU worker.
   * - ``oom_base_delay``
     - 5
     - Backoff inicial OOM en segundos.
   * - ``oom_max_delay``
     - 300
     - Cap del backoff OOM en segundos (5 min).

YAML excerpt::

   tuning:
     queue:
       publisher_max_attempts: 12
       oom_max_retries: 5

Env override example::

   PROTEA_TUNING__QUEUE__PUBLISHER_MAX_ATTEMPTS=20

WorkerTuning
~~~~~~~~~~~~

Pool sizes, in-process caches, reaper timeouts, HTTP cache TTL.

.. list-table::
   :widths: 32 12 56
   :header-rows: 1

   * - Field
     - Default
     - Purpose
   * - ``db_pool_size``
     - 20
     - SQLAlchemy connection pool size.
   * - ``db_pool_max_overflow``
     - 40
     - Conexiones extra permitidas durante picos.
   * - ``db_pool_recycle_seconds``
     - 3600
     - Reciclar conexiones tras N segundos.
   * - ``model_cache_max``
     - 1
     - Modelos PLM en cache por proceso de embeddings.
   * - ``ref_cache_max``
     - 1
     - Reference data sets en cache por proceso predict.
   * - ``reaper_main_timeout_seconds``
     - 21600
     - Timeout duro antes de marcar jobs FAILED en producción (6h).
   * - ``reaper_default_timeout_seconds``
     - 3600
     - Default constructor de StaleJobReaper.
   * - ``reaper_stall_seconds``
     - 1800
     - Tiempo sin JobEvent antes de considerar un job stalled.
   * - ``api_cache_default_ttl_seconds``
     - 300.0
     - TTL default cache HTTP.

OperationTuning
~~~~~~~~~~~~~~~

Module-level chunk and batch sizes used inside operations.

.. list-table::
   :widths: 28 12 60
   :header-rows: 1

   * - Field
     - Default
     - Purpose
   * - ``annotation_chunk_size``
     - 10_000
     - Filas por chunk al cargar/iterar anotaciones.
   * - ``stream_chunk_size``
     - 2_000
     - Chunk size streaming PyArrow / SQLAlchemy yield_per.
   * - ``store_chunk_size``
     - 10_000
     - Filas por chunk al publicar predictions a la cola store.
   * - ``numpy_query_chunk``
     - 500
     - Query chunk size para KNN numpy backend (caps memoria de la matriz de distancias).
   * - ``reference_pool_disk_write``
     - ``true``
     - Write a reference pool built on a cache miss to ``PROTEA_REF_CACHE_DIR``. Off,
       the pool is built in the worker's memory and nothing is written, for a pool
       only one run reads; a cache already on disk is still read. Execution only.
   * - ``batch_worker_memory_gigabytes``
     - 44.0
     - The memory a predict batch worker may hold (its unit's cap), in GB.
   * - ``exact_pool_memory_share``
     - 0.8
     - The share of ``batch_worker_memory_gigabytes`` a fused exact cosine's estimated
       pools may take (twice over when aspect-separated); above it the coordinator
       refuses the run before its set exists.

HTTP retry policy and per-source timeouts (UniProt, GOA, QuickGO,
ontology) live inside the respective pydantic payloads
(``InsertProteinsPayload``, ``LoadGoaAnnotationsPayload``, etc.) by
design: callers pick them per-job rather than as global infra
defaults.

APILimits
~~~~~~~~~

HTTP boundary limits enforced at the FastAPI router layer.

.. list-table::
   :widths: 26 14 60
   :header-rows: 1

   * - Field
     - Default
     - Purpose
   * - ``max_fasta_bytes``
     - 52428800 (50 MB)
     - Tope upload FASTA en bytes. Aplica a ``annotate`` y ``query_sets``.
   * - ``max_comment_length``
     - 500
     - Caracteres máximos por comentario en /support.
   * - ``recent_limit``
     - 20
     - Items devueltos por defecto en /support/recent.
   * - ``page_limit``
     - 100
     - Page size hard cap para list endpoints de soporte.

Config-exempt: research methodology constants
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The following constants are **deliberately not** in TuningSettings
because changing them would shift the canonical numbers reported
in the thesis and papers:

- ``EMBEDDING_PCA_DIM = 16`` (``core/reranker.py``): part of the
  feature schema contract that ``protea-contracts`` will own; it
  gates compatibility with trained boosters.
- ``th_step = 0.01`` (``evaluate_prediction_set``, cafaeval's own default and
  LAFA's): the threshold grid of every Fmax the platform publishes. A finer
  grid produces non-comparable numbers. The in-house metric that swept 101
  thresholds (``core/metrics.py``) was retired on 2026-11-20.

Structural exempt
~~~~~~~~~~~~~~~~~

Format-spec positional indices live in code (e.g. GAF column indices
in ``core/operations/load_goa_annotations.py``). They are not
configurable because doing so would mean PROTEA stops reading the
GAF format.
