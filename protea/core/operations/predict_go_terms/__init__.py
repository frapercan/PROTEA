"""Compatibility shim: re-exports every public + test-visible name from
the split submodules so existing imports of
``protea.core.operations.predict_go_terms.*`` keep working.

T2B.6 (2026-05-16) split the monolithic 2096-LOC
``protea/core/operations/predict_go_terms.py`` into this package:

  - ``_common``            constants + dataclasses + helper functions
  - ``_coordinator``       PredictGOTermsOperation (KNN dispatcher)
  - ``_batch_op``          PredictGOTermsBatchOperation (CPU worker)
  - ``_batch_op_reference``  reference-pool loading mixin
  - ``_batch_op_feature``    feature/annotation/embedding loading mixin
  - ``_batch_op_reranker``   reranker scoring mixin
  - ``_aspect_helpers``    aspect-separated KNN pre-search + adapter prep
  - ``_store``             StorePredictionsOperation (DB writer)

Everything imported below is re-exported so external callers keep using
the canonical ``protea.core.operations.predict_go_terms`` module path.

A coordinator: it fans out the nearest-neighbour batch workers on
``protea.predictions.batch``.

| **How to invoke this:** see *Predict GO terms* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``PredictionSet``, ``GOPrediction``, ``PredictionNeighbourhood`` (see *Predictions* in :doc:`/architecture/data_model`).
| **Lifecycle pattern:** parent-child coordinator with deferred completion (see :doc:`/architecture/job_lifecycle`).
| **KNN backend rationale:** see :doc:`/adr/001-knn-without-pgvector`.

Coordinator operation: loads reference embeddings into a process-level cache,
partitions query proteins into batches, and fans out ``PredictGOTermsBatch``
messages to ``protea.predictions.batch``. Returns ``OperationResult(deferred=True)``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``embedding_config_id``
     - *(required)*
     - UUID of the ``EmbeddingConfig`` used for both query and reference embeddings.
   * - ``annotation_set_id``
     - *(required)*
     - UUID of the ``AnnotationSet`` supplying GO labels for reference proteins.
   * - ``ontology_snapshot_id``
     - *(required)*
     - UUID of the ``OntologySnapshot`` used to resolve GO terms.
   * - ``query_accessions``
     - ``null``
     - List of query protein accessions; ``null`` = use all proteins.
   * - ``query_set_id``
     - ``null``
     - UUID of a ``QuerySet`` (alternative to ``query_accessions``).
   * - ``limit_per_entry``
     - ``5``
     - Maximum GO predictions per query protein.
   * - ``distance_threshold``
     - ``null``
     - Discard neighbors beyond this distance; ``null`` = no threshold.
   * - ``batch_size``
     - ``1024``
     - Query proteins per batch message.
   * - ``search_backend``
     - ``"numpy"``
     - KNN backend: ``"numpy"`` (brute-force) or ``"faiss"``.
   * - ``metric``
     - ``"cosine"``
     - Distance metric (``"cosine"`` or ``"l2"``).
   * - ``faiss_index_type``
     - ``"Flat"``
     - FAISS index type: ``"Flat"``, ``"IVFFlat"``, or ``"HNSW"``.
   * - ``faiss_nlist``
     - ``100``
     - Number of Voronoi cells when ``faiss_index_type="IVFFlat"``. Larger
       values give finer partitioning at higher build cost. Ignored for
       ``Flat`` and ``HNSW``.
   * - ``faiss_nprobe``
     - ``10``
     - Number of Voronoi cells visited per query when
       ``faiss_index_type="IVFFlat"``. Trades recall against query latency.
       Ignored for ``Flat`` and ``HNSW``.
   * - ``faiss_hnsw_m``
     - ``32``
     - HNSW graph degree (edges per node) when
       ``faiss_index_type="HNSW"``. Larger values raise recall and memory.
       Ignored for ``Flat`` and ``IVFFlat``.
   * - ``faiss_hnsw_ef_search``
     - ``64``
     - HNSW search-time queue size when ``faiss_index_type="HNSW"``.
       Larger values raise recall at the cost of query latency.
       Ignored for ``Flat`` and ``IVFFlat``.
   * - ``compute_alignments``
     - ``true``
     - Compute NW + SW pairwise alignments (parasail) for each prediction.
   * - ``compute_taxonomy``
     - ``true``
     - Compute taxonomic distance (ete3 NCBITaxa) for each prediction.
   * - ``compute_reranker_features``
     - ``true``
     - Compute 5 aggregate re-ranker features per prediction: ``vote_count``,
       ``k_position``, ``go_term_frequency``, ``ref_annotation_density``, and
       ``neighbor_distance_std``.
   * - ``compute_v6_features``
     - ``false``
     - Compute the 25-column ``v6_features`` family: 6 anc2vec ancestry signals,
       3 taxonomic-voter aggregates, 16 PCA-projected embedding columns. PCA
       state is fit once per ``EmbeddingConfig`` and persisted; enabling this
       flag adds those 25 columns to every ``GOPrediction`` row.
   * - ``expand_votes_to_ancestors``
     - ``false``
     - Synthesise the ``is_a`` / ``part_of`` ancestor closure of every leaf
       candidate as additional records. Matches the candidate distribution
       a lab booster sees when trained with ancestor expansion enabled.
   * - ``aspect_separated_knn``
     - ``true``
     - Build three separate KNN indices, one per GO aspect (BPO/MFO/CCO),
       so every query receives candidates in every aspect even when its
       nearest neighbours in a unified index happen to be annotated only
       in one or two. A common cause of BPO recall ceilings.
   * - ``exclude_self_neighbour``
     - ``false``
     - Whether the query is excluded from its own neighbourhood. Recorded on
       every receipt, false included.
   * - ``self_exclusion``
     - ``null``
     - Who leaves with the query: ``"sequence"`` (its twins too, the flag's
       meaning when this is unset), ``"accession"`` (the query alone), both
       asking as many neighbours deeper as the drop can cost; or
       ``"accession_after_retrieval"`` (LAFA's own search: the asked depth is
       retrieved from the pool as it stands and the query is dropped after,
       so a query in the pool keeps one neighbour fewer; needs the flag true).
       ``"none"`` drops nobody.
   * - ``embedding_transform``
     - ``null``
     - The space the search runs in: ``center``, ``standardize``, ``whiten``,
       ``remove_dominant_directions`` or ``remove_dominant_directions_fixed_count``,
       read from the statistics of the configuration's space at the run's cut photo
       (``compute_embedding_space_statistics``). ``null`` is the configuration's own
       space. Refused beside ``compute_v6_features``, over a sparse bank, and where
       the cut has no statistics. See *Search space* below.
   * - ``donor_policy``
     - permissive
     - Which proteins may donate and which of their annotations: ``reviewed_only``,
       ``evidence_codes``, ``exclude_reference_prefixes``, ``admitted_by_release``,
       and the two restrictions read at the run's cut photo, ``donor_set_id`` (a
       ``photo_members`` query set of that photo; the coordinator refuses any other
       set, and a run over an annotation set no photo loaded) and
       ``evidence_channels`` (the channels of ``CHANNELS``; a row's channel is read
       with the photo's channel table and the member's review status at the cut).
       Combined, every restriction applies. See *Donor pool* below.
   * - ``reranker_model_id``
     - ``null``
     - Optional UUID of a registered ``RerankerModel`` (typically produced
       by ``protea-reranker-lab`` and registered via
       ``scripts/register_reranker.py``). When set, the coordinator looks
       up ``artifact_uri`` and ``feature_schema_sha``, validates both are
       present (raises ``ValueError`` otherwise), and emits a
       ``predict_go_terms.reranker_bound`` event. The snapshotted
       ``artifact_uri`` / ``feature_schema_sha`` are then propagated into
       every batch payload so workers do not have to re-query the row.

.. rubric:: Reranker scoring and schema-SHA guard

As of T2B.4 the reranker scoring path lives in a dedicated compositive
class, :class:`~protea.core.operations.predict_go_terms._reranker_scorer.RerankerScorer`,
rather than in the former ``_RerankerMixin`` hierarchy.
``PredictGOTermsBatchOperation`` receives a ``RerankerScorer`` instance
via its constructor (default: one instance per operation) and delegates
the full score-and-emit cycle to it. The legacy
:mod:`protea.core.operations.predict_go_terms._batch_op_reranker` module
is retained as a backward-compat shim that re-exports ``load_reranker``,
``apply_reranker``, and friends so existing tests patching the legacy
module path continue to work.

When ``reranker_model_id`` is set, ``RerankerScorer.score`` is invoked
after ``prediction_dicts`` has been built. The flow is:

1. Compute ``live_sha = compute_feature_schema_sha(active_families)``
   from the live ``compute_alignments`` / ``compute_taxonomy`` /
   ``compute_v6_features`` flags.
2. If ``live_sha != reranker_feature_schema_sha``, the scorer emits
   ``reranker.schema_mismatch`` (level ``error``) and raises
   :class:`~protea.core.operations.predict_go_terms._reranker_scorer.SchemaShaMismatchError`
   (FARM-EXP.5 guard). The base worker catches this as an operation
   failure, transitions the batch job to ``FAILED`` with
   ``error_code="SchemaShaMismatchError"``, and **does not continue
   with KNN ordering**. Silent prediction with a stale booster layout
   is the exact failure mode this guard exists to prevent.
3. On match, the scorer attaches the GOTerm aspect to each dict,
   calls :func:`protea.core.reranker.apply_reranker`, and writes the
   ``reranker_score`` field into every prediction dict in memory.

``reranker_score`` is **in-memory only**: ``GOPrediction`` does not yet
have a column for it, so the score is surfaced through the
``predict_go_terms_batch.done`` event (nested ``reranker`` block with
applied/skipped/mean_score/etc.) but is not persisted.

.. note::
   The lab contract is imported lazily in the batch worker. If the
   production image ships without ``protea_reranker_lab`` installed the
   worker emits ``reranker.skipped`` with ``reason=contracts_unavailable``
   and proceeds with KNN ordering.

.. rubric:: Donor pool

The reference pool is every protein with a vector of the configuration and an
annotation the donor policy admits, and the same rows are the ones a donor may
donate. Four readers apply a donor policy, and they share one definition of
each predicate and one row admission
(``protea.core.operations._donor_admission``, which imports no part of the
predict pipeline): the pool's query, the build of the per-aspect indices and
their annotation arrays, the per-batch donation loader and the homology
transfer's donor rows (``run_homology_transfer``). The self prior reads a
query's own rows through the same admission, with the run's channels alone.
The predict coordinator and the homology transfer refuse a donor set with one
check.

- **Admission through a positive row.** A donor is admitted only through a row
  that passes the policy's filters and whose qualifier carries no ``NOT``. The
  aspect indices and the donation loader always read positive rows only; the
  pool's query did not, so a unified pool held donors whose admitted rows were
  all ``NOT`` rows, which took neighbour slots and donated nothing.
  Aspect-separated retrieval is unchanged (its indices only ever held donors
  with a positive row in the aspect, and its candidate rows are byte-identical);
  unified retrieval no longer admits such donors. **Unified runs made before this
  change are not reproduced by it**: their prediction sets carry the earlier code
  revision, and the method seal refuses to compare two code revisions without
  evidence. The pool cache's epoch moved from ``e4`` to ``e5`` with it, so no
  pool cached under the old admission is ever served.
- **Codes and prefixes.** ``evidence_codes`` admits the listed codes, and an
  empty list admits every code, as an unset one does (the pool's cache key reads
  it so). ``exclude_reference_prefixes`` drops a row whose reference starts with
  a prefix, read literally: an underscore or a percent sign in a prefix is that
  character, not a ``LIKE`` wildcard. A row with no reference stays.
- **Donor set.** ``donor_set_id`` keeps the donors a declared set of photo members
  lists (``declare_photo_member_set``), by one ``EXISTS`` semi-join on
  ``query_set_entry``; the aspect indices are cut from the unified pool, so both
  retrievals follow.
- **Evidence channels.** ``evidence_channels`` admits a row whose channel at the
  cut is listed: ``evidence_channel_of`` with the photo's channel table, the row's
  code, reference and with/from, and the member's ``superset`` flag (a field
  translation is ``reviewed_field_electronic`` on a reviewed entry and
  ``signature_electronic`` on an unreviewed one). Every channel but ``no_data``
  admits exactly what every evidence code but ``ND`` does. The function is not
  called row by row over a cut's 15 to 22 million positive rows: a code that
  decides its channel alone (every code but ``IEA``) is matched by a hashed lookup
  of the (code, review state) pairs whose channel is listed, and an ``IEA`` row by
  its (reference, with/from) key among the distinct keys of the rows read,
  classified once under each review state. The Postgres tests hold the two
  predicates equal on every key of the table.
- **One scan per build.** On a cache miss the pool is counted, sized and streamed
  by three to five statements. The admitted donors are written once, in a
  temporary table of the job's transaction, and those statements read it; a
  fresh cache builds nothing.
- **The self prior.** ``compute_self_prior`` marks a candidate the query already
  carries among its own non-experimental rows. On a run that names channels it
  reads those rows through them (ADR-D67, decision 2: the recipe never reads the
  mirror channel, the query's own rows included); the policy's codes never reach
  it, since an experimental-only list would empty it.

The donor set, the channels and the exclusion after retrieval are part of the
arm's identity on every surface that names an arm (``_arm_identity``: the donor
policy column names the set and the channels, and ``self-excluded-after-retrieval``
is a level of its own), in the window summary (``donor_set``,
``evidence_channels``) and in the window panel's labels; the run's receipt names
them, and the prediction set's description says them.

**On a photo's run with a query set, the query side's taxa are the members' at the
cut.** ``compute_taxonomy`` reads each query's taxon from
``cut_photo_member.taxon_id``, as the donors' already were, where a run given a
query set read ``protein.taxonomy_id`` (today's entry, empty for a protein a
photo inserted). **Runs with ``compute_taxonomy`` made before this change are not
reproduced by it.**

.. rubric:: Search space

``embedding_transform`` maps the pool and the queries with the label-free
statistics of the configuration's space at the run's cut: the
``embedding_space_statistics`` row of (configuration, photo), its artifact
verified against the row's sha256 and read once per process
(``protea.core.operations.predict_go_terms._search_space``). The transforms are
``protea.core.embedding_space.transforms``.

- **The pool** is mapped in the float32 copy the search reads, in place and in
  chunks, after the half-precision vectors are widened and before the cosine
  normalisation (``protea.core.disk_cache._dense_f32_views``). No second copy of
  the pool is made: mapping a 2,560-dimension pool holds two or three float64
  chunks of 4,096 rows beside it. The half-precision pool and its disk cache stay
  raw, so a transformed run reuses a raw run's cache; the in-process cache key
  carries the transform and the statistics' sha256.
- **The queries** are mapped in the batch with the same statistics, so a bank
  vector asked as a query lands on its row of the mapped pool (within 1e-6).
  protea-method normalises the queries itself and takes the bank as normalised,
  so it needs no change.
- **The receipt** writes an ``embedding_transform`` block (the transform, the
  statistics' id and sha256, ``n``, ``d``, the Ledoit-Wolf shrinkage and the
  count of leading directions a removal takes out: ``floor(d / 100)`` under
  ``remove_dominant_directions_fixed_count``, the scree elbow's otherwise) only
  when a space was declared; the method seal classifies it as identity. The
  prediction set's description says the transform and the statistics row's id
  after its donor sentences, and reads as before for a search in the
  configuration's own space.
- **The surfaces** name the space under ``search_space``: the window summary's
  arm and the receipt endpoint's search block carry the block, and the shared arm
  identity carries the transform's name (NULL for a search in the configuration's
  own space), which the strata list and the per-protein stratum view hand on, so
  the window panel, the graph panels' levels and the stratum page's arm picker
  tell a raw and a transformed arm of one model apart. The stratum page reads a
  NULL as the configuration's own space.
- **Refused** by the coordinator before the prediction set is written, and by a
  batch too: a sparse bank, which has no dense copy to map;
  ``compute_v6_features``, whose PCA state is fitted once per configuration on
  the raw space; an annotation set no photo loaded; a cut without statistics for
  the configuration; and a transform its statistics cannot build, since the
  coordinator builds it once on no rows: a name this revision does not run, a
  singular shrunk covariance under ``whiten`` and a dimension without variance
  under ``standardize``.

.. rubric:: Reference cache

Reference embeddings are loaded once per
``(embedding_config_id, annotation_set_id, aspect_separated_knn,
need_cos, need_plain, donor policy, search space)`` tuple and stored as a process-level dict in
``_REF_CACHE`` (max 1 entry, LRU-evicted on config change). This avoids
reloading hundreds of thousands of vectors for every batch.

The ``need_cos`` / ``need_plain`` flags control which float32 copies are
materialised from the float16 base array:

- ``need_cos`` (the L2-normalised ``embeddings_f32_cos`` view) is set
  when ``metric == "cosine"``.
- ``need_plain`` (the raw ``embeddings_f32`` view) is set when the metric
  is not cosine, **or** when the embedding-PCA artefact for this config
  is not yet cached on disk (the PCA fit needs the raw f32 pool; once the
  artefact exists on disk it is loaded from there and the plain copy is
  no longer needed).

Unused copies are set to ``None``; downstream readers select by metric
and the PCA pool builder guards with ``is not None``. The per-aspect
float16 slice that was previously written alongside the unified pool has
been removed; it was never read by any consumer.

For high-dimensional PLMs (ESM2-3B at 2560 dims), each f32 copy of a
500 K-vector pool is roughly 5 GB. Materialising only the copy the run
actually reads reduces peak RAM from around 53 GB to around 21 GB for
ESM2-3B (see ADR :doc:`/adr/D41-lean-f32-refpool-highdim-plm`).

On a miss the pool is written to the disk cache (``PROTEA_REF_CACHE_DIR``): the
half-precision vectors and accessions, and per aspect the index array, its pool
fingerprint and the annotation arrays. The tuning switch
``reference_pool_disk_write`` (``PROTEA_TUNING__operation__reference_pool_disk_write``,
default on) turns the writes off for a pool only one run reads: the pool is built
in the worker's memory and nothing is written, and the same pool is served
either way. A cache already on disk is still read.

.. rubric:: Batch and write workers

The ``predict_go_terms_batch`` (OperationConsumer on ``protea.predictions.batch``)
runs KNN search and GO transfer per batch. The ``store_predictions``
(OperationConsumer on ``protea.predictions.write``) bulk-inserts
``GOPrediction`` rows and atomically increments ``Job.progress_current``.
"""

from __future__ import annotations

# External deps re-exported here so callers (and ``mock.patch`` test
# targets) keep using the canonical module path. The submodules also
# import these from their original homes, so swapping out one location
# does not silently miss the other; tests that need to swap behaviour
# should target the submodule directly.
from protea.core.feature_enricher import (
    KnnEnrichmentContext,
    enrich_v6_features,
)
from protea.core.knn_search import search_knn
from protea.core.operations._predict_go_terms_adapter import (
    AdapterInputs,
    AdapterResult,
    call_pipeline_predict,
    call_pipeline_predict_aspect_separated,
)
from protea.core.operations.predict_go_terms._aspect_helpers import (
    _AspectKnnPreSearch,
    _build_aspect_adapter_inputs,
    _load_aspect_go_map_for_hits,
    _load_aspect_separated_annotations,
)
from protea.core.operations.predict_go_terms._batch_op import (
    PredictGOTermsBatchOperation,
    _BatchExecCtx,
    _KnnResult,
    _QueryBatch,
)
from protea.core.operations.predict_go_terms._common import (
    _BATCH_QUEUE,
    _PAIR_FEATURE_KEYS,
    _REF_CACHE,
    _STORE_FLOAT_KEYS,
    _UNIFIED_REF_KEY,
    _WRITE_QUEUE,
    AspectSeparatedKnnContext,
    PredictGOTermsBatchPayload,
    PredictGOTermsPayload,
    StorePredictionsPayload,
    _clean_float,
    _RerankerBinding,
    _row_from_prediction,
    _UnifiedPredictContext,
)
from protea.core.operations.predict_go_terms._coordinator import (
    PredictGOTermsOperation,
)
from protea.core.operations.predict_go_terms._store import StorePredictionsOperation
from protea.core.pca_cache import _load_or_fit_pca_state
from protea.core.reranker import (
    EMBEDDING_PCA_DIM,
    apply_reranker,
    infer_active_feature_families,
    load_reranker,
)
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import get_artifact_store

__all__ = (
    "AdapterInputs",
    "AdapterResult",
    "AspectSeparatedKnnContext",
    "EMBEDDING_PCA_DIM",
    "KnnEnrichmentContext",
    "PredictGOTermsBatchOperation",
    "PredictGOTermsBatchPayload",
    "PredictGOTermsOperation",
    "PredictGOTermsPayload",
    "StorePredictionsOperation",
    "StorePredictionsPayload",
    "_AspectKnnPreSearch",
    "_BATCH_QUEUE",
    "_BatchExecCtx",
    "_KnnResult",
    "_PAIR_FEATURE_KEYS",
    "_QueryBatch",
    "_REF_CACHE",
    "_RerankerBinding",
    "_STORE_FLOAT_KEYS",
    "_UNIFIED_REF_KEY",
    "_UnifiedPredictContext",
    "_WRITE_QUEUE",
    "_build_aspect_adapter_inputs",
    "_clean_float",
    "_load_aspect_go_map_for_hits",
    "_load_aspect_separated_annotations",
    "_load_or_fit_pca_state",
    "_row_from_prediction",
    "apply_reranker",
    "call_pipeline_predict",
    "call_pipeline_predict_aspect_separated",
    "enrich_v6_features",
    "get_artifact_store",
    "infer_active_feature_families",
    "load_reranker",
    "load_settings",
    "search_knn",
)
