Core
====

.. contents:: On this page
   :local:
   :depth: 2

The ``protea.core`` package contains all domain logic. It has no dependency
on the infrastructure layer: operations receive an open SQLAlchemy session
and an ``emit`` callback, but they do not manage connections, queues, or
transactions themselves. This strict boundary makes every operation
independently testable and trivially substitutable.

.. rubric:: Axis tuple

``protea.core.axis_tuple`` defines the ``AxisTuple`` named-tuple used to
identify a training configuration in the multi-PLM sweep. Each axis
carries the PLM identifier, neighbourhood size ``k``, reranker flag,
feature family set, evaluation set name, propagation mode, and ensemble
strategy. All serialised config keys in ``Dataset`` and ``ExperimentRun``
rows use the canonical axis-tuple string form derived from this type.

.. automodule:: protea.core.axis_tuple
   :members:
   :undoc-members:
   :show-inheritance:

.. rubric:: Domain types

``protea.core.domain.aspect`` defines the ``Aspect`` enum used throughout
the codebase to identify the three GO namespaces: MFO (Molecular Function),
BPO (Biological Process), and CCO (Cellular Component).

.. automodule:: protea.core.domain.aspect
   :members:
   :undoc-members:
   :show-inheritance:

Contracts
---------

The contracts module defines the interfaces that every operation must satisfy
and the shared types used across the entire codebase.

``Operation`` is a structural Protocol: any class that exposes a ``name``
string and an ``execute(session, payload, *, emit)`` method conforms to it,
without needing to inherit from a base class. ``ProteaPayload`` is the
immutable, strictly-typed Pydantic base class for all operation payloads:
strict mode prevents silent type coercion, and frozen configuration prevents
accidental mutation after validation. ``OperationResult`` is the return value
of every ``execute`` call; its ``deferred`` flag tells ``BaseWorker`` that
completion will be signalled by child workers rather than immediately.
``RetryLaterError`` is raised when a shared resource (e.g. the GPU) is
occupied; ``BaseWorker`` catches it, resets the job to ``QUEUED``, and
re-publishes the message after a configurable delay.

.. automodule:: protea.core.contracts.operation
   :members:
   :undoc-members:
   :show-inheritance:

``OperationRegistry`` maps each operation name to its instance and to the
``OperationSpec`` it declared (ADR-D60, decision 6). Workers resolve the
correct operation at message dispatch time. ``register`` refuses an operation
without a spec, and a spec whose queue already carries the other kind of
message, since one queue has one consumer.

.. automodule:: protea.core.contracts.registry
   :members:
   :undoc-members:
   :show-inheritance:

``parent_progress`` exposes the shared
``_update_parent_progress`` helper used by every coordinator
operation (``compute_embeddings``, ``predict_go_terms``) to advance
the parent job's progress as child workers finish their batches.
Extracted to its own module in F0 (T0.7) to remove duplicated copies
across coordinators.

.. automodule:: protea.core.contracts.parent_progress
   :members:
   :undoc-members:
   :show-inheritance:

Method contract
---------------

ADR-D60 gives a method an identity of its own, so it stops passing as an
embedding configuration. ``protea.core.contracts.method`` defines what a
method declares: its ``Family`` (``embedding-reranker``, ``world-model`` or
``explainable-units``), its code, the ``InstanceCut`` it lives at (a release
and an ontology snapshot), its recipe, the ``Pin`` values it depends on (a
role, a sha256 and the references that locate the bytes), its runtime and
whether it explains its predictions. ``MethodSpec.method_id`` is ``uuid5``
over the spec's canonical JSON (sorted keys, compact separators, ASCII
escapes) in the pinned namespace ``METHOD_NAMESPACE``, so the same spec is
the same method on any machine. A ``TrainingIdentity`` says how a method's
fitted pins were trained: its ``TrainingWindow`` values by evaluation set id,
with the role ``fit`` or ``holdout``, its data digests, the revisions of the
code that trained it, whether it read no label at all and the pretrained
weights it took as declared exceptions. The module imports nothing outside
the standard library.

.. automodule:: protea.core.contracts.method
   :members:
   :undoc-members:
   :show-inheritance:

The family registry gives each of the three families the two descriptors of
ADR-D58 and a slot for its introduction, which is the author's text and stays
empty until he writes it. ``families_without_introduction`` lists the slots
still empty, one of the conditions of the promotion milestone.

.. automodule:: protea.core.families
   :members:
   :undoc-members:
   :show-inheritance:

The method interface
--------------------

ADR-D70 applies a method from one runtime image per revision, through three verbs
over a bundle registered by sha256 (:doc:`/architecture/method-interface`).
``protea.core.method_runtime`` is what the image runs and what
``build_method_bundle`` calls: the contract's version and refusal and the revision
seal; the methods the runtime declares, with the files each bundle holds; the
bundle itself (its inputs manifest, ``MANIFEST.json``, ``SHA256SUMS``, the root
sha256, the verification and the compartment); the verbs with their entry point;
the predict paths of rungs 0, 1, 2a and 2b, each over the one apply its native
operation calls, of rung 9, over the apply its native fit calls, and of rung 10's two
heads, over their native apply; and the parity gate, ``check_method_parity``. Standard
library, pyarrow, numpy and LightGBM for rung 9's booster, and torch for rung 10's heads,
so the image needs nothing of the database side;
``protea.core.method_parity`` reads the gate's two sides from stored sets.

.. automodule:: protea.core.method_runtime.contract
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.methods
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.bundle
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.verbs
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.term_frequency
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.co_annotation
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.own_annotations
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.homology_transfer
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.count_map
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.segment_encoder
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.own_annotation_ranker
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.supervised_head
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_runtime.parity
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.method_parity
   :members:
   :undoc-members:
   :show-inheritance:

Retry middleware
----------------

``protea.core.retry`` exposes ``with_retry``, a wrapper function used
by ``BaseWorker`` to run the execute session against transient
database errors (deadlocks, connection drops, serialisation
failures) and brief network blips. Exponential backoff with jitter;
all knobs (``max_attempts``, ``base_delay``, ``max_delay``,
``jitter_ratio``, ``predicate``, ``on_retry``) are bundled in a
``RetryPolicy`` frozen dataclass passed via the ``policy`` keyword
argument (T-CONTEXTS, PR #237). ``BaseWorker`` instantiates a fixed
policy at call site (``RetryPolicy(max_attempts=3, base_delay=1.0,
max_delay=10.0, jitter_ratio=0.3)``); there is no global
``TuningSettings`` field for these values. Added as part of F0
(T0.3) of the master plan revision 3.

.. automodule:: protea.core.retry
   :members:
   :undoc-members:
   :show-inheritance:

Operation catalogue
-------------------

``protea.core.operation_catalog`` builds the singleton
``OperationRegistry`` that workers consult at message dispatch. Its
``CATALOG`` holds one row per operation: the class and the
``OperationSpec`` it declares. ``build_operation_registry()`` instantiates
each class and registers it with its spec. Adding a new operation is a new
module under ``protea/core/operations/`` plus one row here.

.. automodule:: protea.core.operation_catalog
   :members:
   :undoc-members:
   :show-inheritance:

Operation descriptor
--------------------

``protea.core.operation_spec`` defines ``OperationSpec(domain, kind, queue,
purity, resource, family, publishes_to, status)`` and what derives from it:
the queues an ``OperationConsumer`` serves, the checks of ``POST /jobs`` and
the stages the cluster may run as file stages. ``protea.core.queues`` holds every
broker name, so a queue is written once.

.. automodule:: protea.core.operation_spec
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.queues
   :members:
   :undoc-members:

Plugin discovery
----------------

``protea.core.plugins`` centralises ``importlib.metadata.entry_points``
discovery for every PROTEA plugin group (``protea.backends``,
``protea.sources``, ``protea.runners``). ``discover_plugins(group)``
returns a cached ``{name: plugin}`` map and hard-errors with
``RuntimeError`` if a plugin's ``name`` attribute drifts from its
entry-point name. ``reset_plugin_cache`` is a test-only seam for
suites that install/uninstall plugins between cases. Added in T2A.5
for backend dispatch and generalised in T2A.8 (PR #240).

.. automodule:: protea.core.plugins
   :members:
   :undoc-members:
   :show-inheritance:

.. rubric:: Feature registry

``protea.core.features.registry`` is the central registry that maps
feature-family names to their producer functions. The ``ALL_FEATURES``
constant lists every column the pipeline may populate; adding a column
without wiring a producer here causes a T1.8 invariant failure in the
dataset-export pipeline.

.. automodule:: protea.core.features.registry
   :members:
   :undoc-members:
   :show-inheritance:

.. rubric:: Schema SHA

``protea.core.schema_sha_v2`` computes a 16-character deterministic
fingerprint of the feature schema version. The hash is embedded in
``Dataset.schema_sha`` and ``RerankerModel.feature_schema_sha``; a
mismatch at inference time indicates that the booster was trained on a
different feature set and must be rejected.

.. automodule:: protea.core.schema_sha_v2
   :members:
   :undoc-members:
   :show-inheritance:

.. rubric:: JSONB dual-write

``protea.core.jsonb_dual_write`` provides helpers for writing structured
data to both a typed column and a JSONB fallback column in the same
transaction. Used during schema-migration windows where old and new code
may run concurrently against the same database.

.. automodule:: protea.core.jsonb_dual_write
   :members:
   :undoc-members:
   :show-inheritance:

Experiment runners
------------------

``protea.core.runners`` adapts the generic plugin discovery to the
``protea.runners`` group. ``resolve_runner(name)`` maps an identifier
(``"knn"`` / ``"baseline"`` / ``"lightgbm"``) to a runner plugin
instance implementing the ``protea_contracts.ExperimentRunner``
interface; unknown names raise ``ValueError`` listing the discovered
set. PROTEA does not yet dispatch to runners at inference time (the
active KNN + reranker path stays in ``PredictGOTermsBatchOperation``
until F2C of master plan revision 3 hoists the inference core into a
shared package). The adapter exists so ``GET /v1/runners`` has a
stable resolver and future code has a one-line entry. Closes T2A.8
(PR #240).

.. automodule:: protea.core.runners
   :members:
   :undoc-members:
   :show-inheritance:

Utilities
---------

``protea.core.utils`` provides two shared utilities used across multiple
operations.

``utcnow()`` returns a timezone-aware UTC datetime, avoiding the common
mistake of calling ``datetime.utcnow()`` which returns a naive object.
``chunks(seq, n)`` splits any sequence into fixed-size chunks, used by
coordinator operations to partition work into batches.

The previous ``UniProtHttpMixin`` (exponential backoff with jitter,
``Retry-After`` header parsing, cursor extraction for paginated UniProt
REST endpoints) was inlined into ``InsertProteinsOperation`` and
``FetchUniProtMetadataOperation`` when those operations were rewritten;
the retry/backoff/cursor logic now lives directly in each operation.

.. automodule:: protea.core.utils
   :members:
   :undoc-members:
   :show-inheritance:

KNN search
----------

``protea.core.knn_search`` provides the nearest-neighbour search layer used
during GO term prediction. The single public entry point is ``search_knn()``,
which dispatches to one of two backends based on the ``backend`` parameter.

The **numpy** backend is the exact one, and the default. For cosine distance,
query and reference matrices are L2-normalised and the distance is
:math:`D = 1 - \cos(\theta) \in [0, 2]`. Every distance that decides a
neighbour is accumulated in float64, so the k-th neighbour does not depend on
the order a machine reduces in, and equal distances are ordered by position in
the bank. It searches in two passes (protea-method, ``_exact_two_pass``). A
float32 pass, on a CUDA card when one is visible, keeps for each query every
reference within :math:`t + 2\varepsilon`, where :math:`t` is its k-th float32
distance and :math:`\varepsilon` bounds the gap between a float32 and a float64
distance. The float64 pass then decides among those alone. The neighbours,
their order and their distances are the single float64 pass's: on the
development store, a batch of 1,024 queries against the 1.45 million references
of one cut stored byte-identical predictions with the single pass, the two
passes on the CPU and the two passes on the card, and searched in 131 to 154,
53 to 63 and 26 to 31 seconds.

The **faiss** backend wraps the FAISS library and supports three index
types: ``Flat`` (exact), ``IVFFlat`` (approximate, Voronoi partitioning),
and ``HNSW`` (approximate, hierarchical graph). ``IVFFlat`` is recommended
for datasets above 100 000 vectors: it restricts search to the ``nprobe``
nearest Voronoi cells, reducing query time from :math:`O(N)` to approximately
:math:`O(\sqrt{N})` with negligible recall loss at default settings.

.. important::
   KNN search is **never** performed at the database layer. pgvector index
   types (HNSW, IVFFlat) are not used. All search happens in Python after
   loading reference embeddings into a numpy array. See :ref:`knn-constraint`
   in the how-to guides.

.. automodule:: protea.core.knn_search
   :members:
   :undoc-members:
   :show-inheritance:

Denials
-------

``protea.core.denials`` is the policy by which a transfer method honours what
the bank explicitly denies: a protein's NOT annotations in the annotation set
the prediction transfers from, followed down ``is_a`` and ``part_of`` of the
prediction set's ontology. PROTEA's k-nearest-neighbour transfer and its
InterPro mirror apply it when they predict, as their last step before writing,
and record it: in the receipt's ``denials`` field, and for the mirror also in
the prediction set's ``meta``. The evaluator applies no policy of its own: it
scores what a method stored, so a set written before its method honoured
denials is scored as it was stored.

.. automodule:: protea.core.denials
   :members:
   :show-inheritance:

Feature engineering
-------------------

``protea.core.feature_engineering`` enriches each query–reference pair in a
prediction result with sequence-level and phylogenetic signals. These features
are opt-in: they are computed only when ``compute_alignments=true`` and/or
``compute_taxonomy=true`` are set in the prediction payload.

**Pairwise alignment** is computed via the ``parasail`` library using the
BLOSUM62 substitution matrix with gap-open/extend penalties of 10/1. Both
global (Needleman–Wunsch) and local (Smith–Waterman) alignments are run for
each pair, producing identity, similarity, raw score, gap percentage, and
alignment length for each. These metrics capture sequence similarity beyond
what the embedding distance alone encodes, which is especially valuable for
distant homologues where embedding geometry may be unreliable.

**Taxonomic distance** is computed via ``ete3`` and the NCBI taxonomy tree
(local SQLite, downloaded on first use). For each (query, reference) pair
where taxonomy IDs are available from UniProt metadata, PROTEA finds the
lowest common ancestor and computes the edge count through it. Results are
cached with an LRU cache keyed by taxon-ID pair to avoid redundant tree
traversals across a batch.

.. automodule:: protea.core.feature_engineering
   :members:
   :undoc-members:
   :show-inheritance:

Re-ranker
---------

``protea.core.reranker`` implements a LightGBM binary classifier that
re-scores GO term predictions using 20 numeric features (embedding distance,
NW/SW alignment metrics, sequence lengths, taxonomic distance and common
ancestors, and 5 aggregate re-ranker signals) plus 3 categorical features
(qualifier, evidence code, taxonomic relation). The full feature list is
documented in :ref:`train_reranker <train-reranker-operation>`.

The module provides:

- ``prepare_dataset(df)``: extracts and coerces feature columns. Numeric
  columns are coerced with ``errors="coerce"`` (invalid strings become
  ``NaN``); categorical columns are converted to pandas ``category`` dtype,
  which LightGBM consumes directly without manual label encoding.
- ``train(df)``: stratified positive/negative split with early-stopping on a
  held-out validation set (default 20 %). Returns a ``TrainResult`` with the
  Booster, validation metrics (AUC, logloss, precision, recall, F1 at the
  0.5 threshold), the best boosting iteration, and gain-based feature
  importance.
- ``predict(model, df)``: returns probability scores in ``[0, 1]``.
- ``model_to_string()`` / ``model_from_string()``: serialization for DB
  storage in the ``RerankerModel`` table.
- ``load_training_tsv()``: parses a training data TSV as produced by the
  ``/scoring/prediction-sets/{id}/training-data.tsv`` endpoint.

.. note::

   ``load_reranker`` / ``apply_reranker`` / ``infer_active_feature_families``
   were originally split into a sibling ``protea.core.reranking`` module;
   they were folded back into ``protea.core.reranker`` to remove a naming
   trap (``reranker`` vs ``reranking`` were impossible to grep apart).
   This module is now the single inference-side surface.

.. automodule:: protea.core.reranker
   :members:
   :undoc-members:
   :show-inheritance:

Parquet export (``protea.core.parquet_export``)
------------------------------------------------

``protea.core.parquet_export`` consolidates per-split, per-category
parquet shards produced by the KNN + feature pipeline into the frozen
dataset layout consumed by ``protea-reranker-lab``: exactly
``train.parquet``, ``eval.parquet`` and ``manifest.json`` under a single
directory. The manifest follows ``ManifestV1`` (schema version 2)
and records PROTEA's ``producer_version`` + ``producer_git_sha``.

The single public function ``export_reranker_parquets(...)`` is shared
by two callers:

- ``training_dump_helpers._dump_frozen_dataset``: thin wrapper that
  uses this helper to emit the dataset alongside a training-data dump.
- ``ExportResearchDatasetOperation``: stand-alone operation that only
  materialises and publishes the dataset, without running LightGBM.

When ``store`` is provided, the three consolidated files are
additionally uploaded under ``key_prefix`` using the ``ArtifactStore``
interface, and the returned dict includes ``train_uri`` / ``eval_uri``
/ ``manifest_uri``.

.. automodule:: protea.core.parquet_export
   :members:
   :undoc-members:
   :show-inheritance:

Scoring
-------

``protea.core.scoring`` implements the scoring engine that applies weighted
formulas to GO predictions. A ``ScoringConfig`` defines a set of weights for
each feature column (embedding distance, alignment metrics, taxonomy, re-ranker
features). The engine computes a composite score per prediction row and can
stream scored results as TSV or compute CAFA-style metrics (Fmax, AUC-PR)
against an evaluation set.

.. automodule:: protea.core.scoring
   :members:
   :undoc-members:
   :show-inheritance:

Evidence codes
--------------

``protea.core.evidence_codes`` provides mappings between ECO (Evidence and
Conclusion Ontology) identifiers and GO evidence codes used in GAF files.
Used by the QuickGO annotation loader to resolve ECO IDs to standard
three-letter evidence codes.

.. automodule:: protea.core.evidence_codes
   :members:
   :undoc-members:
   :show-inheritance:

Evaluation
----------

``protea.core.evaluation`` implements the CAFA5 evaluation protocol for
computing the ground-truth delta between two annotation snapshots.

The module's central data structure is ``EvaluationData``, a frozen dataclass
that holds the NK, LK, PK, known, and pk_known annotation dictionaries.
Each dictionary maps a protein accession to a set of GO term IDs.

``EvaluationData`` fields:

- ``nk``: delta annotations for No-Knowledge proteins (no prior annotations
  in any namespace at t0).
- ``lk``: delta annotations for Limited-Knowledge proteins (had annotations
  in some namespaces but gained new terms in a previously empty namespace).
- ``pk``: novel annotations for Partial-Knowledge proteins (gained new terms
  in a namespace where they already had annotations).
- ``pk_known``: old experimental annotations for PK proteins in the
  relevant namespaces; passed as ``-known`` to ``cafaeval`` to exclude them
  from scoring.
- ``known``: all old experimental annotations flattened across namespaces;
  available for download via the reference endpoint.

The public entry point is ``compute_evaluation_data(session,
old_annotation_set_id, new_annotation_set_id, ontology_snapshot_id)``.
It loads the GO DAG for NOT-propagation, builds a per-namespace annotation
map for both old and new sets, and classifies each (protein, namespace) pair
into NK, LK, or PK. The same protein can appear in multiple categories across
different namespaces simultaneously (e.g., LK in CCO and PK in BPO).

.. automodule:: protea.core.evaluation
   :members:
   :undoc-members:
   :show-inheritance:

Window declarations
-------------------

``protea.core.window_declarations`` holds what an evaluation set declares as a
window of a frame (ADR-D60, decision 1): its role (``training``,
``validation``, ``held_out_test``, beside ADR-D40's ``valid`` and ``test``) and
the truth rules its build applied. It also holds the named rule sets a
``generate_evaluation_set`` payload can select (``t0-graph-frame`` and
``own-graph-frame``) and ``common_truth_rules``, which refuses a list of windows
whose stored rules differ, are legacy, or cannot be compared across cuts.

.. automodule:: protea.core.window_declarations
   :members:
   :show-inheritance:

Earlier names
-------------

``protea.core.earlier_names`` holds the earlier name of everything renamed by its
content on 2026-11-30, when the author decided that no name carries a competition's
name, each with the name that replaced it: one mapping per vocabulary (operations,
truth rule sets, binding rules, evidence regimes, window modes and stats keys, result
frames, term frequency variants, ladder labels, routes, settings and method codes).
Stored records keep the spelling they were written with, and every reader resolves an
earlier spelling here; ``method_code_successor`` says which current method code
replaces an earlier one. :ref:`no-competition-names` states the rule.

.. automodule:: protea.core.earlier_names
   :members:
   :show-inheritance:

Window placement
----------------

``protea.core.window_placement`` is the rule ``place_window_targets`` applies to
place each target of a window on the two sequence axes of the strata, as it
stood when the window opened: its length, and its identity to the closest other
protein of the opening cut's photo with a truth row. The operation stores the
result once per window (``window_placement`` and ``window_placement_target``),
so every method evaluated on the window is stratified on the same placement.

.. automodule:: protea.core.window_placement
   :members:
   :show-inheritance:

Embedding space
---------------

``protea.core.embedding_space.statistics`` measures the space of an embedding
configuration at a cut without labels, in two streaming float64 passes over the
loaded bank's shards for the photo's distinct member sequences, and writes the
artifact ``compute_embedding_space_statistics`` stores: the mean, the variances,
the eigendecomposition of the covariance, Ledoit and Wolf's shrinkage, the
directions the profile-likelihood scree elbow removes, the float16 rounding
variance with the counts below it and below the shrinkage floor, the fixed count
``floor(d / 100)``, and label-free diagnostics before and after each transform.
``protea.core.embedding_space.transforms`` applies the five search-space
transforms to a pool in place and in chunks, from that artifact's values.

.. automodule:: protea.core.embedding_space.statistics
   :members:
   :show-inheritance:

.. automodule:: protea.core.embedding_space.transforms
   :members:
   :show-inheritance:

GO term codes
-------------

``protea.core.term_codes`` holds the GO term codes per cut (ADR-D69, decision 3): one file
per opening cut's ontology snapshot and source, its reader and the codes on a caller's GO-id
axis (``codes``), and the reduction of a source's codes to their signal subspace
(``whitening``), fitted without labels over the space statistics above. The three sources
are built on a cluster (``deploy/cluster/term_codes.sh``, ``python -m
protea.core.term_codes.build``): the relations of a GO release and their closure, with the
anc2vec rewrite of the source ``ontology`` (``ontology``), the typed relational profile
(``typed_relations``) and the text of names and definitions through the admitted encoder
(``text``); the build's manifest (``manifest``) is what ``load_term_codes`` verifies before it
registers one weights row per cut and source (:doc:`/runbooks/term-codes-on-a-cluster`).

.. automodule:: protea.core.term_codes
   :members:

.. automodule:: protea.core.term_codes.codes
   :members:
   :show-inheritance:

.. automodule:: protea.core.term_codes.whitening
   :members:
   :show-inheritance:

.. automodule:: protea.core.term_codes.ontology
   :members:
   :show-inheritance:

.. automodule:: protea.core.term_codes.typed_relations
   :members:
   :show-inheritance:

.. automodule:: protea.core.term_codes.text
   :members:
   :show-inheritance:

.. automodule:: protea.core.term_codes.manifest
   :members:
   :show-inheritance:

.. automodule:: protea.core.term_codes.build
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.load_term_codes
   :members:
   :show-inheritance:

Knowledge presence store
------------------------

``protea.core.knowledge_presence`` holds every annotation key's presence at every snapshot
of a mark (design step 8, sections 4 and 7.1): the key (accession, GO id as written,
evidence code, ``NOT``, assigner after the declared aliases, electronic kind), one presence
bit per snapshot in two unsigned words, the members of every snapshot as runs, the
snapshots with their paired releases, the per-key row support and the per-reference
fan-out, under a manifest that hashes every file, every source and every file of the
builder; the folder is named by the manifest's sha256. The store is built on a cluster
(``deploy/cluster/knowledge_presence.sh``, ``python -m
protea.core.knowledge_presence.build``) from a declared snapshot list of truth photos, one
accession partition at a time, and the same job builds the instance views at the opening
cuts and compares them with builds at those cuts. Dates enter nothing. The reader
(``read``) is a set of pure functions over accession slices: states per evidence group on
one ontology axis, the observation mask, the events of a pair with their gain origins and
loss causes (``events``), lattice history under one member rule, the counts per atomic
step and the action vocabulary; ``window`` feeds a pair's experimental keys to the platform
truth's own functions (``protea.core.own_graph_frame``), each end under its own ontology,
and labels each gain's origin.

A store of format 2 (ontology and annotation history, section 4.4; decisions B7 (c) and B8)
keeps the same key and adds side tables, each with its own presence words: the relation of
every key (its class and written relation, as exceptions to each snapshot's default per GO
id, decoded exactly), the with/from of every row (electronic rows included), the reference
of every key that is not ``IEA`` and of every ``IEA`` key whose electronic kind and with/from
prefixes do not decide it at that snapshot (``electronic_references``), the interacting taxon, the annotation extensions and
isoforms read from each photo's companion, the entries and the any-row set of the store's
declared list per accession (checked against the release that declared each accession, which
the companion writes beside it), the keys of rows of other databases, the applied mappings
with their rows per snapshot, and the census. The declared list asks for format 2 and names each
snapshot's companion; a store of format 1 stays readable, and the side reader
(``side_read``) refuses it by name.

.. automodule:: protea.core.knowledge_presence
   :members:

.. automodule:: protea.core.knowledge_presence.keys
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.assigners
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.ontology_files
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.snapshots
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.lattice
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.spill
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.reduce
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.manifest
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.history_links
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.build
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.side_values
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.side_tables
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.companions
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.electronic_references
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.build_sides
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.naming
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.observation
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.states
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.events
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.window
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.store
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.read
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.side_read
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.view
   :members:
   :show-inheritance:

A store is declared on the platform as a set (ADR-D74): ``load_knowledge_presence`` verifies
a store folder against the manifest sha256 its payload names, refuses a store whose builder
files differ from the running revision's (invariant 28), whose records disagree with its
``snapshots.parquet``, whose snapshots pass a mark, or whose photos are not the loaded
ones, and then puts the store in the artifact store and writes one
``knowledge_presence_set`` row and one ``knowledge_presence_snapshot`` row per snapshot,
intermediate snapshots included, with no annotation row and no ontology loaded for them. Its
readers resolve a store's row to its folder and open it verified: a ``file://`` store where it
is, a store on a remote artifact store from a local copy fetched once per manifest
(``PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR``), verified before it lands and on every open. A
store of format 2 whose list named a history store under ``history_stores`` places each of
its snapshots on that store's axis, one row of ``knowledge_presence_snapshot_axis`` per
snapshot and axis (ADR-D75); the loader declares it only after the store of every axis it
names, names them on its row, and checks every place against their records again. The
platform holds the link to each of today's two axes in a column of its own, so it declares
a store placed on both or on none, and refuses a store placed on a subset by name before
anything is written; the format itself can say more than that.

.. automodule:: protea.core.operations.load_knowledge_presence
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations._knowledge_presence_history
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations._knowledge_presence_photos
   :members:
   :show-inheritance:

A declared store is read by three consumers before anything is fitted on it (section 8.5 of
the knowledge-state data model). ``export_world_model_training_set`` with the form
``presence`` reads a cut's past from the store's real snapshots instead of from annotation
dates (``protea.core.knowledge_presence.export_form``): the states of every evidence group at
the cut, the real experimental past at the cut's farthest lattice snapshot with its arm
``held_at_cut``, the history of every key over the cut's lattice, and the transitions among
the lattice snapshots and the cut, while ``states.parquet`` stays the experimental projection
of the like-for-like arm. ``check_presence_against_window_truth`` builds the fitting windows'
truth again from the store and attributes every difference from their stored truth to a
cause, compares the t0 knowledge category of every scored (protein, aspect) with the stored
truth's, the input states untouched by the binding rule, and records the store's naming on
every opening cut's axis, its continuity, restoration and discontinuity reports
(``protea.core.knowledge_presence.truth_check`` and ``reports``).
``measure_knowledge_transitions`` writes the counts table per atomic step and stratum, on the
proteins at risk at each step's start and on the platform population, and names the campaign
blocks by the description-length rule (``protea.core.knowledge_presence.counts``). The
discriminator gate of invariant 21 belongs to the laboratory stage's preflight, not here.

The candidate rule of the acquisition half lives beside them
(``protea.core.knowledge_presence.candidate_rule``): which absent (protein, GO term) cells a
step offers, built from the state and the ontology at that step and from nothing later. Its
arms are the promotion arm (the pair is present under another evidence code, on a protein
truth already annotates), the parent arm (the protein holds a parent of the term) and the
descendant arm, which is the parent arm with the endpoints of every edge of the axis swapped
and so cannot drift from it. Nothing is fitted: the arms take a step's state and no label, and
the gains enter only where the reach is measured. Whether an arm is carried is the same
description-length rule that names the campaign blocks, priced over the arm's own cells
against a draw matching its size alone, and the result reports the factor the price of a
parameter would have to move by for the answer to change.

.. automodule:: protea.core.knowledge_presence.candidate_rule
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.export_form
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.truth_check
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.reports
   :members:
   :show-inheritance:

.. automodule:: protea.core.knowledge_presence.counts
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.check_presence_against_window_truth
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.measure_knowledge_transitions
   :members:
   :show-inheritance:

Ontology history store
----------------------

``protea.core.ontology_history`` holds the history of the Gene Ontology and of GO's mapping
files on the paired-release axis (the design addendum on the history of the ontology and of
the annotation set, sections 2 and 3; decisions B3 (a) and B4): the GO releases the
snapshots of a mark pair with, in axis order, with one presence bit per release in two
unsigned words. A release is read from its own files: ``go.obo`` in full (relation
semantics, taxon constraints, logical definitions, synonyms with their scopes, xrefs,
subsets and provenance as facts) and every go-plus fact ``go.obo`` does not state, from the
obo file where GO published one and from the obo-graph JSON otherwise, the readers'
disagreements in the folders that hold both counted per kind and the reader switch a
declared seam; the go-plus file's own date is recorded beside its folder's, and a plus
source older than the previous paired folder is flagged stale. Text is canonical (obo escapes undone, whitespace collapsed, xrefs keyed by
their id), so a serializer change makes no event (invariant 49). Every file is dated by its
folder and by its own internal date, and none may be dated after the GOA date of the
earliest snapshot its release pairs with (invariant 31).

The events of a step are the differences of two releases' facts (invariant 32): one
fact-level event per changed fact and the term-level events (created, obsoleted,
reinstated, merged, exclusive per term; split; renamed, redefined, moved, re_parented and
logical_definition_changed for a term live at both releases only); the go-plus layer is
differenced whole between two releases read by one reader, on the kinds both readers
produce across a change of reader, and not at all when either holds none. Text bursts and
bulk events are named by the description-length rule per instance, each from the
instance's own steps, a burst at a declared pipeline seam attributed to the ontology format;
the header and provenance are kept as facts and events but never computed on. The
truth view of every release is the platform's own projection
(``protea.core.knowledge_presence.ontology_files.end_ontology``) of go-basic where GO
published one and of ``go.obo`` before it, checked against the other file of the same
data-version, or for its structure, and differenced release to release (invariant 30). Two
files of one data-version whose views differ are two builds the release stamped alike
(``two_builds_one_data_version``, decision B15): the difference is counted and the folder is
named in the manifest, as a folder of two data-versions is named (``not_comparable``). The
verdict states a fact about GO's packaging, so it is bounded by a declared table,
``releases_with_two_builds.tsv``, and a release in that state the table does not declare
refuses the build, which is more likely a defect in our own reader;
on dev, ``scripts/check_ontology_history_truth_views.py`` joins each loaded ontology to
the store by its file's sha256 or data-version and compares the views (``loaded``). The
mapping history reproduces every ``external2go`` folder and records its gaps as absent rows
(invariant 35); a file that vanishes while another appears must be a declared alias or a
declared source change, or the manifest refuses the store (invariant 37). The GO_REF
catalogue is stored per release as (reference, year, title, obsolete) facts, its
renumbering a declared table a reader applies only once both identifiers were seen.

The store is built on a cluster (``deploy/cluster/ontology_history.sh``, ``python -m
protea.core.ontology_history.build``) from a declared release list and the history-source
fetch's GO root, laid out by ``layout`` (the one definition of where each file is kept),
each folder checked first against the declaration of its files (``go_history_files.tsv``)
so a file the fetch missed is never read as a gap in GO's archive, one release at a time,
so the job holds the distinct facts of the history and two releases' sets and never all
releases. The folder is
``ontology-history/<mark>/<manifest sha256>/``: seven parquet tables and the four declared
tables of ``deploy/cluster/declared_tables/ontology_history/``, each with its sha256 in the
manifest with every source and every file of the builder. The same job builds the store at
each instance's mark and compares the view at that mark with it, file by file and manifest
part by manifest part (invariant 34). ``causes`` names, for a gain the ontology alone made,
the ontology event that made it (invariant 33).

.. automodule:: protea.core.ontology_history.axis
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.canonical
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.facts
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.obo
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.obograph
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.dating
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.layout
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.release
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.events
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.bursts
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.truth
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.mappings
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.declared
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.history
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.tables
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.manifest
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.build
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.read
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.view
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.causes
   :members:
   :show-inheritance:

.. automodule:: protea.core.ontology_history.loaded
   :members:
   :show-inheritance:

Protein facts store
-------------------

``protea.core.protein_facts`` holds what the paired UniProt release says about every
protein of a snapshot (knowledge-state data model addendum, section 5; decisions B6 (a) and
B14 (b)): one fact per (accession, family, value), with its presence on the UniProt axis,
for every Swiss-Prot entry of every paired release, and the facts of the members outside
Swiss-Prot as their own GAF rows name them (with/from), with their presence on the snapshot
axis. The families (``families``) are versions, existence, keywords, EC numbers, locations,
InterPro, Pfam and the other signatures, pathways and reactions, organism, taxon and
lineage, hosts, interaction partners, literature and feature keys; the secondary-structure
feature keys and the Gene3D and SUPFAM classifications are families of their own, and no
PDB file or ``DR PDB`` line is read. The secondary-accession pass of a photo
(``protea.core.cut_photo.secondaries``) parses the flat file once (``flat_file``) and writes
the release's table (``release_table``) beside its two tables. The store is built on a
cluster (``deploy/cluster/protein_facts.sh``, ``python -m protea.core.protein_facts.build``)
from a declared list of photos, after the flat-file passes the list still needs
(``passes``), one accession range at a time, into ``protein-facts/<mark>/<manifest
sha256>/``; the same job compares its instance views with builds at earlier marks. The
store reproduces every pass's counts per family (invariant 43) and is read at a snapshot by
``read``, which never asks a bit of a later release or snapshot (invariant 44).

.. automodule:: protea.core.protein_facts.families
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.flat_file
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.release_table
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.seen_through_gaf
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.sources
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.passes
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.files
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.store
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.read
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.view
   :members:
   :show-inheritance:

.. automodule:: protea.core.protein_facts.build
   :members:
   :show-inheritance:

Observation model
-----------------

``protea.core.observation_model`` separates, in every transition of a knowledge presence
store, what the world changed from what the instrument it was read with changed (the design
addendum on the history of the ontology and of the annotation set, section 6; decision
B10 (a): deterministic, nothing fitted beyond the pre-cut naming of the campaign blocks).
Every event of every atomic step of an instance (gain, loss, evidence upgrade or downgrade,
recoded, censored) gets one primary class by the first rule of the table that matches it
(``rules``: censored, ontology, identity, scope, format, recoding, ontology rule, mapping,
inter-ontology inference, electronic with stable support, phylogenetic, curated inference,
truth, missing input, otherwise), with the bitmask of every rule that matched and of its
flags (invariant 45). The rules read the presence store's side tables (the with/from of every
key, the applied mappings, the census), the member histories of the phylogenetic and curated
inferences, and the ontology history store's annotation-rule events, archive gaps and
published mappings, every one at or before the step's later snapshot (``inputs``,
``ontology_steps``; invariant 46). The graph-only gains of the own-axis steps are counted by
the ontology event that caused them, ``unexplained`` when none did (``graph_only``,
invariant 33), over each end's truth view projected from the ontology history store.

Per instance, the instrument history is the declared rows I01 to I42 (reporting only, never
an input) beside the rows measured from the instance's own steps, and each atomic step gets
its instrument state (``instruments``); every declared seam is checked on its steps and
cells against the neighbouring steps, or says why it was not (``seams``, invariant 47). The
three arms of S12c are declared as data, with no architecture chosen (``declared``). The
counts, the review list of ``unattributed`` and ``unresolved`` pairs and the rule-order
effect come from ``tally``; ``reading`` observes one instance; ``files`` writes the
observation store, ``observation/<mark>/<manifest sha256>/``, whose manifest records its
inputs, the declared tables' sha256s and its builder files. The cluster's observation
attribution job (``deploy/cluster/observation_model.sh``, ``python -m
protea.core.observation_model.build``) builds it for every instance of a store, the own axis
aside; the platform's ``attribute_knowledge_transitions`` writes the same files for one
instance, the own axis included when the ontology history store is given. The scored truth
is never touched (invariant 48): no class removes an event from the store, the population or
the truth, and the evidence group stays a signal.

.. automodule:: protea.core.observation_model

.. automodule:: protea.core.observation_model.declared
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.rules
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.ontology_steps
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.inputs
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.instruments
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.attribute
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.graph_only
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.tally
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.seams
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.reading
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.files
   :members:
   :show-inheritance:

.. automodule:: protea.core.observation_model.build
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.attribute_knowledge_transitions
   :members:
   :show-inheritance:

The stores as declared sets
---------------------------

The ontology history, protein facts and observation stores are declared on the platform as
sets (ADR-D75), one row per store, as the presence store is (ADR-D74), and none is loaded
row by row. Their loaders share one flow (``_declared_store``): the folder must be the
manifest its payload names with every file hashing as recorded, of the kind, a format this
revision reads and complete; its mark at or before the platform's and its mark's photo
loaded; its builder files exactly the running revision's closure of the kind's builder,
both ways (invariant 28), and each kind's own checks must hold. ``load_ontology_history``
refuses a declared table the store copied that is not the running revision's file, a
release that pairs a snapshot after the mark or none, a release after the one that pairs
the mark, and a loaded photo whose ontology is another GO release than the one the store
pairs with it; ``load_protein_facts`` refuses another build id, snapshots out of order or
after the mark, a UniProt release at or after the ceiling or that no snapshot pairs, and
photos that are not the loaded ones; ``load_observation_store`` refuses a store whose
presence and ontology history stores are not declared, are of another mark, or are not
linked to each other, and every store until a revision holds the observation model's
builder.
Each then delivers the files the artifact store lacks after a disk check that keeps the
declared floor free (decision B8 (b)) and writes its row. A reader opens a declared store
from its folder, or from a verified local copy of a store held on MinIO, and checks it
against its row and the running code again.

.. automodule:: protea.core.operations._declared_store
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.load_ontology_history
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.load_protein_facts
   :members:
   :show-inheritance:

.. automodule:: protea.core.operations.load_observation_store
   :members:
   :show-inheritance:

Operating point
---------------

``protea.core.operating_point`` holds the declared threshold's document: the block a
weights artifact of a declaring kind carries (its grid step, and per cell the threshold
and whether it is the grid's edge), and its verified loading.
``protea.core.operating_point.grid`` is the one path to the per-protein grid, for a
stored set and for a fit's in-memory scores, the metrics read off a grid at a threshold
with the evaluator's formulas, and the threshold pooled over an arm's fitting windows.
``protea.core.operating_point.hierarchy`` restores hierarchy consistency with the
evaluator's own ancestors, through ``protea.core.hierarchy_restoration``, the restoration
itself, which needs no database so the method runtime image runs it too. ``protea.core.operating_point.window_fields`` lists the fields
one arm's sets may differ in across windows and compares everything else, and reads a
set's whole row. ``protea.core.operating_point.declared_for`` says whose threshold a set
is read at: a calibration's weights its own method applied, or the transport threshold
of its own arm, fitted on labels that end by the window's start.
``protea.core.t0_category`` reads the knowledge category a method may use from a window's
t0 side alone. ``protea.core.input_coverage`` is the feature coverage parity rule a fit's
inputs pass first: per t0 category and aspect, an input's presence and value distribution at
the read window against the fitting windows', each flag with its reason.

.. automodule:: protea.core.operating_point
   :members:
   :show-inheritance:

.. automodule:: protea.core.operating_point.grid
   :members:
   :show-inheritance:

.. automodule:: protea.core.operating_point.hierarchy
   :members:
   :show-inheritance:

.. automodule:: protea.core.hierarchy_restoration
   :members:
   :show-inheritance:

.. automodule:: protea.core.operating_point.window_fields
   :members:
   :show-inheritance:

.. automodule:: protea.core.operating_point.declared_for
   :members:
   :show-inheritance:

.. automodule:: protea.core.t0_category
   :members:
   :show-inheritance:

.. automodule:: protea.core.co_annotation_counts
   :members:
   :show-inheritance:

.. automodule:: protea.core.input_coverage
   :members:
   :show-inheritance:

``protea.core.operating_point.choice`` is the pick among a choice's declared candidates on
the fitting windows: each candidate's pooled out-of-fold ``f_micro_w`` per cell, rendered to
four decimals, read against the reference's; out on a loss of 0.01 or more in some cell,
then the most cells gaining 0.01 or more, the largest smallest gain and the declared order,
and the reference when nothing gains.

.. automodule:: protea.core.operating_point.choice
   :members:
   :show-inheritance:

``protea.core.ladder_declaration`` is the vocabulary a reading or a comparison declares its
rung of the literature ladder with: the rungs in ladder order, the comparison roles and the
adoption roles, the reading variants, the labels each rung takes, and the declaration's own
validation.

.. automodule:: protea.core.ladder_declaration
   :members:
   :show-inheritance:

Calibration and the identity gate
---------------------------------

``protea.core.calibration`` holds the pure pieces of rungs 5, 7 and 8, importable without
the database: the shared fold assignment by protein group (``folds``), nested selection
(``nested``), the calibration stratum key (``calibration_stratum``), the isotonic step function
(``isotonic``), the adaptive merges of strata by out-of-fold Brier score (``merging``), the
Venn-Abers pair (``venn_abers``), one source's regime calibration fitted and applied
(``regime``), the calibrated maximum with the three literature comparators and the per-cell
recalibration (``maximum``), the coverage guarantee (``guarantee``) and the out-of-fold
artifact (``artifacts``).

.. automodule:: protea.core.calibration
   :members:

.. automodule:: protea.core.calibration.folds
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.nested
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.calibration_stratum
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.isotonic
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.merging
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.venn_abers
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.regime
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.maximum
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.guarantee
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration.artifacts
   :members:
   :show-inheritance:

``protea.core.calibration_files`` fits rungs 7 and 8 and the stratum mixture through files,
as a cluster stage (:doc:`/runbooks/calibration-fits-on-a-cluster`): the inputs an export
writes and a stage reads (``inputs``), the fits the stage writes and the platform reads
back, held to the export and to the code the stage ran (``fits``), the model a fit serves
held to the rows it was fitted on (``served``), and the stage (``stage``,
``python -m protea.core.calibration_files.stage``). ``protea.core.fit_files`` holds what
every cluster stage's files share: a file hashed, a JSON document read by its sha256, a
record written last, the ``protea/`` files a process loaded (its code closure).

.. automodule:: protea.core.calibration_files
   :members:

.. automodule:: protea.core.calibration_files.inputs
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration_files.fits
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration_files.served
   :members:
   :show-inheritance:

.. automodule:: protea.core.calibration_files.stage
   :members:

.. automodule:: protea.core.fit_files
   :members:
   :show-inheritance:

The own-annotation ranker
-------------------------

``protea.core.own_annotation_ranker`` holds rung 9 (:doc:`/architecture/own-annotation-ranker`):
the feature table of a window's own terms, every column declared (``features``), the
co-annotation bound (``coannotation``), what the table is read from at a window's t0
(``facts``, the one module that reads the database), the nested LightGBM fit (``fit``) and
the apply its fit and the method runtime image call (``apply``).

.. automodule:: protea.core.own_annotation_ranker
   :members:

.. automodule:: protea.core.own_annotation_ranker.features
   :members:
   :show-inheritance:

.. automodule:: protea.core.own_annotation_ranker.coannotation
   :members:
   :show-inheritance:

.. automodule:: protea.core.own_annotation_ranker.facts
   :members:
   :show-inheritance:

.. automodule:: protea.core.own_annotation_ranker.fit
   :members:
   :show-inheritance:

.. automodule:: protea.core.own_annotation_ranker.apply
   :members:
   :show-inheritance:

The supervised heads
--------------------

``protea.core.heads`` holds rung 10 (:doc:`/architecture/supervised-heads`): the two heads,
their grids and constants, the training populations' names and the method codes
(``definitions``), the labels of a cut's members by the experimental rule
``own_graph_cut_state`` (``labels``) and by the rule by evidence group
``own_graph_cut_state_by_evidence_group`` (``evidence_labels``), the files of a training
set, ungrouped or grouped by evidence, and of a fitted head (``files``), a training set on
the device with its positives as compressed rows (``head_data``), the networks
(``networks``), the nested fit (``fit``), the cluster stage (``train``,
``python -m protea.core.heads.train``) and the apply the platform, the load's check and
the method runtime image call, with one evidence group's block of a grouped head
(``apply``).

.. automodule:: protea.core.heads
   :members:

.. automodule:: protea.core.heads.definitions
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.labels
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.evidence_labels
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.files
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.head_data
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.networks
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.fit
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.train
   :members:
   :show-inheritance:

.. automodule:: protea.core.heads.apply
   :members:
   :show-inheritance:

The trees over the sources
--------------------------

``protea.core.reranker_sources`` holds rung 11a's pure pieces: the contract's source
families and their columns (``columns``), the columns computed from what each sub-source
of a stack stored (``features``), a categorical column's codes (``encoding``), the cells'
isotonic maps fitted out of fold (``cells``), the nested LightGBM trainer streamed from
an export's files (``trainer``), an export read from a folder and a fit written and read
as files, held to its export (``files``), and the cluster stage that fits an export's copy
(``train``, ``python -m protea.core.reranker_sources.train``;
:doc:`/runbooks/trees-over-the-sources-on-a-cluster`). The operations
``export_reranker_dataset_from_sources``, ``fit_reranker_over_sources`` and
``apply_reranker_over_sources`` read the database and the store around them.

.. automodule:: protea.core.reranker_sources
   :members:

.. automodule:: protea.core.reranker_sources.columns
   :members:
   :show-inheritance:

.. automodule:: protea.core.reranker_sources.features
   :members:
   :show-inheritance:

.. automodule:: protea.core.reranker_sources.encoding
   :members:
   :show-inheritance:

.. automodule:: protea.core.reranker_sources.cells
   :members:
   :show-inheritance:

.. automodule:: protea.core.reranker_sources.trainer
   :members:
   :show-inheritance:

.. automodule:: protea.core.reranker_sources.files
   :members:
   :show-inheritance:

.. automodule:: protea.core.reranker_sources.train
   :members:

The evidence tokens
-------------------

``protea.core.evidence_tokens`` holds rung 11b's first piece: the records behind the trees
over the sources' columns, as tokens the copy-refine-generate reader reads beside those
columns. The operation ``export_evidence_tokens`` writes them for one window, on the trees'
own rows: in mode ``fit`` on a fitting window of the trees' export, named by the job that
wrote it and the manifest sha256 that job recorded, which it rebuilds and checks row by
row; in mode ``apply`` on the read window, from the stack's calibrated sets, reading no
truth. Every file carries a class, ``same_as_trees`` or ``extra:<name>``:

- the candidates, each sub-source's calibrated and raw scores on them, and the neighbour,
  homology and own tokens are ``same_as_trees``. A neighbour token is the closest donor
  behind a nearest neighbour's row (the donor the trees' donor columns read), one per row
  of the donor's t0 photo at the term, for a neighbour of the trees' donor sources only; a
  homology token is a homology vote's evidence row; an own token is one of the protein's
  own t0 rows;
- the extras are the reader's declared comparisons: the known state, the rows below it
  (labelled on a fitting window by the trees' own rule), the own non-experimental summary,
  the donor detail, the pair alignments, the other donors a neighbour's ledger names
  (``retrieval_depth_donors``), the world source (certified on the window by the
  evaluator's leakage guard before it is read), and every donor of a nearest neighbour
  whose source no trees column reads, an own-encoder, residue-word or theme-mass neighbour
  (``other_neighbour_donors``).

Evidence codes are a signal, never a filter: every token keeps its row's
``evidence_channel``, whatever the channel, read with the photo's channel table as every
reader of a photo's channels reads it (a key the table does not list has none, and the
manifest counts such tokens per file), and ``behind_the_score`` marks the rows a
sub-source's score was computed from. A token links to a candidate whose term is the
token's or one of its ancestors (``links``), the support the restored scores carry. Inside
the export, every column of the trees' export but the information accretion (the scores'
columns and those derived from records) is recomputed from the tokens and the scores with
the trees' own functions (``recompute``) and compared with the trees' own, row by row; the
manifest records the result under ``same_information``. Every read is in a full order of
its rows' values, so an export is written to the byte again whatever order Postgres
returns rows in. The files live under
``evidence-tokens/<window>/<mode>/<manifest sha256>/``.

.. automodule:: protea.core.evidence_tokens
   :members:

.. automodule:: protea.core.evidence_tokens.tokens
   :members:

.. automodule:: protea.core.evidence_tokens.links
   :members:

.. automodule:: protea.core.evidence_tokens.recompute
   :members:

.. automodule:: protea.core.evidence_tokens.own_summary
   :members:

.. automodule:: protea.core.evidence_tokens.donor_detail
   :members:

.. automodule:: protea.core.evidence_tokens.alignments
   :members:

.. automodule:: protea.core.evidence_tokens.expansion
   :members:

.. automodule:: protea.core.evidence_tokens.coverage
   :members:

.. automodule:: protea.core.operations.export_evidence_tokens
   :members:

Declared samples
----------------

``protea.core.sampling`` draws a declared sample in hash order, with no random
state: members are taken in ascending sha256 of ``seed|scope|accession``, the scope
being the id of what is sampled, so a sample is drawn again identically on any
machine and independently from two scopes with one seed.
``protea.core.sampling.window_sample`` is the rule ``declare_window_sample`` applies
to a window's benchmark pairs, ``equal_cells_proportional_strata``: a quota per cell
of category and aspect, spread over the strata of identity band and length band by
largest remainder after one unit each.

.. automodule:: protea.core.sampling
   :members:
   :show-inheritance:

.. automodule:: protea.core.sampling.window_sample
   :members:
   :show-inheritance:

Provenance
----------

``protea.core.provenance`` provides ``capture_provenance(extra=None)``,
a side-effect-free runtime snapshot for jobs / experiments / artefacts
to carry an audit trail without DB or network probes. Returns a fresh
``dict[str, Any]`` with auto-keys ``protea_version`` (from
``importlib.metadata``), ``protea_git_sha`` (delegates to
``parquet_export.resolve_protea_git_sha``), ``python_version``,
``platform``, ``hostname``, and ``captured_at`` (ISO-8601 UTC). Any
caller-supplied ``extra`` mapping is overlaid last, so callers always
win on key collisions.

Every probe is wrapped: missing distribution metadata, a non-git
checkout, or an absent ``git`` binary all degrade to ``None`` rather
than raising. Added in T3.11 of master plan v3.2 §24 Fase 4.

.. automodule:: protea.core.provenance
   :members:
   :undoc-members:
   :show-inheritance:

Operations
----------

PROTEA ships a curated set of registered operation instances at worker
startup via ``protea.core.operation_catalog.build_operation_registry``,
which registers every row of ``CATALOG``, the authoritative list (one row
per operation with the spec it declares; count the rows for the live
count).
The catalog splits into job-backed entries (reachable through
``POST /jobs``) and ephemeral consumers (dispatched internally by the
``compute_embeddings`` and ``predict_go_terms`` coordinators; see
:doc:`/architecture/operations` for that taxonomy, and
:doc:`/reference/components/index` for one generated page per operation). Each operation is a
class that implements the ``Operation`` protocol: a ``name`` string and
an ``execute`` method. Operations are stateless with respect to
infrastructure: they receive a session and emit structured events, but
do not open connections or manage transactions. The job-backed entries
are documented below; the four ephemeral siblings
(``compute_embeddings_batch``, ``store_embeddings``,
``predict_go_terms_batch``, ``store_predictions``) have their generated pages in
:doc:`/reference/components/index`.

**ping**
   Smoke-test operation. Returns immediately with a success result.
   Used to verify end-to-end connectivity between the API, RabbitMQ,
   and worker processes.

.. automodule:: protea.core.operations.ping
   :members:
   :undoc-members:
   :show-inheritance:

**insert_proteins**
   Fetches protein sequences from the UniProt REST API using cursor-based
   FASTA streaming. Sequences are deduplicated by MD5 hash before upsert;
   proteins are upserted by accession. Exponential backoff with jitter and
   ``Retry-After`` header handling are implemented inline in the operation.
   Isoforms are parsed and stored separately, sharing the canonical sequence
   where the amino-acid string is identical.

.. automodule:: protea.core.operations.insert_proteins
   :members:
   :undoc-members:
   :show-inheritance:

**fetch_uniprot_metadata**
   Downloads TSV functional annotation data from UniProt and upserts
   ``ProteinUniProtMetadata`` rows keyed by canonical accession. Fields
   include functional description, EC numbers, pathway membership, and
   kinetics. Isoforms inherit metadata through the ``canonical_accession``
   join; no duplicate rows are created.

.. automodule:: protea.core.operations.fetch_uniprot_metadata
   :members:
   :undoc-members:
   :show-inheritance:

**load_ontology_snapshot**
   Downloads a GO OBO file and populates ``OntologySnapshot``, ``GOTerm``,
   and ``GOTermRelationship`` rows. The ``obo_version`` field carries a unique
   constraint so that re-importing the same release is idempotent. If a
   snapshot already exists but its relationships are missing, they are
   backfilled automatically.

.. automodule:: protea.core.operations.load_ontology_snapshot
   :members:
   :undoc-members:
   :show-inheritance:

**extract_goa_universe**
   Scans one GOA release and makes every accession it admits under the declared
   tiers exist in ``protein`` as an accession-only row, so the annotation loader
   has nothing left to skip. Opens no connection but the one that fetches the
   GAF. See :doc:`ADR-D49 </adr/D49-corpus-is-four-tiers-of-the-gaf-series>`.

.. automodule:: protea.core.operations.extract_goa_universe
   :members:
   :undoc-members:
   :show-inheritance:

**resolve_protein_sequences**
   Fetches sequences, audit dates and merged-accession links from UniProt for
   every row that lacks them. Runs once, after the GAF series, because the
   sequences are needed over the union of the releases and not per release.

.. automodule:: protea.core.operations.resolve_protein_sequences
   :members:
   :undoc-members:
   :show-inheritance:

**resolve_protein_metadata**
   Fetches each canonical protein's current UniProt entry, stamped with the
   release that served it, for display and today's annotation. Writes
   ``protein_uniprot_metadata`` only; nothing that predicts or evaluates on a cut
   reads it.

.. automodule:: protea.core.operations.resolve_protein_metadata
   :members:
   :undoc-members:
   :show-inheritance:

**link_protein_sequences**
   Links every protein with no sequence to the sequence its latest cut photo
   records, by md5, with no request to UniProt. Writes ``protein.sequence_id``
   only; the sequences are the ones the embedding banks were built from.

.. automodule:: protea.core.operations.link_protein_sequences
   :members:
   :undoc-members:
   :show-inheritance:

**load_goa_annotations**
   Bulk-loads a GAF (Gene Association Format) file. Annotations are filtered
   against canonical accessions present in the database, avoiding orphaned
   foreign keys. Each batch is committed independently to bound transaction
   size.

.. automodule:: protea.core.operations.load_goa_annotations
   :members:
   :undoc-members:
   :show-inheritance:

**load_quickgo_annotations**
   Streams GO annotations from the QuickGO bulk download API (paginated TSV).
   Supports optional ECO→GO evidence code mapping and per-page commits.
   Filters out annotations whose accessions are not already in the database.

.. automodule:: protea.core.operations.load_quickgo_annotations
   :members:
   :undoc-members:
   :show-inheritance:

**compute_embeddings**
   Coordinator operation that partitions the target sequence set into batches
   and dispatches one ``compute_embeddings_batch`` message per batch to
   ``protea.embeddings.batch``. The coordinator serialises on the
   ``protea.embeddings`` queue (one at a time) to prevent concurrent model
   loads from exhausting GPU memory. Batch and write workers scale
   independently. Returns ``deferred=True``; the parent job is closed by
   the last write worker.

.. automodule:: protea.core.operations.compute_embeddings
   :members:
   :undoc-members:
   :show-inheritance:

**predict_go_terms**
   Coordinator operation that loads reference embeddings into a process-level
   float16 cache, partitions the query set into batches, and dispatches one
   ``predict_go_terms_batch`` message per batch to
   ``protea.predictions.batch``. Feature engineering (alignments, taxonomy)
   is opt-in via payload flags. Returns ``deferred=True``; the parent job
   is closed by the last write worker.

.. automodule:: protea.core.operations.predict_go_terms
   :members:
   :undoc-members:
   :show-inheritance:

**generate_evaluation_set**
   Computes the NK/LK/PK evaluation delta between two annotation sets using
   the CAFA5 protocol (experimental evidence only, NOT-propagation through the
   GO DAG, per-namespace classification). Stores an ``EvaluationSet`` row with
   summary statistics. Ground-truth files are generated on-demand by the
   download endpoints.

.. automodule:: protea.core.operations.generate_evaluation_set
   :members:
   :undoc-members:
   :show-inheritance:

**evaluate_prediction_set**
   Runs ``cafaeval`` for NK, LK, and PK settings against a given prediction
   set. Downloads the OBO file, writes ground-truth and prediction TSVs, calls
   ``cafa_eval()`` three times (NK and LK without ``-known``, PK with
   ``pk_known_terms.tsv`` as ``-known``), and persists an ``EvaluationResult``
   row with per-namespace Fmax, precision, recall, τ, and coverage. It stores
   what the run produced under the result's prefix and each input of the
   window once, under ``eval_inputs/<sha256>``; the prediction file is not
   stored, and is rebuilt from the set when a reader asks for it.

.. automodule:: protea.core.operations.evaluate_prediction_set
   :members:
   :undoc-members:
   :show-inheritance:

**load_interpro_go_mapping**
   Downloads and persists the InterPro-to-GO mapping file, linking
   InterPro domain entries to their associated GO terms. Used as a
   prerequisite step before running InterProScan-based annotation.

.. automodule:: protea.core.operations.load_interpro_go_mapping
   :members:
   :undoc-members:
   :show-inheritance:

**run_interproscan_batch**
   Submits sequences to the EBI InterProScan REST API in configurable
   batch sizes. Stores ``InterproAnnotation`` rows linking each protein
   to its domain signatures. Supports resume via previously stored
   job IDs.

.. automodule:: protea.core.operations.run_interproscan_batch
   :members:
   :undoc-members:
   :show-inheritance:

**predict_go_terms_from_interpro**
   Derives GO term predictions from stored ``InterproAnnotation`` rows
   and the ``InterproGoMapping`` table, without running KNN search.
   Produces a ``PredictionSet`` whose entries are directly evidence-backed
   by domain-matching rather than embedding distance.

.. automodule:: protea.core.operations.predict_go_terms_from_interpro
   :members:
   :undoc-members:
   :show-inheritance:

**export_research_dataset**
   Publishes the frozen re-ranker dataset (``train.parquet`` /
   ``eval.parquet`` / ``manifest.json``) consumed by
   ``protea-reranker-lab``. Runs the KNN + feature-generation pipeline
   via ``TrainRerankerAutoOperation`` in ``dump_only`` mode and uploads
   the resulting artefacts through the configured ``ArtifactStore``
   (local FS by default, MinIO when the ``storage`` compose profile is
   active). Manifest records PROTEA's ``producer_version`` /
   ``producer_git_sha`` for full traceability from lab runs back to
   PROTEA HEAD.

.. automodule:: protea.core.operations.export_research_dataset
   :members:
   :undoc-members:
   :show-inheritance:

Training-dump helpers
---------------------

``protea.core.training_dump_helpers`` is the home of the KNN /
feature-generation helpers that were extracted in F0 (T0.6) when
``protea.core.operations.train_reranker`` was deleted. The module is
deliberately not an operation: it is reused in-process by
:class:`ExportResearchDatasetOperation` to materialise ``train`` and
``eval`` shards before the ``parquet_export`` consolidation pass.
LightGBM training itself lives in
`protea-reranker-lab <https://github.com/frapercan/protea-reranker-lab>`_,
which consumes the published ``Dataset`` rows produced by
``export_research_dataset``.

As of T-RES.1 (PR #368), ``parent_map_str`` is always passed to the KNN
transfer runner unconditionally, regardless of the ``expand_votes_to_ancestors``
flag. The lineage producer (``protea_method.lineage.compute_lineage_features``)
requires the parent map for its ``lineage_*`` column computation; the flag only
controls ancestor-vote expansion, not the availability of the map itself.

.. automodule:: protea.core.training_dump_helpers
   :members:
   :undoc-members:
   :show-inheritance:

Internal helpers
----------------

These modules are imported by the operations and the feature
engineering layer; they are documented here for completeness but are
not part of the public API.

- ``protea.core.anc2vec_embeddings``: anc2vec ancestry embeddings for
  GO terms, used as features by the re-ranker.
- ``protea.core.annotation_intern``: string interning helper for
  reducing memory pressure when loading large annotation sets.
- ``protea.core.disk_cache``: generic on-disk cache with TTL used by
  the KNN reference loader and the PCA cache.
- ``protea.core.feature_enricher``: orchestrator that combines
  alignment, taxonomy and anc2vec features into a single
  per-candidate row.
- ``protea.core.pca_cache``: per-PLM PCA projection cache, used to
  pre-compute the ``emb_pca`` feature family.
- ``protea.core._anc2vec_phases``: phase helpers for the anc2vec
  embedding pipeline.
- ``protea.core._feature_enricher_helpers``: low-level helpers extracted
  from ``feature_enricher`` to keep per-phase logic self-contained.
- ``protea.core.features._bindings``: internal feature-column binding
  declarations consumed by ``features.registry``.
- ``protea.core._knn_transfer_runner``: worker-side KNN transfer runner
  dispatched by the predictions coordinator.
- ``protea.core._leaf_record_builder``: builder for leaf-prediction
  records in the KNN transfer pipeline.
- ``protea.core._pair_feature_compute``: pair-level feature computation
  with optional process-pool parallelism and SQLite alignment cache.
- ``protea.core._training_dump_loaders``: data-loading helpers used by
  the training-dump pipeline.
- ``protea.core.training_dump._constants``: shared constants for the
  training-dump subpackage.
- ``protea.core.training_dump._contexts``: context dataclasses bundling
  session, settings, and configuration for training-dump passes.
- ``protea.core.training_dump._data_loaders``: loaders that hydrate
  protein, embedding, and annotation data for the training-dump pipeline.
- ``protea.core.training_dump._knn_transfer``: KNN search and GO-term
  transfer logic specific to the training-dump path.
- ``protea.core.training_dump._payload``: Pydantic payload model for the
  ``export_research_dataset`` operation.
- ``protea.core.training_dump._runner``: top-level runner that
  coordinates the training-dump passes.
- ``protea.core.training_dump._test_split``: helper that materialises the
  eval/test shard of the frozen dataset.
- ``protea.core.training_dump._train_split``: helper that materialises the
  train shard of the frozen dataset.
- ``protea.core.operations._compute_embeddings_backends``: backend
  dispatch logic for the ``compute_embeddings`` coordinator.
- ``protea.core.operations._compute_embeddings_helpers``: batch
  construction and progress helpers for ``compute_embeddings``.
- ``protea.core.operations._embedding_pass_group``: decides which embedding
  configs may be computed from ONE forward pass, and refuses the groups that
  may not.
- ``protea.core.operations._load_ontology_helpers``: OBO parsing helpers
  used by ``load_ontology_snapshot``.
- ``protea.core.operations._predict_go_terms_adapter``: adapter that
  routes the ``predict_go_terms`` coordinator to the unified-path or
  batch-op implementations.
- ``protea.core.operations.predict_go_terms._aspect_helpers``: per-aspect
  splitting and merging helpers for the predict pipeline.
- ``protea.core.operations.predict_go_terms._batch_op``: batch operation
  executed by ``OperationConsumer`` workers.
- ``protea.core.operations.predict_go_terms._batch_op_feature``: feature
  generation phase of the batch operation.
- ``protea.core.operations.predict_go_terms._batch_op_reference``:
  reference-embedding loading and KNN search for batch operations.
- ``protea.core.operations.predict_go_terms._batch_op_reranker``:
  reranker scoring phase of the batch operation.
- ``protea.core.operations.predict_go_terms._common``: shared types and
  constants used across the predict-go-terms subpackage.
- ``protea.core.operations.predict_go_terms._coordinator``: coordinator
  that partitions the query set and dispatches batch messages.
- ``protea.core.operations.predict_go_terms._post_knn_pipeline``:
  post-KNN pipeline steps (feature enrichment, reranker, aggregation).
- ``protea.core.operations.predict_go_terms._reranker_scorer``:
  ``RerankerScorer`` compositive class that applies a loaded booster to
  batch prediction DataFrames.
- ``protea.core.operations.predict_go_terms._store``: bulk-insert helpers
  for writing ``GOPrediction`` rows.
- ``protea.core.operations.predict_go_terms._unified_path``: unified
  in-process execution path used when a single worker handles both KNN
  and write phases.
- ``protea.core.operations._evaluate_prediction_set_artifacts``: artifact download and
  staging helpers for ``evaluate_prediction_set``, and the writer of the
  prediction file: a set's stored scores, as stored.
- ``protea.core.operations._candidate_scoring``: the arithmetic that turns a
  candidate's evidence into a score, applied by ``score_prediction_set``.
- ``protea.core.operations._evaluate_prediction_set_data_helpers``: data-loading helpers
  for ``evaluate_prediction_set``.
- ``protea.core.operations._evaluate_prediction_set_driver``: driver that calls
  ``cafaeval.cafa_eval`` and collects per-namespace results.
- ``protea.core.operations._evaluate_prediction_set_helpers``: shared helper functions
  used across the ``_evaluate_prediction_set_*`` modules.
- ``protea.core.operations._evaluate_prediction_set_setup``: environment and directory
  setup for an evaluation run.
- ``protea.core.operations._evaluate_prediction_set_summary``: summarises cafaeval
  results into ``EvaluationResult`` rows.
- ``protea.core.operations._evaluation_inputs``: where each file an
  evaluation staged is kept: the run's own outputs under the result's
  prefix, the window's inputs once under ``eval_inputs/<sha256>``, and the
  prediction file not at all; and the record that says which is which.
- ``protea.core.operations._evaluation_input_rebuild``: rebuilds an input
  the store does not hold through the writer that staged it, refused when
  its sha256 differs from the one the result recorded.

.. automodule:: protea.core.anc2vec_embeddings
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.annotation_intern
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.disk_cache
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.feature_enricher
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.pca_cache
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core._anc2vec_phases
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core._feature_enricher_helpers
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.features._bindings
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core._knn_transfer_runner
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core._leaf_record_builder
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core._pair_feature_compute
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core._training_dump_loaders
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.training_dump._constants
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._contexts
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._data_loaders
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._knn_transfer
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._payload
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._runner
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._test_split
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.training_dump._train_split
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations._compute_embeddings_backends
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations._compute_embeddings_helpers
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations._embedding_pass_group
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations._protein_store
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._universe_sources
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._goa_load_report
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._holdout_guard
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluate_prediction_set_payload
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._load_ontology_helpers
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._predict_go_terms_adapter
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._aspect_helpers
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._batch_op
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._batch_op_feature
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._batch_op_reference
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._batch_op_reranker
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._common
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._coordinator
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._post_knn_pipeline
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._reranker_scorer
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._store
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations.predict_go_terms._unified_path
   :members:
   :undoc-members:
   :show-inheritance:
   :noindex:

.. automodule:: protea.core.operations._evaluate_prediction_set_artifacts
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluate_prediction_set_data_helpers
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluate_prediction_set_driver
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluate_prediction_set_helpers
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluate_prediction_set_setup
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluate_prediction_set_summary
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluation_inputs
   :members:
   :undoc-members:
   :show-inheritance:

.. automodule:: protea.core.operations._evaluation_input_rebuild
   :members:
   :undoc-members:
   :show-inheritance:

.. seealso::

   - :doc:`/reference/components/index`: one generated page per operation,
     with its spec, the concept it implements, its payload fields and its
     execution flow, from its module docstring.
   - :doc:`/architecture/operations`: what every operation shares.
   - :doc:`infrastructure`: the ORM models that ``protea.core`` reads and
     writes.
   - :doc:`/appendix/howto_guides`: task-oriented recipes that exercise
     these modules end-to-end.
