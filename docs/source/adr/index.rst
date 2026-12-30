Architecture Decision Records
=============================

Design decisions that are not obvious from reading the code. Each record says
**why** a decision was taken; the code shows what it is.

The register has three parts:

- **In force**: the records a reader follows today, grouped by theme.
  :doc:`/architecture/decisions-in-force` states each of them in one sentence.
- **Proposed**: records waiting for the author's word: three that the work in
  progress already follows, proposed until the experimentation route reads them on
  the toy windows, and the method interface, whose decisions he accepted and
  whose text waits for his reading.
- **History**: every record that no longer binds (superseded, obsolete or
  deferred) and the process records of phases that have closed, each with
  what replaced it or why it stopped applying.

A record is never rewritten. When its decision changes, only its ``:Status:``
line changes, with a date, and a ``:Superseded-by:`` line under it names what
replaced it. The statuses below come from a status pass of every record that
the author accepted on 2026-11-30.

Two series share the register. The **implementation records** ``001`` to
``009`` are runtime, data model and operational choices found while building
PROTEA, numbered in the order they were found and written in the MADR template
(Status, Context, Decision, Consequences). The **strategic records** ``D1`` to
``D76`` are plan-level decisions: ``D1`` to ``D31`` were taken in the master
plan revision 3 (2026-05-05), and the later ones were added as the work
progressed, each with its own date.

Three numbers have no record here: ``D32`` and ``D33`` were never written, and
``D66`` is a draft, `pull request #1294
<https://github.com/frapercan/PROTEA/pull/1294>`_.

.. list-table:: Statuses
   :header-rows: 1
   :widths: 30 70

   * - Status
     - Meaning
   * - Accepted
     - In force.
   * - Accepted; amended by ADR-Dxx
     - In force, except the part a later record replaced, which the status
       line names.
   * - Proposed
     - Written, and waiting for the author's word.
   * - Superseded by ADR-Dxx
     - A later record replaced it.
   * - Obsolete
     - It no longer applies, and no record replaced it. For a process record,
       the phase it organised has closed.
   * - Deferred
     - Postponed; it can come back on the author's word.
   * - Rejected
     - The author decided against it. No record has this status today.

.. admonition:: Cross-repo D-number scope (disambiguation)
   :class: important

   This ``D``-series is the PROTEA-local ledger. ``protea-reranker-lab``
   keeps its own independent ``D``-series, and the numbers are NOT a shared
   namespace. ``D34`` (selective rerank resurrection) is deliberately the
   same decision in both repositories, cross-referenced. But ``D39``,
   ``D40`` and ``D41`` collide: in this ledger they are destructive-op
   guards, the leakage-free temporal evaluation protocol, and the lean f32
   reference pool; in ``protea-reranker-lab`` the same three numbers denote
   FAIR dataset packaging, IA-aligned training, and the universal booster
   pipeline. These are not renumbered here because PROTEA ``D39``/``D40``/
   ``D41`` are already cited across the docs, memory, and thesis; a rename
   would break those citations for no gain. Read a bare ``D39``/``D40``/
   ``D41`` as the PROTEA decision; qualify it as ``lab-D39`` and so on when
   the intended record lives in ``protea-reranker-lab``.

In force
--------

Platform runtime
~~~~~~~~~~~~~~~~

Workers, queues and jobs, their configuration and their guards.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - 001
     - :doc:`Nearest-neighbour search on the processor, not in pgvector or on
       the graphics card <001-knn-without-pgvector>`
     - Accepted
     - 2025-12-15
   * - 002
     - :doc:`Two database sessions per job: the claim, then the run
       <002-two-session-worker-pattern>`
     - Accepted
     - 2025-12-20
   * - 003
     - :doc:`Two consumer kinds: jobs with a lifecycle, and ephemeral batches
       <003-queue-consumer-vs-operation-consumer>`
     - Accepted
     - 2026-01-10
   * - 004
     - :doc:`A dead-letter queue, and retries with backoff
       <004-dead-letter-queue-and-retry-strategy>`
     - Accepted
     - 2026-03-18
   * - 005
     - :doc:`One reusable broker connection per thread
       <005-thread-local-rabbitmq-connections>`
     - Accepted
     - 2026-03-18
   * - 009
     - :doc:`The message of a cancelled job is discarded before dispatch
       <009-cancellation-nack-before-dispatch>`
     - Accepted
     - 2026-05-16
   * - D11
     - :doc:`The narrative of a job <D11-job-narrative-model>`
     - Accepted
     - 2026-05-05
   * - D24
     - :doc:`Tuning parameters move from the code into settings
       <D24-hardcoded-params>`
     - Accepted
     - 2026-05-05
   * - D39
     - :doc:`Guards on destructive database operations
       <D39-destructive-op-guards>`
     - Accepted
     - 2026-06-03
   * - D41
     - :doc:`A lean float32 reference pool for the widest models
       <D41-lean-f32-refpool-highdim-plm>`
     - Accepted
     - 2026-06-11

Interfaces and delivery
~~~~~~~~~~~~~~~~~~~~~~~

The API, the web application, access, observability, images, secrets, releases
and the deployment of the public instance.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - D4
     - :doc:`Every API route under /v1/ <D04-api-versioning>`
     - Accepted
     - 2026-05-05
   * - D5
     - :doc:`The web application lives beside the API <D05-frontend-in-core>`
     - Accepted
     - 2026-05-05
   * - D7
     - :doc:`The observability stack <D07-observability-stack>`
     - Accepted
     - 2026-05-05
   * - D15
     - :doc:`The distribution channels of protea-method
       <D15-protea-method-shipping>`
     - Accepted
     - 2026-05-05
   * - D26
     - :doc:`Container images from Dockerfiles, Apptainer images derived from
       them <D26-container-runtime>`
     - Accepted
     - 2026-05-05
   * - D27
     - :doc:`The image registry <D27-image-registry>`
     - Accepted
     - 2026-05-05
   * - D28
     - :doc:`Secrets under sops and age <D28-secrets-management>`
     - Accepted
     - 2026-05-05
   * - D29
     - :doc:`The release pipeline <D29-release-pipeline>`
     - Accepted
     - 2026-05-05
   * - D37
     - :doc:`One authentication system per instance, four roles, manual
       approvals <D37-feat-auth-users-roles-multi-instance>`
     - Accepted
     - 2026-05-25
   * - D68
     - :doc:`The public instance follows develop after every merge
       <D68-the-public-instance-follows-develop>`
     - Accepted
     - 2026-11-30

Data model and corpus
~~~~~~~~~~~~~~~~~~~~~

Sequences, annotations, GO terms and the corpus of a cut.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - 006
     - :doc:`A sequence is stored once, by its MD5
       <006-sequence-deduplication-by-md5>`
     - Accepted
     - 2025-12-10
   * - D3
     - :doc:`The reranker features of a prediction as JSONB
       <D03-goprediction-features-jsonb>`
     - Accepted
     - 2026-05-05
   * - D47
     - :doc:`Every ontology snapshot archives its OBO file
       <D47-archive-the-obo-behind-every-snapshot>`
     - Accepted
     - 2026-07-30
   * - D49
     - :doc:`The corpus is named tiers of the GOA series
       <D49-corpus-is-four-tiers-of-the-gaf-series>`
     - Accepted; amended by ADR-D59
     - 2026-10-06
   * - D50
     - :doc:`GO term identity survives the series, so alt_id becomes data
       <D50-term-identity-across-the-series>`
     - Accepted
     - 2026-10-06
   * - D58
     - :doc:`A short and a long descriptor for every cited entity
       <D58-every-entity-carries-a-short-and-a-long-descriptor>`
     - Accepted
     - 2026-11-10
   * - D59
     - :doc:`The corpus at a cut is a cut photo
       <D59-the-corpus-at-a-cut-is-a-photo>`
     - Accepted
     - 2026-11-15

Representations
~~~~~~~~~~~~~~~

The protein language models and how each one is read.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - D35
     - :doc:`The eight protein language models
       <D35-canonical-8plm-embedding-configs>`
     - Accepted; its configuration ids superseded by ADR-D48
     - 2026-05-18
   * - D48
     - :doc:`One standard configuration for each of the eight models
       <D48-stage1-standard-embedding-configs>`
     - Accepted; amended by ADR-D67
     - 2026-10-05

Cluster file stages
~~~~~~~~~~~~~~~~~~~

What the cluster computes on files, with no database, for the platform to load.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - D61
     - :doc:`The homology table of a cut <D61-the-homology-table-of-a-cut>`
     - Accepted
     - 2026-11-16
   * - D62
     - :doc:`The embedding bank of the photos
       <D62-the-embedding-bank-of-the-photos>`
     - Accepted
     - 2026-11-17

Methods and method families
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The three method families, their contracts, their weights and the feature
export.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - D2
     - :doc:`The research dataset export lives in PROTEA
       <D02-export-research-dataset-location>`
     - Accepted
     - 2026-05-05
   * - D42
     - :doc:`The export caches its stable features by content
       <D42-export-stable-feature-cache>`
     - Accepted
     - 2026-06-16
   * - D45
     - :doc:`The producer seam in the reranker feature export
       <D45-jsonb-blob-feature-governance>`
     - Accepted
     - 2026-07-10
   * - D53
     - :doc:`A method in a container runs as a platform job, from an image
       pinned by id <D53-lab-method-runs-as-a-platform-job>`
     - Accepted
     - 2026-11-03
   * - D54
     - :doc:`One registry of model weights <D54-model-weights-registry>`
     - Accepted
     - 2026-11-03
   * - D60
     - :doc:`One universe, three method families, four contracts
       <D60-one-universe-three-method-families>`
     - Accepted; amended by ADR-D68
     - 2026-11-15

Evaluation and protocol
~~~~~~~~~~~~~~~~~~~~~~~

The evaluator, its weights and the record of each evaluated hypothesis.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - 008
     - :doc:`The partial-knowledge coverage fix in the cafaeval fork
       <008-cafaeval-pk-coverage-fix>`
     - Accepted
     - 2026-04-23
   * - D46
     - :doc:`Information accretion is a corpus artifact
       <D46-information-accretion-as-tracked-artifact>`
     - Accepted
     - 2026-07-30
   * - D55
     - :doc:`Evaluated explorations <D55-evaluated-explorations>`
     - Accepted
     - 2026-11-04

The literature ladder
~~~~~~~~~~~~~~~~~~~~~

How methods from the literature are reproduced, fitted, compared and adopted.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - D67
     - :doc:`The literature ladder: one instrument, two instances, a toy before
       the corpus <D67-the-literature-ladder>`
     - Accepted
     - 2026-11-27

Project structure and thesis
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The repositories, the thesis and its review.

.. list-table::
   :header-rows: 1
   :widths: 8 56 22 14

   * - Record
     - Decision
     - Status
     - Date
   * - D1
     - :doc:`Seven code repositories and the thesis <D01-project-structure>`
     - Accepted; amended 2026-11-30
     - 2026-05-05
   * - D16
     - :doc:`The thesis repository <D16-thesis-location>`
     - Accepted; amended 2026-11-30
     - 2026-05-05
   * - D20
     - :doc:`The two co-supervisors and their review
       <D20-supervisors-cadence>`
     - Accepted
     - 2026-05-05
   * - D30
     - :doc:`The insights appendix <D30-insights-appendix>`
     - Accepted
     - 2026-05-05

Proposed
--------

The work in progress follows ``D63``, ``D64``, ``D65`` and ``D69``, and the author
keeps them proposed until the experimentation route reads them on the toy windows. He
accepted the decisions of ``D70`` on 2026-11-30, chose those of ``D71`` on 2026-12-04
and 2026-12-05, the storage of ``D72`` on 2026-12-05, and the two questions of
``D73``, the knowledge presence store as a declared set, on 2026-12-14; their texts
wait for his reading. The records are named here instead of counted, so that adding
one does not silently move what every ordinal points at.

.. list-table::
   :header-rows: 1
   :widths: 8 50 28 14

   * - Record
     - Decision
     - Theme
     - Date
   * - D63
     - :doc:`The lexicon bank of the photos <D63-the-lexicon-bank-of-the-photos>`
     - Cluster file stages
     - 2026-11-17
   * - D64
     - :doc:`Methods are fitted inside the platform, selected on 211->227 and
       decided once on 227->230 <D64-methods-are-fitted-inside-the-platform>`
     - The literature ladder
     - 2026-11-17
   * - D65
     - :doc:`The explainable sources of a cut: segment families and count maps
       <D65-the-explainable-sources-of-a-cut>`
     - Methods and method families
     - 2026-11-17
   * - D69
     - :doc:`Two learned combiners and the world model at the top of the ladder
       <D69-two-learned-combiners-and-the-world-model>`
     - The literature ladder
     - 2026-11-28
   * - D70
     - :doc:`One method interface: a runtime image per revision, three verbs,
       bundles in compartments <D70-one-method-interface>`
     - Methods and method families
     - 2026-11-30
   * - D71
     - :doc:`The standardised residue words retrieved exactly: counted from the
       sequences at search time, standardised by a photo's statistics in the store
       <D71-the-standardised-residue-words-retrieved-exactly>`
     - Representations
     - 2026-12-05
   * - D72
     - :doc:`The lexicon theme mass stored sparse: a sparsevec column of
       sequence_embedding, loaded as a bank and retrieved by its exact cosine
       <D72-the-lexicon-theme-mass-stored-sparse>`
     - Representations
     - 2026-12-05
   * - D73
     - :doc:`The fused exact cosine: one configuration whose search adds its
       components' exact cosines by weight <D73-the-fused-exact-cosine>`
     - Representations
     - 2026-12-05
   * - D74
     - :doc:`The knowledge presence store is a declared set, keyed by what it
       depends on <D74-the-knowledge-presence-store-is-a-declared-set>`
     - Cluster file stages
     - 2026-12-15
   * - D75
     - :doc:`The history of the ontology, the mappings and the annotation set
       <D75-the-history-of-the-ontology-the-mappings-and-the-annotation-set>`
     - Cluster file stages
     - 2026-12-15
   * - D76
     - :doc:`The router reads the members per row, where the mixture weights them
       per stratum <D76-the-router-reads-the-members-per-row>`
     - Cluster file stages
     - 2026-12-26

History
-------

Records that no longer bind. Each keeps its text as it was written; its status
line says what happened to it.

Superseded
~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 8 34 20 38

   * - Record
     - Decision
     - Status
     - Why
   * - 007
     - :doc:`Contract-first integration with protea-reranker-lab
       <007-contract-first-lab-integration>`
     - Superseded by ADR-D60
     - Weights fitted on GO labels are refit inside the platform, so boosters
       no longer arrive from the laboratory.
   * - D6
     - :doc:`Authentication through API keys and an external identity provider
       <D06-authentication>`
     - Superseded by ADR-D37
     - One authentication system per instance, with no external identity
       provider.
   * - D10
     - :doc:`A parallel schema_sha_v2 column
       <D10-schema-sha-parallel-migration>`
     - Superseded by ADR-D60
     - A fitted method is identified by its recipe, its code revisions and its
       weights pinned by sha256; the inference path never moved to the new
       column.
   * - D25
     - :doc:`The cluster operation mode <D25-hpc-mode>`
     - Superseded by ADR-D60
     - The cluster runs file stages only, and the platform ingests their
       files.
   * - D34
     - :doc:`Selective reranking, recompute not archaeology
       <D34-selective-rerank-resurrection>`
     - Superseded by ADR-D67
     - Its boosters were fitted on labels after the 211 cut; a policy per cell
       enters the recipe only by the adoption rule.
   * - D38
     - :doc:`Defer the neural-head champion, package curated datasets
       <D38-neural-head-deferred-dataset-pack-pivot>`
     - Superseded
     - Its champion designation was retired; its dataset packaging shipped.
   * - D40
     - :doc:`The leakage-free temporal evaluation protocol
       <D40-leakage-free-temporal-eval-protocol>`
     - Superseded by ADR-D67
     - The protocol of two instances: thresholds and choices come from the
       fitting windows, 211->227 confirms them, and 227->230 is the held-out
       test window.
   * - D43
     - :doc:`The stacked meta-reranker <D43-stacked-meta-reranker>`
     - Superseded by ADR-D67
     - Sources are combined by rungs 7, 8 and 11, fitted out of fold on the
       fitting windows.
   * - D44
     - :doc:`Continuous local deployment of the LAFA container
       <D44-continuous-lafa-container>`
     - Superseded by ADR-D68
     - Never accepted; the public instance follows ``develop`` after every
       merge, with no redeploy gate.

Obsolete
~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 8 34 20 38

   * - Record
     - Decision
     - Status
     - Why
   * - D8
     - :doc:`The interface component library <D08-ui-components>`
     - Obsolete
     - shadcn/ui was never adopted; the web application keeps its own
       components on Tailwind 4.
   * - D9
     - :doc:`The laboratory as a runtime dependency
       <D09-obsolete-lab-runtime-dep>`
     - Obsolete
     - Replaced in plan revision 3 by the repository structure of ADR-D1.
   * - D17
     - :doc:`The thesis LaTeX template choice <D17-obsolete-thesis-template>`
     - Obsolete
     - The existing template stayed.
   * - D22
     - :doc:`The thesis as a concise research diary
       <D22-thesis-research-diary>`
     - Obsolete
     - The author asked on 2026-11-20 for a thesis that need not be long, with
       history out of the main paths.
   * - D23
     - :doc:`The LAFA submission strategy <D23-lafa-submission>`
     - Obsolete
     - Its containers wrap methods from before the literature ladder; one
       method runtime image with a LAFA form is planned.
   * - D36
     - :doc:`The protein language model in reranker dataset names
       <D36-plm-axis-explicit-in-dataset-naming>`
     - Obsolete
     - It names the laboratory's bench-v1 datasets, whose boosters were fitted
       on labels after the 211 cut.

Deferred
~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 8 34 20 38

   * - Record
     - Decision
     - Status
     - Why
   * - D14
     - :doc:`Per-plugin repositories <D14-plugin-granularity>`
     - Deferred
     - Until after the defence, if third parties publish plugins.
   * - D51
     - :doc:`The code of every residue, from a frozen vocabulary
       <D51-per-residue-vocabulary-codes>`
     - Deferred
     - Its first vocabulary is parked: the population it was trained on was
       chosen with labels at 211.
   * - D52
     - :doc:`Representations by granularity, sparse first
       <D52-representations-by-granularity-sparse-first>`
     - Deferred
     - It waits on ADR-D51, and none of its tables was built.
   * - D56
     - :doc:`The transitions dataset
       <D56-transitions-dataset-is-tables-keyed-by-what-they-depend-on>`
     - Deferred
     - It is parked with the single world model it served, until the cleanup;
       ADR-D74 adopts its principles and supersedes its tables.
   * - D57
     - :doc:`The vocabulary exams inside the platform
       <D57-vocabulary-exams-inside-the-platform>`
     - Deferred
     - It waits on ADR-D51, and nothing of it was built.

Process records of a closed phase
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 8 34 20 38

   * - Record
     - Decision
     - Status
     - Why
   * - D12
     - :doc:`The experimental phase as a reproduction of the pipeline
       <D12-fexp-qa-reproduction>`
     - Superseded by ADR-D67
     - The literature ladder is the campaign whose numbers the thesis
       reports.
   * - D13
     - :doc:`An early interface track <D13-early-ui-track>`
     - Obsolete
     - The two interface tracks of plan revision 3 it scheduled have closed.
   * - D18
     - :doc:`The thesis writing model <D18-thesis-writing-model>`
     - Obsolete
     - It tied thesis drafts to the phases of plan revision 3, which have
       closed.
   * - D19
     - :doc:`The targets of the research phase <D19-fresearch-targets>`
     - Superseded by ADR-D67
     - A research question enters as a rung or a variant of the literature
       ladder.
   * - D21
     - :doc:`Thesis writing from the first phase <D21-thesis-track-parallel>`
     - Obsolete
     - Its schedule maps thesis material to the phases of plan revision 3,
       which have closed.
   * - D31
     - :doc:`The method-object refactor, reframed
       <D31-t2b5-method-object-reframe>`
     - Obsolete
     - Its refactor slice closed with pull request #267; the 60-line method
       budget lives in the smell gate.

.. toctree::
   :maxdepth: 1
   :hidden:

   001-knn-without-pgvector
   002-two-session-worker-pattern
   003-queue-consumer-vs-operation-consumer
   004-dead-letter-queue-and-retry-strategy
   005-thread-local-rabbitmq-connections
   006-sequence-deduplication-by-md5
   007-contract-first-lab-integration
   008-cafaeval-pk-coverage-fix
   009-cancellation-nack-before-dispatch
   D01-project-structure
   D02-export-research-dataset-location
   D03-goprediction-features-jsonb
   D04-api-versioning
   D05-frontend-in-core
   D06-authentication
   D07-observability-stack
   D08-ui-components
   D09-obsolete-lab-runtime-dep
   D10-schema-sha-parallel-migration
   D11-job-narrative-model
   D12-fexp-qa-reproduction
   D13-early-ui-track
   D14-plugin-granularity
   D15-protea-method-shipping
   D16-thesis-location
   D17-obsolete-thesis-template
   D18-thesis-writing-model
   D19-fresearch-targets
   D20-supervisors-cadence
   D21-thesis-track-parallel
   D22-thesis-research-diary
   D23-lafa-submission
   D24-hardcoded-params
   D25-hpc-mode
   D26-container-runtime
   D27-image-registry
   D28-secrets-management
   D29-release-pipeline
   D30-insights-appendix
   D31-t2b5-method-object-reframe
   D34-selective-rerank-resurrection
   D35-canonical-8plm-embedding-configs
   D36-plm-axis-explicit-in-dataset-naming
   D37-feat-auth-users-roles-multi-instance
   D38-neural-head-deferred-dataset-pack-pivot
   D39-destructive-op-guards
   D40-leakage-free-temporal-eval-protocol
   D41-lean-f32-refpool-highdim-plm
   D42-export-stable-feature-cache
   D43-stacked-meta-reranker
   D44-continuous-lafa-container
   D45-jsonb-blob-feature-governance
   D46-information-accretion-as-tracked-artifact
   D47-archive-the-obo-behind-every-snapshot
   D48-stage1-standard-embedding-configs
   D49-corpus-is-four-tiers-of-the-gaf-series
   D50-term-identity-across-the-series
   D51-per-residue-vocabulary-codes
   D52-representations-by-granularity-sparse-first
   D53-lab-method-runs-as-a-platform-job
   D54-model-weights-registry
   D55-evaluated-explorations
   D56-transitions-dataset-is-tables-keyed-by-what-they-depend-on
   D57-vocabulary-exams-inside-the-platform
   D58-every-entity-carries-a-short-and-a-long-descriptor
   D59-the-corpus-at-a-cut-is-a-photo
   D60-one-universe-three-method-families
   D61-the-homology-table-of-a-cut
   D62-the-embedding-bank-of-the-photos
   D63-the-lexicon-bank-of-the-photos
   D64-methods-are-fitted-inside-the-platform
   D65-the-explainable-sources-of-a-cut
   D67-the-literature-ladder
   D68-the-public-instance-follows-develop
   D69-two-learned-combiners-and-the-world-model
   D70-one-method-interface
   D71-the-standardised-residue-words-retrieved-exactly
   D72-the-lexicon-theme-mass-stored-sparse
   D73-the-fused-exact-cosine
   D74-the-knowledge-presence-store-is-a-declared-set
   D75-the-history-of-the-ontology-the-mappings-and-the-annotation-set
   D76-the-router-reads-the-members-per-row
   D77-a-withdrawn-curated-inference-is-a-world-event
   D78-a-tier-move-is-a-different-grain
   D79-an-absence-of-data-is-a-statement
