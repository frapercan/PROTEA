Architecture Decision Records
=============================

Design decisions that are not obvious from reading the code. Each ADR
documents **why** a decision was made, not just what. The code already
shows the what.

ADRs come in two layers:

- **Implementation decisions** (numbered ``001``-``009``): runtime,
  data model and operational choices discovered while building
  PROTEA. They explain trade-offs of concrete code paths (KNN
  algorithm choice, queue topology, deduplication strategy, retries,
  etc.).
- **Strategic decisions** (``D1``-``D67``): plan-level decisions. The
  ``D1``-``D31`` block was taken in the master plan revision 3 (2026-05-05)
  and drives the structure of the project, the deployment story, and the
  thesis writing cadence. Later records (``D34`` onward) were added as the
  work progressed and carry their own dates and phases in the table below.
  This ``D``-series is a PROTEA-local ledger (see the cross-repo note under
  Strategic decisions).

Implementation decisions
------------------------

All implementation ADRs (001-009) follow the MADR template (Status / Context /
Decision / Consequences sections). They are numbered in discovery order, not
superseded by the D-series, and remain the authoritative record for the
runtime, data model, and operational choices described.

.. list-table::
   :header-rows: 1
   :widths: 6 10 46 38

   * - ADR
     - Status
     - Decision
     - Problem it solves
   * - 001
     - Accepted
     - :doc:`KNN on CPU, not pgvector or GPU <001-knn-without-pgvector>`
     - pgvector does not scale to 500K+ vectors; GPU must be reserved for inference
   * - 002
     - Accepted
     - :doc:`Two-session worker pattern <002-two-session-worker-pattern>`
     - A mid-operation crash left the job invisible to monitoring
   * - 003
     - Accepted
     - :doc:`Two types of consumer <003-queue-consumer-vs-operation-consumer>`
     - Thousands of batch jobs per pipeline flooded the jobs table
   * - 004
     - Accepted
     - :doc:`Dead letter queue and retries <004-dead-letter-queue-and-retry-strategy>`
     - Failed messages were lost; retries without backoff amplified failures
   * - 005
     - Accepted
     - :doc:`Reusable RabbitMQ connections <005-thread-local-rabbitmq-connections>`
     - A coordinator dispatching 500 batches opened 500 TCP connections
   * - 006
     - Accepted
     - :doc:`Sequence deduplication by MD5 <006-sequence-deduplication-by-md5>`
     - 30K duplicate sequences in Swiss-Prot waste hours of GPU time
   * - 007
     - Accepted
     - :doc:`Contract-first integration with protea-reranker-lab <007-contract-first-lab-integration>`
     - Re-ranker iteration cadence would contaminate the production dependency tree
   * - 008
     - Accepted
     - :doc:`PK coverage fix in cafaeval fork <008-cafaeval-pk-coverage-fix>`
     - Upstream cafaeval reports coverage > 1 in PK; precision is under-divided
   * - 009
     - Accepted
     - :doc:`Pre-dispatch cancellation nack in QueueConsumer <009-cancellation-nack-before-dispatch>`
     - Cancelled messages held a prefetch slot and could deadlock the predictions queue

Strategic decisions
-------------------

Decisions taken in the master plan revision 3 (2026-05-05), plus later
records added as the work progressed. Statuses:
*Accepted*, *Pending* (gate opens at the indicated phase), *Deferred*
(scheduled later in the timeline), *Obsolete* (superseded by a
later revision) or *Superseded* (a named later decision replaces it).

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

.. list-table::
   :header-rows: 1
   :widths: 6 38 12 44

   * - ID
     - Decision
     - Status
     - Phase / Gate
   * - D1
     - :doc:`Project structure (7 code repos) <D01-project-structure>`
     - Accepted
     - F0 (closed); enacted F0-F2
   * - D2
     - :doc:`export_research_dataset in protea-core <D02-export-research-dataset-location>`
     - Accepted
     - F1
   * - D3
     - :doc:`GOPrediction.features as JSONB <D03-goprediction-features-jsonb>`
     - Accepted
     - F3
   * - D4
     - :doc:`API versioning <D04-api-versioning>`
     - Pending
     - gate at F4
   * - D5
     - :doc:`Front-end in protea-core <D05-frontend-in-core>`
     - Accepted
     - F1
   * - D6
     - :doc:`Authentication strategy <D06-authentication>`
     - Pending
     - gate at F5
   * - D7
     - :doc:`Observability stack <D07-observability-stack>`
     - Pending
     - gate at F-OPS
   * - D8
     - :doc:`UI component library <D08-ui-components>`
     - Accepted
     - F8a
   * - D9
     - :doc:`OBSOLETE: lab as runtime dependency <D09-obsolete-lab-runtime-dep>`
     - Obsolete
     - superseded by D1
   * - D10
     - :doc:`schema_sha_v2 migration <D10-schema-sha-parallel-migration>`
     - Pending
     - T1.6 (requires_human)
   * - D11
     - :doc:`Job narrative model <D11-job-narrative-model>`
     - Accepted
     - F3
   * - D12
     - :doc:`F-EXP as QA reproduction <D12-fexp-qa-reproduction>`
     - Accepted
     - F-EXP
   * - D13
     - :doc:`Early UI track parallel to F2 <D13-early-ui-track>`
     - Accepted
     - F8a / F8b
   * - D14
     - :doc:`Plugin granularity (deferred) <D14-plugin-granularity>`
     - Deferred
     - F9 post-defense
   * - D15
     - :doc:`protea-method shipping channels <D15-protea-method-shipping>`
     - Accepted
     - F-OPS
   * - D16
     - :doc:`Thesis repository location <D16-thesis-location>`
     - Accepted
     - F0
   * - D17
     - :doc:`OBSOLETE: thesis template choice <D17-obsolete-thesis-template>`
     - Obsolete
     - n/a
   * - D18
     - :doc:`Thesis writing model <D18-thesis-writing-model>`
     - Accepted
     - F-THESIS
   * - D19
     - :doc:`F-RESEARCH targets <D19-fresearch-targets>`
     - Accepted
     - F-RESEARCH
   * - D20
     - :doc:`Co-supervisor review cadence <D20-supervisors-cadence>`
     - Accepted
     - F-THESIS
   * - D21
     - :doc:`Thesis writing parallel from F0 <D21-thesis-track-parallel>`
     - Accepted
     - F-THESIS
   * - D22
     - :doc:`Thesis as research diary <D22-thesis-research-diary>`
     - Accepted
     - F-THESIS
   * - D23
     - :doc:`LAFA submission strategy <D23-lafa-submission>`
     - Accepted
     - F-LAFA
   * - D24
     - :doc:`Hardcoded params externalisation (T-CONF) <D24-hardcoded-params>`
     - Accepted
     - F0 (closed)
   * - D25
     - :doc:`HPC operation mode <D25-hpc-mode>`
     - Superseded by D60
     - gate at F-OPS
   * - D26
     - :doc:`Container runtime: OCI plus Apptainer <D26-container-runtime>`
     - Accepted
     - F-OPS
   * - D27
     - :doc:`Image registry <D27-image-registry>`
     - Pending
     - gate at F-OPS
   * - D28
     - :doc:`Secrets management <D28-secrets-management>`
     - Pending
     - gate at F-OPS
   * - D29
     - :doc:`Release pipeline <D29-release-pipeline>`
     - Pending
     - gate at F-OPS
   * - D30
     - :doc:`Insights appendix <D30-insights-appendix>`
     - Accepted
     - F7
   * - D31
     - :doc:`T2B.5 Method Object reframe (sub-cluster granularity) <D31-t2b5-method-object-reframe>`
     - Accepted
     - F2C / §24
   * - D34
     - :doc:`Selective rerank resurrection, recompute not archaeology <D34-selective-rerank-resurrection>`
     - Accepted
     - F-EXP-RESET
   * - D35
     - :doc:`Canonical 8-PLM embedding config IDs <D35-canonical-8plm-embedding-configs>`
     - Accepted
     - F-EXP-RESET
   * - D36
     - :doc:`PLM axis explicit in dataset naming <D36-plm-axis-explicit-in-dataset-naming>`
     - Accepted
     - F-EXP-RESET
   * - D37
     - :doc:`Single auth system, manual approvals, multi-instance (FEAT-AUTH) <D37-feat-auth-users-roles-multi-instance>`
     - Accepted
     - F-AUTH (complete, FARM-AUTH.1-11)
   * - D38
     - :doc:`Defer neural-head champion; pivot to curated dataset packaging (F-DATA-PACK) <D38-neural-head-deferred-dataset-pack-pivot>`
     - Superseded
     - F-DATA-PACK (champion designation superseded; see :doc:`/results`)
   * - D39
     - :doc:`Defense-in-depth guards on destructive database operations <D39-destructive-op-guards>`
     - Accepted
     - F-SEC
   * - D40
     - :doc:`Leakage-free temporal evaluation protocol (rolling-origin TRAIN/VALID/TEST) <D40-leakage-free-temporal-eval-protocol>`
     - Accepted
     - F-EVAL
   * - D41
     - :doc:`Lean f32 reference pool for high-dimensional PLMs <D41-lean-f32-refpool-highdim-plm>`
     - Accepted
     - fix/refpool-lean-f32-highdim-plm
   * - D42
     - :doc:`Export decouple via a content-addressed stable-feature cache <D42-export-stable-feature-cache>`
     - Accepted
     - feat/export-stable-feature-cache
   * - D43
     - :doc:`Stacked meta-reranker (evidence scorers plus a shallow per-category combiner) <D43-stacked-meta-reranker>`
     - Accepted
     - feat/mr-foundation
   * - D44
     - :doc:`Continuous local deployment of the LAFA container at the current best <D44-continuous-lafa-container>`
     - Proposed
     - T-PRODUCTO
   * - D45
     - :doc:`The producer seam in the reranker feature export <D45-jsonb-blob-feature-governance>`
     - Accepted
     - T-GOBERNANZA
   * - D46
     - :doc:`Information Accretion is a corpus artifact, not an ontology attribute <D46-information-accretion-as-tracked-artifact>`
     - Accepted
     - F-EVAL
   * - D47
     - :doc:`Archive the OBO behind every snapshot <D47-archive-the-obo-behind-every-snapshot>`
     - Accepted
     - F-EVAL
   * - D48
     - :doc:`Stage-1 standard embedding configs replace the rung-1 seeds <D48-stage1-standard-embedding-configs>`
     - Accepted
     - T-CAMPANA
   * - D49
     - :doc:`The corpus is four tiers of the GAF series, built in two operations <D49-corpus-is-four-tiers-of-the-gaf-series>`
     - Accepted
     - T-CAMPANA
   * - D50
     - :doc:`GO term identity has to survive the series, so alt_id becomes data <D50-term-identity-across-the-series>`
     - Proposed
     - T-CAMPANA
   * - D51
     - :doc:`The sparse code of every residue, from a frozen vocabulary, stored as shards <D51-per-residue-vocabulary-codes>`
     - Proposed
     - T-PLATFORM
   * - D52
     - :doc:`Representations by granularity in one registry, sparse first <D52-representations-by-granularity-sparse-first>`
     - Accepted
     - T-PLATFORM
   * - D53
     - :doc:`A laboratory method runs as a platform job, from an image pinned by id <D53-lab-method-runs-as-a-platform-job>`
     - Proposed
     - T-PLATFORM
   * - D54
     - :doc:`Model weights in one registry, uploaded or registered, and used from the instrument <D54-model-weights-registry>`
     - Accepted
     - T-PLATFORM
   * - D55
     - :doc:`Evaluated explorations, one unit for a hypothesis, its rules, its arms, its report and its review <D55-evaluated-explorations>`
     - Accepted in principle
     - T-PLATFORM
   * - D56
     - :doc:`The transitions dataset is tables keyed by what they depend on <D56-transitions-dataset-is-tables-keyed-by-what-they-depend-on>`
     - Proposed
     - T-WORLD-MODEL
   * - D57
     - :doc:`The vocabulary exams run inside the platform, on the codes it stores <D57-vocabulary-exams-inside-the-platform>`
     - Proposed
     - T-PLATFORM
   * - D58
     - :doc:`Every cited entity carries a short descriptor and a long one <D58-every-entity-carries-a-short-and-a-long-descriptor>`
     - Proposed
     - T-PLATFORM
   * - D59
     - :doc:`The corpus at a cut is a photo: its Swiss-Prot, its live tiers and their annotated UniRef50 neighbours <D59-the-corpus-at-a-cut-is-a-photo>`
     - Accepted
     - T-PLATFORM
   * - D60
     - :doc:`One universe, three method families, four contracts <D60-one-universe-three-method-families>`
     - Proposed
     - T-PLATFORM
   * - D61
     - :doc:`The homology table of a cut: its superset searched against its photo with a pinned MMseqs2 <D61-the-homology-table-of-a-cut>`
     - Accepted
     - T-PLATFORM
   * - D62
     - :doc:`The embedding bank of the photos: every member sequence, eight models, padded batches on the cluster <D62-the-embedding-bank-of-the-photos>`
     - Accepted
     - T-PLATFORM
   * - D63
     - :doc:`The lexicon bank of the photos: the explainable-units family reads every member sequence through our own lexicon, decoded in the platform <D63-the-lexicon-bank-of-the-photos>`
     - Proposed
     - T-PLATFORM
   * - D64
     - :doc:`Methods are fitted inside the platform, selected on 211->227 and decided once on 227->230 <D64-methods-are-fitted-inside-the-platform>`
     - Proposed
     - T-PLATFORM
   * - D65
     - :doc:`The explainable sources of a cut: segment families and count maps, built from what the cut knows <D65-the-explainable-sources-of-a-cut>`
     - Proposed
     - T-PLATFORM
   * - D67
     - :doc:`The literature ladder: one instrument, two instances, a toy before the corpus <D67-the-literature-ladder>`
     - Accepted
     - experimentation restart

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
