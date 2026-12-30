Decisions in force
==================

One sentence for each decision record that binds PROTEA today, grouped as in
the :doc:`register </adr/index>`. Each sentence links to its record, which keeps
the context, the alternatives and the consequences. Records that no longer bind
are listed under History in the register, with what replaced them.

The words are those of the `semantic model of protein function prediction,
version 0.2.5
<https://github.com/frapercan/protein-function-prediction-semantic-model/tree/v0.2.5>`_.
The universe of a cut holds its cut photo, its annotation state, its windows,
its information accretion tables, its homology table and its banks, all read by
id. Every method belongs to one method family: explainable-units,
embedding-reranker or world-model. A window's role is ``training``,
``validation`` or ``held_out_test``; the value the database stores follows in a
planned migration. A single-source reading compared with another arm carries
the source label ``single-source``; distinct sub-source labels appear only
inside the multi-source fits of rung 7.

Platform runtime
----------------

- Nearest-neighbour search runs on the processor, with NumPy or FAISS over an
  in-memory reference cache; the database may store vectors but never searches
  them (:doc:`ADR-001 </adr/001-knn-without-pgvector>`).
- A worker claims a job in one database session, committed at once, and runs
  it in a second, so a crash during the run never hides the job from
  monitoring (:doc:`ADR-002 </adr/002-two-session-worker-pattern>`).
- Jobs with a lifecycle go through a queue consumer, and ephemeral batches
  through an operation consumer that reports progress on its parent job, so a
  pipeline shows as one job (:doc:`ADR-003
  </adr/003-queue-consumer-vs-operation-consumer>`).
- Every queue dead-letters to ``protea.dead-letter``; publishers retry with
  exponential backoff, and an operation that raises ``RetryLaterError`` goes
  back to its queue with adaptive backoff (:doc:`ADR-004
  </adr/004-dead-letter-queue-and-retry-strategy>`).
- Each thread keeps one broker connection and replaces it only when it breaks
  (:doc:`ADR-005 </adr/005-thread-local-rabbitmq-connections>`).
- A queue consumer discards the message of a cancelled job before dispatch, so
  a cancelled job holds no prefetch slot (:doc:`ADR-009
  </adr/009-cancellation-nack-before-dispatch>`).
- Every job carries its narrative: a description, findings and tags, and a
  chronological comment thread (:doc:`ADR-D11 </adr/D11-job-narrative-model>`).
- Tuning parameters are typed settings, resolved from defaults, the ``tuning``
  section of ``system.yaml`` and ``PROTEA_TUNING__`` environment variables, not
  constants in operations code; the queue group is the first one moved
  (:doc:`ADR-D24 </adr/D24-hardcoded-params>`).
- Destructive database operations are denied by default: a test run refuses a
  known development or production database unless
  ``PROTEA_ALLOW_DESTRUCTIVE_TESTS`` is set, and the schema reset needs an
  authenticated administrator and ``PROTEA_ALLOW_DB_RESET`` on the API process
  (:doc:`ADR-D39 </adr/D39-destructive-op-guards>`).
- The nearest-neighbour reference loader materialises only the float32 copy a
  run reads, cosine-normalised or plain, so the reference pools of the widest
  models fit in memory (:doc:`ADR-D41 </adr/D41-lean-f32-refpool-highdim-plm>`).

Interfaces and delivery
-----------------------

- Every API route is served under ``/v1/``; a later major version mounts beside
  it (:doc:`ADR-D4 </adr/D04-api-versioning>`).
- The web application lives in the PROTEA repository, beside the API it
  consumes (:doc:`ADR-D5 </adr/D05-frontend-in-core>`).
- Observability is OpenTelemetry traces, Prometheus metrics and structured logs
  in Loki, all shown in Grafana (:doc:`ADR-D7 </adr/D07-observability-stack>`).
- ``protea-method``, the inference path without the database, ships apart from
  the platform as a package, a runtime image and a companion engineering paper;
  the runtime image is published with every release (:doc:`ADR-D15
  </adr/D15-protea-method-shipping>`).
- Container images are built from multi-stage Dockerfiles, their only source;
  an Apptainer image is a build artefact derived from one, never written by
  hand (:doc:`ADR-D26 </adr/D26-container-runtime>`).
- Images are published on the GitHub Container Registry (:doc:`ADR-D27
  </adr/D27-image-registry>`).
- Secrets live in files encrypted with sops to age keys, one per environment,
  and only the encrypted form is committed (:doc:`ADR-D28
  </adr/D28-secrets-management>`).
- Releases are cut by release-please from Conventional Commits, through a
  release pull request rather than a push to ``main``, and a release builds and
  publishes the images (:doc:`ADR-D29 </adr/D29-release-pipeline>`).
- Each instance has one authentication system: four roles (guest, researcher,
  operator, administrator), password sessions and API keys, sign-ups approved
  by hand, quotas and an audit log (:doc:`ADR-D37
  </adr/D37-feat-auth-users-roles-multi-instance>`).
- The public instance on the laptop follows ``develop``: a follower deploys
  every merge, migrations included, once the required checks of its pull
  requests are green, the queues are quiet and the tip has settled; it stops
  for the author only on a migration that touches a table over 1 GiB or
  carries a data statement, a package that does not come from git, or a change
  to the containers or the systemd units; a catalog dump precedes every deploy
  that migrates, and releases tagged from ``main`` stay as archived versions
  (:doc:`ADR-D68 </adr/D68-the-public-instance-follows-develop>`).

Data model and corpus
---------------------

- A sequence is stored once, keyed by the MD5 of its residues, and every
  accession that carries it points to that row (:doc:`ADR-006
  </adr/006-sequence-deduplication-by-md5>`).
- The reranker features of a prediction are kept in one JSONB column, so a new
  feature costs no migration (:doc:`ADR-D3 </adr/D03-goprediction-features-jsonb>`).
- Every ontology snapshot archives the OBO file it was loaded from, with the
  sha256 of its uncompressed bytes (:doc:`ADR-D47
  </adr/D47-archive-the-obo-behind-every-snapshot>`).
- The annotation corpus is admitted by named tiers along the GOA series, each
  protein recording the release that first admitted it; at a cut that has a cut
  photo, the photo replaces the third tier and carries the sequences of its
  paired UniProt release (:doc:`ADR-D49
  </adr/D49-corpus-is-four-tiers-of-the-gaf-series>`).
- The identity of a GO term survives the series: each ontology snapshot records
  its secondary ids, successors and considered terms, and the truth of a window
  is remapped through them before it is compared (:doc:`ADR-D50
  </adr/D50-term-identity-across-the-series>`).
- Every cited entity carries a short descriptor, unique and stable, and a long
  one that names what tells it from its siblings, both written when its row is
  created (:doc:`ADR-D58
  </adr/D58-every-entity-carries-a-short-and-a-long-descriptor>`).
- The corpus at a cut is its cut photo: the Swiss-Prot superset of the paired
  release, the live tiers and their annotated UniRef50 neighbours, each member
  with its donor admission route and each GOA row with its evidence channel,
  under a sha256 manifest (:doc:`ADR-D59 </adr/D59-the-corpus-at-a-cut-is-a-photo>`).
- A curated inference taken back by its curator is a world event, not an
  instrument one: rule 12 gives a curated gain ``world:new_assertion`` and its
  retraction ``world:withdrawn_inference``, which leaves the instrument share of
  losses unmoved (:doc:`ADR-D77
  </adr/D77-a-withdrawn-curated-inference-is-a-world-event>`).
- A tier move is one row per (protein, term) and not one per channel, so rule 1
  gives it ``statement:tier_move``, a class that names the grain and not a cause:
  what moved the tier is a gain or a loss on the channel whose tier moved,
  attributed on its own row (:doc:`ADR-D78
  </adr/D78-a-tier-move-is-a-different-grain>`).
- The channel that reports an absence of biological data had no rule of its own, so
  rule 13 now reads it beside the channel that records a measurement and gives
  ``world:no_data_declared`` and ``world:no_data_withdrawn``: every ND statement
  sits on an aspect root, and withdrawing one usually leaves the root held by
  another channel, so the class names the row and not the knowledge (:doc:`ADR-D79
  </adr/D79-an-absence-of-data-is-a-statement>`).

Representations
---------------

- The project reads eight protein language models: ESM-2 150M, 650M and 3B,
  ProtT5, ProstT5, Ankh base and large, and ESM-C 600M (:doc:`ADR-D35
  </adr/D35-canonical-8plm-embedding-configs>`).
- Each of them is read under one standard configuration (last layer, mean
  pooling, L2-normalised, at most 1,022 residues, no chunking); Ankh base drives
  the literature ladder, and rung 6b reads all eight (:doc:`ADR-D48
  </adr/D48-stage1-standard-embedding-configs>`).

Cluster file stages
-------------------

- The homology table of a cut is its superset searched against its cut photo
  with a pinned MMseqs2, built as a file stage on the cluster and loaded by the
  platform; identity bands are read from it, and the UniRef50 clusters of the
  photo are its exclusion groups (:doc:`ADR-D61
  </adr/D61-the-homology-table-of-a-cut>`).
- The embedding bank holds every member sequence of the photos under the eight
  configurations, computed in padded batches as a file stage on the cluster and
  loaded by the platform against its manifest (:doc:`ADR-D62
  </adr/D62-the-embedding-bank-of-the-photos>`).

Methods and method families
---------------------------

- ``export_research_dataset``, the feature export of the embedding-reranker
  family, lives in PROTEA, and its schema comes from ``protea-contracts``
  (:doc:`ADR-D2 </adr/D02-export-research-dataset-location>`).
- The export caches the feature columns that do not depend on the classifier
  under a content hash, so a change of classifier rewrites only its own columns
  (:doc:`ADR-D42 </adr/D42-export-stable-feature-cache>`).
- No declared feature column carries a silent default: a column no producer
  measured is missing, a family that is constant over a shard fails the export,
  and each family records its producer (:doc:`ADR-D45
  </adr/D45-jsonb-blob-feature-governance>`).
- A method packaged as a container runs as a platform job,
  ``run_lab_method``, from an image pinned by its content id, confined and
  without network, and a child job ingests its predictions (:doc:`ADR-D53
  </adr/D53-lab-method-runs-as-a-platform-job>`).
- Model weights are rows of ``model_weights``, one per file, uploaded or
  registered by sha256 and read by id; the reranker keeps its own registry
  (:doc:`ADR-D54 </adr/D54-model-weights-registry>`).
- One universe per cut serves three method families, explainable-units,
  embedding-reranker and world-model, under four contracts (the method, the
  compute stage, the evaluation and the operation descriptor), and the cluster
  runs file stages only (:doc:`ADR-D60
  </adr/D60-one-universe-three-method-families>`).

Evaluation and protocol
-----------------------

- Evaluation runs on ``cafaeval-protea``, the fork whose fix keeps the coverage
  of partial-knowledge targets at or below one (:doc:`ADR-008
  </adr/008-cafaeval-pk-coverage-fix>`).
- An information accretion table is a corpus artifact, one per ontology
  snapshot, annotation set and evidence regime, computed by an operation and
  identified by its sha256 (:doc:`ADR-D46
  </adr/D46-information-accretion-as-tracked-artifact>`).
- An exploration is the one record of an evaluated hypothesis: its frozen
  rules, its arms, its report, its review and the author's decision
  (:doc:`ADR-D55 </adr/D55-evaluated-explorations>`).

The literature ladder
---------------------

- The published ways of transferring GO terms are reproduced as the rungs of
  the literature ladder, from GO term frequency (rung 0) to the platform's own
  representations (rung 12): each rung is produced on the four windows of the
  own-graph frame,
  read at its declared threshold with one instrument and adopted only by the
  adoption rule over the nine cells; a toy runs every rung before the full
  corpus does, and instance 227 refits the frozen recipe (:doc:`ADR-D67
  </adr/D67-the-literature-ladder>`).

Project structure and thesis
----------------------------

- The code lives in seven repositories, PROTEA and its satellites
  ``protea-contracts``, ``protea-method``, ``cafaeval-protea``,
  ``protea-sources``, ``protea-runners`` and ``protea-backends``, with plugins
  discovered through entry points (:doc:`ADR-D1 </adr/D01-project-structure>`).
- The thesis manuscript lives in its own repository, ``frapercan/thesis`` on
  GitHub (:doc:`ADR-D16 </adr/D16-thesis-location>`).
- The thesis has two co-supervisors, who review its material asynchronously;
  neither is called the advisor (:doc:`ADR-D20 </adr/D20-supervisors-cadence>`).
- Lessons met on the way go to the insights appendix, one paragraph to one page
  each (:doc:`ADR-D30 </adr/D30-insights-appendix>`).

Proposed, not yet in force
--------------------------

The work in progress follows these three records; the author keeps them
proposed until the experimentation route reads them on the toy windows.

- The lexicon bank reads every member sequence of the photos through the
  project's own segmental lexicon, decoded inside PROTEA and computed as a file
  stage on the cluster, for the explainable-units family (:doc:`ADR-D63
  </adr/D63-the-lexicon-bank-of-the-photos>`).
- A method is fitted inside the platform by an operation of its family:
  instance 211 fits on the three fitting windows and is selected on 211->227,
  and instance 227 refits the frozen recipe and is read once on the held-out
  test window 227->230, by the author's word (:doc:`ADR-D64
  </adr/D64-methods-are-fitted-inside-the-platform>`).
- The explainable sources of a cut, its segment families and its count map,
  are built from what the cut knows: the segment families as a file stage on
  the cluster, the count map as a fit on the processor (:doc:`ADR-D65
  </adr/D65-the-explainable-sources-of-a-cut>`).
