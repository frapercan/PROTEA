Data Model
==========

.. contents:: On this page
   :local:
   :depth: 2

All models use SQLAlchemy 2.x declarative style with ``Mapped[]`` type annotations.
The schema is managed by Alembic.

This page shows the tables in groups and how each group's tables relate. Each table
documents itself in its model class's docstring, and has a page generated from the
code at every build, with its columns, its keys and checks, the concept of the
semantic model it stores and that docstring: :doc:`/reference/components/index` lists
them all, those of the groups below included.

Protein and sequence deduplication
------------------------------------

.. code-block:: text

   ┌──────────────────────────┐        ┌────────────────────────┐
   │         Protein          │        │        Sequence        │
   │──────────────────────────│  N→1   │────────────────────────│
   │ accession (PK)           │───────▶│ id (PK, autoincrement) │
   │ canonical_accession      │        │ sequence (Text)        │
   │ is_canonical             │        │ sequence_hash (MD5)    │
   │ isoform_index            │        └────────────────────────┘
   │ entry_name               │
   │ reviewed                 │        ┌──────────────────────────────┐
   │ taxonomy_id              │  N→1   │   ProteinUniProtMetadata     │
   │ organism                 │───────▶│──────────────────────────────│
   │ gene_name                │ (view) │ canonical_accession (PK)     │
   │ length                   │        │ function_cc, ec_number, ...  │
   │ sequence_id (FK)         │        └──────────────────────────────┘
   └──────────────────────────┘

Its tables: :doc:`sequence </reference/components/table/sequence>`, :doc:`protein </reference/components/table/protein>`, :doc:`protein_uniprot_metadata </reference/components/table/protein_uniprot_metadata>`.

GO ontology
-----------

.. code-block:: text

   ┌──────────────────────────┐     1→N    ┌────────────────────────┐
   │    OntologySnapshot      │──────────▶│        GOTerm          │
   │──────────────────────────│           │────────────────────────│
   │ id (UUID, PK)            │           │ id (PK)                │
   │ obo_url                  │           │ go_id (e.g. GO:0003674)│
   │ obo_version              │           │ name                   │
   │ loaded_at                │           │ aspect (F/P/C)         │
   └──────────────────────────┘           │ definition             │
                                          │ is_obsolete            │
                                          │ ontology_snapshot_id   │
                                          └──────────┬─────────────┘
                                                     │
                                          ┌──────────▼─────────────┐
                                          │  GOTermRelationship    │
                                          │────────────────────────│
                                          │ child_go_term_id (FK)  │
                                          │ parent_go_term_id (FK) │
                                          │ relation_type          │
                                          │ ontology_snapshot_id   │
                                          └────────────────────────┘

Its tables: :doc:`ontology_snapshot </reference/components/table/ontology_snapshot>`, :doc:`go_term </reference/components/table/go_term>`, :doc:`go_term_relationship </reference/components/table/go_term_relationship>`, :doc:`go_term_alias </reference/components/table/go_term_alias>`.

Annotation sets
---------------

.. code-block:: text

   ┌──────────────────────┐     1→N    ┌────────────────────────────────┐
   │    AnnotationSet     │──────────▶│     ProteinGOAnnotation        │
   │──────────────────────│           │────────────────────────────────│
   │ id (UUID, PK)        │           │ id (PK)                        │
   │ source (goa/quickgo) │           │ protein_accession              │
   │ source_version       │           │ go_term_id (FK → GOTerm)       │
   │ ontology_snapshot_id │           │ annotation_set_id (FK)         │
   │ job_id               │           │ qualifier                      │
   │ created_at           │           │ evidence_code                  │
   │ meta (JSONB)         │           │ assigned_by                    │
   └──────────────────────┘           │ db_reference                   │
                                      │ with_from                      │
                                      │ annotation_date                │
                                      │ evidence_channel               │
                                      └────────────────────────────────┘

Its tables: :doc:`annotation_set </reference/components/table/annotation_set>`, :doc:`protein_go_annotation </reference/components/table/protein_go_annotation>`.

Embeddings
----------

.. code-block:: text

   ┌──────────────────────────┐     1→N    ┌──────────────────────────────┐
   │    EmbeddingConfig       │──────────▶│      SequenceEmbedding       │
   │──────────────────────────│           │──────────────────────────────│
   │ id (UUID, PK)            │           │ id (PK)                      │
   │ model_name               │           │ sequence_id (FK)             │
   │ model_backend            │           │ embedding_config_id (FK)     │
   │ layer_indices            │           │ embedding (VECTOR)           │
   │ layer_agg                │           │ chunk_index_s (int)          │
   │ pooling                  │           │ chunk_index_e (int, nullable)│
   │ normalize                │           └──────────────────────────────┘
   │ normalize_residues       │
   │ max_length               │
   │ use_chunking             │
   │ chunk_size               │
   │ chunk_overlap            │
   │ description              │
   │ created_at               │
   └──────────────────────────┘

Its tables: :doc:`embedding_config </reference/components/table/embedding_config>`, :doc:`sequence_embedding </reference/components/table/sequence_embedding>`.

Query sets
----------

.. code-block:: text

   ┌──────────────────────┐     1→N    ┌──────────────────────────────┐
   │      QuerySet        │──────────▶│       QuerySetEntry          │
   │──────────────────────│           │──────────────────────────────│
   │ id (UUID, PK)        │           │ id (PK)                      │
   │ name                 │           │ query_set_id (FK)            │
   │ description          │           │ accession (original header)  │
   │ created_at           │           │ sequence_id (FK → Sequence)  │
   └──────────────────────┘           └──────────────────────────────┘

Its tables: :doc:`query_set </reference/components/table/query_set>`, :doc:`query_set_entry </reference/components/table/query_set_entry>`.

Predictions
-----------

.. code-block:: text

   ┌──────────────────────────────┐     1→N    ┌───────────────────────────────────┐
   │        PredictionSet         │──────────▶│          GOPrediction             │
   │──────────────────────────────│           │───────────────────────────────────│
   │ id (UUID, PK)                │           │ id (PK)                           │
   │ embedding_config_id (FK,null)│           │ prediction_set_id (FK)            │
   │ method_id (FK, null)         │           │ protein_accession (query)         │
   │ annotation_set_id (FK)       │           │ go_term_id (FK)                   │
   │ ontology_snapshot_id (FK)    │           │ distance (cosine/L2)              │
   │ query_set_id (FK, nullable)  │           │ ref_protein_accession             │
   │ limit_per_entry              │           │ qualifier, evidence_code          │
   │ distance_threshold           │           │ ── alignment (NW) ──              │
   │ created_at                   │           │ identity_nw, similarity_nw        │
   └──────────────────────────────┘           │ alignment_score_nw                │
                                              │ gaps_pct_nw, alignment_length_nw  │
                                              │ ── alignment (SW) ──              │
                                              │ identity_sw, similarity_sw        │
                                              │ alignment_score_sw                │
                                              │ gaps_pct_sw, alignment_length_sw  │
                                              │ ── lengths ──                     │
                                              │ length_query, length_ref          │
                                              │ ── taxonomy ──                    │
                                              │ query_taxonomy_id                 │
                                              │ ref_taxonomy_id                   │
                                              │ taxonomic_lca                     │
                                              │ taxonomic_distance                │
                                              │ taxonomic_common_ancestors        │
                                              │ taxonomic_relation                │
                                              └───────────────────────────────────┘

Its tables: :doc:`prediction_set </reference/components/table/prediction_set>`, :doc:`prediction_score </reference/components/table/prediction_score>`, :doc:`prediction_neighbourhood </reference/components/table/prediction_neighbourhood>`, :doc:`go_prediction </reference/components/table/go_prediction>`, :doc:`reranker_model </reference/components/table/reranker_model>`, :doc:`scoring_config </reference/components/table/scoring_config>`.

Methods
-------

ADR-D60 gives a method an identity of its own, so it no longer has to pass as
an embedding configuration. The contract it is stored from is
``protea.core.contracts.method``.

Its tables: :doc:`method </reference/components/table/method>`, :doc:`method_pin </reference/components/table/method_pin>`, :doc:`method_training_window </reference/components/table/method_training_window>`, :doc:`prediction_explanation </reference/components/table/prediction_explanation>`.

Re-ranker datasets
------------------

.. code-block:: text

   ┌──────────────────────────────────┐
   │             Dataset              │
   │──────────────────────────────────│
   │ id (UUID, PK)                    │
   │ name (str, unique)               │
   │ operation (export_research_…)    │
   │ job_id (FK, nullable)            │
   │ ── storage layout ──             │
   │ storage_backend (local|minio)    │
   │ key_prefix                       │
   │ train_uri / eval_uri             │
   │ manifest_uri                     │
   │ ── content fingerprints ──       │
   │ schema_sha (16-char)             │
   │ manifest_sha (sha256)            │
   │ n_train_rows / n_eval_rows       │
   │ ── dump parameters ──            │
   │ k                                │
   │ annotation_source                │
   │ embedding_config_id (FK, null)   │
   │ ontology_snapshot_id (FK, null)  │
   │ train_snapshot_pairs (JSONB)     │
   │ eval_snapshot_pair               │
   │ ── reproducibility ──            │
   │ producer_version                 │
   │ producer_git_sha                 │
   │ meta (JSONB)                     │
   │ created_at                       │
   └──────────────────────────────────┘

Its tables: :doc:`dataset </reference/components/table/dataset>`.

Evaluation
----------

.. code-block:: text

   ┌──────────────────────────────┐     1→N    ┌───────────────────────────────────┐
   │       EvaluationSet          │──────────▶│        EvaluationResult           │
   │──────────────────────────────│           │───────────────────────────────────│
   │ id (UUID, PK)                │           │ id (UUID, PK)                     │
   │ old_annotation_set_id (FK)   │           │ evaluation_set_id (FK)            │
   │ new_annotation_set_id (FK)   │           │ prediction_set_id (FK)            │
   │ ontology_snapshot_id (FK)    │           │ scoring_config_id (FK, nullable)  │
   │ stats (JSONB)                │           │ reranker_model_id (FK, nullable)  │
   │ job_id (FK)                  │           │ results (JSONB)                   │
   │ created_at                   │           │ max_k_position (nullable)         │
   └──────────────────────────────┘           │ max_sequence_rank (nullable)      │
                                              │ job_id (FK)                       │
                                              │ created_at                        │
                                              └───────────────────────────────────┘

Its tables: :doc:`evaluation_set </reference/components/table/evaluation_set>`, :doc:`evaluation_result </reference/components/table/evaluation_result>`.

Support
-------

.. code-block:: text

   ┌──────────────────────────┐
   │      SupportEntry        │
   │──────────────────────────│
   │ id (UUID, PK)            │
   │ comment (Text, nullable) │
   │ created_at               │
   └──────────────────────────┘

Its tables: :doc:`support_entry </reference/components/table/support_entry>`.

Visitor events
--------------

.. code-block:: text

   ┌──────────────────────────────┐
   │        VisitorEvent          │
   │──────────────────────────────│
   │ id (BigInt, PK)              │
   │ day (Date, indexed)          │
   │ visitor_hash (16-char)       │
   │ path                         │
   │ method                       │
   │ status (int)                 │
   │ created_at                   │
   └──────────────────────────────┘

Its tables: :doc:`visitor_event </reference/components/table/visitor_event>`.

Job queue
---------

.. code-block:: text

   ┌────────────────────────────┐    1→N    ┌──────────────────────────┐
   │           Job              │──────────▶│         JobEvent         │
   │────────────────────────────│           │──────────────────────────│
   │ id (UUID, PK)              │           │ id (BigInt, PK)          │
   │ operation                  │           │ job_id (FK)              │
   │ queue_name                 │           │ event (str)              │
   │ status (enum)              │           │ message (str, nullable)  │
   │ parent_job_id (FK, null)   │           │ fields (JSONB)           │
   │ payload (JSONB)            │           │ level (info/warn/error)  │
   │ meta (JSONB)               │           │ ts (timestamp)           │
   │ progress_current           │           └──────────────────────────┘
   │ progress_total             │
   │ error_code                 │
   │ error_message              │
   │ description (Text, null)   │
   │ findings (Text, null)      │
   │ tags (ARRAY[Text])         │
   │ created_at / started_at /  │
   │ finished_at                │
   └────────────────────────────┘

Its tables: :doc:`job </reference/components/table/job>`, :doc:`job_event </reference/components/table/job_event>`, :doc:`job_comment </reference/components/table/job_comment>`.

Experiment runs
---------------

.. code-block:: text

   ┌──────────────────────────────┐
   │       ExperimentRun          │
   │──────────────────────────────│
   │ id (UUID, PK)                │
   │ name (Text, UNIQUE)          │
   │ description (Text, null)     │
   │ hypothesis (Text, null)      │
   │ findings (Text, null)        │
   │ status (enum)                │
   │ config (JSONB)               │
   │ provenance (JSONB)           │
   │ tags (ARRAY[Text])           │
   │ plm (Text, null)             │
   │ k (Integer, null)            │
   │ reranker_spec_id (Text, null)│
   │ feature_schema_sha (Text)    │
   │ eval_set_name (Text, null)   │
   │ eval_set_manifest_sha (Text) │
   │ propagation (Text, null)     │
   │ ensemble_spec (JSONB, null)  │
   │ axis_tuple_shortid (Text)    │
   │ created_at                   │
   │ started_at (null)            │
   │ finished_at (null)           │
   └──────────────────────────────┘

Its tables: :doc:`experiment_run </reference/components/table/experiment_run>`.

Status enum
-----------

.. list-table::
   :header-rows: 1

   * - Value
     - Meaning
   * - ``queued``
     - Created, waiting in RabbitMQ
   * - ``running``
     - Worker has claimed the job
   * - ``succeeded``
     - Operation completed successfully
   * - ``failed``
     - Operation raised an exception
   * - ``cancelled``
     - Cancelled via API before or during execution

.. seealso::

   - :doc:`operations`: every operation lists the tables it touches.
   - :doc:`/reference/infrastructure`: the SQLAlchemy ``Mapped[]`` classes
     behind every table on this page.
   - :doc:`/adr/006-sequence-deduplication-by-md5`: why the
     ``Sequence`` ↔ ``Protein`` split exists.
   - :doc:`/adr/001-knn-without-pgvector`: why ``SequenceEmbedding`` uses
     pgvector for storage but not for search.
