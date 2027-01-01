Architecture
============

This section describes the runtime architecture of PROTEA: its components,
data model, job lifecycle, and extension points. Each page focuses on one
concern and links to the others where they intersect.

:doc:`system_overview`
   The four horizontal layers (presentation, API, worker, data), the ten
   RabbitMQ queues that connect them, and how a typical request flows through
   the stack from FASTA upload to stored prediction.

:doc:`job_lifecycle`
   The two-session ``BaseWorker`` pattern, parent-child coordinator jobs,
   ``RetryLaterError`` for serialised resources, atomic progress counters, and
   the soft-cancellation contract.

:doc:`data_model`
   The relational schema in five logical groups (sequences and proteins,
   ontology and annotations, embeddings, predictions, query sets and jobs)
   with the deduplication and versioning rules that make every prediction
   reproducible.

:doc:`operations`
   The ``Operation`` protocol that unifies every unit of domain logic, the
   ``OperationRegistry``, and reference documentation for every operation
   shipped with PROTEA (ingestion, embeddings, predictions, evaluation).

:doc:`evaluation`
   The CAFA temporal-holdout protocol, the NK/LK/PK classification, and the
   end-to-end evaluation workflow by which every rung of the literature ladder
   is read; the sealed board an earlier form of it produced
   (:doc:`/results`) is part of the platform's history.

:doc:`own-graph-frame`
   The benchmark's ground truth, built the way LAFA builds its own windows:
   where each rule comes from, the one departure, and the known flaws.

:doc:`benchmark`
   The four windows methods are compared on, their information accretion, how
   a method is scored on them, and the held-out test.

:doc:`scoring`
   How a transfer method's candidates become scores: the scoring step, what a
   scored set records, and the check that it is the evaluator's reading.

:doc:`method-interface`
   How a method fitted on the platform is applied: one runtime image per revision
   with three verbs (``describe``, ``build``, ``predict``), and each method's bundle
   built by ``build_method_bundle`` into a compartment named by its sha256.

:doc:`own-annotation-ranker`
   Rung 9 of the literature ladder: gradient-boosted trees that rank a protein's own
   annotations at a window's start, their feature table column by column, their nested
   fit on the fitting windows and their apply through the method runtime image.

:doc:`supervised-heads`
   Rung 10 of the literature ladder: a logistic regression per term and a multilayer
   perceptron over a protein's embedding vector, labelled by the cut's own experimental
   state, fitted nested in the shared folds on a cluster, registered once the platform
   reproduces their scores, and applied by the cross-fitting rule, natively and through
   the method runtime image.

:doc:`observation-review`
   Every figure the observation decision records quote, derived from a verified
   store with its population, grain, denominator and filter, so a number can be
   looked up instead of trusted; and the two confusions it guards against, the
   two populations that are never summed and the two grains that are never
   compared.

:doc:`orchestration`
   How PROTEA relates to the rest of the working tree: the satellite
   repositories, the optional ``agent-farm`` orchestration system, and
   the contract surface (HTTP API + artefact store) the platform exposes
   for automated consumption.

:doc:`auth`
   Four-role authentication system (guest/researcher/operator/admin) shipped in
   FARM-AUTH.1-11 (ADR D37). Human email+password login, API-key programmatic
   access, session revocation, per-user quota, optional SMTP, and audit log.

:doc:`export-coordinator`
   The minijob-based dataset export pipeline: ``PROTEA_EXPORT_MINIJOBS`` env gate,
   fan-out into KNN batch minijobs, fast-fail pre-flight, aggregate failure
   semantics, accepted search backends (numpy/faiss/torch), and
   ``annotation_set_id`` auto-derivation.

:doc:`decisions-in-force`
   Every decision record that binds PROTEA today, one sentence each, grouped
   by theme as in the register, in the words of the semantic model.

:doc:`naming`
   How a new name enters (the author accepts it, the semantic model releases
   it, PROTEA bumps its pin, the pull request merges), the platform's one copy
   of the model, the concept every operation and table declares, and the names
   gate that reports what a pull request adds.

Architecture Decision Records
-----------------------------

The pages above describe **what** the architecture looks like today. The
:doc:`/adr/index` records explain **why** each major decision was taken:
the constraint, the rejected alternatives, and the trade-off that closed
the question. :doc:`decisions-in-force` states the records in force in one
sentence each, and the register keeps the others under History.

.. list-table::
   :header-rows: 1
   :widths: 8 52 40

   * - ADR
     - Decision
     - Problem it solves
   * - :doc:`001 </adr/001-knn-without-pgvector>`
     - KNN on CPU, not pgvector or GPU
     - pgvector does not scale to 500K+ vectors; the GPU must stay free for
       embedding inference
   * - :doc:`002 </adr/002-two-session-worker-pattern>`
     - Two-session worker pattern
     - A mid-operation crash used to leave the job invisible to monitoring
   * - :doc:`003 </adr/003-queue-consumer-vs-operation-consumer>`
     - ``QueueConsumer`` vs. ``OperationConsumer``
     - Thousands of batch jobs per pipeline flooded the ``jobs`` table
   * - :doc:`004 </adr/004-dead-letter-queue-and-retry-strategy>`
     - Dead-letter queue and retry strategy
     - Failed messages were silently lost; retries without backoff amplified
       failures
   * - :doc:`005 </adr/005-thread-local-rabbitmq-connections>`
     - Reusable RabbitMQ connections
     - A coordinator dispatching 500 batches opened 500 TCP connections
   * - :doc:`006 </adr/006-sequence-deduplication-by-md5>`
     - Sequence deduplication by MD5
     - Tens of thousands of duplicate Swiss-Prot sequences wasted GPU hours

The full ADR index lives at :doc:`/adr/index`.

.. toctree::
   :maxdepth: 2
   :hidden:

   system_overview
   job_lifecycle
   data_model
   operations
   evaluation
   own-graph-frame
   benchmark
   scoring
   method-interface
   own-annotation-ranker
   supervised-heads
   orchestration
   auth
   export-coordinator
   observation-review
   decisions-in-force
   naming
   /adr/index
