Operations
==========

.. contents:: On this page
   :local:
   :depth: 2

An **Operation** is the fundamental unit of domain logic in PROTEA. Every task
that a worker can execute (from a health-check ping to a full UniProt ingest)
is encapsulated in a class that satisfies the ``Operation`` protocol.

This page explains what the operations share: the protocol, how a payload is
validated, how a worker runs them, the card they share and how a new one is
registered. Each operation documents itself in its code: its ``description``,
its module docstring and the concepts of the semantic model it implements
(``implements`` on its spec). Its page, generated from that code at every build,
is listed in :doc:`/reference/components/index`, by domain; the concept it
implements has a page of its own in :doc:`/reference/concepts/index`.

.. seealso::

   - :doc:`/reference/components/index`: one page per registered operation and
     per table, with its spec, its concept and its own documentation.
   - :doc:`/appendix/howto_guides`: task-oriented recipes that submit operations
     through the HTTP API with concrete payloads.
   - :doc:`/architecture/data_model`: the groups of tables operations read from
     and write to, and how they relate.
   - :doc:`/architecture/job_lifecycle`: how the worker layer dispatches
     operations and tracks their progress.
   - :doc:`/architecture/naming`: how an operation names the concept it implements.

The Operation protocol
----------------------

.. code-block:: python

   class Operation(Protocol):
       name: str

       def execute(
           self,
           session: Session,
           payload: dict[str, Any],
           *,
           emit: EmitFn,
       ) -> OperationResult: ...

``name``
   A stable string identifier used to route jobs. Must be unique across all
   registered operations and must match the ``operation`` field in the ``Job``
   row.

``execute``
   Receives an open SQLAlchemy session, a raw ``dict`` payload (validated
   internally), and an ``emit`` callback. Returns an ``OperationResult``.
   Must not manage sessions, queue connections, or threads.

``EmitFn``
   Type alias for ``Callable[[str, str | None, dict[str, Any], Level], None]``.
   Calling ``emit(event, message, fields, level)`` writes a ``JobEvent`` row
   in real time, visible on the frontend timeline.

``OperationResult``
   Frozen dataclass with four fields: ``result`` (stored in ``Job.meta``),
   optional ``progress_current`` / ``progress_total`` written back to
   the ``Job`` row for the progress bar, and ``deferred`` (bool) which tells
   ``BaseWorker`` that job completion will be signalled by child workers
   rather than immediately.

Payload validation
------------------

Every operation defines a **payload** class that extends ``ProteaPayload``:

.. code-block:: python

   class ProteaPayload(BaseModel, frozen=True):
       model_config = ConfigDict(strict=True)

``ProteaPayload`` is an immutable, strictly-typed Pydantic (2.x) base. Strict
mode prevents silent coercions (``"yes"`` is not a valid ``bool``). Each
operation calls ``MyPayload.model_validate(payload)`` at the top of
``execute()``; validation errors surface as ``FAILED`` jobs with a clear
error message, before any DB writes occur.

Shared HTTP / retry behaviour
------------------------------

Both ``insert_proteins`` and ``fetch_uniprot_metadata`` implement an identical
resilience strategy against the UniProt REST API:

- **Cursor-based pagination.** The ``link`` response header carries the next
  cursor token. Iteration stops when no ``rel="next"`` link is present.
- **Exponential backoff with jitter.** On retriable errors (``429``, ``5xx``,
  network exceptions), the wait time is
  ``min(base × 2^(attempt-1), max) + uniform(0, jitter)``.
- **Retry-After header.** If UniProt returns a ``429`` with a ``Retry-After``
  header, that duration (capped at ``backoff_max_seconds``) is used directly.
- **max_retries.** After this many attempts the exception is re-raised,
  transitioning the job to ``FAILED``.

Every retry is logged via ``emit("http.retry", ...)`` so the frontend timeline
always shows when and why a delay occurred.

Operations without a Job row
----------------------------

Some operations run as :class:`OperationConsumer` workers on the high-throughput
batch queues. They differ from the operations documented above in three ways:

1. **No ``Job`` row.** The coordinator publishes payloads directly to the queue;
   the consumer executes them without creating a child ``Job`` row in the DB.
   Progress is tracked by atomically incrementing
   ``Job.progress_current`` on the *parent* job.
2. **No HTTP endpoint.** These operations cannot be submitted through
   ``POST /jobs``. They are only reachable through the fan-out logic of the
   coordinator operations ``compute_embeddings`` and ``predict_go_terms``.
3. **Payload is the full message.** Because there is no ``Job`` row to read
   from, the full :class:`ProteaPayload` is serialised into the AMQP body.

They still implement the ``Operation`` protocol and are registered in
``protea/core/operation_catalog.py`` like every other; their spec's kind is
``message_stage`` or ``write`` (``file_stage`` for the stages the cluster runs), and
each one's generated page says which.

The card is one resource
------------------------

**The card is one resource.** ``compute_embeddings``, ``encode_residue_vocabulary`` and
``encode_residue_sparse`` all send their batches to ``protea.embeddings.batch``, which the
same card consumes, and each coordinator checks the card before it dispatches
(``protea.core.operations._card_guard``). The card is busy when another of these
coordinators still has batches in flight: RUNNING (all three wait for their batches), or
FAILED by the reaper while its batches still arrive (its count short of its total and a job
event within the reaper's liveness window; a reaped coordinator silent for longer is dead).
The check reads only the job tables, never the broker. A busy card makes the coordinator wait and try again with
``RetryLaterError``; it never fails it.

The InterPro annotation pipeline
--------------------------------

Three operations form the **InterPro-based functional-enrichment stage**.
They run sequentially: first load the InterPro2GO mapping (IP.4a), then
annotate proteins with InterProScan (IP.2/3), then propagate GO terms
(IP.4b). All three are registered in the ``OperationRegistry`` and run on
the ``protea.jobs`` queue. The only prerequisite outside PROTEA is an
InterProScan binary install on the host (see the ``binary_path`` payload
field below).

Installing a CUDA build of torch
--------------------------------

.. _gpu-torch-install:

.. rubric:: GPU torch installation

PROTEA's ``pyproject.toml`` pins torch to the ``pytorch-cpu`` PyPI source so
that CI runners and the slim production Docker image do not pull the ~6 GB
NVIDIA / triton wheel stack. Hosts that run GPU inference
(``compute_embeddings_batch`` workers, or the ``torch`` KNN backend in the
export pipeline) must override torch with a CUDA-capable wheel after every
``poetry install`` or ``poetry update``.

.. code-block:: bash

   # Default: cu128 (NVIDIA driver 570+)
   bash scripts/install_gpu_torch.sh

   # Override for older drivers
   CUDA_VARIANT=cu121 bash scripts/install_gpu_torch.sh
   CUDA_VARIANT=cu118 bash scripts/install_gpu_torch.sh

   # Point at an explicit venv (CI, smoke tests)
   VENV_PATH=/tmp/torch-smoke bash scripts/install_gpu_torch.sh

The ``CUDA_VARIANT`` default is ``cu128`` as of PR #564. The script
validates compatibility against the ``protea-method`` torch-GPU KNN backend;
cu128 is tested against NVIDIA driver 570 and 580 series.

.. rubric:: Re-running after poetry sync

Both ``poetry install`` (sync mode) and ``poetry update`` reinstall the CPU torch
wheel from ``pytorch-cpu``, silently downgrading the CUDA build. You must
re-run ``scripts/install_gpu_torch.sh`` after every sync to restore GPU
capability. A quick self-check is included in the script output:

.. code-block:: text

   >>> import torch self-check:
   torch 2.x.y+cu128 cuda_available=True

If ``cuda_available=False`` after the script, the driver is too old for
the selected variant or the CUDA runtime is not found. Try an older
variant (``cu121``) or check that ``nvidia-smi`` shows a live device.

.. rubric:: Why runtime deps are included

Torch on Linux ships its CUDA runtime through the ``nvidia-*`` PyPI
packages (``nvidia-cudnn-cu12``, ``nvidia-cublas-cu12``, etc.). Skipping
dependency resolution (e.g. via ``pip install`` with the no-deps flag)
leaves those absent and ``import torch`` fails at
load time with a missing ``libcudnn.so`` error.
The script lets pip resolve the runtime deps automatically; any unrelated
version bumps (sympy, networkx, MarkupSafe) stay inside the permissive
ranges declared in ``pyproject.toml``.

.. _train-reranker-operation:

The re-ranker's training, now in protea-reranker-lab
----------------------------------------------------

.. deprecated:: contract-first-lab-integration

   LightGBM training has been decoupled from PROTEA and now lives in
   `protea-reranker-lab <https://github.com/frapercan/protea-reranker-lab>`_.
   ``TrainRerankerOperation`` and ``TrainRerankerAutoOperation`` are
   **no longer registered** in the ``OperationRegistry``; a ``POST /jobs``
   request with ``operation_name: train_reranker`` or ``train_reranker_auto``
   will be rejected. The classes remain importable as internal helpers
   that :doc:`export_research_dataset </reference/components/operation/export_research_dataset>` reuses in-process to run
   the shared KNN + feature-generation pipeline in ``dump_only`` mode.

   The narrative below (feature matrix, LightGBM hyperparameters,
   validation metrics) is retained as the canonical specification of
   the booster that the lab trains; the lab consumes the exact same
   feature schema PROTEA produces. For the live end-to-end flow, see
   :doc:`export_research_dataset </reference/components/operation/export_research_dataset>` below and the
   ``/reranker-models/import`` HTTP surface.

**Operation name:** ``train_reranker`` (*internal helper, not queued*)

| **How to invoke this:** no longer invocable via ``/jobs``. See
  :doc:`export_research_dataset </reference/components/operation/export_research_dataset>` and the ``POST /datasets``
  endpoint; booster training runs in ``protea-reranker-lab``.
| **Tables touched:** ``RerankerModel`` (written by ``/reranker-models/import``, not by this helper directly).
| **Evaluation context:** :doc:`/architecture/evaluation`; the boards this helper once fed are kept under :doc:`History </historical/index>`.

Trains a LightGBM binary classifier that re-scores GO term predictions on top
of the embedding-based KNN baseline. The input is a
``(PredictionSet, EvaluationSet)`` pair: predictions supply the feature matrix
(stored in ``GOPrediction`` columns populated at prediction time through
``compute_alignments=True`` and ``compute_taxonomy=True``), the evaluation set
supplies the ground-truth delta used to derive binary labels.

The design follows the principle of keeping the training signal
*interpretable*: the re-ranker is not an end-to-end deep network over raw
embeddings, but a gradient-boosted decision tree over hand-engineered features
that each have a well-known meaning (alignment identity, taxonomic distance,
neighbour agreement). Feature importance can therefore be inspected directly
and used to drive the iterative training loop, whose three iterations are
kept under :doc:`/historical/pre-v227`.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``prediction_set_id``
     - *(required)*
     - UUID of the ``PredictionSet`` to use as training data.
   * - ``evaluation_set_id``
     - *(required)*
     - UUID of the ``EvaluationSet`` providing ground-truth labels.

Feature matrix
~~~~~~~~~~~~~~

The feature set is defined statically in
:data:`protea.core.reranker.NUMERIC_FEATURES` and
:data:`protea.core.reranker.CATEGORICAL_FEATURES`. It comprises **20 numeric**
and **3 categorical** columns, grouped by origin:

.. list-table:: Numeric features (20)
   :header-rows: 1
   :widths: 25 15 60

   * - Feature
     - Group
     - Description
   * - ``distance``
     - KNN
     - Cosine or L2 distance from query to nearest-neighbour reference.
       Lower = closer in embedding space.
   * - ``identity_nw``
     - Alignment
     - Needleman–Wunsch global identity percentage (parasail, BLOSUM62).
   * - ``similarity_nw``
     - Alignment
     - NW similarity percentage (identical + positive-scoring substitutions).
   * - ``alignment_score_nw``
     - Alignment
     - Raw NW alignment score.
   * - ``gaps_pct_nw``
     - Alignment
     - Fraction of aligned positions that are gaps in the NW alignment.
   * - ``alignment_length_nw``
     - Alignment
     - Length of the NW alignment (number of columns).
   * - ``identity_sw``
     - Alignment
     - Smith–Waterman local identity percentage.
   * - ``similarity_sw``
     - Alignment
     - SW similarity percentage.
   * - ``alignment_score_sw``
     - Alignment
     - Raw SW alignment score.
   * - ``gaps_pct_sw``
     - Alignment
     - Gap fraction in the SW alignment.
   * - ``alignment_length_sw``
     - Alignment
     - Length of the SW alignment.
   * - ``length_query``
     - Length
     - Residue count of the query protein sequence.
   * - ``length_ref``
     - Length
     - Residue count of the matched reference sequence.
   * - ``taxonomic_distance``
     - Taxonomy
     - Distance between query and reference in the NCBI taxonomy tree
       (ete3 ``NCBITaxa``).
   * - ``taxonomic_common_ancestors``
     - Taxonomy
     - Number of common ancestors shared between query and reference taxa.
   * - ``vote_count``
     - Aggregate
     - Number of top-``k`` neighbours that transfer the same GO term to the
       query (higher = stronger consensus).
   * - ``k_position``
     - Aggregate
     - Rank of the first neighbour supporting the term (1 = top hit).
   * - ``go_term_frequency``
     - Aggregate
     - Frequency of the GO term in the entire reference set (prior).
   * - ``ref_annotation_density``
     - Aggregate
     - Average number of GO annotations per reference protein in the batch.
   * - ``neighbor_distance_std``
     - Aggregate
     - Standard deviation of KNN distances for the query
       (low = tight cluster, high = uncertain).

.. list-table:: Categorical features (3)
   :header-rows: 1
   :widths: 25 75

   * - Feature
     - Description
   * - ``qualifier``
     - GO annotation qualifier propagated from the reference
       (e.g. ``enables``, ``involved_in``, ``part_of``). ``NOT``-qualified
       references are already filtered out upstream by the evaluation
       pipeline.
   * - ``evidence_code``
     - GO evidence code of the reference annotation (EXP, IDA, IMP, …, or
       electronic IEA). Acts as a prior on annotation reliability.
   * - ``taxonomic_relation``
     - Coarse taxonomic relation between query and reference
       (``same_species``, ``same_genus``, ``same_family``, …, ``unrelated``).

All three categorical features are converted to pandas ``category`` dtype in
:func:`protea.core.reranker.prepare_dataset`; LightGBM consumes them directly,
so no manual label encoding is required. Missing values in numeric columns
are left as ``NaN``; LightGBM handles them natively by learning an optimal
direction at each split.

Training protocol
~~~~~~~~~~~~~~~~~

The training loop (now in ``protea-reranker-lab``) proceeds as follows:

1. **Label derivation.** Each row of the training DataFrame carries a binary
   ``label`` column: ``1`` if the predicted ``(protein, go_term)`` pair is
   present in the NK ∪ LK ∪ PK ground truth of the associated
   ``EvaluationSet``, ``0`` otherwise. The label is computed upstream by the
   ``/scoring/prediction-sets/{id}/training-data.tsv`` endpoint.

2. **Stratified split.** Positives and negatives are split *independently*
   into train and validation fractions (default ``val_fraction = 0.2``) so
   that the positive rate is preserved on both sides. Shuffling uses a fixed
   seed (default ``42``) for reproducibility.

3. **Optional class-balance control.** Because the raw training set is
   extremely imbalanced (positive rate typically ≤ 1 %), the caller can
   pass ``neg_pos_ratio`` to subsample negatives independently on the train
   and validation splits. The default is ``None`` (keep all negatives); the
   results chapter documents the ratios used for each re-ranker iteration.

4. **Optional per-sample weighting.** When ``sample_weight`` is provided
   (for example, the Information Accretion of each GO term), the weights
   are attached to both the training and validation datasets so that
   high-weight samples contribute more to the LightGBM loss. This lets the
   re-ranker be trained directly against the IA-weighted Fmax metric used
   in :doc:`evaluation`.

5. **LightGBM training.** The Booster is trained with the default
   hyperparameters below, merged with any overrides passed in the ``params``
   argument. Early stopping is enabled on the validation split.

.. list-table:: LightGBM default hyperparameters
   :header-rows: 1
   :widths: 30 30 40

   * - Parameter
     - Default
     - Notes
   * - ``objective``
     - ``binary``
     - Binary classification.
   * - ``metric``
     - ``["binary_logloss", "auc"]``
     - Both are reported; early stopping uses the first metric.
   * - ``boosting_type``
     - ``gbdt``
     - Standard gradient-boosted decision trees.
   * - ``num_leaves``
     - ``31``
     - LightGBM default.
   * - ``learning_rate``
     - ``0.01``
     - Low LR + early stopping; see ``num_boost_round``.
   * - ``feature_fraction``
     - ``0.8``
     - Column sub-sampling per tree (reduces overfitting).
   * - ``bagging_fraction``
     - ``0.8``
     - Row sub-sampling per boosting round.
   * - ``bagging_freq``
     - ``5``
     - Apply bagging every 5 iterations.
   * - ``seed``
     - ``42``
     - Fixed for reproducibility.
   * - ``num_boost_round``
     - ``1000``
     - Maximum boosting iterations.
   * - ``early_stopping_rounds``
     - ``50``
     - Stop if validation logloss does not improve for 50 rounds.

Validation metrics
~~~~~~~~~~~~~~~~~~

After training, the validation set is scored and the following metrics are
written to ``RerankerModel.metrics`` as a JSONB dict:

- ``best_iteration``: boosting round at which early stopping triggered.
- ``val_auc``: ROC-AUC on the validation split.
- ``val_logloss``: binary logloss at the best iteration.
- ``val_precision`` / ``val_recall`` / ``val_f1``: computed at the
  ``p ≥ 0.5`` decision threshold. These are reported for quick inspection
  but are **not** the primary objective: the re-ranker is ultimately scored
  through the full CAFA evaluation pipeline (:doc:`evaluation`), which uses
  IA-weighted Fmax per ``(category, namespace)`` cell.
- ``train_samples`` / ``val_samples``: row counts after any negative
  subsampling.
- ``positive_rate``: fraction of rows with ``label == 1`` *before* any
  subsampling.

In addition, the training step returns a
gain-based feature-importance dictionary (``feature_name → total gain``),
which is persisted in ``RerankerModel.feature_importance``. This was the
signal that drove the three iterations of the re-ranker kept under
:doc:`/historical/pre-v227`.

.. note::
   Cross-validation is **not** performed inside the training operation.
   The temporal-holdout re-ranker design uses 13 historical GOA splits
   (releases 160 through 220) as independent training folds; that
   cross-validation loop now lives in
   `protea-reranker-lab <https://github.com/frapercan/protea-reranker-lab>`_,
   which consumes the frozen parquet datasets PROTEA publishes via
   ``export_research_dataset`` (see
   :doc:`export_research_dataset </reference/components/operation/export_research_dataset>`). The lab fits one booster
   per split and emits the run directory consumed by
   ``scripts/register_reranker.py``. The numbers that loop produced are
   kept under :doc:`History </historical/index>`.

Its automatic variant
~~~~~~~~~~~~~~~~~~~~~

**Operation name:** ``train_reranker_auto`` (*internal helper, not queued*)

.. note::

   Formerly a convenience variant that auto-selected the most recent
   ``PredictionSet`` and ``EvaluationSet`` and forwarded them to
   ``train_reranker``. Like ``train_reranker`` it is **no longer
   registered** in the ``OperationRegistry``. The class survives only
   as the in-process engine that ``ExportResearchDatasetOperation``
   drives in ``dump_only`` mode to produce the frozen parquet triple
   consumed by the lab.

Registering a new operation
---------------------------

1. Create a module under ``protea/core/operations/``. Its docstring is the
   operation's documentation: what it does, what it reads and writes, and what
   it refuses; its page under :doc:`/reference/components/index` renders it.
2. Define a payload class extending ``ProteaPayload``, its fields documented in
   the module docstring or the class's.
3. Implement the ``Operation`` protocol (``name``, a short ``description`` and
   ``execute``).
4. Add one row to ``CATALOG`` in ``protea/core/operation_catalog.py``: the class
   and the ``OperationSpec`` it declares (ADR-D60, decision 6), with
   ``implements``, the concepts of the semantic model it implements
   (:doc:`/architecture/naming`). The registry refuses an operation without a
   spec, and the tests and the documentation's build refuse one without a
   concept.

   .. code-block:: python

      (MyOperation, OperationSpec(
          domain="method", kind="job", queue=queues.JOBS,
          purity="database", resource="cpu",
          implements=("cut_photo",),
      )),

5. Route jobs to the queue the spec names by setting ``queue_name`` in the
   ``POST /jobs`` request body. The endpoint refuses with 422 any other queue
   (only the ``ping`` probe may go to any job queue), and any operation whose
   kind never gets a Job row (``message_stage``, ``write`` and ``file_stage``).
   A new queue name goes in ``protea/core/queues.py`` first.

A new name the operation carries (its own, its payload's fields, its records'
keys) is accepted by the author and recorded in the semantic model before it
merges (ADR-D67, decision 16; :doc:`/architecture/naming`). No changes to
``BaseWorker``, the API, or the infrastructure layer are required.
