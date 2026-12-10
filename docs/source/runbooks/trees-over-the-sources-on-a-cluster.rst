The trees over the sources on a cluster
=======================================

How the trees over the sources of rung 11a are fitted on a compute cluster and registered in
PROTEA when the platform's node cannot hold the fit, as on the full corpus. The cluster runs
one file stage: it reads a copy of the export the platform wrote
(``export_reranker_dataset_from_sources``), fits the trees with the platform's own trainer
and search, nested in the export's folds, and writes each objective's fit with a record. It
downloads nothing and reads no label beyond the export's. ``fit_reranker_over_sources``
then reads the fit back instead of fitting it, holds it to the export, and computes
everything after it as for a fit made on the platform: the cell maps, the restored pieces,
the thresholds and the document, which is the one that fit registers, with ``cluster_fit``
naming the run. Where a fit was computed is not part of its identity: read under the name
the platform fitted it with, a cluster's fit of the same export returns the platform's own
weights.

The script is ``deploy/cluster/reranker_over_sources_fit.sh``; the tool it runs is
``python -m protea.core.reranker_sources.train``.

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 30 26 44

   * - Step
     - Where
     - What
   * - Export the candidates
     - the platform, as a job
     - ``export_reranker_dataset_from_sources`` on ``protea.training``
   * - Ship the code
     - the server (the repository)
     - ``deploy/cluster/send_builder_code.sh``
   * - Send the export
     - the server
     - the manifest and the window files under ``reranker-over-sources/<release>/<sha256>/``
       in the store
   * - Fit
     - one compute job
     - ``deploy/cluster/reranker_over_sources_fit.sh``
   * - Fetch and read
     - the server, as a job
     - ``fit_reranker_over_sources`` on ``protea.training`` with ``trees_dir`` and
       ``record_sha256``, one per objective

Rules the script assumes
------------------------

- **Only code is shipped.** ``send_builder_code.sh`` sends the files of
  ``deploy/cluster/builder_files.txt`` from a commit: the script, the helper it sources
  (``manifest_status.sh``) and the tool's import closure (``protea/core/reranker_sources/``'s
  pure modules, ``protea/core/own_annotation_ranker/fit.py`` and
  ``protea/core/calibration/nested.py`` and ``protea/core/code_revision.py``), which
  ``tests/test_cluster_builder_files.py``
  holds to the closure. The cluster's Python is the job's first argument.
- **The environment is the platform's.** The tool needs numpy, pyarrow, LightGBM and
  protea-contracts at the platform's versions. The stage refuses an export whose source
  columns or categorical columns its protea-contracts does not give (the trees read the
  columns by position and split the categorical ones as categories), and records the
  commits of the sibling packages it imported. The platform reads only a fit whose record
  names its own LightGBM and no sibling package at another commit than its own, and whose
  models are over the export's columns and categorical columns.
- **The export is the store's.** The manifest must hash to the sha256 that ends the
  export's prefix (``MANIFEST_SHA256``), say it is complete, and every window file must
  hash to what the manifest records; otherwise the stage refuses and writes nothing.
- **Arguments are positional**, in this order::

      PYTHON CODE_DIR EXPORT_DIR MANIFEST_SHA256 OUT REVISION OBJECTIVE

  ``OBJECTIVE`` is ``both``, ``binary`` or ``lambdarank``; ``EXPORT_DIR`` holds the
  manifest (``reranker-dataset.json``) and the window files.
- **A fit's folder is written once.** The job writes ``OUT/<objective>/``: ``models/``
  (the five fold models and the full model, as LightGBM's model text),
  ``curves.npz`` (each grid point's inner curves), ``selection.npz`` (each outer fold's
  curve over its candidates, the pooled curve and the candidates), ``out-of-fold.npy``
  (every row's out-of-fold score, in the export's order) and ``trees.json``, the record,
  last. A folder that holds a ``trees.json`` is refused, so a rerun writes into a new
  ``OUT``.
- **A success line means every fit succeeded.** The log names each fit's outcome in one
  word: ``complete`` as its ``trees.json`` records it after an exit 0, ``refused`` after
  an exit 2 (its inputs did not hold; nothing was written), ``failed`` otherwise. Each
  record is logged with its sha256, which ``fit_reranker_over_sources`` takes as
  ``record_sha256``. Both objectives are fitted even when the first fails; the job then
  exits with the first failing fit's code, and ends with
  ``RERANKER_OVER_SOURCES_FITTED <OUT>`` only when every fit succeeded.
- **Determinism.** The platform's LightGBM parameters fix the seed, eight threads,
  column-wise histograms and LightGBM's deterministic mode, so the job asks for eight CPUs
  and a fit is the same run to run. A fit read back is the fit written, to the byte: the
  same model texts, curves, choices and scores. The stage reads of the export's keys only
  the label, the fold, the group and whether a row fits; the platform, reading the fit,
  reads them all to restore each window's scores.

Steps
-----

1. **Export** the stack's candidates on the fitting windows:
   ``export_reranker_dataset_from_sources``. Its result names the store folder
   (``reranker-over-sources/<release>/<manifest sha256>``).
2. **Ship the code** at the revision the platform runs::

      deploy/cluster/send_builder_code.sh <revision> <ssh-host> <code-root>

3. **Send the export**, the manifest and every window file it lists, into a folder of its
   own on the cluster's scratch.
4. **Fit** both objectives in one job, its time and memory sized from a measured fit of a
   comparable export (two to three times its time, and its peak memory)::

      sbatch -c 8 --mem=<memory> -t <time> \
        <code-dir>/deploy/cluster/reranker_over_sources_fit.sh <python> <code-dir> \
        <export-dir> <manifest-sha256> <out> <revision> both

   Each step of a fit is printed as it ends: each grid point's curves (its leaves,
   minimum leaf and rounds) and each outer fold's model (its choice and training rows).
5. **Fetch** each fit's folder, ``<out>/<objective>/``, whole, onto the host the
   ``protea.training`` worker runs on.
6. **Read** each fit: ``fit_reranker_over_sources`` with the export's prefix
   (``dataset``), the ``objective``, ``trees_dir`` (the fetched folder) and
   ``record_sha256`` (its ``trees.json``'s sha256, as the job logged it). The event
   ``fit_reranker_over_sources.cluster_fit`` names the record, the run's revision,
   environment and seconds, and the rows whose scores were reproduced. Then the ladder
   goes on as after a fit made on the platform: the pick between the objectives and the
   apply.

What a refusal means
--------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - The log or the job says
     - Meaning and fix
   * - ``train <objective> exit 2 ... (refused)``
     - The stage's inputs did not hold: a manifest that does not hash as named or is not
       complete, a window file that is not the manifest's, an export whose source
       columns this environment's protea-contracts does not give, or a folder that
       already holds a fit. The line before it names which; nothing was written.
   * - ``REFUSED: OBJECTIVE ...`` or ``MANIFEST_SHA256 ...``
     - An argument the script does not take; nothing was run.
   * - ``MISSING <dir>/reranker-dataset.json``
     - The export was not sent whole; nothing was run.
   * - ``fit_reranker_over_sources``: ``hashes to`` or ``is not the file its record names``
     - The folder is not the fit its record names, or was not fetched whole. Nothing was
       registered.
   * - ``fit_reranker_over_sources``: ``is not this export's by this revision``
     - The record names another export, fold assignment or fold count, objective, search,
       LightGBM parameters or version, other rows, or a sibling package (protea-contracts)
       at another commit than the platform's: the entry names which. Fit again with the
       platform's revision and environment. Nothing was registered.
   * - ``fit_reranker_over_sources``: ``does not read as a fit's``
     - The record hashes as named but lacks a key, or a file it names does not parse: the
       folder was not written by the stage. Nothing was registered.
   * - ``fit_reranker_over_sources``: ``outer folds`` or ``models are not the ones``
     - The outer folds are not one model per fold, each trained on every other fold, or a
       model is not over the export's columns and categorical columns, of the objective,
       at the grid point and rounds the record chose (the entry names the model and what
       differs). Nothing was registered.
   * - ``fit_reranker_over_sources``: ``trained on other rows`` or ``not its models'``
     - The fit's models trained on other rows than the export's folds give, or its stored
       out-of-fold scores are not what its models give the export's rows: the fit is not
       this export's. Nothing was registered.
