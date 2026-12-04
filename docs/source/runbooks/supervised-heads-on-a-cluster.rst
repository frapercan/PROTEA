Supervised heads on a cluster
=============================

How the two supervised heads of rung 10 (:doc:`/architecture/supervised-heads`) are
fitted on a compute cluster and registered in PROTEA (ADR-D64). The cluster runs one file
stage: it reads a cut's training set, exported by the platform, and the embedding bank it
already holds, fits both heads nested in the instance's shared folds, and writes each
head's weights with a record. It downloads nothing and reads no ontology: the platform
closes the labels and reads the vocabulary from the cut's ontology. The platform fetches
each head's folder, and ``load_head_weights`` registers it only once its own apply
reproduces the cluster's scores of the head's check set.

The script is ``deploy/cluster/supervised_head.sh``; the tool it runs is
``python -m protea.core.heads.train``.

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 30 26 44

   * - Step
     - Where
     - What
   * - Declare the members
     - the platform, as a job
     - ``declare_photo_member_set`` on ``protea.jobs``
   * - Export the training set
     - the platform, as a job
     - ``export_head_training_set`` on ``protea.training``
   * - Ship the code
     - the server (the repository)
     - ``deploy/cluster/send_builder_code.sh``
   * - Send the training set
     - the server
     - the four files under ``head-training/<cut>/<sha256>/`` in the store
   * - Measure, then fit
     - one compute job each
     - ``deploy/cluster/supervised_head.sh``
   * - Fetch and load
     - the server, as a job
     - ``load_head_weights`` on ``protea.jobs``, one per head
   * - Apply
     - the server, as a job
     - ``apply_supervised_head`` on ``protea.training``, one per head and window

Rules the script assumes
------------------------

- **Only code is shipped.** ``send_builder_code.sh`` sends the files of
  ``deploy/cluster/builder_files.txt`` from a commit: the script, the helper it sources
  (``manifest_status.sh``) and the trainer's import closure (``protea/core/heads/`` and
  ``protea/core/calibration/nested.py``), which ``tests/test_cluster_builder_files.py``
  holds to the closure. The trainer needs numpy, pyarrow and torch; the cluster's Python
  is the job's first argument.
- **The vectors are the bank's.** The members' vectors come from the embedding bank the
  cluster already holds (``BANK_DIR``, the photos' bank: ``bank-<config>.json`` and
  ``vectors/<config>/``), read by sequence md5. The bank's manifest must hash to the
  sha256 the training set records, each shard to its manifest's sha256, and every member
  must have a vector; otherwise the head is refused.
- **The vocabulary is the cut's ontology.** ``terms.parquet`` holds every live term of
  the cut's ontology but the roots (43,555 at cut 211), many of them held by no member,
  and the manifest's ``vocabulary`` block names its rule (``cut_ontology_live_terms``),
  its size and its sha256. The trainer refuses a training set whose manifest names no
  rule or another one, as one exported by an earlier revision does, or whose terms table
  is not the vocabulary the manifest records: export it again.
- **Arguments are positional**, in this order::

      PYTHON CODE_DIR BANK_DIR OUT REVISION KIND SAMPLE DEVICE TRAINING_DIR [TRAINING_DIR ...]

  ``KIND`` is ``both``, ``per_term_logistic`` or ``multilayer_perceptron``; ``SAMPLE`` is
  ``full``, or a number of outer folds to fit and time; ``DEVICE`` is ``cuda`` or
  ``cpu``. Each ``TRAINING_DIR`` is one cut's training set.
- **A head's folder is written once.** The job writes ``OUT/<cut>/<kind>/``:
  ``models.npz`` (the five fold models and the full model), ``check-scores.npz`` and
  ``head.json``, the record, last. A folder that holds a ``head.json`` is refused, so a
  rerun writes into a new ``OUT``.
- **A success line means every head succeeded.** The log names each head's outcome in
  one word: ``complete`` (or ``measurement`` for a sample) as its ``head.json`` records it
  after an exit 0, ``refused`` after an exit 2 (its inputs did not hold; nothing was
  written), ``failed`` otherwise. Each record is logged with its sha256, the payload of
  ``load_head_weights``. Every head is fitted even when an earlier one fails; the job then
  exits with the first failing head's code, and ends with
  ``SUPERVISED_HEAD_BUILT <OUT>`` only when every head succeeded.
- **Determinism.** The trainer runs under seed 0 with torch's deterministic algorithms;
  the script sets ``CUBLAS_WORKSPACE_CONFIG=:4096:8``, which they need on a card.

Steps
-----

1. **Declare the members** of each cut's photo, its experimental members with a
   sequence: ``declare_photo_member_set`` with ``any_of [truth]``. Note the set's id.
2. **Export** each cut's training set: ``export_head_training_set`` with the photo
   (``cut_photo_id``), the members' set (``members_query_set_id``), the configuration
   (``embedding_config_id``; ``embedding_bank_id`` when several loaded banks of it
   cover the photo), the folds (``{"count": 5, "seed": "ladder-folds-1"}``) and the
   instance (``instance_release``, 211 for the ladder's toy). The result names the
   store folder (``head-training/<cut>/<manifest sha256>``) and the members per fold.
3. **Ship the code** at a merged revision::

      deploy/cluster/send_builder_code.sh <revision> <ssh-host> <code-root>

4. **Send each training set** (its four files) into a folder of its own on the
   cluster's scratch, beside the bank's directory.
5. **Measure first**: one outer fold of each head on the card the fit will use::

      sbatch -p gpu_partition --gres=gpu:1 -c 8 --mem=32G -t 00:20:00 \
        <code-dir>/deploy/cluster/supervised_head.sh <python> <code-dir> <bank-dir> \
        <out>-sample <revision> both 1 cuda <training-dir>

   Each ``head.json`` is of status ``measurement``: read its
   ``measurement.projected_seconds`` (the full fit's time, from the folds measured, each
   with the extension or the doubling its own choice asked for) and the job's peak memory
   in the log, and size the full job from them: about twice the projected time, plus the
   measured tail. A sample is never loaded.

   The vocabulary's width sets most of a head's memory on the card. At cut 211, in Ankh
   base's 768 dimensions, 10a's L-BFGS state is at most about 7 GB in double precision
   (its run holds only the terms its rows hold), one of its gradient evaluations holds a
   few tensors of at most 1.4 GB (the logits of 4,096 members over those terms), and the
   labels take 0.44 GB per 10,000 members; 10b needs less (the section "Exact nesting" of
   :doc:`/architecture/supervised-heads` counts both). These are counts from the shapes:
   the sample's measured peak is the number to size the card by. A 10a run is as wide as
   the terms its rows hold, and a sample's fits read fewer members than the full model
   (three fifths and four fifths of them), so their runs are narrower: the full model's
   peak and time can exceed the sample's by about the ratio of the training set's held
   terms (``terms.held`` in ``head.json``) to a fold model's ``terms_fitted``. Before the
   full fit is sized, read in each sample's ``head.json`` too, per measured fold
   (``measurement.folds``): for 10a, whether each inner fit and the fold model converged
   (``inner_fits[*].converged`` and ``fold_model.converged``, with ``largest_gradient``
   and ``terms_fitted``); for 10b, whether the argmin of the fold's inner curve was the
   bound (``argmin_at_the_bound``).
6. **Fit** both heads of every cut in one job, or one job per cut::

      sbatch -p gpu_partition --gres=gpu:1 -c 8 --mem=<memory> -t <time> \
        <code-dir>/deploy/cluster/supervised_head.sh <python> <code-dir> <bank-dir> \
        <out> <revision> both full cuda <training-dir> [<training-dir> ...]

   A choice at an edge is widened in the same run: 10a's grid gains one decade on that
   side, and 10b's bound of 50 epochs doubles for a choice whose argmin reached it, each
   for that choice alone. Read ``at_an_edge_after_extension`` (10a) and
   ``at_the_bound_after_doubling`` (10b) in the record's ``nested``: either one true
   means a pick still lies at the widened edge, and the grid itself is the author's to
   revise; no rerun with another bound is part of this procedure.
7. **Fetch** each head's folder, ``<out>/<cut>/<kind>/``, whole.
8. **Load** each head: ``load_head_weights`` with ``head_dir`` (the fetched folder on the
   server) and ``manifest_sha256`` (its ``head.json``'s sha256, as the job logged it). It
   refuses a record that does not hash as named, a fit that is not complete, a training
   set the store does not hold, models whose vocabulary is not the one that training set
   records, a bank the platform has not loaded, and a check the platform's apply does not
   reproduce within 1e-5. Loading the same record again does nothing.
9. **Apply** each head to the window that opens at its cut: ``apply_supervised_head``
   with the weights (``model_weights_id``), the window (``evaluation_set_id``) and the
   configuration the head was fitted on (``embedding_config_id``). The window must
   declare its targets first (``export_evaluation_targets``, or a toy window's sample):
   the apply scores those and never reads the window's truth, so a window that declares
   none is refused.

What a refusal means
--------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - The log or the job says
     - Meaning and fix
   * - ``train <cut> <kind> exit 2 ... (refused)``
     - The trainer's inputs did not hold: a table or the bank that does not hash as its
       manifest records, a bank that is not complete, a member without a vector, a
       training set whose vocabulary is of another rule or is not the one its manifest
       records (``vocabulary rule``, ``is not the vocabulary``: export it again with the
       revision shipped), or a folder that already holds a head. Its error stream names
       which; nothing was written.
   * - ``REFUSED: KIND ...``, ``SAMPLE ...`` or ``DEVICE ...``
     - An argument the script does not take; nothing was run.
   * - ``MISSING <dir>/head-training.json``
     - A training set was not sent whole; nothing was run.
   * - ``load_head_weights``: ``the models are not the head their record describes``
     - The models, their record and the training set name different heads: the entry
       names what differs (``vocabulary`` when the record's vocabulary is not the one the
       training set's manifest records). Nothing was registered.
   * - ``load_head_weights``: ``does not reproduce``
     - The platform's apply gives other scores than the cluster's for the check: the
       platform's vectors are not the bank's the cluster read, or the trainer's code is
       not the platform's. Nothing was registered.
