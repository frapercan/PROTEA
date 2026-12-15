The annotation world model on a cluster
=======================================

How one cut's annotation world model (rung 12c, block design 3.4) is fitted on a compute
cluster and registered in PROTEA. The platform writes the cut's training set
(``export_world_model_training_set``); the cluster runs one stage that fits the world model
nested in the cut's folds and writes a bundle of six models with its document and the scores
of the declared parity targets; the platform fetches the folder, ``load_world_model_weights``
registers it, and ``apply_world_model`` scores a window opened at the cut. Nothing is fitted
on a label after the cut: the export holds the cut's states, its rebuilt past and the
neighbour lists of the platform's search, all at the cut.

The script is ``deploy/cluster/world_model.sh``; the tool it runs is
``python -m protea.core.world_model.build`` (:mod:`protea.core.world_model`).

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 30 26 44

   * - Step
     - Where
     - What
   * - Load the cut's term codes
     - the cluster, then the platform
     - ``deploy/cluster/term_codes.sh`` and ``load_term_codes``
       (:doc:`term-codes-on-a-cluster`)
   * - Declare the members and the donors
     - the platform, as jobs
     - ``declare_photo_member_set``: the training members (the toy's sample) and the cut's
       level-1 breadth set (the donors)
   * - Export the training set
     - the platform, as a job
     - ``export_world_model_training_set`` on ``protea.training``
   * - Ship the code
     - the server (the repository)
     - ``deploy/cluster/send_builder_code.sh``
   * - Send the export
     - the server
     - ``world-model-training/<cut>/<manifest sha256>/`` from the store, whole
   * - Measure, then fit
     - one compute job each, on a card
     - ``deploy/cluster/world_model.sh``
   * - Fetch, load and apply
     - the server, as jobs
     - ``load_world_model_weights`` on ``protea.jobs``, then ``apply_world_model`` on
       ``protea.training``

Rules the script assumes
------------------------

- **Only code is shipped.** ``send_builder_code.sh`` sends the files of
  ``deploy/cluster/builder_files.txt`` from a commit: the script and the tool's import
  closure (``protea/core/world_model/`` with the supervised heads' bank reader and the term
  codes' reader), which ``tests/test_cluster_builder_files.py`` holds to the closure. The tool
  needs numpy, scipy, pyarrow and torch: the supervised heads' environment.
- **The export is the manifest's.** ``EXPORT_DIR`` is named by the sha256 of its
  ``manifest.json``, and every file must hash as the manifest records; otherwise the job
  exits 3 before it reads a row. The bank (``BANK_DIR/bank-<config>.json`` and its shards)
  and each term-codes file in ``TERM_CODES_DIR`` must hash as the manifest names them.
- **Arguments are positional**, in this order::

      PYTHON CODE_DIR EXPORT_DIR BANK_DIR TERM_CODES_DIR OUT REVISION SEED MODE PART

  ``MODE`` is ``train`` or ``SAMPLE``. ``PART`` is ``all``, ``inner`` (the five inner fits),
  ``inner:<f>`` or ``inner:<a>-<b>`` (those folds' inner fits) or ``outer`` (the fold models,
  the full model, the bundle and the parity scores, once every inner fit is in ``OUT``). A
  ``SAMPLE`` runs ``PART`` ``all``.
- **The fit is nested.** The masks are calibrated once from the cut's rebuilt past. Each
  stage is a one-cycle schedule over its bound: the laboratory's 300, 600, 1,500 and 1,500
  steps scaled by the members' share of the donors, ``min(1, members / donors)``, each bound
  rounded and at least one step, the share and the bounds recorded in the document. The
  laboratory's budgets were set for a fit on every experimental member of the cut, which the
  donors are; a fit on a sample of them (the toy's 20,000 of 142,514 at 211, about one
  seventh) makes the same passes over its members in that share of the steps (block design
  3.4). A pooled choice at a bound is recorded, and the full run doubles that bound. Inner fit f
  trains on the folds other than f and f + 1 and validates on f + 1; fold model f stops each
  stage at its inner fit's argmin and trains on every fold but f; the full model stops at the
  argmin of the inner curves summed over the folds and trains on every member.
- **Determinism.** Batches are pure functions of the seed and the step, and each fit's initial
  weights of the seed and the fit's name; the script sets ``CUBLAS_WORKSPACE_CONFIG=:4096:8``
  and the tool runs torch's deterministic algorithms (an operation without one warns). Split
  parts give the models one ``all`` job gives, on the same card and software.
- **A fit resumes.** A fit checkpoints every 100 steps and the job reads Slurm's time left:
  when it runs out between two calls, the job exits 4 and is submitted again as it was.
- **One word per outcome.** The log names it after the pass: ``complete`` (or
  ``measurement`` for ``SAMPLE``) after an exit 0, ``refused`` after an exit 2 or 3,
  ``stopped`` after an exit 4, ``failed`` otherwise. A written record is logged with its
  sha256, and ``WORLD_MODEL_DONE <OUT>`` closes a pass that succeeded.

Steps
-----

1. **Export** the cut's training set with ``export_world_model_training_set``: the photo, the
   members' set, the window, the configuration and its bank, the information accretion, the
   folds of the instance, ``donor_set_id`` (the level-1 set), ``neighbour_depth`` and
   ``term_codes_weights_ids``. Its result names the store folder and every file's sha256.
   With ``form`` ``presence`` and ``presence`` (``knowledge_presence_set_id``, and
   ``transition_panel_share``), the past is read from a declared knowledge presence store
   whose snapshot of the cut is the photo, instead of from the rows' dates: the folder holds
   ``direct_rows.parquet`` in place of ``dated_rows.parquet`` and adds
   ``states_by_group.parquet``, ``history.parquet`` and ``transitions.parquet``, and its
   ``earlier_states.parquet`` is the real state at the cut's farthest lattice snapshot.
2. **Ship the code** at a merged revision::

      deploy/cluster/send_builder_code.sh <revision> <ssh-host> <code-root>

3. **Send** the export folder whole, keeping its name, and check each file with
   ``sha256sum`` against the result.
4. **Measure first** on the card the fit will use::

      sbatch -p gpu_partition --gres=gpu:1 -c 16 --mem=32G -t 00:20:00 \
        <code-dir>/deploy/cluster/world_model.sh <env>/bin/python <code-dir> <export-dir> \
        <bank-dir> <term-codes-dir> <out>-pilot <revision> 0 SAMPLE all

   ``sample.json`` (status ``measurement``) records one inner fit at 200 steps per stage, the
   rows of ten targets and ``projected_seconds`` for the whole stage. Size the fit from it:
   about two and a half times the projection. A sample is never loaded.
5. **Fit**: one ``all`` job when the limit allows it; otherwise the inner fits split over jobs
   (``inner:0-1``, ``inner:2-4``) into the same ``OUT``, then ``outer``. Single jobs, never a
   chain. An export of the form ``presence`` takes an eleventh argument, ``PAST``:
   ``as_exported`` (the default, the real past) or ``held_at_cut``, the declared arm whose past
   keeps the pairs the cut's state also holds, which separates the source of the past from
   the intersection the form ``dates`` makes. Each arm is fitted in an ``OUT`` of its own: the
   arm is part of the calibration's key, the fits' checkpoints and ``world-model.json``, and
   an ``OUT`` that holds one arm is refused for the other. Its weights row is named after the
   arm (``-presence`` or ``-presence-held-at-cut``) and applied natively; the image applies
   fits of the form ``dates``.
6. **Fetch** ``OUT`` whole: ``world-model.json``, the six models it names and
   ``parity-scores.parquet``.
7. **Load**: ``load_world_model_weights`` with ``world_model_dir`` (the fetched folder on the
   server) and ``manifest_sha256`` (the sha256 of ``world-model.json``, as the job logged
   it). Then **apply** with ``apply_world_model`` on a window opened at the cut; its rows of
   the parity targets reproduce ``parity-scores.parquet`` within 1e-5.

What a refusal means
--------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - The log or the job says
     - Meaning and fix
   * - ``REFUSED: ... is not the manifest hashing to ...`` or ``does not hash to what the
       manifest records`` (exit 3)
     - The export folder is incomplete, renamed or changed: send it again from the store.
   * - ``REFUSED: ... is not the term-codes file the export names``
     - ``TERM_CODES_DIR`` lacks the cut's file or holds another build's: send the folder
       ``load_term_codes`` loaded.
   * - ``REFUSED: ... is not the bank the training set names``
     - ``BANK_DIR`` holds another bank of the configuration: use the bank the export names.
   * - ``REFUSED: the inner fit of fold N is not done``
     - ``outer`` ran before every inner fit finished in ``OUT``: run the missing inner part.
   * - ``REFUSED: PART is ...``, ``MODE is ...`` or ``SEED is ...``
     - The arguments are not the script's.
   * - ``STOPPED: the fit ... stopped at step N`` (exit 4)
     - The time ran out: submit the same job again; it resumes from its checkpoints.
