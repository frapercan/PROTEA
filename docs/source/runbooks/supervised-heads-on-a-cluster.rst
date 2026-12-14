Supervised heads on a cluster
=============================

How the supervised heads of rung 10 (:doc:`/architecture/supervised-heads`) are fitted on
a compute cluster and registered in PROTEA (ADR-D64). The cluster runs one file stage: it
reads a cut's training set, exported by the platform, and the embedding bank it already
holds, fits the heads nested in the instance's shared folds, and writes each head's
weights with a record. It downloads nothing and reads no ontology: the platform closes the
labels and reads the vocabulary. The platform fetches each head's folder, and
``load_head_weights`` registers it only once its own apply reproduces the cluster's scores
of the head's check set.

A training set is exported under one of two label rules: the experimental rule, on which
both heads are fitted, and the rule by evidence group, on which 10b alone is fitted, one
block of output columns per evidence group. The steps below are the experimental heads';
`The heads by evidence group, end to end`_ gives what changes for the other rule.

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
     - ``declare_photo_member_set`` on ``protea.jobs`` (not for the canonical population
       of the rule by evidence group, which has no set)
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
     - ``apply_supervised_head`` on ``protea.training``, one per head and window, and one
       per head, window and evidence group for a head by evidence group

Rules the script assumes
------------------------

- **Only code is shipped.** ``send_builder_code.sh`` sends the files of
  ``deploy/cluster/builder_files.txt`` from a commit: the script, the helper it sources
  (``manifest_status.sh``) and the trainer's import closure (``protea/core/heads/``,
  ``head_data.py`` included, and ``protea/core/calibration/nested.py``), which
  ``tests/test_cluster_builder_files.py`` holds to the closure. The trainer needs numpy,
  pyarrow and torch; the cluster's Python is the job's first argument.
- **The vectors are the bank's.** The members' vectors come from the embedding bank the
  cluster already holds (``BANK_DIR``, the photos' bank: ``bank-<config>.json`` and
  ``vectors/<config>/``), read by sequence md5. The bank's manifest must hash to the
  sha256 the training set records, each shard to its manifest's sha256, and every member
  must have a vector; otherwise the head is refused.
- **The vocabulary is the training set's.** Under the experimental rule ``terms.parquet``
  holds every live term of the cut's ontology but the roots (43,555 at cut 211), many of
  them held by no member, and the manifest's ``vocabulary`` block names its rule
  (``cut_ontology_live_terms``), its size and its sha256. Under the rule by evidence group
  it holds one block of columns per group, the terms the members hold in that group
  (``evidence_group_held_terms``, 116,970 columns at cut 211). The trainer refuses a
  training set whose manifest names no rule or another one than this revision's for its
  kind, as one exported by an earlier revision does, or whose terms table is not the
  vocabulary the manifest records: export it again.
- **A training set by evidence group is 10b's alone.** Run it with ``KIND``
  ``multilayer_perceptron``. A call that asks the per-term logistic of it (``KIND``
  ``both`` or ``per_term_logistic``) is refused by the label rule the set's manifest names
  (``label_rule``), before anything is read or run: the job logs ``REFUSED`` and exits 2
  without fitting any head. The trainer, run alone, refuses it the same way, from the
  manifest alone, before it reads a table or a vector or makes a folder.
- **Arguments are positional**, in this order::

      PYTHON CODE_DIR BANK_DIR OUT REVISION KIND SAMPLE DEVICE TRAINING_DIR [TRAINING_DIR ...]

  ``KIND`` is ``both``, ``per_term_logistic`` or ``multilayer_perceptron``; ``SAMPLE`` is
  ``full``, or a number of outer folds to fit and time; ``DEVICE`` is ``cuda`` or
  ``cpu``. Each ``TRAINING_DIR`` is one cut's training set.
- **A head's folder is written once.** The job writes ``OUT/<cut>/<kind>/``:
  ``models.npz`` (the five fold models and the full model), ``check-scores.npz`` and
  ``head.json``, the record, last. A folder that holds a ``head.json`` is refused, so a
  rerun writes into a new ``OUT``. A head whose training set names a label rule other than
  the experimental one has a folder that carries the rule,
  ``OUT/<cut>/<kind>-<label rule>/``
  (``OUT/211/multilayer_perceptron-own_graph_cut_state_by_evidence_group/``), and its
  log lines name that folder, so a head by evidence group and the experimental 10b of the
  same cut share an ``OUT``. The experimental heads' folders and log lines are unchanged.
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
   sequence: ``declare_photo_member_set`` with ``any_of [truth]``. Note the set's id. A
   sample of them, or a subset by another flag rule (truth members only: the export
   refuses any other), trains a head named by that rule (``sample-<size>-<8 hex>`` or
   ``members-<8 hex>`` in its method code, the same at every cut;
   :doc:`/architecture/supervised-heads`, "Training populations and method codes").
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
   positives are held as compressed rows, 8 bytes per pair a member holds, read dense
   one batch at a time; 10b needs less (the section "Exact nesting" of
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
7. **Fetch** each head's folder, ``<out>/<cut>/<kind>/`` (or
   ``<out>/<cut>/<kind>-<label rule>/`` for a head by evidence group), whole.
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
   none is refused. The method's short name is the head's code at the cut
   (``multilayer-perceptron-211`` for the canonical population on the canonical base, Ankh
   base at full length; ``multilayer-perceptron-ankh-base-1022-tokens-211`` on Ankh base
   cut at 1,022 tokens).

The heads by evidence group, end to end
---------------------------------------

The label rule ``own_graph_cut_state_by_evidence_group`` keeps every annotation of each
member at the cut, closed once per evidence group (``truth``, ``curated``,
``phylogenetic``, ``orthology_electronic``, ``reviewed_field_electronic``,
``signature_electronic``), each group with its own mask; 10b alone is fitted on it, with
one block of output columns per group, and each block is applied as a method of its own
(:doc:`/architecture/supervised-heads`, "The rule by evidence group"). The steps are the
ones above, with these differences.

1. **No declared set for the canonical population.** The rule's canonical population is
   every annotated member: every member of the photo whose sequence at the cut has the
   configuration's stored vector and that holds a label in some group. It takes no set,
   so step 1 is skipped. A declared set of any flags trains a head named by its rule
   instead (``sample-<size>-<8 hex>`` or ``members-<8 hex>``, never the canonical name);
   its entries without a stored vector are left out and counted.
2. **Export** with the rule named, without ``members_query_set_id`` for the canonical
   population. The payload, at cut 211::

      {"cut_photo_id": "<the photo of cut 211>",
       "embedding_config_id": "<the configuration>",
       "label_rule": "own_graph_cut_state_by_evidence_group",
       "folds": {"count": 5, "seed": "ladder-folds-1"},
       "instance_release": 211}

   The photo's rows must carry their evidence channel, which its load stores; a set loaded
   before the column existed is filled once by ``store_evidence_channels`` on
   ``protea.jobs``. The labels are read and written 25,000 members at a time
   (``LABEL_PART_MEMBERS``), the ontology read once, so the worker never holds the photo's
   labels at once. The result's ``terms`` is each group's block size, ``terms_held`` its
   columns per aspect, and ``pairs`` the label rows; the manifest's ``members.drawn``
   names the candidates, those without a vector, those labelled in no group and those
   outside the instance's fold assignment. At cut 211, on the development store, the
   export's members, labels and tables, run read-only by a script with this revision's
   code (without the instance's fold assignment and the store's upload, which the job
   adds), took 522 s with a resident peak of 1,783 MiB, and wrote ``labels.parquet`` of
   228 MB, ``folds.parquet`` of 31 MB and ``terms.parquet`` of 0.47 MB for 1,507,641
   members and 116,970 columns.
3. **Ship the code and send the training set** as in steps 3 and 4.
4. **Measure, then fit, 10b alone** (``KIND`` ``multilayer_perceptron``), with at least
   32 GB of host memory::

      sbatch -p gpu_partition --gres=gpu:1 -c 8 --mem=32G -t <time> \
        <code-dir>/deploy/cluster/supervised_head.sh <python> <code-dir> <bank-dir> \
        <out>-sample <revision> multilayer_perceptron 1 cuda <training-dir>

   The head's folder is
   ``<out>/<cut>/multilayer_perceptron-own_graph_cut_state_by_evidence_group/``, so an
   ``OUT`` that holds the experimental heads of the cut takes it too; fetch that folder in
   step 7.

   The trainer reads the whole training set on the host before anything goes to the
   card: at cut 211 that read took 187 s with a resident peak of 10,835 MiB, after which
   the members' vectors take 2.3 GB in half precision and a 4.6 GB single-precision copy on
   their way to the card. On the card, the vectors (4.6 GB), the positives as compressed
   rows (1.06 GB), the model with AdamW's state (1.9 GB), the six models the fit keeps
   (0.48 GB each) and the logits of a selection read (1.9 GB per tensor over 4,096
   members, a few held at once) are counts from the shapes; the sample's measured peak
   (``peaks.card_bytes`` in its ``head.json``) is the number to size the card by. The
   time grows about as the members times the columns, since the output layer holds most
   of the perceptron's arithmetic: at cut 211, 1,507,641 members and 116,970 columns
   against the experimental 10b's 142,502 and 43,555, about 28 times its time. A sample of
   one outer fold fits one of the full fit's five inner curves and one of its five fold
   models, and no full model: about a fifth of the full fit's time. Ask for that, and size
   the full job from its ``measurement.projected_seconds`` as in step 5. Then fit with
   ``multilayer_perceptron full``.
5. **Load** as in step 8. The check covers every column of every block. The load holds the
   six models as read, in single precision (2.9 GB at cut 211), and the same six in double
   precision for the check (5.8 GB): 8.7 GB counted from the shapes, against 3.3 GB
   counted for the experimental 10b at cut 211, while the experimental heads' eight loads
   on the development store peaked at 4.3 GB. The worker that serves ``protea.jobs``
   holds that while the load runs, and ``deploy/dev/systemd/protea-dev-worker@.service``
   gives it 2 GB, with no drop-in of its own and no ``MemorySwapMax``: past 2 GB it pages
   to swap, slowly, and the kernel kills it once the swap is used up
   (:doc:`/runbooks/stale-job-reaper`). Give it more memory (its unit's ``MemoryMax``)
   before the load.
6. **Apply once per evidence group** to each window that opens at the cut:
   ``apply_supervised_head`` with ``evidence_group``, one of the six groups::

      {"model_weights_id": "<the head's weights>",
       "evaluation_set_id": "<the window>",
       "embedding_config_id": "<the configuration>",
       "evidence_group": "signature_electronic"}

   Each apply writes one group's block as a method of its own, six per head and window:
   ``multilayer-perceptron-truth-211`` to ``multilayer-perceptron-signature-electronic-211``
   for the canonical population, ``multilayer-perceptron-<group>-<population>-<cut>`` for
   another, the group spelled with hyphens. A block keeps its own columns of every
   model's output layer and scores what the whole head scores in them. The apply holds
   the weights' bytes and their arrays at once while it reads the head (2.9 GB each at
   cut 211), then the block alone: for ``truth``, the widest, its six models in single
   and in double precision (0.8 and 1.6 GB) and, while a block of 4,096 targets is
   scored, a few tensors of their scores (1.0 GB each). Counted from the shapes, that is
   about 6 GB at either moment, under the 8 GB that the development drop-in
   ``protea-dev-worker@protea.training.service.d/memory.conf`` gives the worker of
   ``protea.training`` but with little room: read the unit's ``MemoryPeak`` after the
   first apply, before the others. A reading of a block declares rung ``supervised_head``
   with the block's label as its ``comparison_arm``: the head and the group spelled with
   underscores (``multilayer_perceptron_signature_electronic``), from ``LABELS`` in
   ``protea/core/ladder_declaration.py``. Declare it on the block's first reading: a
   result and its threshold are read once, and a declaration added later is refused.
7. **No bundle.** A head by evidence group has no image-run method yet:
   ``export_bundle_inputs`` refuses a set of one of its blocks, and the image's predict
   path refuses a ``models.npz`` that holds groups.

What a refusal means
--------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - The log or the job says
     - Meaning and fix
   * - ``train <cut> <kind> exit 2 ... (refused)``
     - The trainer's inputs did not hold: a label rule the head is not fitted on
       (``names the label rule``, read from the manifest alone), a table or the bank that
       does not hash as its manifest records, a bank that is not complete, a member
       without a vector, a training set whose vocabulary is of another rule or is not the
       one its manifest records (``vocabulary rule``, ``is not the vocabulary``: export it
       again with the revision shipped), or a folder that already holds a head. Its error
       stream names which; nothing was written.
   * - ``REFUSED: <dir>/head-training.json names the label rule <rule>, and
       per_term_logistic is fitted on own_graph_cut_state only``
     - A training set of another rule than the experimental one was given with ``KIND``
       ``both`` or ``per_term_logistic``: run it with ``KIND`` ``multilayer_perceptron``.
       Nothing was read or run. The trainer run alone says ``the training set names the
       label rule <rule>, and per_term_logistic is fitted on own_graph_cut_state only``
       (exit 2) and makes no folder.
   * - ``REFUSED: <dir>/head-training.json names no label rule``
     - The manifest is not one ``export_head_training_set`` wrote: that set is refused and
       the job goes on with the others, whichever ``KIND`` was asked, as it does for a
       manifest that names no cut; send it whole again.
   * - ``names no evidence groups``, ``names a group outside``, ``is not block by block in
       the groups' order``, ``which the vocabulary lacks in its group``, ``whose root it
       does not hold in that group``
     - The tables of a training set by evidence group do not hold together (its manifest,
       its blocks, its labels): export it again with the revision shipped.
   * - ``weights of format <n>``, ``with each column's group``, ``without each column's
       group``
     - A ``models.npz`` of a format this revision does not read, or a format 2 file
       without its groups (or a format 1 file with them): fit it again with the revision
       shipped.
   * - ``REFUSED: KIND ...``, ``SAMPLE ...`` or ``DEVICE ...``
     - An argument the script does not take; nothing was run.
   * - ``MISSING <dir>/head-training.json``
     - A training set was not sent whole; nothing was run.
   * - ``export_head_training_set``: ``the experimental label rule trains on a declared
       members' set``
     - The payload names the experimental rule without ``members_query_set_id``: only the
       rule by evidence group trains without a set.
   * - ``export_head_training_set``: ``carry no evidence channel``
     - Rows of the photo's annotation set lack their channel: run
       ``store_evidence_channels`` with that ``annotation_set_id``, then export again.
       Nothing was written.
   * - ``export_head_training_set``: ``no member holds a term of any evidence group``
     - No candidate holds a label in any group: the configuration has no stored vector of
       the photo's members, or the declared set's members hold no annotation at the cut.
       Nothing was written.
   * - ``load_head_weights``: ``the models are not the head their record describes``
     - The models, their record and the training set name different heads: the entry
       names what differs (``vocabulary`` when the record's vocabulary is not the one the
       training set's manifest records). Nothing was registered.
   * - ``load_head_weights``: ``does not reproduce``
     - The platform's apply gives other scores than the cluster's for the check: the
       platform's vectors are not the bank's the cluster read, or the trainer's code is
       not the platform's. Nothing was registered.
   * - ``apply_supervised_head``: ``is grouped by evidence: an apply writes one group's
       block``
     - A head by evidence group was applied without ``evidence_group``: name one of the
       groups the message lists.
   * - ``apply_supervised_head``: ``is not grouped by evidence``, or ``holds no block of
       the group``
     - ``evidence_group`` was given for a head that is not grouped, or names a group the
       head has no block of. Nothing was written.
   * - ``apply_supervised_head``: ``names no declaring job``, or ``names a members' set
       that no longer exists``
     - The head's training population cannot be named: its members' set is gone, or was
       not declared by a ``declare_photo_member_set`` job whose payload holds a
       ``cut_photo_id`` (an experimental head whose member count equals the photo's
       experimental members is then the canonical population, and is not refused).
       Nothing was written.
   * - ``apply_supervised_head``: ``has no accepted base name``
     - The head was fitted on a configuration the heads' declaration of embedding bases
       does not name (``EMBEDDING_BASE_CODE`` in ``protea.core.heads.definitions``), so it
       has no method code. Name the base there, in a pull request, before the apply.
       Nothing was written.
   * - ``apply_supervised_head``: ``is already another head's``
     - Another head of the same kind, training population, label rule, group and base was
       applied at this cut under the same method name. Nothing was written.
   * - ``export_bundle_inputs`` or the image: ``grouped by evidence``
     - A head by evidence group has no bundle: its blocks are applied natively only.
