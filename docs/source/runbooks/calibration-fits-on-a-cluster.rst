The calibration fits on a cluster
=================================

How a regime calibration (rungs 5 and 7), a calibrated maximum (rung 8 and its comparators)
or a stratum mixture is fitted on a compute cluster and registered in PROTEA when the
platform's node cannot hold the fit, as on the full corpus. The cluster runs one file
stage: it reads a copy of the inputs the fit's own operation exported, fits them with the
platform's own core (``protea.core.calibration.regime``, ``.maximum`` or
``protea.core.stratum_mixture.fit``) and writes the fit with a record. It downloads
nothing and reads no label beyond the export's, which holds the fitting windows' truth only.
The same operation then reads the fit back instead of fitting it, holds it to the export it
would write now, and computes everything after it as for a fit made on the platform: the
restored out-of-fold pieces, the thresholds, the artifact and the document, which is the
one that fit registers, with ``cluster_fit`` naming the run. Where a fit was computed is not
part of its identity: a cluster's fit of the same payload returns the platform's own
weights, and a read held to a platform fit (``reproduces_weights_id``) is refused unless it
is that fit to the byte.

The script is ``deploy/cluster/calibration_fit.sh``; the tool it runs is
``python -m protea.core.calibration_files.stage``.

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 30 26 44

   * - Step
     - Where
     - What
   * - Export the inputs
     - the platform, as a job
     - ``fit_regime_calibration``, ``fit_calibrated_maximum`` or ``fit_stratum_mixture`` on
       ``protea.training`` with ``export_inputs`` true
   * - Ship the code
     - the server (the repository)
     - ``deploy/cluster/send_builder_code.sh``
   * - Send the export
     - the server
     - the manifest and the files under ``fit-inputs/<kind>/<release>/<sha256>/`` in the
       store
   * - Fit
     - one compute job, CPU only
     - ``deploy/cluster/calibration_fit.sh``
   * - Fetch and read
     - the server, as a job
     - the same operation and payload with ``fit_dir`` and ``record_sha256``

The applies, the pick and every evaluation stay on the platform: nothing of the selection
window 211 to 227 is exported, and an export refuses a fitting window that ends after cut 211
before reading any of its truth.

What an export holds
--------------------

An export holds the rows the fit would fit on, as numbers, in the fit's order, with a
manifest (``fit-inputs.json``) that names the kind, the payload's digest (the payload
without its name and these stage fields), the fitting windows with their cuts, the fold
assignment's record, the options the fit reads besides the rows, and every file's sha256 and
rows (:mod:`protea.core.calibration_files.inputs`). No accession and no term is written.

.. list-table::
   :header-rows: 1
   :widths: 24 30 46

   * - Fit
     - Files
     - Columns, a row each
   * - regime calibration
     - one per source, ``source-<n>.parquet``, every fitting window's rows in order (the
       manifest names each window's span and the source's stratum keys)
     - ``key`` (an index into the keys), ``score``, ``fold``, ``fitting``, ``label``,
       ``protein`` (numbered in order of first appearance)
   * - calibrated maximum
     - one per fitting window, ``window-<n>.parquet``, the rows inside the window's benchmark
       pairs
     - per sub-source ``score_<j>`` and ``proposed_<j>`` (the labels sorted), ``cell``,
       ``aspect``, the comparator features ``idbar`` and ``best_evalue`` for the two rules
       that read them, ``label``, ``fitting``, ``fold``
   * - stratum mixture
     - one per fitting window, ``window-<n>.parquet`` (the manifest lists the leaf paths)
     - per member ``probability_<j>`` (the members sorted), ``path`` (an index into the
       paths), ``label``, ``fitting``, ``mass`` (the term's information accretion),
       ``fold``

On the toy the files are small. Estimated from the columns' widths before parquet's
compression: a regime calibration source about 14 bytes a row (the toy's largest source,
the dense prior's 9,283,424 rows, about 0.13 GB); a calibrated maximum over 24 sub-sources
about 220 bytes a row; a stratum mixture over four members about 46 bytes a row.

Rules the script assumes
------------------------

- **Only code is shipped.** ``send_builder_code.sh`` sends the files of
  ``deploy/cluster/builder_files.txt`` from a commit: the script, the helper it sources
  (``manifest_status.sh``) and the stage's import closure (``protea/core/calibration_files/``,
  the pure cores of ``protea/core/calibration/`` and ``protea/core/stratum_mixture/``,
  ``protea/core/domain/``, ``protea/core/strata.py`` and ``protea/core/fit_files.py``),
  which ``tests/test_cluster_builder_files.py`` holds to the closure. The stage imports
  numpy, scipy and pyarrow only: no database, no store, no protea-backends
  (``tests/test_calibration_files.py`` imports it with those refused). Its record names the
  code it ran (``code_closure``: every ``protea/`` file it loaded, with its sha256, and one
  sha256 over them), and the read refuses a fit any of whose files the platform's checkout
  holds with other bytes, naming them: the revision the job is given is a label, the
  closure is what binds the fit to its code.
- **The environment is the platform's.** Python 3.12 with the platform's numpy, scipy and
  pyarrow (numpy 2.4.6, scipy 1.17.1 and pyarrow 23.0.1 when this was written); scipy must be
  pinned, since a fits-only environment that resolves it freely may take another. The
  platform reads only a fit whose record names its own numpy and scipy.
- **The kernels are the platform's.** The script pins OpenBLAS to its Haswell kernels on
  one thread (``OPENBLAS_CORETYPE``, ``OPENBLAS_NUM_THREADS=1``) and numpy's dispatch to its
  AVX2 loops
  (``NPY_DISABLE_CPU_FEATURES`` names the targets numpy 2.4 dispatches above ``X86_V3``),
  so a node with AVX-512 runs the loops the platform's AVX2 machine runs. The fits' long
  sums are pairwise in numpy, never a BLAS dot product, whose result depends on the kernel
  and the threads; only the stratum mixture's SLSQP steps call BLAS, on vectors as long as
  its members. The record names the host, its processor and C library, numpy's BLAS build
  (``numpy_blas``: its name, version and configuration) and these variables.
- **The export is the store's.** The manifest must hash to the sha256 that ends the
  export's prefix (``MANIFEST_SHA256``), say it is complete, name no window that ends after
  cut 211, and every file must hash to what the manifest records; otherwise the stage
  refuses and writes nothing.
- **Arguments are positional**, in this order::

      PYTHON CODE_DIR EXPORT_DIR MANIFEST_SHA256 OUT REVISION

  ``EXPORT_DIR`` holds the manifest (``fit-inputs.json``) and its files.
- **A fit's folder is written once.** The job writes ``OUT``: a copy of the manifest, the
  fit's files (a calibrated maximum's ``fit.json``, its records and each outer fold's
  combination, and ``out-of-fold.npy``; a stratum mixture's ``fit.json``, its record, table
  and outer folds, ``fold-models.npy`` and ``out-of-fold.npy``; a regime calibration's per
  source under ``sources/<n>/``, its full maps, record, each outer fold's maps and each
  window's count of rows its own map scored) and ``calibration-fit.json``, the record,
  last. A folder that holds a record is refused, so a rerun writes into a new ``OUT``.
- **A success line means the fit succeeded.** The log names the outcome in one word:
  ``complete`` as ``calibration-fit.json`` records it after an exit 0, ``refused`` after
  an exit 2 (the export did not hold; nothing was written), ``failed`` otherwise. The
  record is logged with its sha256, which the operation takes as ``record_sha256``, and the
  job ends with ``CALIBRATION_FITTED <OUT>`` only when the fit succeeded.

Steps
-----

1. **Prove parity on the toy first**, once per closure digest and environment (the
   record's ``code_closure`` sha256 and ``environment``): fit on the
   platform, export, fit on the cluster, and read the fit back with
   ``reproduces_weights_id`` naming the platform's weights. The read is refused unless the
   document's content digest and the out-of-fold artifact are the platform's, byte for byte.
2. **Export** with the fit's payload and ``export_inputs`` true. The result names the store
   folder (``fit-inputs/<kind>/<release>/<manifest sha256>``), every file with its sha256,
   and the rows. Nothing is registered.
3. **Ship the code** at the revision the platform runs::

      deploy/cluster/send_builder_code.sh <revision> <ssh-host> <code-root>

4. **Send the export**, the manifest and every file it lists, into a folder of its own on
   the cluster's scratch.
5. **Fit**, the memory sized from the measured peak of the same fit on fewer rows (one and a
   half times it, scaled by the rows) and the time two to three times what it took::

      sbatch -c <cpus> --mem=<memory> -t <time> \
        <code-dir>/deploy/cluster/calibration_fit.sh <python> <code-dir> \
        <export-dir> <manifest-sha256> <out> <revision>

   The fits run on one thread; the CPUs a job asks for are what the partition gives the
   memory with.
6. **Fetch** the fit's folder, ``<out>``, whole, onto the host the ``protea.training``
   worker runs on.
7. **Read** the fit: the same operation with the same payload, ``fit_dir`` (the fetched
   folder) and ``record_sha256`` (its ``calibration-fit.json``'s sha256, as the job logged
   it). The event ``<operation>.cluster_fit`` names the record, the run's revision, the
   sha256 of the code it ran (``code_closure_sha256``), its environment and seconds, the
   rows whose scores were reproduced (the first of every outer fold in each window) and the
   largest gap of the model the weights serve (``served_model_largest_gap``: a regime
   calibration's full maps, the full combination, the mixture's table, each held to the
   rows it was fitted on). A mixture's table rendering names that run (``cluster_fit``)
   instead of the platform's revision. Then the ladder goes on as after a fit made on the
   platform.

Memory at full scale
--------------------

The full corpus's fitting windows hold 19.1 times the toy's fitting targets (120,732
against 6,315). The projections below are linear in targets and were not measured at
scale (INFERRED).

.. list-table::
   :header-rows: 1
   :widths: 22 34 22 22

   * - Fit
     - On the toy (the platform's training worker, stage S10 of the ladder)
     - The stage, per row (synthetic rows, this change)
     - The stage at full scale (projected)
   * - regime calibration, eleven sources
     - 7.33 GB above the worker's held memory (632 bytes per stored row over 11,598,159
       rows), 236 s
     - 130 bytes per row of one source
     - about 23 GB: sources are fitted one at a time, and the largest, the dense prior
       (9,283,424 toy rows), comes to about 177 M rows; 140 GB at most, the toy's whole
       growth times 19.1
   * - calibrated maximum, 24 sub-sources
     - 11.30 GB above held (284 bytes per stored row over 39,837,699 rows), 141 s
     - 1,548 bytes per side-by-side row at 24 sub-sources: 350 for the inputs, the rest
       the core's per-fold copies and temporaries
     - about 216 GB
   * - stratum mixture, four members
     - 2.70 GB above held (65 bytes per stored row over 42,190,755 rows), 91 s
     - 406 bytes per side-by-side row at four members
     - about 52 GB

The stage holds less than the platform's fit, the same core without the store's reads, the
vocabularies, the restoration and the evaluation, so the toy's growth times 19.1 bounds it.
Its fixed cost is about 0.16 GB. At one and a half times its projection the calibrated
maximum over 24 sub-sources asks for about 325 GB: a node that large, or a smaller fit
(fewer sub-sources, or a core that copies less per fold). The platform's times scale the
same way, to at most about 75, 45 and 29 minutes.

The stage fits every window's rows at once: the out-of-fold fit pools the windows per cell,
so it is not cut by window. On a 325 GB node the calibrated maximum fits at its projection
(216 GB from the toy's growth, 255 GB at 1,548 bytes a row over about 165 M rows side by
side) but keeps the one and a half times margin only at the lower one. Reading the export's
files in batches would not lower it: 1,198 of the 1,548 bytes a row are the core's per-fold
copies, not the inputs. The other two fit with room.

On the platform's side the export and the read hold one unit at a time: a regime
calibration one source's rows on every window (its rows before the fit, below the 116 bytes
a stored row the whole fit of the term-frequency source needed), a calibrated maximum and a
stratum mixture one batch of one window's rows side by side:

- A window is cut into batches of whole proteins, in the order of their accessions, each
  under 1 GiB counted at 160 bytes a stored row plus 36 a sub-source (the calibrated
  maximum) or 200 plus 36 a member (the mixture); the batches, one after the other, are the
  window's rows side by side in its order, and the mixture numbers a window's new leaf paths
  before its first batch, as the window read whole numbers them.
- Each lower level's artifact is streamed from the store into a scratch file named by its
  sha256, a chunk of 8 MiB at a time, hashed as it is written and fetched once however many
  levels read it; its rows are read from the file a million rows at a time and grouped by
  batch in scratch files, and a batch is read back from them. No artifact is held whole
  (read whole, the artifacts of a fit's lower levels come to about 2.4 to 12.9 GB at once
  at full scale, INFERRED); the disk holds each distinct artifact once.
- A window's file is written a row group at a time as its batches come
  (``calibration_files.inputs.TableStream``): the same bytes as the window's table written
  at once, so the export's files and its manifest hash as they did read whole. The read of
  a cluster's fit writes the rows again into a hash only (``Sha256Sink``), never to disk.

Measured on synthetic rows of one window, 24 sub-sources under a 4 GiB scope (each pair
proposed by the first with chance 0.6 and by each other with 0.1, 1,400 terms a protein):

.. list-table::
   :header-rows: 1
   :widths: 30 20 25 25

   * - A window
     - Batches
     - Peak above the start (0.25 GB)
     - Of it, cutting the batches
   * - 8.7 M stored rows, 2.9 M side by side
     - 9
     - 1.03 GB, 8 s
     - 0.21 GB
   * - 26.1 M stored rows, 8.7 M side by side
     - 25
     - 1.05 GB, 23 s
     - 0.32 GB

The peak is a batch's and does not grow with the window; cutting the batches grows by the
largest label's rows, written through a file mapping the kernel may write back (16 bytes a
row). At full scale a window holds about 254 M stored rows (13.3 M a toy window, times
19.1) and up to about 79 M side by side (the toy's 4,398,261 rows on 211 to 227, at 17.9
times its targets), so an export takes about 1.3 GB a window and some 4 minutes (INFERRED).
A read of a cluster's fit adds what it keeps past its windows: 8 bytes of codes a row side
by side (about 1.3 GB for the calibrated maximum's 165 M rows, 2.0 GB for the mixture's
about 255 M), the fit's scores mapped from its file, and each window's restoration, about
48 bytes a restored row (about 3.8 GB for a window of 79 M rows), which was already one
window at a time. It peaks at about 5.5 GB for the calibrated maximum and 6.5 GB for the
mixture (INFERRED), within the 16 GiB training worker. Holding the served model to its rows
adds little: a regime calibration's full maps are read against the source's rows four
million at a time (about 0.2 GB), the full combination against each batch's fitting rows
(8 bytes a row of the batch), and the mixture's table against a count per leaf.

What a refusal means
--------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - The log or the job says
     - Meaning and fix
   * - ``stage exit 2 ... (refused)``
     - The export did not hold: a manifest that does not hash as named or is not complete,
       a window that ends after cut 211, a file that is not the manifest's, or a folder
       that already holds a fit. The line before it names which; nothing was written.
   * - ``REFUSED: MANIFEST_SHA256 ...``
     - An argument the script does not take; nothing was run.
   * - ``MISSING <dir>/fit-inputs.json``
     - The export was not sent whole; nothing was run.
   * - The export job: ``ends after it``
     - A fitting window of the payload ends after cut 211: its truth never leaves the
       platform. Nothing was written.
   * - The read: ``hashes to`` or ``is not the file its record names``
     - The folder is not the fit its record names, or was not fetched whole. Nothing was
       registered.
   * - The read: ``is not this export's by this platform``
     - The fit's export names another kind, payload, window, fold assignment or option
       than the platform's export of this payload now, or the fit ran on another numpy or
       scipy: the entry names which. Fit again with the platform's revision and
       environment. Nothing was registered.
   * - The read: ``does not read as a fit's``
     - The record hashes as named but lacks a key (a record without ``code_closure`` was
       written by a stage before the closure was recorded), or a file it names does not
       parse: the folder was not written by this stage. Nothing was registered.
   * - The read: ``other code than the platform's checkout``
     - A ``protea/`` file the stage loaded differs from the platform's checkout (the entry
       names each): the code changed since the run. Ship the code the platform runs and fit
       again. Nothing was registered.
   * - The read: ``ends after it``
     - The export the fit read names a window that ends after cut 211, whatever the
       payload names: no fit of it is read. Nothing was registered.
   * - The read: ``rows the platform does not read now`` or ``other keys or windows``
     - The rows the platform reads now, written again, do not hash as the export's: the
       store changed since the export, or the fit is of another export. Export again.
       Nothing was registered.
   * - The read: ``trained on other rows``, ``scored other rows`` or ``not its models'``
     - The fit's models trained on other rows than the export's folds give, its stored
       out-of-fold scores are not one a row of the frame, or they are not what its models
       give a sample of every outer fold's rows in each window: the fit is not this
       export's. Nothing was registered.
   * - The read: ``fitted on other rows``, ``not the maps it serves``, ``maps cells`` or
       ``not the table's``
     - The model the weights would serve (a regime calibration's full maps, the full
       combination, the mixture's table) was not fitted on these rows: a block of a map
       holds none of them, does not start or end at their scores or its level is not their
       labels' mean, or a stratum does not count their fitting rows and mass. Nothing was
       registered.
   * - The read: ``does not reproduce weights``
     - Held to a platform fit (``reproduces_weights_id``), the read's document or artifact
       differs from it: the cluster computed other numbers (the entry gives both digests).
       Compare the record's environment with the platform's. Nothing was registered.
