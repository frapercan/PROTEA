GO term codes on a cluster
==========================

How the GO term codes of an instance's opening cuts (ADR-D69, decision 3) are built on a
compute cluster and registered in PROTEA. The cluster runs one file stage: for each
opening cut it reads the OBO the platform archived for the cut's ontology snapshot, the
full ``go.obo`` of the same GO release and the admitted text encoder, and writes one file
per source, each reduced to its signal subspace, with a manifest that lists them. The
platform fetches the folder, and ``load_term_codes`` registers one weights row per cut and
source once every file, every snapshot and the encoder check out. Nothing is fitted on a
label.

The script is ``deploy/cluster/term_codes.sh``; the tool it runs is
``python -m protea.core.term_codes.build`` (:mod:`protea.core.term_codes`).

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 30 26 44

   * - Step
     - Where
     - What
   * - Archive each cut's ontology
     - the platform, as a job
     - ``archive_ontology_snapshot`` on ``protea.jobs``, for a snapshot without ``obo_uri``
   * - Ship the code
     - the server (the repository)
     - ``deploy/cluster/send_builder_code.sh``
   * - Build the environment
     - the login node
     - ``deploy/cluster/term_codes_environment.txt``
   * - Fetch the GO releases and the encoder
     - the login node
     - ``deploy/cluster/fetch_source.sh`` (its GO rule) and the encoder's files at the
       pinned revision
   * - Send the archived OBOs
     - the server
     - each cut's ``ontology_snapshot/<id>/go.obo.gz`` from the store, as ``<cut>.obo``
   * - Measure, then build
     - one compute job each
     - ``deploy/cluster/term_codes.sh``
   * - Fetch and load
     - the server, as a job
     - ``load_term_codes`` on ``protea.jobs``, once per build

Rules the script assumes
------------------------

- **Only code is shipped.** ``send_builder_code.sh`` sends the files of
  ``deploy/cluster/builder_files.txt`` from a commit: the script and the tool's import
  closure (``protea/core/term_codes/`` and ``protea/core/embedding_space/``), which
  ``tests/test_cluster_builder_files.py`` holds to the closure. The tool needs numpy,
  scipy, pyarrow, torch and transformers in the versions of
  ``term_codes_environment.txt``, an environment of its own; its Python is the job's
  first argument.
- **Nothing is dated after the instance's cut.** ``NOT_AFTER`` is the instance's cut date
  (2022-09-16 for instance 211). ``fetch_source.sh`` fetches a GO file (any URL of
  geneontology or obolibrary, or of an ``.obo``) only from a dated release folder at or
  before it and removes one whose ``data-version`` is later; the tool
  refuses any archived or full OBO dated after it, and ``load_term_codes`` refuses a
  release dated after the cut it serves and an encoder released after the instance's cut.
- **The full release is found by its ``data-version``.** ``FULL_OBO_DIR`` holds one folder
  per GO release with its ``go.obo``; the tool takes the one whose ``data-version`` is the
  archived OBO's and refuses none, several, or one whose live terms are not the
  snapshot's. The release folder's date and the ``data-version`` can differ by a few days
  (the folder ``2016-11-01`` holds ``releases/2016-10-29``).
- **The encoder is the pinned one.** ``MODEL_DIR`` holds the eleven files of
  the sentence-transformers model whose repository id ``TEXT_ENCODER_FILES`` pins
  (``protea/core/term_codes/text.py``, with every file's sha256) at revision
  ``bd44305fd6a1b43c16baf96765e2ecb20bca8e1d``, released on 2022-07-11; the tool refuses
  the folder unless every file hashes as :data:`protea.core.term_codes.text.TEXT_ENCODER_FILES`
  records. The compute nodes are offline: nothing is downloaded there.
- **Arguments are positional**, in this order::

      PYTHON CODE_DIR OBO_DIR FULL_OBO_DIR MODEL_DIR OUT REVISION MODE NOT_AFTER

  ``MODE`` is ``text``, ``ontology`` or ``typed_relation_profile`` (one file per cut,
  ``OUT/<source>-<cut>.npz``), ``manifest`` (``OUT/term-codes.json``), ``all`` (the four
  in that order) or ``SAMPLE`` (the pilot). ``OBO_DIR`` holds ``<cut>.obo`` per opening
  cut.
- **A build resumes.** A file the same build already wrote (same cut, release, archived
  OBO and revision) is kept, so a job its limit stopped is submitted again as it was; a
  file of another build is refused. Texts are encoded once, cached by their sha256 in
  ``OUT/text-cache.npz``, which records the encoder's revision and is refused under
  another.
- **One revision per build.** ``manifest`` refuses a file another build wrote, as the
  resume does, so every source and the manifest run from the same shipped revision; code
  shipped again means a new ``OUT``. ``load_term_codes`` refuses a file whose revision is
  not the manifest's.
- **The manifest is whole.** ``manifest`` lists a source only if it has a file for every
  archived OBO, and the manifest's sha256 is what ``load_term_codes`` is given.
- **Determinism.** On a card the tool runs torch's deterministic algorithms, and the
  script sets ``CUBLAS_WORKSPACE_CONFIG=:4096:8``, which cuBLAS needs for them. An
  operation without a deterministic implementation warns instead of stopping the job, and
  each ontology file names those it met in ``construction.nondeterministic_operations``:
  when the list is empty, a rerun on the same card and software gives the same bytes; when
  it is not, the ontology source is not bit-reproducible on a card. Codes trained on a card
  are not bit-equal to the CPU's. The typed profile's signs are fixed (each column's
  largest component positive), so its codes do not depend on the solver's sign choice.
- **One word per outcome.** The log names it after the pass: ``complete`` (or
  ``measurement`` for ``SAMPLE``) after an exit 0, ``refused`` after an exit 2 (the inputs
  did not hold; nothing was written), ``failed`` otherwise. A written manifest or sample
  record is logged with its sha256, and ``TERM_CODES_BUILT <OUT>`` closes a pass that
  succeeded.

Steps
-----

1. **Archive** each opening cut's ontology: a snapshot without ``obo_uri`` gets
   ``archive_ontology_snapshot`` with its ``ontology_snapshot_id``. Its ``obo_sha256`` is
   the sha256 of the uncompressed bytes.
2. **Ship the code** at a merged revision::

      deploy/cluster/send_builder_code.sh <revision> <ssh-host> <code-root>

3. **Build the environment** once on the login node, in the cluster's scratch::

      python3.12 -m venv <env> && <env>/bin/pip install --no-cache-dir -r \
        <code-dir>/deploy/cluster/term_codes_environment.txt

4. **Fetch** on the login node, with ``nohup``, each opening cut's full ``go.obo`` from its
   release folder, and the encoder's files at the pinned revision into a folder of their
   own, never into the home directory's caches::

      <code-dir>/deploy/cluster/fetch_source.sh \
        https://release.geneontology.org/<folder>/ontology/go.obo \
        <go-dir>/<folder>/go.obo <bytes> 1 "" join <not-after>

   Each line logs the file's ``data-version`` and sha256. Check every encoder file with
   ``sha256sum -c`` against the digests the module records.
5. **Send** each cut's archived OBO, decompressed, as ``<obo-dir>/<cut>.obo``; its sha256
   must be the snapshot's ``obo_sha256``.
6. **Measure first** on the card the build will use::

      sbatch -p gpu_partition --gres=gpu:1 -c 8 --mem=32G -t 00:15:00 \
        <code-dir>/deploy/cluster/term_codes.sh <env>/bin/python <code-dir> <obo-dir> \
        <go-dir> <model-dir> <out>-sample <revision> SAMPLE <not-after>

   ``sample/term-codes-sample.json`` (status ``measurement``) records the time of the
   first cut's first 1,000 texts, of two epochs of the ontology's training and of the
   first cut's typed profile, with ``projected_seconds`` for the whole build, and
   ``sample/fixture-text-vectors.npz`` holds the encoder's vectors of the ten fixture
   texts (:data:`protea.core.term_codes.text.FIXTURE_TEXTS`), to compare with the same
   texts encoded on the server. Size the build from the projections and the job's peak
   memory: about twice the projected time, plus the measured tail. A sample is never
   loaded.
7. **Build** every source of every cut in one job (``all``), or one job per source and a
   last one for ``manifest``, all at the same revision, with the time and memory the
   sample sized.
8. **Fetch** ``OUT`` whole: ``term-codes.json`` and the ``.npz`` files it lists (the text
   cache is not needed).
9. **Load**: ``load_term_codes`` with ``term_codes_dir`` (the fetched folder on the
   server) and ``manifest_sha256`` (the manifest's sha256, as the job logged it). Loading
   the same manifest again does nothing.

What a refusal means
--------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - The log or the job says
     - Meaning and fix
   * - ``REFUSED: ... after the instance's cut``
     - An archived or full OBO in the input folders is dated after ``NOT_AFTER``: remove it.
       Nothing was written.
   * - ``REFUSED: 0 full go.obo of releases/...`` (or ``2``)
     - The full release of a snapshot is missing from ``FULL_OBO_DIR``, or is there twice.
   * - ``REFUSED: the full go.obo of ... lacks N live terms ... and adds M``
     - The full ``go.obo`` is not the archived snapshot's release: fetch the folder whose
       ``data-version`` is the snapshot's.
   * - ``REFUSED: <dir> is not <the pinned encoder's repository id> at ...``
     - The files it names are missing from ``MODEL_DIR`` or do not hash as the pinned
       revision's: fetch them again at the revision.
   * - ``REFUSED: ... is the file of another build``
     - ``OUT`` holds a file of another revision or archived OBO, met by a build or by
       ``manifest``: build every source into a new ``OUT`` at one revision.
   * - ``REFUSED: the text cache ... holds the vectors of ...``
     - ``OUT`` holds a text cache of another encoder revision: build into a new ``OUT``.
   * - ``REFUSED: the <source> files are of the cuts ...``
     - A source misses a cut: run that source again, then ``manifest``.
   * - ``fetch_source.sh``: ``REFUSED: the GO release of ... is after ...``
     - The release folder is dated after the instance's cut: no byte was fetched.
   * - ``load_term_codes``: ``is of releases/...; cut N's snapshot is ...`` or ``was built
       from an OBO hashing to ...``
     - The build read another snapshot than the cut's photo reads: send that snapshot's
       archived OBO and build again. Nothing was registered.
   * - ``load_term_codes``: ``was built at ...; its manifest names the revision ...``
     - A file of the manifest is of another revision than the manifest: build again at one
       revision. Nothing was registered.
   * - ``load_term_codes``: ``is whitened by the rule 'parity'``
     - The file was reduced by the laboratory's whitener, kept for the port check only.
       Nothing was registered.
   * - ``load_term_codes``: ``is already registered``
     - Another build's codes of that cut and source are registered: one set per cut and
       source is kept. Nothing was registered.
