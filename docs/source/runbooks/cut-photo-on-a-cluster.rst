Cut photo on a cluster
======================

How the photo of a cut (ADR-D59) is measured and built on a compute cluster and
loaded into PROTEA. The cluster runs file stages only: it gets code, downloads the
public sources itself, writes files with a manifest, and never opens a connection to
the platform. The platform fetches the files and ``load_cut_photo`` verifies them
before writing a row.

The scripts live in ``deploy/cluster/``; the tools they run are
``protea.core.cut_photo.measure`` and ``protea.core.cut_photo.build``.

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 24 28 48

   * - Step
     - Where
     - Script
   * - Ship the code
     - the server (the repository)
     - ``deploy/cluster/send_builder_code.sh``
   * - Fetch the sources
     - the cluster's login node
     - ``deploy/cluster/fetch_source.sh``
   * - Measure
     - one compute job
     - ``deploy/cluster/cut_photo_measure.sh``
   * - Build
     - one compute job
     - ``deploy/cluster/cut_photo_build.sh``
   * - Stream a release list's sources
     - the cluster's login node
     - ``deploy/cluster/fetch_release_series.sh``
   * - Build a release list's truth-only photos
     - one compute job
     - ``deploy/cluster/cut_photo_truth_series.sh``
   * - Load
     - the server, as a job
     - ``load_cut_photo`` on ``protea.jobs``

Rules the scripts assume
------------------------

- **Compute nodes have no internet.** Every source is downloaded on the login node
  first and read from the shared scratch.
- **Only code is shipped.** ``send_builder_code.sh`` sends the files listed in
  ``deploy/cluster/builder_files.txt`` from a commit, never the working tree: the
  job scripts and the helpers they source, ``fetch_source.sh`` and the import
  closure of their tools, and ``tests/test_cluster_builder_files.py`` fails when
  that list stops being the closure. The closure needs the standard library and
  pyarrow only; the cluster provides a Python with pyarrow, passed as the first
  argument of each job.
- **Arguments are positional.** Some clusters cancel jobs submitted with
  ``--export``; every script takes its inputs in order.
- **Jobs stay within two hours.** Longer jobs fall in a slower queue; on Picasso a
  nine-hour job was placed two and a half days ahead while a two-hour one started at
  once. Pass the partition on the command line (Picasso: ``-p cpu_partition
  --constraint=cpu``). The two jobs that read a UniRef archive (the measure and the
  UniRef50 extract) ask for four hours: the outer read of the 190 GB archive of
  2022_03 has run from 230 MB/s (job 3674234, the stream in 824 s) down to about
  26 MB/s (job 3870186), which takes two hours.
- **The mark is checked twice.** The scripts refuse a GOA release after 227 and a
  UniProt release from 2025_04 on before touching a byte, and the tools refuse them
  again (``protea.core.source_guards``).
- **A success line means every pass exited 0.** A job ends its log with its success
  line (``CUT_PHOTO_BUILT``, ``HOMOLOGY_BUILT``, ``HOMOLOGY_SELF_SCORES_BUILT``,
  ``HOMOLOGY_DIAGNOSTICS_BUILT``, ``SEGMENT_FAMILIES_DONE``, ``LEXICON_BANK_COMPLETE``,
  ``UNIREF50_LINES_EXTRACTED``, ``UNIREF50_SAMPLE_PREPARED``, ``SUPERVISED_HEAD_BUILT``)
  only then, and only when
  its manifest, if it writes one, says ``complete`` (or ``measurement`` for a sample); otherwise it exits with
  the first failing pass's code, 3 for a refused manifest, so neither Slurm nor a
  reader of the log takes a refused build as built. The line that reports a manifest
  pass gives the pass's exit and its status, for example
  ``manifest exit 3 (refused)``: ``complete``, ``measurement`` or ``refused`` as the
  manifest records it, read only when the pass exited 0 or 3, or ``failed`` when it
  exited otherwise or left no manifest with one of those statuses (a pass that
  exited 0 then fails the job with 1); the self-scores job, which writes a manifest
  per cut, names each status once (``complete, refused``). Every job that reads a
  manifest's status does so with one helper, ``deploy/cluster/manifest_status.sh``,
  sourced from the shipped code before its first pass; the own encoder's training
  record is its manifest. A pass that writes no manifest says ``done``, ``refused``
  (exit 2), ``stopped for time`` (exit 4, or the own encoder's 143, the time limit's
  SIGTERM where a pass does not stop by itself: submit it again) or ``failed``. The
  banks' jobs log the job's exit as ``BANK_<MODE>_EXIT``, ``LEXICON_<MODE>_EXIT`` or
  ``OWN_ENCODER_<MODE>_EXIT``, their last line but for a complete lexicon bank's
  success line, which follows it. ``tests/test_cluster_job_exits.py`` runs the jobs
  that read a manifest with stand-in passes and checks all of this.

Before you start
----------------

Take the cut's pairing from ADR-D59 ("The five pairings"): the GOA release and its
publication date (the cut's date), the paired UniProt release and its date, and the
sizes and md5 of its Swiss-Prot and UniRef archives. The release's TrEMBL is published
only inside its full knowledgebase archive (``knowledgebase<release>.tar.gz``), as the
flat file ``uniprot_trembl.dat.gz``; take
that archive's size and md5 from the same ``RELEASE.metalink``. Take the GO graph from the rule
the loader enforces: the newest loaded graph not after the GO release the GAF's
``!go-version`` line declares, or, for a GAF 2.1 that declares none (GOA up to
2019), the newest loaded graph not after the cut's date. Use a revision merged on the integration branch.

Steps
-----

1. **Ship the code** (on the server)::

      deploy/cluster/send_builder_code.sh <revision> <ssh-host> <code-root>

   The files land in ``<code-root>/<short revision>``: that directory is the
   ``CODE_DIR`` of both jobs, and its ``deploy/cluster/`` holds the job scripts of
   the same revision, which is where steps 3 and 4 submit them from.
   ``fetch_source.sh`` is shipped with them and runs from there on the login node.

2. **Fetch the sources** (on the login node, each with ``nohup``)::

      fetch_source.sh <swiss-prot url> <src>/uniprot_sprot-only<release>.tar.gz <bytes> 4 <md5>
      fetch_source.sh <uniref url> <src>/uniref<release>.tar.gz <bytes> 16 <md5> nojoin
      fetch_source.sh <goa url> <src>/goa_uniprot_all.gaf.<cut>.gz <bytes> 8
      fetch_source.sh <knowledgebase url> <src>/knowledgebase<release>.tar.gz <bytes> 16 <md5> nojoin

   The last line of each log gives the file's sha256. Record the GOA one: the build
   job refuses a GOA file that does not hash to it. The UniRef and knowledgebase
   archives stay in parts and are checked by the md5 of their stream by the job that
   reads them.

   **When a server throttles.** The fourth argument is how many byte ranges are asked
   for at once. A range the server cuts short is continued where it stopped, so a
   transfer that is reset makes no progress only if every try is reset. Two settings
   in the environment, read by ``fetch_source.sh`` and so by the stream that calls it:
   ``FETCH_PARTS_MAX`` lowers that argument for every file of the run
   (``FETCH_PARTS_MAX=1`` asks for one range at a time), and ``FETCH_RANGE_TRIES``
   (5) is how many tries each range gets, the pause between them growing by
   ``FETCH_RETRY_SECONDS`` (20) each time. On 2026-12-16 EBI answered one connection
   in five from the login node, against three in five from a desktop at the same
   moment; a run of that kind goes with ``FETCH_PARTS_MAX=1 FETCH_RANGE_TRIES=12``,
   and the log line ``PARTS lowered`` says it was read.

   **When only the TLS service is throttled.** Measure the other services before
   slowing the run down: on 2026-12-16 EBI refused nine of ten connections to
   ``https://ftp.ebi.ac.uk`` from the login node all day, while its plain http and
   ftp services answered the first try (seven of eight parallel ranges, 254 MiB in
   72 s, against 0.4 MiB/s over TLS). ``FETCH_GOA_SCHEME=http`` then asks for GOA's
   files, and only those, over plain http; the release list keeps the declared URL,
   the marker records it, and the log says ``GOA OVER PLAIN HTTP`` for each file.
   Integrity does not rest on the transport: the declared size is checked, the md5
   where one is published, and the sha256 is the one the job that reads the file
   checks. GO's own files come from ``release.geneontology.org`` and UniProt's
   archives from ``ftp.uniprot.org``, which this setting never touches.

3. **Measure** (one job)::

      sbatch [partition] <code-dir>/deploy/cluster/cut_photo_measure.sh <python> <code-dir> <cut> <cut-date> \
        <uniprot-release> <uniprot-date> <src>/uniprot_sprot-only<release>.tar.gz \
        <src>/uniref<release>.tar.gz <uniref-md5> <measured> <revision>

   It writes ``superset.tsv`` and ``neighbours.parquet`` with their records into
   ``<measured>``. When it ends with ``CUT_PHOTO_MEASURED``, the UniRef parts can go.

4. **Build** (one job)::

      sbatch [partition] <code-dir>/deploy/cluster/cut_photo_build.sh <python> <code-dir> <cut> <cut-date> \
        <uniprot-release> <uniprot-date> <src> <measured> <photo> <revision> \
        <goa-url> <goa-sha256> <swiss-prot-url> \
        <src>/knowledgebase<release>.tar.gz <knowledgebase-md5> <knowledgebase-url>

   After the Swiss-Prot sequences, the job runs the rows pass and the TrEMBL pass side
   by side (both read only the members). The TrEMBL pass streams the knowledgebase
   parts in order, takes ``uniprot_trembl.dat.gz`` out of the archive (a past
   release publishes TrEMBL only as this flat file) and keeps the entries of the
   members outside Swiss-Prot (``unreviewed_sequences.parquet``); it writes the md5
   of that stream beside the photo, and the manifest refuses the photo unless it is
   the published one. The log gives the manifest pass's exit with the photo's status,
   ``manifest exit 0 (complete)`` or ``manifest exit 3 (refused)``, and the sha256 of
   ``photo.json``; it ends with ``CUT_PHOTO_BUILT <photo>`` only for a complete photo,
   and a refused one exits 3.

   A cut that only ends a window (205, the end of 177->205) is built **truth-only**
   instead, in one job that also measures its superset and reads neither UniRef nor
   TrEMBL::

      sbatch [partition] cut_photo_truth.sh <python> <code-dir> <cut> <cut-date> \
        <uniprot-release> <uniprot-date> <src> <measured> <photo> <revision> \
        <goa-url> <goa-sha256> <swiss-prot-url>

5. **Read a refusal.** A photo is refused when an evidence key is not in the
   channel table, an output is missing, or two passes disagree about a source
   (``photo.json``, ``refusals``). ``unknown_evidence.tsv`` lists each unplaced key
   with its row count and up to three raw references. Placing a key is the author's
   decision and goes into ADR-D59. At 211 the only key was ``IEA`` with the
   reference ``GO_REF:`` and no number: 419,822 rows of GOA 211, all from UniProt on
   2022-09-07, whose with/from named the subcellular location or keyword mapping;
   the author decided to read such a reference through its with/from.

6. **Bring the photo to the server** and check every output against the manifest
   (``scp`` from the login node into a directory the workers read, then compare the
   sha256 of each file with ``photo.json``'s ``outputs``).

7. **Load** it with ``POST /jobs``::

      {"operation": "load_cut_photo", "queue_name": "protea.jobs",
       "payload": {"photo_dir": "<server dir>", "manifest_sha256": "<sha256 of photo.json>",
                   "ontology_snapshot_id": "<the cut's graph>"}}

   The job verifies everything again before writing (see ``load_cut_photo`` in the
   operations list) and emits a ``load_cut_photo.stage_done`` event per stage, so a
   long load is never taken for a stalled one.

8. **Clean up.** Delete the UniRef parts after the measure job, the knowledgebase
   parts after the build, and the GOA file once the photo is loaded. Keep
   ``photo.json`` with the photo's files until the load succeeds.

The truth-only photos of a release list
---------------------------------------

The knowledge-state data model reads, besides the photos above, one truth-only photo
per distinct GOA release up to an instance's mark: the snapshots its store is built
from. They are built as a series, from a release list, by two scripts that work
together: ``fetch_release_series.sh`` streams the sources on the login node and
``cut_photo_truth_series.sh`` builds each photo in one compute job as its sources land.

**The release lists** are declared data, shipped with the code:
``deploy/cluster/release_lists/instance_211/`` holds the lookback lattice
(``lookback_lattice.tsv``: the ten truth-only snapshots of the lattice and the five
photos already loaded, role ``loaded_photo``), the series 125..211
(``release_series.tsv``, 81 distinct releases; 193 repeats 192 and 206..210 were
never published), its back extension 89..124 (``release_series_back_extension.tsv``)
and both in one stream (``release_series_with_back_extension.tsv``, 89..211 in
ascending order, 117 rows, each identical to its row in the other two lists; decision 2
(e) appends 89..124 to the same stream, 89 first). Each row gives the release, its GOA
date, the GAF's URL and size, the paired UniProt release (the latest published at or
before the GOA date) with its publication date, the pairing gap in days and its
Swiss-Prot archive's URL, size and md5, and the GO release: the latest dated folder at or
before the GOA date whose ``go-basic.obo`` is not dated after it either, and none of whose
declared history files carries a date of its own after it (the header scan recorded in
``go_history_files.tsv``: release 188, GOA date 2019-05-09, pairs with 2019-04-17, as nine
``external2go`` files of 2019-05-09 were generated on 2019-05-10), with that file's size
and its header's ``data-version`` (read from the file's first 4 KiB when the list was
derived). The header of each file cites the EBI GOA archive index, UniProt's
``previous_releases`` and GO's release folders it was derived from. ``release_series.py
rows`` checks a list against itself and against the mark: a release after the instance's
mark, a pairing whose gap is not the dates' difference, a GO release or data-version
after the GOA date or a GAF name that is not the release refuses the list before a byte
is fetched, naming the line as numbered in the file. GOA named its files
``gene_association.goa_uniprot.<n>.gz`` up to release 155 and
``goa_uniprot_all.gaf.<n>.gz`` from 156; ``fetch_source.sh`` checks the mark under
both names.

**The truth view is go-basic.obo where the folder holds it, go.obo before.** The
ontology snapshots the platform loaded for the photos 160 to 211 are go-basic files, and
the store names every snapshot's terms with the same naming function (``alt_id``,
``replaced_by``, obsolete terms), which go-basic carries whole. GO published no
``go-basic.obo`` before its release folder of 2013-04-01, so the rows of releases 89 to
117 carry ``go_basic_obo_bytes`` 0 and ``go_data_version`` ``none`` and read the full
``go.obo`` of their folder instead (decision 2 (e); B4): nothing is refused for it.

**Every history source of a paired folder is fetched** (ontology and annotation history,
decision B3 (a)): ``go.obo``, ``go-basic.obo`` where present, ``go-plus`` (``.obo`` up to
2018-02-01, ``.json`` from 2017-02-01, both in the folders of the overlap), every file of
``ontology/external2go/`` (its README and index page excluded) and ``metadata/GO.references``
(from 2019-03-10). ``go_history_files.tsv``, beside the lists, declares each file of the
106 folders the lists pair with, with its size; the lists carry each folder's sums
(``go_obo_bytes``, ``go_plus_file``, ``go_plus_bytes``, ``external2go_bytes``), and the
stream refuses a list whose sums disagree with the declared files before a byte is
fetched (``history_sources.py check``). OWL files are never read. One file is declared
empty (``external2go/rfam2go`` of 2021-02-01) and is written empty.

**A GO file is dated by its folder and by its own dates** (invariant 31). The stream
passes the GOA date as ``NOT_AFTER``: a folder dated after it is refused before a byte
is fetched, and once fetched ``fetch_source.sh`` dates the file with ``go_file_dates.py``:
an obo header's ``data-version`` in any of GO's forms (``releases/<date>`` from
2014-02-25, ``<date>`` from 2012-07-31, a version IRI) and its ``date:`` line,
go-plus's import lines, the obo-graph JSON's version metadata, a mapping file's version
or date lines. Any of them after the GOA date refuses the file, which is removed; dates
are compared as written (GO wrote ``2013-05-32``) and one that does not parse is logged,
not refused; a file with no date of its own (``GO.references``, files before 2012-08-01
without a ``data-version``) is trusted by its folder and logged ``DATED_BY
trusted_by_folder``. Each internal date and the latest datum date are logged beside the
file's sha256. A folder's date and its file's data-version can differ in either direction
(the folder 2019-11-01 holds ``releases/2019-11-02``), which is why the list records the
data-version. The job checks the truth view against the GOA date a second time, and a
go-basic header against the list's ``go_data_version``. The store's reader of an obo file
dates a header that cannot be read by its folder (version 1 raised on ``2013-05-32``) and
refuses a file whose folder or header is after its snapshot.

**When the account is over its soft quota for files of another run.** A cluster
account is shared, and an environment installed by another line can hold tens of
thousands of files: on 2026-12-16 one of 47,923 files took the account to 120,467 of a
soft quota of 100,000, while the whole series work held 4,177. The series needs about
3,700 files, so it is neither what crosses the soft quota nor what can clear it, and
GPFS takes writes all the same until the grace ends (the hard limit was 500,000 files
with seven days of grace). ``SERIES_OVER_SOFT_QUOTA`` is how a run says so, with the
reason as its value: the files of the peak are then measured against 90 % of the hard
limit, which is the ceiling the file system really holds, while its bytes keep the soft
quota's share, because the blocks count their own grace and a file system filled to its
hard limit stops every run on it. The preflight logs
``QUOTA_EXCEPTION held (<reason>)`` with the reading, the hard limit and the grace. The
exception does not hold when the grace above the soft quota is shorter than two days,
the series job's own time limit, because writes would start failing mid-run; the line
then reads ``QUOTA_EXCEPTION not held`` and the soft quota refuses as before. The honest
way out of a file count that stays high is to ask the centre for more quota, not to
declare the exception for ever.

**The quota and the rolling window.** Both scripts read ``mmlsquota`` first (bytes
and files of the fileset, ``fscratch`` unless ``SERIES_FILESET`` says otherwise),
log the reading and the projected peak of the stream, and refuse when even one
release in flight would take the account past 90 % of its soft quota (or of its hard
limit, under a declared exception). The window,
the most raw GAFs in flight at once, is the largest up to forty-eight whose peak fits
(``WINDOW_MAX``, the stream's last argument, lowers it; left out, the quota is the only
ceiling). Six was right while the builders run beside the stream, and wrong when the build
job waits in a cluster's queue: on 2026-12-16 Slurm put its start twenty-five hours out and
a window of six left the stream idle for all of them, with 565 GiB free under the byte
ceiling and 375 GiB still to fetch. The download is free to run that far ahead, so the
projection is what bounds it and the builders find the work waiting when they start. The projection holds the
window's largest GAFs and archives (a loaded photo's GAF too: its companion reads it),
the largest GAF once more (``fetch_source.sh`` joins a GAF's parts beside the joined
file), every GO history file, a twentieth of the GAF bytes for the photos and a
twenty-fifth for their companions, thirty files per release and forty-two per GO
folder. Before each fetch the stream asks for room for the folder's GO files, the
archive and twice the GAF. The window counts the raw GAFs of the releases before the
current one whose work for this list has not ended (photo built and companion verified;
a failed photo's GAF holds its place): a GAF adopted ahead of the stream, or held for
another list, takes no place, as more than five adopted GAFs deadlocked the window
before.

1. **Ship the code** with ``send_builder_code.sh`` at a merged integration revision;
   the release lists, the GO history files and the GPAD and GPI pilot travel with it.
   The send writes ``builder_files.sha256`` (each file's sha256 as the revision holds
   it) beside the code and checks it on the cluster with ``sha256sum -c``; a file that
   did not arrive as committed fails the send. A send of a revision that changes a
   builder file makes a store built at an earlier revision refuse it, as expected.

2. **The pilot** (optional; decision 3 builds 125 and 142 first). Build a lattice
   release alone with ``cut_photo_truth.sh``, from the list's own row, into the folders
   the series uses, so the series job takes it as built. For release 125, with its GAF
   and its paired archive in one folder ``<pilot-src>``::

      sbatch [partition] -t <request> --deadline <time> cut_photo_truth.sh <python> \
        <code-dir> 125 2013-11-12 2013_01 2013-01-09 <pilot-src> <measured>/125 \
        <photos>/125 <revision> \
        https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/gene_association.goa_uniprot.125.gz \
        <gaf-sha256> \
        https://ftp.uniprot.org/pub/databases/uniprot/previous_releases/release-2013_01/knowledgebase/uniprot_sprot-only2013_01.tar.gz

   (142: ``142 2015-04-27 2015_04 2015-04-01``, its GAF
   ``gene_association.goa_uniprot.142.gz`` and the archive of 2015_04.) The job reads
   the GAF named by the URL's last part, under either of GOA's names, and refuses a URL
   of another release. The series job accepts the pilot photo only when it read the
   list's GAF URL, the GAF the stream verified (same sha256) and the list's UniProt
   release and archive (same sha256); otherwise the release fails, naming what the
   photo read.

3. **Adopt sources fetched earlier** before starting the stream, so that nothing is
   downloaded twice: move each GAF to ``<src>/goa/<its name>``, each Swiss-Prot archive
   to ``<src>/uniprot/uniprot_sprot-only<release>.tar.gz`` and each GO file to
   ``<src>/go/<GO release>/<its name>`` (``go.obo``, ``go-basic.obo``, ``go-plus.obo``,
   ``go-plus.json``, ``GO.references``; a mapping file under
   ``<src>/go/<GO release>/external2go/``). ``fetch_source.sh`` takes a file of the
   declared size as already there: it checks its md5 (archives) or dates it (GO files)
   and hashes it, then the stream writes its marker as for a download. An adopted GAF
   takes no place in the window.

4. **Start the stream** on the login node, with ``nohup``::

      nohup <code-dir>/deploy/cluster/fetch_release_series.sh <python> <code-dir> \
        instance_211/release_series_with_back_extension.tsv 211 <src> <photos> \
        [window-max] > stream.log 2>&1 &

   The series' any-row files are chosen from the full list
   (``release_series_with_back_extension.tsv``, 89..211): every companion waits for the
   snapshots of all earlier releases of it. Run the version-2 series stream and job on
   that list; ``release_series.tsv`` (125..211) alone can run only once 89..124 hold
   their snapshots, and until then its companions are refused at once (``companion
   ready`` exits 2, naming the releases it never builds) rather than left waiting.

   In the list's order, each release's GO history files, paired archive and GAF go
   through ``fetch_source.sh``; when all are verified it writes
   ``<src>/fetched/<release>.verified`` (each file's kind, path, sha256, size and, for an
   obo file, its data-version; a mapping file's kind is ``external2go/<name>``). When a
   guard refuses a source (``fetch_source.sh`` exits 2), it writes ``<release>.refused``
   with the reason: a data refusal, for the author. When a download fails (any other
   exit: a byte range that failed five times, a size or md5 mismatch), it deletes what
   the download left, logging each path, and writes ``<release>.failed``. Either way it
   goes on. A loaded photo's GAF is fetched again too, for its companion, and its
   archive for the secondary-accession pass. A release processed earlier whose companion
   is not verified for this list is fetched again for it. A marker that names every file
   its release needs but not every declared file of its GO folder (a version 1 marker,
   which named ``go-basic.obo`` alone) keeps its lines: the folder's missing history
   files are fetched and dated as for a new release and appended to it (``COMPLETED``),
   a built photo's too, since the ontology history reads every paired folder.

   Before a byte of a file is fetched, ``fetch_source.sh`` checks its declared size
   against the ``Content-Length`` the server gives (a HEAD request): the byte ranges and
   the size check read the declared size, so a smaller one would fetch, check and hash a
   prefix of the file. A different length, or none, fails the download (``SIZE NOT
   SERVED``, exit 1) and nothing is written.

5. **Build** (one job, three builders at once, started while the stream runs)::

      sbatch [partition] -t <request> --deadline <time> \
        <code-dir>/deploy/cluster/cut_photo_truth_series.sh \
        <python> <code-dir> instance_211/release_series_with_back_extension.tsv 211 <src> \
        <measured> <photos> <revision> 3 [releases]

   ``[releases]``, comma-separated (``125,142`` for the version-2 pilot), limits the job
   to those releases of the list: the others are neither built nor waited for, and the
   summary names those alone.

   Each release is built once its ``.verified`` marker is there and every file it names
   is on disk (a marker naming a missing file is waited on: the stream fetches that
   release again). Its GAF must hash to the fetched sha256, then the truth-only passes
   of ``cut_photo_truth.sh`` run, then the **secondary-accession pass**, which streams
   the paired archive's Swiss-Prot flat file (``uniprot_sprot.dat.gz``) and writes
   ``secondaries.tsv`` (each secondary accession with its primary) and
   ``protein_existence.tsv`` (each entry's protein existence level), whose sha256 the
   photo manifest lists, with ``merge_identity`` saying where the photo's merges come
   from. An archive without the flat file gives no tables and records the fallback,
   ``accession_chains_only``; the job's last lines name each such release
   (``FALLBACK``). A loaded photo runs this pass alone: its photo manifest was written
   when it was built, so its two tables' sha256 are recorded in its ``snapshot.json``
   only (``merge_identity.outputs``), beside the sha256 of the archive fetched again
   (``uniprot.archive_sha256``). The store builder must compare that sha256 with the
   archive the loaded photo's own manifest names (``sources.uniprot.archive_sha256``)
   before it reads the tables. A photo already built into ``<photos>/<release>`` by
   ``cut_photo_truth.sh`` (a pilot) is taken as built: the secondary-accession pass runs
   on it, then its manifest pass again, keeping the revision the photo manifest names;
   ``snapshot.json`` records that revision under ``photo.revision`` and the series
   job's as its own ``revision``.

   **The photo companion** (ontology and annotation history, section 4.3; decisions B1
   (a) and B2 (a)) follows every photo that ended ``complete`` or ``refused``, a loaded
   photo's included: one more read of the same GAF, which must hash as fetched, into
   ``<photos>/<release>/companion/``: ``entries.parquet`` and ``row_extras.parquet`` (the
   member rows' columns the photo drops, by row identity), ``other_objects_rows.parquet``
   (every line of an object outside UniProtKB, all seventeen columns), the census
   (``census.parquet``: every line by database, code, assigner, reference class, with/from
   prefixes, qualifier, aspect, object type, extension relations, member or not and its
   width; never the date), ``applied_mappings.parquet`` (the IEA and IBA rows by code,
   reference, with/from item, GO id and negation, with their accession runs) and
   ``companion.json`` (each file's sha256, the GAF's, the photo's ``rows.parquet``'s and
   the checks). Beside them, the any-row file of the list's declared set,
   ``gaf_presence.<list>.parquet`` (``lattice`` for the lookback lattice, ``series`` for
   the series lists): the accessions of the release's paired Swiss-Prot and the members
   of it and of every earlier snapshot of the declared list, each with whether the GAF
   holds a row for it and with the earliest declared release that put it there, which a
   store checks the set against (invariant 41). The pass waits until every earlier snapshot of the
   list has its ``snapshot.json``. A loaded photo's members are read from its own folder,
   named in ``<photos>/photo_folders.tsv`` (``<release><TAB><folder>``; any release not
   named there is ``<photos>/<release>``). When the companion of the same GAF is already
   there (the series reaching a lattice or loaded photo), the pass reads column 2 alone
   for the list's any-row file. Then ``companion.py verify`` checks it: the order-free
   identity digest of the GAF's member rows equals the one of the photo's
   ``rows.parquet`` (invariant 38), the census's member rows equal the photo's rows
   (invariant 39; that every census table sums to the data lines is a self-consistency
   check of the tables, each a marginal of one joint count), and every file hashes as
   recorded; it then writes ``verified.<list>.json``. An earlier snapshot whose photo
   ended failed adds no member to the set: the verified record lists it under
   ``set_skipped`` and the log says ``COMPANION_VERIFIED; set incomplete: skipped
   <release> (failed)``, as a rebuilt photo would change the set. ``companion.json``
   records the pass's wall time and peak resident memory (``resources``). A companion that fails or does not verify is
   logged (``COMPANION_NOT_VERIFIED``), keeps its GAF on disk, and makes the job exit 1;
   the photo stays as it is. A release processed earlier whose companion is not
   verified for this list runs the companion alone, once the stream has its GAF again.

   Every release ends with ``<photos>/<release>/snapshot.json``: the list's row, the
   sha256 of the GAF, the archive and the GO file read, the photo manifest's sha256,
   status and revision, and the merge identity. Its status is ``complete``,
   ``refused`` (the photo was refused, for example for an unlisted evidence key, whose
   ``unknown_evidence.tsv`` it keeps; or the fetch refused a source; or the GO file is
   dated after the GOA date) or ``failed`` (a pass failed, its output in
   ``<measured>/<release>/passes.log``; or the download failed). A refusal or a failure
   is the release's own: the job goes on with the rest. It ends with one line per
   refused or failed release and why (naming ``unknown_evidence.tsv`` only when the
   photo has unknown evidence rows), then the companions verified of the photos complete
   or refused (``COMPANIONS verified <n> of <m>``), and logs ``TRUTH_PHOTO_SERIES_BUILT
   <photos>`` only when every release is complete with its companion verified. Exits: 0
   all complete, 3 some refused, 1 some failed, left half built or with a companion not
   verified, 4 the stream stopped (or the time limit struck while the job
   waited for a download) before every release was fetched, 2 refused before any pass.
   A time limit that strikes while photos are being built kills their builders: their
   folders are left half built, named ``partial``, and the job exits 1.

   Size the time request from the list, two to three times the measured time, with a
   ``--deadline``: a lattice fits in two hours with three builders; the 66 series
   releases are bound by the stream (about six hours of downloads) and need a longer
   request in a slower queue. Size the companion stage from the pilot's own measures
   (the ``companion pass exit ... in <n> s`` lines and each ``companion.json``'s
   ``resources``), scaled by the GAF sizes of the later releases, never from an
   estimate per gigabyte.

6. **Watch the deletions** in the stream's log. A raw GAF is deleted only once its
   snapshot manifest says ``complete`` or ``refused`` and names the GAF's sha256 as
   the one fetched (a loaded photo's names none: its companion's records do) AND every
   companion file read from it is verified for every declared list that holds the
   release (decision B1 (a)): a lattice or loaded photo's GAF stays after the lattice
   stream until the series stream has written its series any-row file. The log
   announces each deletion and records it with that sha256; a GAF kept is logged once
   with the reason (``KEPT``). A refused photo's GAF goes too (EBI remains its source).
   A failed photo's GAF is kept and holds its place in the window; once nothing has moved for
   ``SERIES_IDLE_SECONDS`` (six hours), the stream writes ``<src>/fetched/stream.stopped``,
   which ends the job too, and exits 4. An archive is deleted once every release that
   pairs with it has both its photo and this list's companion verified, the same bar the
   GAF keeps: the companion pass reads the archive for the paired Swiss-Prot accessions, so
   a complete photo alone is not enough. An archive let go on the photo alone deadlocked
   the run of 2026-12-16, because the build job then waited for a file the stream had
   already walked past and would not fetch again. GO files are kept.

7. **The GPAD and GPI census** (decision B13 (a), counts only, for the pilot's releases
   125 and 142). GOA publishes beside each GAF a GPAD file (one annotation per row, with
   its relation and an ECO id) and a GPI file (the gene products and their
   cross-references); ``gpad_gpi_pilot.tsv`` declares the pilot's with their sizes.
   Before the pilot's series job, fetch them on the login node::

      <code-dir>/deploy/cluster/fetch_gpad_and_gpi.sh <python> <code-dir> \
        instance_211/gpad_gpi_pilot.tsv 211 <src> <photos>

   which writes ``<src>/fetched/<release>.gpad.verified``. After a release's companion,
   the job counts the three files into ``<photos>/<release>/gpad_gpi_census/``
   (``gpad_census.py``: the rows of each, an order-free digest of the identity GPAD and
   the GAF share, the relations and negations, ECO ids beside the GAF's codes by
   reference class, isoform objects, extensions and property keys, GPI's object types and
   cross-reference prefixes, and which model-organism ids of the GAF's IBA rows the GPI
   names). Each file is read in the layout its version header names: GPI 1.1 (GOA's,
   nine columns with no DB column, the database in its ``!namespace`` header) or GPI 1.2
   (ten columns, DB first), and GPAD 1.1. Any other version, or a file without its version
   header, is refused before the GAF is read: the release's ``passes.log`` holds
   ``REFUSED: <reason>`` and the job logs the census's exit 2. Nothing is read into a store
   before the author's reading. A GPI 1.1 file without ``!namespace`` is refused too; after
   a refusal the GPAD and GPI files are kept (no census was written) and the next job
   tries again. Run the script again after the job: it deletes each file whose sha256 the
   census recorded. Time: the census of one release took about 3,000-3,100 s on the
   pilot's 125 (GAF about 1,100 s, GPAD about 1,900 s, GPI about 150 s; estimate after the
   per-row saving), so a job that runs the census of 125 and 142 beside their companions
   asks about 05:00:00 (two to three times the measure), not the script's 02:00:00.

**Recipes.** A release with a snapshot manifest is never built or fetched again as it
stands. In each recipe, stop the stream first if it is still running (its log's last
line is neither ``STREAM_DONE`` nor ``STREAM_STOPPED``), and delete
``<src>/fetched/stream.stopped`` if it is there.

- *Rebuild a complete or refused photo:* move ``<photos>/<release>`` aside, start the
  stream again, then submit the job. The stream finds the release's ``.verified``
  marker naming a GAF it deleted, deletes the marker (both logged) and fetches the
  release again; files still on disk are taken as already there.
- *Retry a release refused or failed at the fetch:* move ``<photos>/<release>`` aside
  (the job wrote its ``snapshot.json``), delete ``<src>/fetched/<release>.refused`` or
  ``.failed``, start the stream again, then submit the job.
- *Read a companion again:* move the companion folder ``<photos>/<release>/companion``
  aside, start the stream again, then submit the job. The stream fetches the GAF again if
  it was deleted, and the job runs the whole companion alone. Deleting only
  ``verified.<list>.json`` reads the list's any-row file again (one scan of column 2)
  when the companion is current; a companion whose own checks failed is never current
  and is read whole again.
- *Retry the history sources of a built photo:* when the completion of a marker failed
  (its release got ``.failed`` or ``.refused`` while its photo was already built), delete
  that file alone, start the stream again, then submit the job; the photo is not moved.

The homology table of a cut
---------------------------

ADR-D61. It is built from a photo that is already on the cluster, so nothing is
downloaded but the MMseqs2 binary and no data is sent.

1. **Fetch the pinned MMseqs2 on the login node.** Download
   ``mmseqs-linux-avx2.tar.gz`` of the release the record pins (``18-8cc5c``)
   and check it against the digest GitHub publishes for the asset. Unpack it and
   take the sha256 of ``mmseqs/bin/mmseqs``: the job refuses any other binary.
2. **Ship the code** with ``send_builder_code.sh`` at a merged integration
   revision. The homology builder and its job are in ``builder_files.txt``.
3. **Measure first.** Submit ``homology_build.sh`` with a SAMPLE, for example
   10,000 queries against the bank of 211. Its manifest says ``measurement`` and
   the platform never loads it. Size the full jobs from its time, memory and hits
   per query, keeping each job under two hours.
4. **Build each cut**, with the author's word for parallel jobs::

     sbatch -p cpu_partition --constraint=cpu homology_build.sh PYTHON CODE_DIR \
       PHOTO_DIR OUT REVISION MMSEQS_BIN MMSEQS_SHA256

   The job writes ``queries.fasta``, ``bank.fasta``, ``hits.parquet`` and
   ``homology.json``. Only ``hits.parquet`` is an output; the FASTA files are
   recorded by their sha256 and can be deleted.
5. **Fetch** ``hits.parquet`` and ``homology.json`` and check the output against
   the manifest before loading.

The homology diagnostics of the toy windows
-------------------------------------------

The literature ladder's toy (ADR-D67) asks whether a pool-restricted search finds what
the homology tables hold: each toy window's targets are searched against the level-1 pool
of the photo of the cut that opens the window (the members entered by truth, as the
platform's level-1 declaration chooses them), with MMseqs2's defaults as the tables ran
(``mmseqs2-defaults``) and with ``-e 10 --max-seqs 500``, a BLAST-like breadth
(``blast-like-breadth``): eight searches for the four toy windows, in one CPU job. The
photos are already on the cluster; the only data sent are the targets' md5 lists, and
nothing is loaded.

1. **Send the targets' md5 lists** into one folder on the cluster, one file per window
   named by the cut that opens it (``<cut>.md5``), one sequence md5 per line, each send
   logged with its sha256.
2. **Submit the job** from the shipped code, with the pinned MMseqs2 binary::

     sbatch -p cpu_partition --constraint=cpu -c 16 --mem=32G -t 00:30:00 \
       homology_diagnostics.sh PYTHON CODE_DIR OUT REVISION MMSEQS_BIN MMSEQS_SHA256 \
       TARGETS PHOTO_DIR [PHOTO_DIR ...]

   It refuses an ``OUT`` that already holds a run, a list line that is not an md5, a
   list no photo reads and a target md5 the photo lacks (exit 2); a missing input exits
   1 and a search that failed 3. It writes ``<cut>/targets.fasta`` and
   ``<cut>/pool.fasta`` (recorded by their sha256), ``<cut>/<setting>/hits.parquet``
   and ``diagnostics.json``, which is its manifest: per cut, the pool's size and the
   sha256 of its sorted md5 list (to compare with the level-1 set the platform declared
   at that cut); per setting, the hits, the targets with hits, the hits per target and
   the top hit's identity as quantiles; and the targets whose top hit differs between
   the two settings.
3. **Fetch** ``diagnostics.json`` with its sha256 once the log ends with
   ``HOMOLOGY_DIAGNOSTICS_BUILT <OUT>``, which it does only when the report says
   ``complete``.

The embedding bank of the photos
--------------------------------

ADR-D62. Every member sequence of the photos already on the cluster, embedded
with one configuration per card, so nothing is downloaded but the models' weights
and no data is sent but the recipes.

1. **Build the environment on the login node**, once. A virtual environment with
   the stage-1 regime (torch ``2.11.0+cu130`` and torchvision ``0.26.0+cu130``
   from PyTorch's cu130 index, transformers ``4.48.1``, tokenizers ``0.21.4``,
   esm ``3.2.1.post1`` installed without its torchtext requirement, httpx,
   sentencepiece, pyarrow, numpy), then protea-contracts at the commit
   protea-backends pins, and protea-backends at a commit with
   ``embed_chunks_padded``. Keep the environment's ``pip freeze`` beside it.
2. **Fetch the weights on the login node**, each at a fixed revision (the one the
   development node pins, or the hub's current one, recorded). Point each
   repository's ``refs/main`` in the cache at that revision, so an offline
   ``from_pretrained(name)`` loads exactly that snapshot. The jobs set
   ``HF_HUB_OFFLINE=1``.
3. **Ship the code** with ``send_builder_code.sh`` at a merged integration
   revision, and copy ``recipes.json`` into the bank directory. The file holds
   the configurations exported from the platform, each with its id; every pass
   refuses a recipe that does not derive its id.
4. **Prepare** in one CPU job::

     sbatch embedding_bank_prepare.sh PYTHON CODE_DIR BANK_DIR 8000000 \
       PHOTO_DIR [PHOTO_DIR ...]

   It writes ``sequences.parquet`` (one row group per shard), ``shards.json`` and
   ``prepare.json``.
5. **Measure first.** One ``compare`` job per configuration on the card the bank
   will use::

     sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 8 --mem=64G \
       -t 00:30:00 embedding_bank.sh PYTHON CODE_DIR BANK_DIR HF_HOME REVISION \
       CONFIG_ID compare 2000 65536

   Read the gap and both speeds in ``compare-<config>-<job>.json``, and size the
   full jobs from the padded speed.
6. **Embed** each configuration over ranges of shards, one card per job::

     sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 8 --mem=64G \
       embedding_bank.sh PYTHON CODE_DIR BANK_DIR HF_HOME REVISION CONFIG_ID \
       embed FIRST LAST TOKEN_BUDGET

   A job stops before a shard it could not finish by its limit and exits 4.
   Submit the same range again and it resumes; done shards are skipped.
7. **Write the manifest** once every shard is there::

     sbatch -c 2 --mem=8G embedding_bank.sh PYTHON CODE_DIR BANK_DIR HF_HOME \
       REVISION CONFIG_ID manifest

   It exits 3 when refused: a shard missing or changed, a vector that is not
   finite, or shards computed under two revisions, software sets or cards.
8. **Fetch** ``bank-<config>.json`` and ``vectors/<config>/`` and run
   ``load_embedding_bank`` with the manifest's sha256. It verifies everything
   again before writing, then loads shard by shard and can be rerun.

The own segment encoder's bank
------------------------------

The segment encoder (``jepa-segments``, ``protea.core.own_encoder``) is trained on
the cut of a complete lexicon bank (ADR-D63), and its vectors join the photos' bank
directory as one more configuration's bank. It reads no label and no protein
language model. For an instance it is pretrained on a declared UniRef50 sample of
the last UniProt release before the cut and, only if needed, fine-tuned on the
photos' members (ADR-D67, decision 3): that path, from the release's archive to
the pretrained encoder, with every single-job command, is
``deploy/cluster/own_encoder_pretraining.md``. The steps below train on the photos'
members (``CORPUS`` a member list), from scratch or, with a pretrained encoder's
folder as the last argument of ``train`` and ``sample``, as a fine-tune; ``CORPUS``
``uniref50`` instead reads the whole sample whose population ``BANK_DIR`` holds.

1. **Declare the training population** as a file of member md5s, one per line: for
   the instance of a cut, the members of the photos up to that cut (for instance
   211, the photos of 160, 177, 194 and 211). Its sha256 is the population's
   declaration; the encoder's record repeats it.
2. **Measure first** with a five-minute ``sample`` job, the first five minutes of a
   plan of ``PILOT_STEPS`` steps (a guess of the training's plan: it shapes the
   sample's curve, not its rate); it records the held-out loss every minute, the
   steps per minute and the tokens per second, the card's and the training
   process's peaks, and a profile of 20 steps in
   ``ENCODER_DIR/sample-<run>/own-encoder.json``, whose status is
   ``measurement``::

     sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 16 --mem=16G \
       -t 00:15:00 own_encoder_bank.sh PYTHON CODE_DIR BANK_DIR lexico-93k \
       ENCODER_DIR REVISION sample CORPUS PILOT_STEPS 5

   The whole lexico-93k cut (2,523,987 sequences, 9,632,941 segments) loads in
   about 4 seconds and 1.3 GB on the desktop's CPU.

3. **Train** for the plan, ``PLAN_STEPS`` steps: the minutes of training it is
   given (the laboratory's 55) times the sample's ``progress.steps_per_minute``,
   rounded down to a thousand. The learning rate and the target's momentum are
   functions of the step, so the encoder is regenerated from its record. The
   memory is the sample's ``host_peak_gb`` times 1.5 (the log's peak memory also
   counts the pages the draw workers share with the training process) and the
   limit the plan's minutes plus the measured tail::

     sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 16 --mem=MEM \
       -t 01:15:00 own_encoder_bank.sh PYTHON CODE_DIR BANK_DIR lexico-93k \
       ENCODER_DIR REVISION train CORPUS PLAN_STEPS 65

   A job that runs out of time first, or gets the time limit's SIGTERM, saves its
   state and exits 4: submit it again and it resumes from ``state.pt`` at the next
   step of the same plan, under the same seed, corpus, lexicon and start (the state
   is also saved every 20 minutes). A SIGTERM while the job loads its corpus or
   writes its files ends it with 143: submit it again too (the weights and the
   record are written whole).
   One job trains in a folder at a time: a second one is refused (exit 2) while
   the first holds the folder's ``training.lock``.
   The run writes ``encoder.npz`` and ``own-encoder.json`` (status ``complete``,
   final), whose ``model_name`` is ``jepa-segments/<sha256 of encoder.npz>``; the
   record lists every job in ``jobs``.
4. **Vectors**: one shard first (``FIRST`` equal to ``LAST``)::

     sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 8 --mem=16G \
       -t 00:15:00 own_encoder_bank.sh PYTHON CODE_DIR BANK_DIR lexico-93k \
       ENCODER_DIR REVISION vectors ENCODER_SHA256 0 0

   then the rest of the bank's shards (1 to 156 in the photos' bank of cuts 160 to
   227), one job at a time. A job stops starting shards after 55 minutes and exits
   4 when shards are left: submit the same command again (143, the time limit's
   signal, the same), and it skips the shards done. The job that leaves no shard
   missing writes ``bank-<config>.json`` (exit 0, or 3 when refused)::

     sbatch -p gpu_partition --gres=gpu:1 --constraint=b200 -c 8 --mem=16G \
       -t 01:15:00 own_encoder_bank.sh PYTHON CODE_DIR BANK_DIR lexico-93k \
       ENCODER_DIR REVISION vectors ENCODER_SHA256 1 156

5. **Fetch** ``bank-<config>.json``, ``vectors/<config>/`` and the encoder's
   record, ``ENCODER_DIR/own-encoder.json``, whose sha256 must be the manifest's
   ``own_encoder.training_record_sha256`` (``<config>`` is
   ``protea.core.own_encoder.configuration_id`` of the encoder's sha256).
6. **Register the configuration** through ``POST /embeddings/configs`` with the
   body ``protea.core.own_encoder.configuration`` returns for the encoder's sha256
   and that record (backend ``own-encoder``, no training release: the encoder fits
   no annotation); the platform derives the same ``<config>``.
7. **Load**: run ``load_embedding_bank`` with the manifest's sha256, as for any
   bank. ``deploy/cluster/own_encoder_pretraining.md`` gives every command of
   these three steps.

The residue word fingerprint and a weighted cosine fusion
---------------------------------------------------------

Two label-free banks need no card and no model. They run on the processors of a
machine with PROTEA installed, over a copy of the photos' bank folder, and not on a
cluster node: neither module is among the files ``builder_files.txt`` ships, and
the fusion reads the leakage guard, which imports the platform's tables. Each run
first checks the folder's population: ``sequences.parquet`` and ``shards.json``
must hash to the sha256 its record, ``prepare.json``, names for each.

1. **The residue word fingerprint** (``protea.core.residue_word_fingerprint``,
   backend ``residue-word-fingerprint``): the counts of each protein's words of
   three consecutive residues of the 20 standard amino acids (8,000 words), folded
   into ``--width`` dimensions (1,024) by signed feature hashing drawn from
   ``--seed`` (0), at unit length. A protein without any word has a zero vector,
   and so does a protein whose words' signed counts cancel in the folding; the
   manifest's block counts and names each apart (``without_words`` and
   ``folded_to_zero``)::

     python -m protea.core.residue_word_fingerprint --bank BANK_DIR \
       --run-id RUN_ID --revision REVISION [--first FIRST --last LAST]

   A range writes its shards and skips the shards done; the run that leaves no
   shard missing writes ``bank-<config>.json`` (exit 0, 3 when refused; 2 when
   the population is not the one ``prepare.json`` records, before anything is
   written).
2. **A weighted cosine fusion** (``protea.core.weighted_cosine_fusion``, backend
   ``weighted-cosine-fusion``) joins complete banks of the same population in the
   same folder, each named by its configuration, its share and the sha256 of its
   ``bank-<config>.json``::

     python -m protea.core.weighted_cosine_fusion --bank BANK_DIR \
       --part CONFIG_ID SHARE MANIFEST_SHA256 --part CONFIG_ID SHARE MANIFEST_SHA256 \
       --run-id RUN_ID --revision REVISION

   Each part's vector is scaled to unit length and then by the square root of its
   share; the shares sum to one, so the cosine of two fused vectors is the shares'
   weighted sum of the parts' cosines. Before anything is written, the run refuses
   (exit 2) a population that is not the one ``prepare.json`` records, and a part
   whose manifest does not hash to the named sha256, is not complete, covers other
   photos or another population, does not hold every shard ``shards.json`` lists
   with its rows, has a shard file that is missing or does not hash as its manifest
   recorded, or has a backend in the leakage guard's ``FITTED_BACKENDS``. Each
   fused shard's record names the part shards it read and the run's record the
   part banks, so the manifest is refused (exit 3) when a shard or a run read
   other part banks than the named ones.
3. **Register and load**: ``POST /embeddings/configs`` with the body the module's
   ``configuration`` returns (``residue_word_fingerprint.configuration(width,
   seed)``; ``weighted_cosine_fusion.configuration(parts, part_names)``, the parts
   in the order of the ``--part`` arguments), whose id is the bank's ``<config>``,
   then ``load_embedding_bank`` with the manifest's sha256, as for any bank; the
   loader refuses a fusion whose manifest names a fitted part.

The standardised residue words, counted at search time
------------------------------------------------------

The standardised residue words (ADR-D71) have no bank: nothing runs on the cluster or
over a bank folder. A photo's word statistics are computed inside the platform once,
and every search counts the words of its donors and queries from their sequences.

**Before the first words run, the workers' protea-method.** The words search with
protea-method ``f29816af`` (0.4.0) or later (``protea_method.fused_cosine.fused_unified_knn``
and ``protea_method.pipeline.predict_from_neighbours``, its public names), the revision
``pyproject.toml`` pins.
The workers' venv must take it before they restart: ``scripts/deploy.sh`` carries on
when ``poetry install`` fails (a network error, for example) and restarts the stack on
the venv it had. A worker on an older protea-method still imports the operation catalog
and runs every other configuration; it refuses a words run, before its prediction set
exists, naming the revision it needs. Check the venv before submitting:
``python -c "from protea_method.pipeline import predict_from_neighbours"``.

1. **The statistics of the photo**: submit ``compute_residue_word_statistics`` with the
   photo whose members are the population (``{"cut_photo_id": "<photo>"}``, a job on
   ``protea.jobs``). It streams the photo's distinct member sequences from the store in
   the order of their length and then their md5, checks each against its md5, sums
   them in batches of 16,384, and puts in the artifact store the statistics and their
   record (``residue-word-statistics/<sha256>/``) and the declaration of the
   configuration over them (``standardised-residue-words/<sha256>/declaration.json``).
   Asking again for the same photo writes nothing new. Measured at the photo of cut
   211 loaded in a test database (1,530,992 members, 1,331,813 member sequences,
   3,177,713 population words): 80 seconds and 0.7 GB above the process, and the
   sha256 the photo's files give
   (``e1e3ae2f682e41d567a3dfbc3070bd2d247c659d55ef69cb24d596779693077c``).
2. **Register the configuration** through ``POST /embeddings/configs`` with the job's
   ``configuration`` (backend ``standardised-residue-words``, kind ``pretrained``, no
   training release); the platform derives the id the job names
   (``embedding_config_id``).
3. **Search**: ``predict_go_terms`` with that configuration over an annotation set the
   same photo loaded, with ``metric`` ``cosine``, ``search_backend`` ``numpy`` and
   neither ``embedding_transform`` nor ``compute_v6_features``; the coordinator refuses
   anything else before the prediction set exists. ``aspect_separated_knn`` true runs
   one search per GO aspect among the donors that hold a term of it, as the dense path's
   aspect-separated retrieval (ADR-D73, decision 9). The batch worker counts the pool's
   words once per process and keeps them as it keeps a dense pool: 12 bytes per
   (protein, population word) entry. Measured at the photo of cut 211 loaded in a test
   database, every member with a sequence a donor (1,530,979 donors, 755,773,640
   entries), with 2,100 queries in three batches: the pool was counted in 65 seconds
   into 8.6 GB, the first batch took 131 seconds and 9.5 GB above the process, and the
   second, of 1,024 queries over the counted pool, 55 seconds.

The lexicon theme mass, stored sparse
-------------------------------------

The lexicon theme mass (``protea.core.lexicon_theme_mass``, backend
``lexicon-theme-mass``, ADR-D72) is a label-free bank read from a lexicon bank instead of
the sequences: each protein's theme mass under the lexicon, the share of its length each
theme explains, as the lexicon bank's ``mass`` pass wrote it. It is stored as it is, in
``sequence_embedding.sparse_embedding`` (``sparsevec``), and searched by the exact cosine
of the masses. It runs where the fingerprint runs: on the processors of a machine with
PROTEA installed, over a copy of the photos' bank folder that holds the lexicon bank in
``lexicon/<name>/``, and not on a cluster node (the module is not among the files
``builder_files.txt`` ships).

**Before the first load, the schema.** The sparse column comes with the migration
``505c5f2ea47b``, which needs pgvector 0.7.0 or later in the database (it stops, changing
nothing, otherwise, naming ``ALTER EXTENSION vector UPDATE``) and rewrites no row: it adds
the columns, drops ``embedding``'s NOT NULL and validates the one-vector check with one
read of the table's heap (0.22 to 0.24 seconds measured on 1.7 GB of heap held in memory;
the development store's heap is 17 GB). Its first statement on the table locks it until
it commits, and each direction waits ten seconds at most for a lock (``SET LOCAL
lock_timeout = '10s'``): past that it fails and rolls back, the revision unchanged, and runs
again once the lock is free. So it runs at a pause, with nothing holding the table: on the
development platform, stop the API and every worker, then the deploy step ``alembic upgrade
head`` (``deploy/dev/README.md``, "The schema"), then start every unit again. On the public
instance, its follower (ADR-D68) stops for the author's word on two counts: the migration
touches ``sequence_embedding``, a table over 1 GiB, and runs SQL the follower's audit
cannot read (the ``sparsevec`` guard's ``op.get_context()`` and its two reads of the
catalog). The audit also rates the downgrade unsafe, so a deploy that fails after the
migration leaves the new schema in place; the previous code runs on it (the server default
fills ``vector_storage``, and a dense row satisfies the one-vector check). The workers
search with protea-method ``f29816af`` or later, as the standardised residue words do.

1. **The bank**: one shard per population shard, holding each protein's mass as the mass
   pass wrote it: ``md5``, ``themes`` (int32, strictly ascending) and ``shares`` (float32,
   the pass's half-precision values converted exactly). The configuration is one per
   lexicon (``model_name`` ``lexicon-theme-mass/<sha256>``, the sha256 of its
   declaration: ``lexicon_sha256``, the lexicon's sha256; ``theme_count``, 32,768, the
   command's ``--theme-count``; and ``mass``, the mass pass's definition). The manifest's
   block ``lexicon_theme_mass`` repeats the ``theme_count`` and counts the themes held
   (``themes_held``, ``most_themes_held``). A protein without mass keeps a row with no
   entry, which the block counts and names (``without_mass``)::

     python -m protea.core.lexicon_theme_mass --bank BANK_DIR \
       --lexicon-bank NAME --lexicon-bank-sha256 LEXICON_BANK_MANIFEST_SHA256 \
       --run-id RUN_ID --revision REVISION [--first FIRST --last LAST]

   Before anything is written, the run refuses (exit 2) a population that is not the
   one ``prepare.json`` records, and a lexicon bank whose ``lexicon-bank.json`` does not
   hash to the named sha256, is not complete, covers other photos or another
   population, does not hold every shard of ``shards.json`` in its mass pass with its
   rows, or has a mass shard that is missing or does not hash as recorded. A mass shard
   whose md5s are not its bank shard's, whose themes and shares do not pair up, that
   names a theme outside the theme count, or that holds what a ``sparsevec`` cannot
   (themes that do not ascend strictly, a share that is not positive and finite, more
   than 16,000 themes in one protein) stops the run there (exit 2). Each shard's record
   names the mass shard it read and the run's record the lexicon bank, so the manifest
   is refused (exit 3) when a shard or a run read another lexicon bank than the named
   one, or wrote under another declaration or theme count. A range writes its shards
   and skips the shards done, and the run that leaves no shard missing writes
   ``bank-<config>.json``, with ``vector_storage`` ``sparse``.
2. **Register and load**: ``POST /embeddings/configs`` with the body
   ``lexicon_theme_mass.configuration(lexicon_sha256, theme_count)`` returns (the lexicon's
   sha256 as the lexicon bank's manifest names it; ``vector_storage`` ``sparse``),
   whose id is the bank's ``<config>``, then ``load_embedding_bank`` with the manifest's
   sha256, as for any bank. The loader refuses a bank whose storage is not its
   configuration's and a shard holding a null among its themes or shares, and copies each
   shard into ``sparse_embedding`` in pgvector's binary form, so the store returns the
   shards' entries bit for bit.
3. **Search**: ``predict_go_terms`` with that configuration, with ``metric`` ``cosine``,
   ``search_backend`` ``numpy`` and neither ``embedding_transform`` nor
   ``compute_v6_features``; the coordinator refuses anything else before the prediction
   set exists, and ``aspect_separated_knn`` true searches each GO aspect among its own
   donors (ADR-D73, decision 9). The batch worker reads the pool once per process and
   ranks the donors with protea-method's ``SparseCosine``. Measured on all of
   lexico-93k's mass pass (2,523,987 proteins, 24,913,654 entries), a process holds 495
   MB more once the pool is built (the CSR 199.7 MB, the accessions 196 MB) and peaks
   725 MB above its start while it builds it, in 11 seconds: about 0.3 GB kept and 0.45
   GB at the peak at a cut's 1.1 to 1.5 million donors. Each batch's
   ``predict_go_terms_batch.stored_sparse`` event counts its queries without mass
   (``queries_with_an_empty_vector``), which get the first ``k`` donors at distance 1.
   Every other reader of stored vectors (the space statistics, the exports, a learned
   encoder, a supervised head, the classifier, the ProtST transfer) refuses the
   configuration by name, and the readers of a bank's ``vector`` column on disk (the
   weighted cosine fusion's parts, a supervised head's training) refuse the bank.

The fused exact cosine
----------------------

The fused exact cosine (``protea.core.fused_exact_cosine``, backend ``fused-exact-cosine``,
ADR-D73) stores no vector: a run ranks every donor by the weighted sum of its components'
exact cosines, ``sum_i w_i * cosine_i``, in one pass of protea-method's
``fused_cosine.fused_unified_knn``, and votes with ``pipeline.predict_from_neighbours``. Its
components are configurations already in the store (``dense`` ones, such as Ankh base, and
``stored-sparse`` ones, such as the lexicon theme mass) and the standardised residue words,
named by their kind and resolved to the words configuration of the run's photo. It runs on
the batch worker, as the words and the theme mass do, with protea-method ``f29816af`` or
later.

1. **The declaration**: the components and their weights, positive, finite and summing
   to one within 1e-9 (they are never rescaled)::

     python -m protea.core.fused_exact_cosine \
       --component dense=0.5@ANKH_BASE_CONFIG_ID \
       --component standardised-residue-words=0.3 \
       --component stored-sparse=0.2@THEME_MASS_CONFIG_ID \
       [--pick-record-sha256 SHA256 --last-release-read RELEASE]

   It writes ``fused-exact-cosine/<sha256>/declaration.json`` into the artifact store and
   prints the body of ``POST /embeddings/configs`` (``model_name``
   ``fused-exact-cosine/<sha256>``, kind ``pretrained``). Its description names each
   stored component by its configuration id and the ``model_name`` the platform's
   database holds for it, read by id before the declaration is written, so the command
   reaches the database its settings name as well as the store; only a component whose
   configuration the database lacks is described as unnamed. Weights picked by F on the
   fitting windows name the pick's record and the last release whose labels it read; the
   leakage guard then holds the configuration as fitted on that release (picked through
   211: scored on 211->227, refused on 194->211), and the window summary shows the same
   verdict. Weights declared by hand name no pick, and must not be copied from a pick:
   a declaration without a pick whose weights were read off a pick's grid would carry
   the pick's labels past the guard. Until the pick's record lands, its sha256 is
   checked for its form only; then the declaration and the guard verify that the store
   holds the record, that it hashes to its name, and that the last release read is at
   least its windows' latest end. A declaration the store holds in any bytes other than
   its canonical form is refused.
2. **Before a run**: when the declaration includes the words, every window's photo
   needs its words configuration (the words section above). Every component must hold
   exactly the donors of the pool, the first dense component's (else the first stored
   sparse one's, else the words'), both ways: the coordinator writes the pool's donors
   once and counts the donors a component has no row for and the admitted donors it
   holds that the pool lacks, and refuses the run on either, naming how many and the
   first, before the prediction set exists. Load the missing rows (a bank's missing
   shards, ``compute_embeddings``) and submit again; a dense component embedded in
   chunks is refused. It then estimates the pools (twice over for an aspect-separated
   run) and refuses an estimate above ``operation.exact_pool_memory_share`` (0.8) of
   ``operation.batch_worker_memory_gigabytes`` (44, the batch worker's cap): raise the
   cap only with the unit's ``MemoryMax``.
3. **Search**: ``predict_go_terms`` with the fused configuration and the options every
   exact search takes (``metric`` ``cosine``, ``search_backend`` ``numpy``, neither
   ``embedding_transform`` nor ``compute_v6_features``), over the whole pool or, with
   ``aspect_separated_knn`` true (the reference Ankh base reading's setting), one fused
   search per GO aspect among the donors that hold a term of it. Each batch's
   ``predict_go_terms_batch.fused_exact_cosine`` event counts each component's queries
   with a zero vector, and the pool's event gives each component's megabytes.

Measured on 2026-12-05 at the photo of cut 211 (1,502,103 donors under the ladder's donor
policy), on copies of the development store's data read without writing, with Ankh base
(half precision, 768 dimensions), the words of the photo (3,177,713 population words) and
lexico-93k's theme mass, weights 0.5, 0.3 and 0.2, ``k`` 30, four workers, 2,100 queries
drawn from the pool (a window's query set holds 2,095 to 2,153): the pools take
10.64 GB (Ankh base 2.15 GB, read from the disk cache in 2 seconds; the words 8.38 GB,
749,636,848 entries, counted in 104 seconds; the theme mass 0.11 GB, 13,496,817
entries, in 26 seconds, no donor without a row). The search took 194 seconds (23
minutes of processor time) and the process peaked at 14.1 GB, so it fits the batch
worker's 44 GB cap without streaming beyond protea-method's blocks. The words dominate
both the memory and the time. Aspect by aspect, over the same pools and queries (each
aspect's donors the dense path's own per-aspect indices of the Ankh base pool: F
1,097,436, P 1,163,168, C 1,175,354), the three searches took 185, 227 and 200 seconds,
and each aspect's rows, 7.8 to 8.6 GB, were copied from the pool's in 2 to 29 seconds:
648 seconds in all, about 2.7 times the unified search, with the process at 22.8 GB at
its peak, the pools and one aspect's copy. Keeping the three aspects' copies would hold
about 25 GB more, which is why an aspect's rows are copied for each batch and let go.

The run at 211, measured
------------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - What
     - Measured
   * - GOA 211 (16,551,869,595 bytes)
     - fetched in 952 s in 8 parts; sha256 ``b5c7eb18...``
   * - Swiss-Prot 2022_03 (1,553,168,496 bytes)
     - fetched in 19 s, md5 checked
   * - UniRef 2022_03 (189,698,335,699 bytes)
     - fetched in 829 s in 16 parts, never joined
   * - Knowledgebase 2022_03, with TrEMBL (157,495,106,389 bytes)
     - fetched in 1,407 s in 16 parts, never joined
   * - Build job, before neighbours were members (members, rows, sequences, manifest)
     - 57 minutes on 8 cores (members 15, rows 40); peak memory 8.7 GB
   * - That photo
     - 172 MB: 662,192 members (568,002 in Swiss-Prot), 9,995,432 member rows,
       566,809 clustered superset proteins
   * - Its load in the dev database
     - 34 minutes: 9,498,933 annotation rows (the GAF lines that differ only in
       with/from, assigned_by or date are one row), every one given by SQL the
       channel the builder gave it
   * - The annotated neighbours (one job, 30 minutes, 11.5 GB)
     - 868,800 of the 38,151,372 cluster members outside the base, with 13,604,622
       GOA 211 rows; with them the photo has 1,530,992 members
