Storage: Postgres, the artifact store and the file banks
========================================================

Three places hold the platform's data on the development node: Postgres (the
store of record), MinIO (the artifact store) and plain files (the banks' shards
and the caches). This page records their sizes on 2026-11-30 and where storage
makes computation expensive.

.. contents:: On this page
   :local:
   :depth: 1

The shared annotation table
---------------------------

**Approach.** A cut photo is built per cut on the cluster, checked by its
manifest's sha256 and loaded into ``cut_photo_member`` and the shared annotation
table ``protein_go_annotation``. Every annotation set lives in that one table;
reads select a set by its identifier.

**Measured.** The table holds 113,487,299 rows across six annotation sets; photo
211 has 1,530,992 members. Building a photo took about 1.5 hours per cut on the
cluster (download 16 minutes, measurement 14, build 56; 2026-11-16).

**Limits.** Without partitioning, any read of one set's rows that the planner
cannot serve from an index scans all six sets. That is why donor admission costs
about 100 s per evaluation whatever the pool's size, and why it grows with every
photo loaded (:doc:`retrieval`). Storing each row's evidence channel at load and
partitioning the table by annotation set are the structural levers.

Postgres on the development node
--------------------------------

**Configuration** (``deploy/dev/quadlet/protea-dev-postgres.container``):
PostgreSQL 18 with pgvector, a 3 GiB memory ceiling, ``shared_buffers`` 768 MB,
``effective_cache_size`` 2 GB, ``work_mem`` 16 MB and ``temp_file_limit`` 100 GB.

**Measured.** On 2026-11-30 the unit sat at its ceiling (current and peak memory
equal to the 3 GiB limit, ``systemctl``). The admission query of one pool read
60.8 GiB from disk and spilled its sort to 5.3 GiB of temporary files
(:doc:`retrieval`).

**Inferred.** No set's rows can stay in memory between evaluations, so repeated
pools never get warmer: every admission is bound by the disk, and large sorts
spill. After the admission fixes, sizing Postgres for the working set the ladder
touches (one photo's partition) and raising ``work_mem`` for admission and
evaluation transactions would follow; the memory split with production on this
node is the author's decision.

Vectors, twice
--------------

**Measured.** The eight banks are 47.8 GB of shards on the node (3.1 GB for
ESM-2 150M, 3.7 GB for Ankh base, 12.2 GB for ESM-2 3B), and the same 20,191,896
vectors (eight times 2,523,987) are loaded into Postgres's ``halfvec`` column;
loading took 625 s for Ankh base and 1,966 s for ProtT5-XL
(:doc:`embedding_banks`).

**Inferred.** The vectors alone are about 50 GB in Postgres (9,984 dimensions
across the eight configurations, two bytes each, 2,523,987 rows), before row
overhead and indexes.

**Where it matters.** Reference pools read the shards and queries read Postgres,
so both copies are live. A cold pool reads, hashes and decodes every shard of
its configuration's bank, not only its donors' rows: about 3.7 GB for Ankh base
and 3.3 times that for ESM-2 3B (inferred from the shard sizes). Verifying the
shards once per node, an index from sequence md5 to shard and row built once per
bank, and one named store of record would remove both the repeated reads and
the duplicate.

The artifact store
------------------

**Approach.** One MinIO bucket; every read is verified against the sha256 the
store recorded. Evaluations upload their working folders, and homology tables,
bank manifests, lexicon banks, weights and method evidence have prefixes of
their own.

**Measured** (apparent sizes on 2026-11-30): 68.0 GB in the development bucket.

.. list-table::
   :header-rows: 1
   :widths: 50 20 30

   * - Prefix
     - Size
     - Note
   * - ``eval_artifacts``
     - 51.07 GB
     - 425 results; 97 % copies of inputs (:doc:`evaluation`)
   * - ``homology``
     - 12.94 GB
     - Five cuts, 2.50 to 2.71 GB each
   * - ``model-weights``
     - 1.85 GB
     -
   * - ``lexicon-banks``
     - 0.89 GB
     - Two lexicons over the photos
   * - ``method-evidence``
     - 0.52 GB
     -
   * - ``segment-families``
     - 0.27 GB
     -
   * - ``eval_groundtruth``
     - 0.06 GB
     - Eight windows' persisted truth

**Limits and levers.** Storage grows linearly with readings, and the ladder
multiplies readings. Content-addressed inputs (one copy per window, keyed by
sha256) and compressed prediction files would make it grow with distinct
windows instead.

Disk and caches
---------------

**Measured.** The development node's system disk (982 GB, shared with
production) was 86 % full with about 138 GB free on 2026-11-30, against the
development floor of 100 GB. Each cold reference pool wrote 130 MB to 2.3 GB to
the pool cache (batch worker journal), which the toy driver deletes after the
pool's runs.

**Lever.** Most cold pools of a cut serve a single run; a payload that marks a
pool as single-use would skip the write and the delete.
