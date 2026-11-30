How PROTEA approaches cost
==========================

Four habits shape every computation in the platform: measure before a large run,
give every job a budget it cannot exceed silently, keep results exact where the
code promises it (and say where it does not), and name data by its content so
that work is reused rather than repeated. This page states each habit and the
records that show it working, or failing.

.. contents:: On this page
   :local:
   :depth: 1

Measure first
-------------

**Pilots before every large run.** A cluster stage measures a small, spread
sample of its population before the full pass is planned.

- The lexicon bank's pilot cuts slices of about 2 M residues each from shards
  placed by mean length, sixteen in the runbook, and projects the whole cut from
  them. Its first run on the UniRef50 sample spread eight slices over the shard
  numbers instead: it took 244 s and projected 59.9 B200-hours in 75 jobs of
  50 minutes (pilot record ``pilot-3871296.json``, job 3871296), and missed the
  long-sequence band. Where it was wrong, why, and how the slices are placed now
  is on :doc:`lexicon_bank`.
- The embedding banks were preceded by one pilot per model on 2,000 sequences,
  run both one by one and in padded batches, recording both speeds and the gap
  between the two vectors (the eight ``compare-*.json`` records on the
  cluster). The full banks started only after the author read those numbers.
- The toy literature ladder runs every rung end to end on a few thousand
  targets per window before the full corpus does (ADR-D67, decision 14): its
  stages S4 and S5 are the source of most server-side numbers in this chapter.

**Profiles when a rate disappoints.** When the cut ran slower than hoped, one
pilot slice was profiled under ``torch.profiler`` on a B200 (job 3873375,
record ``profile-shard-516.json``), and four batch budgets were timed on the
eight pilot slices (job 3872903). The second measurement settled a decision:
larger batches gained 6.9 to 9.1 % and changed the bytes of the cut, so the cut
runs at the default budget.

**Records of every run.** Each cluster stage writes, per shard, its rows,
seconds, sha256 and run, and per run its budget, its environment (card, host and
the versions of PyTorch, Triton, NumPy and pyarrow), the shards done and left
and whether it stopped for time. Each server job writes events: the libraries
and code revision it ran with, then one event per phase (:doc:`measuring`).
Manifests refuse to join shards from different cards, software or lexicons, so a
per-card numeric difference cannot hide inside a bank.

**Regressions found by measurement.** The UniRef50 sample's first job decayed
from 19,585 to 5,587 entries per second and timed out after 34.9 M of 53.6 M
entries. The cause was CPython 3.14.0's cyclic garbage collector
(python/cpython#139951): with the collector paused, 20 M entries took 248 s
instead of 4,576 s, and the cluster environment moved to CPython 3.14.10 (#1327;
step log, 2026-11-29 06:00 and 10:47).

Budgets and guards
------------------

**Memory caps that fail fast.** Every development worker runs as a systemd unit
with a memory ceiling and no swap, so a job that does not fit fails at once
instead of crawling from swap. The first count map and the first whole-window
evaluation ran from swap under the default 2G and took 12 and 20 minutes for
about a minute of work each, which is why the ceilings were raised and swap
turned off (the workers' drop-ins, 2026-11-18). Today's ceilings:

.. list-table::
   :header-rows: 1
   :widths: 40 15 45

   * - Unit
     - Ceiling (systemd)
     - Why this size
   * - Prediction batch worker
     - 44G
     - ESM-2 3B's whole-window search peaked at 36.1 GiB of anonymous memory
       (2026-11-19); aspects are searched one at a time.
   * - Evaluation worker
     - 16G
     - A full-window evaluation was killed at 8G and peaked at 9.1 GB at 24G.
   * - Training worker
     - 8G
     - Count maps and fits; see :doc:`calibration` for why fits on a full
       window will not fit.
   * - Postgres
     - 3G
     - Sized with ``shared_buffers`` 768 MB and ``work_mem`` 16 MB; see
       :doc:`storage`.
   * - The development slice
     - 50G
     - The whole stack, beside production on the same node.

**A disk floor.** Every development unit runs a disk gate before it starts and
refuses below 100 GB free on the disk it shares with production
(``deploy/dev/protea-dev-disk-gate.sh``).

**Checks before each job.** The toy ladder's driver projects each job's memory
from a recorded peak and checks it against the slice's 48 GiB budget, checks the
disk against the 100 GiB floor with a margin for the job's growth, and samples
the worker's memory while the job runs. Its state file keeps every check and
every sample.

**Single, self-stopping cluster jobs.** Cluster work runs as single-card jobs
under the two-hour limit of the short queue, at most eight cards per user. A
lexicon job stops before a shard that would not fit (elapsed time plus 1.25
times its slowest shard beyond 6,600 s), exits with code 4 and is submitted
again; shards already written are skipped. The segment encoder's training saves
its state and stops on the cluster's termination signal, and a folder lock keeps
two jobs from writing the same output.

**Request budgets.** The front page gives each API read 2.5 s and keeps the
answer 300 s; aggregate endpoints cache their answers for five minutes. When a
cold aggregate takes longer than that budget, the page shows a dash
(:doc:`serving`).

Exactness first
---------------

**Ports checked against the laboratory.** Code that moved from the laboratory
into the platform is checked against the laboratory's output before it is used.

- The lexicon decoder cuts 299 of 300 sampled proteins of photo 211 exactly as
  the laboratory does (labels, starts, columns and score; the 300th is too long
  for the 12 GB card the check ran on). Its theme mass agrees within one
  half-precision step: 279 of 300 rows identical, largest difference
  2.44e-4, no row beyond 1e-3 (record ``paridad-lexico-93k.json``, 2026-11-17).
- The segment encoder's port gives identical initial weights, an identical
  draw and an identical loss on seeds 0, 1 and 7 (difference 0.0; records
  ``port-check-3ca1adc-seed{0,1,7}.json``).
- The exact neighbour search runs a float32 first pass whose error is bounded
  (Higham's ``gamma_d``) and lets float64 decide on the shortlist, so its
  neighbours, order and distances are those of the float64 path
  (:doc:`retrieval`).

**Byte-identical reruns where the code promises them.** The cut of the eight
pilot slices is byte-identical twice on one card and budget, and identical under
CPython 3.14.0 and 3.14.10 (jobs 3872903 and 3872961). The toy ladder's 684
readings came out identical after a redeploy and a rerun from zero (step log,
2026-11-29 19:37).

**And where they are not.** Four places do not reproduce exactly, and each is
recorded:

- Padded embedding batches are not equal to one-by-one passes; the author
  accepted the measured gap (smallest cosine 0.9971, Ankh large), so the token
  budget is part of a bank's identity (:doc:`embedding_banks`).
- The cut's bytes change with the batch budget: every larger budget changed the
  table's sha256 on all eight slices while the segment counts stayed equal (job
  3872903). The decoder's docstring says a protein's result does not depend on
  its batch; the measurement says otherwise, so the budget is recorded with every
  cut (:doc:`lexicon_decoder`).
- The theme mass sums per theme with atomic additions on the card, and no
  run-twice check of the mass is recorded.
- The segment encoder's learning-rate and momentum schedules advance with
  measured seconds, as in the laboratory, so a training cannot be regenerated
  from its seed, corpus and plan; the author decided on 2026-11-30 to move them
  to steps (:doc:`segment_encoder`).

Data identity, so work is reused
--------------------------------

**Content names.** Sequences are keyed by md5 (ADR-006), so a bank computes
each distinct member sequence once for all six photos: 2,523,987 sequences
instead of one pass per photo. Shards, lexicons, banks and encoder weights are
named or checked by sha256; a missing or changed shard is a refusal, never a
gap.

**Reuse that works today.**

- Cluster stages resume: a resubmitted job skips every shard with a record.
- A reference pool built on a cache miss is written to the node's disk cache,
  keyed by configuration, annotation set and donor policy; runs over the same
  pool with a search-space transform load it in 0 to 1 s and assemble its
  aspects in 5 to 24 s (batch worker journal, S5).
- Pair alignments are cached by the md5 pair, so a neighbourhood already seen
  runs four to seven times faster.
- A window's ground truth is persisted once (eight parquet files, 56 MB in all)
  and read through one verified path.

**Where identity is not used yet**, and work is repeated: every evaluation
uploads its own copy of its window's inputs (:doc:`evaluation`), vectors are
stored both as bank shards and in Postgres (:doc:`storage`), and every cold
reference pool re-reads and re-hashes the whole bank (:doc:`retrieval`).
