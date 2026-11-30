Reference pools, the exact search and pair alignments
=====================================================

The nearest-neighbour rung of the literature ladder (rung 3) and its search-space
transforms (rung 6) run ``predict_go_terms``: a coordinator splits the targets
into batches of 1,024 queries, and each batch, on the prediction batch worker,

1. loads or builds the **reference pool**: the donors the declared donor set and
   evidence channels admit at the cut, with their vectors and GO terms;
2. runs the **exact neighbour search**, one aspect at a time;
3. transfers the neighbours' GO terms and computes the **pair alignments** the
   identity strata read;
4. publishes its rows to the write queue.

The measurements on this page come from the toy ladder's stage S5 on the
development node (Ankh base, 768 dimensions, the four toy windows): the batch
worker's journal from 2026-11-29 16:42 to 2026-11-30 02:25 CET and the driver's
state file.

.. contents:: On this page
   :local:
   :depth: 1

Reference pool materialisation
------------------------------

**Approach.** On a cache miss the pool is built in three steps.

1. *Admission in SQL.* Positive rows, evidence codes, reference prefixes, the
   evidence channels read at the photo's cut (the ``evidence_channel`` table and
   each member's review state; electronic rows are classified by their distinct
   reference and with-or-from keys) and the declared donor set. The admitted
   accessions are written once to an analysed temporary table.
2. *Vectors.* The pool's vectors are read from the node's bank shards by
   sequence md5, in the pool's order.
3. *Annotations per aspect.* The admitted rows are scanned again to build each
   aspect's donor index and its annotations in compressed sparse rows.

A built pool is written to the node's disk cache, keyed by configuration,
annotation set and donor policy and trusted for 6 hours, and one pool is kept in
the worker's memory, keyed also by the search space.

**Cost model.** Admission reads every row of every annotation set in the shared
table ``protein_go_annotation`` (``A`` = 113,487,299 rows today), and a cold pool
evaluates the admission predicate twice: once to materialise the donors, once
to build the aspects. The vectors cost ``O(B)`` shard bytes read and hashed plus
``O(n x d)`` gathered. The aspect build creates one Python object per admitted
row (about 3.5 M to 20 M rows, estimate). The pool occupies ``n x d x 6`` bytes
(a float16 pool and a float32 search view): 6.7 GB at 1.45 M donors and 768
dimensions.

**Measured.** Over the 60 S5 runs with complete records:

- cold pools spent 102 to 186 s loading and 94 to 242 s building their aspects,
  whatever their size (84,626 to 1,507,645 donors);
- pools of the FANTASIA literal, which admit by evidence code alone, loaded in
  20 to 22 s;
- pools read back from the disk cache loaded in 0 to 1 s and built their aspects
  in 5 to 24 s;
- in all, 4,978 s loading pools and 5,333 s building aspects against 4,299 s of
  batch compute: **70.6 % of S5's time is pool materialisation.**

The plan of one pool's admission query (truth channel, photo 211, run with
``EXPLAIN (ANALYZE, BUFFERS)``; record ``S5-channel-predicate.json``) shows why:

- 101.56 s for one evaluation;
- a parallel sequential scan of ``protein_go_annotation`` keeps 22.5 M of its
  113.5 M rows;
- the aggregate of electronic keys runs once in each of the three processes,
  over 18.9 M rows each (35.4 s), although the truth channel admits no
  electronic row: its join returns 0 rows;
- the 22.5 M kept rows are sorted on disk, about 930 MB of temporary files per
  process (53.4 s);
- 60.8 GiB read from disk, 52.4 GiB found in shared buffers, 5.3 GiB of
  temporary files.

S5's own gate compared one such evaluation (101.56 s) with the rest of its first
run (422.44 s) and passed; a cold pool pays two evaluations.

**Limits.** The cost scales with the shared table, not with the pool: every
photo loaded makes every run slower, toy or full, and the table no longer fits
in the development Postgres's memory (:doc:`storage`). Before pools were read
from shards, a whole-window pool streamed from Postgres at 8.5 MB/s, 7 to 9
minutes per 1.5 M donors (``_bank_shards.py``).

**Levers, by gain for effort.**

1. Skip the electronic keys and their join when no listed channel can admit an
   electronic row (the truth, curated and phylogenetic channels): exact by
   construction.
2. One pass over the admitted rows feeding both the donor list and the aspects,
   removing the second evaluation.
3. Materialise the admitted electronic keys once per pool in an analysed
   temporary table, so the planner joins by hash instead of sorting 22.5 M rows.
4. Store each row's channel when a photo is loaded and partition the annotation
   table by annotation set, so admission reads one set's admitted rows (the
   author's decision).
5. Structurally, one materialisation per cut and model, with the arms as masks
   over it.

On 2026-11-30 the author decided the second lever, with the development
Postgres's memory tuned, as a patch now, and the fourth's stored channel as the
structural fix (:doc:`known_costs`).

The exact neighbour search
--------------------------

**Approach.** ``protea-method`` 0.3.1 searches in two passes. A float32 first
pass finds each query's k-th smallest distance ``t`` and keeps every reference
within ``t + 2 eps``, where ``eps`` bounds the float32 error of a dot product of
``d`` terms in any order (Higham's ``gamma_d``). A float64 second pass computes
the distances of that shortlist and selects by distance, then by position in the
bank, so the neighbours, their order and their distances are exactly those of
the float64 search. The first pass runs on the development node's card when it
needs less than half of the card's free memory, and on the CPU otherwise, with
the same answer. On the development node the aspects are searched one at a time,
each in blocks of 150,000 rows read straight from the shared pool, so no
per-aspect copy of the pool is made.

**Cost model.** ``O(q x n_a x d)`` float32 multiply-adds per aspect, plus
``O(q x s x d)`` in float64 for shortlists of ``s`` references. Memory is the
float32 view of the pool plus ``O(block x d + q x block)`` on the card. The
unified path (one search over all aspects, which the FANTASIA literal uses)
searches the whole pool twice, with two different depths.

**Measured.**

- Batches of 1,024 queries over a pool already built, with its alignments
  cached: 16 to 41 s each, post-processing included (S5, 1.1 to 1.5 M donors).
- Before the two-pass search, on 2026-11-21, such a batch spent 154 of its 171 s
  in the float64 search (the module's docstring).
- Whole window 211->227, 20,811 targets over all evidence codes, before the
  two-pass search (2026-11-19): Ankh base 1,880 s, ESM-2 150M 2,744 s, ESM-2 650M
  3,037 s, Ankh large 3,202 s, ESM-2 3B 4,661 s, the last with 36.1 GiB of
  anonymous memory.
- The double search of the unified path disagreed at its depth cut for 2,611
  pairs in the three FANTASIA runs of S5, which the batch repaired (nine journal
  warnings).

**Limits and levers.** The search is repeated for every arm, window and
transform over the same cut and model. The float32 view bounds the widest model:
about 15.7 GB at 2,560 dimensions for 1.5 M donors, against the worker's 44G
(inferred). Levers: search once per cut, model and search space with a deeper
``k`` and derive the arms by filtering, as the laboratory did in October; one
search on the unified path, with the method accepting precomputed neighbours;
convert float16 blocks on the fly for the widest models.

Pair alignments
---------------

**Approach.** For each (query, neighbour) pair, parasail's Needleman-Wunsch and
Smith-Waterman with traceback (striped, 32-bit, BLOSUM62, gap 10 and 1);
identity, similarity, gaps and lengths are parsed from the aligned strings in
Python. Results are cached in Postgres (``sequence_alignment``, keyed by the
pair of sequence md5s) and looked up 1,000 pairs per statement; misses are
computed one by one in the batch worker. The research export has its own
process-pool computer and a SQLite cache.

**Cost model.** ``O(L_q x L_r)`` time and memory per pair, with traceback; up to
``q`` times ``k`` distinct pairs in a first-seen batch.

**Measured.** In S5, batches whose neighbours were seen for the first time took
94 to 162 s per 1,024 queries; batches over the same pairs, once cached, 16 to
41 s. The first cold run used 305.3 s of CPU in 524 s of wall time (0.58 of one
core); the cold runs of the ``ours`` pools 0.81 to 0.94 (driver state), on a
node with 12 cores.

**Inferred.** A first-seen full window (37,658 targets, 30 neighbours) would
spend about 1 to 1.4 hours of single-core alignment per run, at 0.10 to 0.13 s
per query.

**Levers.** One shared process-pool computer for both paths (the export path's
docstring reports about three times faster on 12 cores; not measured on this
path); parasail's traceback-free statistics after a parity check against the
traceback values; computing only the alignment the strata read.

Writing predictions
-------------------

**Approach.** Each batch publishes its rows to the write queue in chunks of
10,000; the write worker inserts them, and the parent job closes where the last
chunk lands (ADR-D60).

**Measured.** 1.0 to 1.7 s per 10,000-row chunk, about 6,000 to 10,000 rows per
second (write worker journal, 2026-11-29 16:49 CET), overlapped with the next
batch's search.

**Inferred.** A full-window set over all evidence codes (about 1.66 M rows)
needs 3 to 4 minutes, still hidden behind the search. Binary ``COPY`` from the
batch worker, or Arrow payloads, would be the lever once it surfaces.

What a batch reports
--------------------

A batch's done event carries its queries, predictions and elapsed seconds, and
nothing per phase: neither the pool, the search, the alignments nor the
device of the first pass. The split on this page was reconstructed from the
journal's phase lines and by comparing runs; per-phase seconds in the done event
would show the next regression as it happens.
