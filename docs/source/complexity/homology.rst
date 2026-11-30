Homology tables, segment families and count maps
================================================

Three components compare sequences, or their segments, across a whole cut. They
run as file stages on the cluster's CPU nodes, with MMseqs2 (release 18-8cc5c,
the binary pinned by its sha256), and the platform reads their tables from the
artifact store.

.. contents:: On this page
   :local:
   :depth: 1

The homology table of a cut
---------------------------

**Approach** (ADR-D61). ``easy-search`` with its defaults on 32 cores: the
queries are the distinct sequences of the cut's superset, the bank every
member's distinct sequence. The hits are written as parquet (the two sequence
md5s, ``fident``, ``alnlen``, both coverages, ``evalue`` and ``bits``) and stored
in the artifact store under ``homology/<cut>``.

**Measured.**

- Cut 160: 464,730 queries against 1,012,331 sequences, 88.7 M hits in 23
  minutes on 32 cores, peak 23.5 GB, a 2.5 GB table (2026-11-17).
- The five tables in the development store (cuts 160, 177, 194, 211 and 227)
  are 2.50 to 2.71 GB each.

**Self scores.** The homology vote (rung 2b) divides by each sequence's score
against itself. The stage aligns every query with itself: the four cuts 160 to
211 took 47 s on 32 cores (job 3870188), and 73 to 87 queries per cut have no
self score.

Reading the table: the homology rungs
-------------------------------------

**Approach.** ``run_homology_transfer`` (top-hit identity, rung 2a; the
homology vote, rung 2b) fetches the cut's whole table from the store, verifies
its sha256, and reads every row group, keeping the rows whose query is one of
its targets.

**Cost model.** ``O(H)`` bytes read, hashed and decoded per run, for ``H`` hits
in the cut (about 90 M), to keep ``O(targets x hits per target)`` of them. The
md5 columns are stored as text, 32 characters plus an offset per value.

**Measured.** In S4, 60 transfer runs took 60 to 105 s each, 4,216 s in all
(driver state). In one of them (job ``5fb3750a``), gathering the inputs took
47.1 of the run's 50.4 s, to keep 328,220 hits for 2,095 targets.

**Limits and levers.** Each run's cost scales with the table, not with the
window: the toy window pays the full window's read. A node-local copy verified
once per sha256 (as the bank shards are), md5s stored as 16-byte binary values,
and an index of each query's rows written at load would let a run read only its
targets' row ranges.

Segment families
----------------

**Approach.** A segment family groups the cores of lexicon segments across the
cut's sequences by residue homology: MMseqs2 between the segment cores of the
donors and of the targets, then a strict and a permissive linkage.

**Measured.** Cut 211 with ``lexico-93k`` (job 3738749, 32 cores): 18.7
minutes (prepare 124 s, search 837 s, strict linkage 62 s, permissive 97 s),
peak 11.6 GB, over 530,892 donor cores and 1,067,454 target cores. All four cuts
took 17 to 19 minutes each, with peaks of about 10.5 GB (2026-11-18).

**Limits.** Not reached at today's sizes. The search grows with the number of
cores, so with the cut's sequences and the lexicon's segments per sequence.

Count maps
----------

**Approach** (rung 12a). Per aspect, a sparse matrix of GO term counts per unit
(a theme or a segment family), built from the donors that carry each unit:
``p = (K + m pi) / (N + m)``. The strength ``m`` is fitted per aspect on the
donors alone, by 29 points on a log grid and then 30 golden-section steps over
leave-group-out bits, in steps of 20 M entries. Targets read the map through
their units.

**Cost model.** Building is ``O(nnz(carriers) x terms per donor)``; the fit
``O((29 + 30) x nnz)``; memory ``O(nnz)`` of the map.

**Measured.** The family maps on 211->227 took 330 s (strict) and 351 s
(permissive) on the training worker (2026-11-18). Before the worker's memory was
raised, the first count map ran from swap under the default 2G and took over
ten minutes (the worker's drop-in).

**Limits.** Fine at today's sizes under the training worker's 8G ceiling; the
map's memory grows with units times terms, which a lexicon trained at UniRef
scale could raise.
