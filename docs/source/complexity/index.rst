Computational complexity
========================

This chapter records how PROTEA keeps its computations affordable: how cost is
approached (:doc:`approach`), which technologies carry the work and why
(:doc:`technologies`), and how each component scales, with the rates measured on
the platform's own runs and the point where each one stops scaling.

It describes the platform at ``develop`` revision ``edb51da1`` (2026-11-30) and
the records written up to 2026-11-30, 02:45 CET: the cluster stages of the
literature ladder's representations (the lexicon cut of a UniRef50 sample, the
banks of the photos' member sequences) and two stages of the toy ladder on the
development store: S4 (rungs 0 to 2b: GO term frequency, own annotations,
top-hit identity and the homology vote) and S5 (the nearest-neighbour rung 3 and
the search-space transforms of rung 6). The earlier version of this chapter,
which described the v226 platform, is kept under :doc:`history/index`.

.. contents:: On this page
   :local:
   :depth: 1

How to read the numbers
-----------------------

Every number on these pages is one of two kinds, and the text says which.

**Measured.** Read from a record the platform or its cluster stage wrote: a
shard or run record, a pilot record, a bank manifest, a job's events, a worker
journal, the toy driver's state file, the cluster's accounting (``sacct``) or a
timed request. The record is named next to the number.

**Inferred.** Derived from the code and arithmetic, or from a synthetic
benchmark on generated data. Marked *inferred* or *estimate*, with what it rests
on.

Units: GB is 10\ :sup:`9` bytes and GiB is 2\ :sup:`30` bytes. A rate in residues
per second counts the residues of the sequences a pass reads. Card names are
the cluster's NVIDIA B200 (179 GiB visible) and A100-SXM4-40GB, and the desktop
development node's GeForce RTX 3060 (12 GB, shared with production; the node
has 12 cores and 62 GiB of memory).

Symbols
-------

.. list-table::
   :header-rows: 1
   :widths: 14 86

   * - Symbol
     - Meaning
   * - ``L``
     - Length of one protein, in residues.
   * - ``R``
     - Residues a pass reads (the sum of ``L``).
   * - ``K``
     - Themes of a segmental lexicon (32,768 for ``lexico-93k`` and
       ``lexico-final``).
   * - ``S``
     - Candidate states of one protein in the lexicon decoder: the active
       columns of its candidate themes, laid end to end.
   * - ``Lambda``
     - Lanes the candidate filter steps per residue (5,958,624 for both
       lexicons).
   * - ``B``
     - Member sequences of a bank (2,523,987 for the photos of cuts 160 to 227).
   * - ``n``
     - Donors of a reference pool; ``n_a`` those with a GO term in aspect ``a``.
   * - ``q``
     - Queries of one prediction batch (1,024).
   * - ``d``
     - Dimensions of an embedding space (256 to 2,560).
   * - ``A``
     - Rows of the shared annotation table ``protein_go_annotation``
       (113,487,299 across six annotation sets).
   * - ``E``
     - Targets of an evaluation window in one setting.
   * - ``T``
     - GO terms of one aspect.
   * - ``N``
     - Scored rows of a prediction set.

Where the cost goes
-------------------

One row per component. Each page below gives the cost model, the measured rates
with their records, the limits and the next lever.

.. list-table::
   :header-rows: 1
   :widths: 17 21 24 20 18

   * - Component
     - Cost model
     - Measured
     - Where it stops scaling
     - Next lever
   * - :doc:`Lexicon decoder <lexicon_decoder>`: candidate filter
     - ``O(R x Lambda)``, linear in residues
     - 13.4 s of a 19.8 s profiled slice (B200)
     - Never collapses; about a third of a full-length cut (inferred)
     - Warps per block, tables built once per lexicon
   * - :doc:`Lexicon decoder <lexicon_decoder>`: the cut
     - ``O(L x S)`` per protein, ``S`` growing with ``L`` until ``5e8 / L``
     - 94,597 to 100,421 residues/s below 512 residues; 9,792 at 2,048 to
       2,896
     - Shards of mean length 1,024 to 4,096: 13.7 % of the residues, 37.6 % of
       the time
     - Larger chunks on the B200; decision bits instead of stored alphas
   * - :doc:`Lexicon decoder <lexicon_decoder>`: theme mass
     - Filter plus ``O(L x min(4 L, 5e8 / L))``
     - 108,635 residues/s over the photos' bank
     - Above 4,096 residues (30,931 residues/s)
     - A deterministic sum per theme
   * - :doc:`Lexicon bank and its pilot <lexicon_bank>`
     - Sum over shards of ``R_s`` divided by the rate at their length
     - 74.1 B200-hours for 1,792 of 1,808 shards, against 57.7 projected
     - The pilot measures nothing between 880 and 14,924 residues
     - Slices placed by length; replanning from shard records
   * - :doc:`UniRef50 sample <uniref50_sample>`
     - Streaming extract; ``O(M log M)`` ranking of ``M`` entries
     - Extract 920 s; prepare 22 min, peak 41.7 GB
     - Python objects, about 0.8 GB per million entries (inferred)
     - Columnar ranking
   * - :doc:`Segment encoder <segment_encoder>`
     - Small transformer steps of 8,192 tokens
     - Port exact on three seeds; B200 rate not measured yet
     - The host's draw of each step (inferred)
     - Draws prefetched in a worker process
   * - :doc:`Embedding banks <embedding_banks>`
     - ``O(sum min(L, 1022))`` model passes, padded batches
     - 110.3 A100-hours for eight models over 1.40 G residues
     - Small models bound by launches and host work (inferred)
     - Read the last layer only
   * - :doc:`Reference pools <retrieval>`
     - Admission ``O(A)`` over every annotation set, twice per cold pool
     - 70.6 % of S5's time is pool materialisation (60 runs)
     - Grows with every photo loaded into the shared table
     - Skip the electronic keys when no channel admits them; one pass
   * - :doc:`Exact neighbour search <retrieval>`
     - ``O(q x n_a x d)`` in float32, then float64 on a shortlist
     - 16 to 41 s per 1,024 queries over a cached pool
     - The float32 copy of the pool at 2,560 dimensions
     - Search once per cut and model, derive arms by filtering
   * - :doc:`Pair alignments <retrieval>`
     - ``O(L_q x L_r)`` per pair, computed serially
     - First-seen batches 94 to 162 s against 16 to 41 s cached
     - One core of twelve
     - One shared process pool
   * - :doc:`Homology tables <homology>`
     - MMseqs2 search per cut; each transfer reads the whole table
     - 23 min per cut on 32 cores; a transfer spends 47.1 of 50.4 s reading
     - Per-run reads scale with the table, not the window
     - A node-local verified copy with a query index
   * - :doc:`Segment families and count maps <homology>`
     - Core-against-core search; sparse counts
     - 17 to 19 min per cut; maps in 330 to 351 s
     - Not reached at today's sizes
     - None needed yet
   * - :doc:`Evaluation <evaluation>`
     - ``O(N log N)`` staging; ``O(E x T)`` memory in the ``fill`` propagation
     - Toy evaluation 6.51 s; full window up to 183 s, peak 9.1 GB
     - Memory: targets times terms
     - Propagation in blocks of proteins
   * - :doc:`Paired comparisons <comparisons>`
     - Linear in resamples and in panel rows
     - 0.7 to 4.8 s from 2,000 to 32,000 resamples (toy)
     - The doubling of resamples restarts each time
     - Jump to the size the first job predicts
   * - :doc:`Calibration <calibration>`
     - Rows held as Python objects; restoration ``O(N x ancestors)``
     - Never run on the development store; synthetic only
     - The training worker's 8G against about 9 GB of propagation
     - Columnar rows; blocked propagation
   * - :doc:`Serving <serving>`
     - ``O(table)`` per cold aggregate
     - 43.9 to 83.7 s cold, against the front page's 2.5 s budget
     - Every restart of the API
     - Counts written at load time

The plain list of what costs too much today, and what the author has accepted
to change, is :doc:`known_costs`. How to take these measurements again is
:doc:`measuring`.

.. toctree::
   :maxdepth: 1
   :caption: How

   approach
   technologies
   measuring
   known_costs

.. toctree::
   :maxdepth: 1
   :caption: How each component scales

   lexicon_decoder
   lexicon_bank
   uniref50_sample
   segment_encoder
   embedding_banks
   retrieval
   homology
   evaluation
   comparisons
   calibration
   serving
   storage

.. toctree::
   :maxdepth: 1
   :caption: History

   history/index
