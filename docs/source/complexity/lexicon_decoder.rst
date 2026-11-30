The lexicon decoder
===================

A segmental lexicon is a model learned without labels that cuts each protein
sequence into segments, each a run of one of its ``K`` themes; a theme is a
profile of up to 272 columns with match, insert and delete states. The decoder
(``protea/core/lexicon``) computes two things for every sequence of a bank:

- **the cut**, the most probable segmentation (forward pass in the max semiring,
  every alpha stored, then a traceback); it feeds the segment encoder and the
  segment families;
- **the theme mass**, the expected residues each theme emits over the protein's
  length (forward and backward passes in the sum semiring).

The decoder is a port of the laboratory's code (#1224, ``4b813e7c``) and has not
changed since. It runs on the cluster's B200 cards inside the lexicon bank stage
(:doc:`lexicon_bank`).

.. contents:: On this page
   :local:
   :depth: 1

How a batch flows
-----------------

Sequences arrive in length order. The decoder groups them into batches of at
most 300,000 padded residues and 512 sequences, then for each batch:

1. the **candidate filter** scores every (protein, theme) pair and keeps, per
   protein, the themes worth a state budget;
2. the proteins are split into **chunks** whose stored states fit a memory
   budget (120 GB for the cut, 24 GB for the mass), fewest states first;
3. one **Triton program per protein** runs the dynamic programming of the chunk;
4. the host reads the results back and writes the segments or the shares.

The candidate filter
--------------------

**Approach.** For each (protein, theme) pair, the best ungapped local score
over every diagonal, one Kadane run per diagonal. Lane ``s`` of a program holds
column ``(i - s) mod BLOCK`` at residue ``i``, so the next residue moves every
diagonal one column on with no shuffle. Themes are grouped by block, the
smallest power of two above their length (at least 16 lanes); a split kernel
serves the themes just past a power of two with half a block plus a short tail.
A second pass finds where the best runs start and end, only for pairs whose
score beats the cost of opening a hit. Region competition then keeps a theme
only within 6.6 bits of the best theme centred in its run (a sparse-table range
maximum), and a per-protein state budget takes the best region first.

**Cost model.** ``O(R x Lambda)``: every residue steps every lane of every
theme. For ``lexico-93k`` and ``lexico-final`` (the same theme lengths; read
from both checkpoints):

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Quantity
     - Value
   * - Themes ``K``
     - 32,768
   * - Active columns (mean, largest)
     - 4,679,530 (142.8, 272)
   * - Themes by block (16, 32, 64, 128, 256 lanes; 512 split)
     - 10; 144; 5,764; 10,731; 10,811; 5,308
   * - Lanes per residue ``Lambda`` with the split kernel
     - 5,958,624 (78.5 % of lanes do useful work)
   * - Lanes per residue without it
     - 7,232,544 (64.7 %)
   * - Log-odds table ``K x 20 x 272`` in float32
     - 713 MB

The filter adds ``O(P x L x BLOCK)`` for the ``P`` pairs that pass to the second
pass and ``O(K + L log L)`` per protein for the competition. It is linear in
residues and does not depend on how proteins are grouped into batches.

**Measured.** A ``torch.profiler`` run on one pilot slice (shard 516 of the
UniRef50 sample: 8,231 sequences, 1,983,671 residues, mean length 241; B200; job
3873375, record ``profile-shard-516.json``): the filter's two kernels took
13.4 s of the slice's 19.8 s (68 % of the wall, 76 % of the kernel time):
``_ungapped`` 10.1 s in 183 launches and ``_ungapped_split`` 3.3 s in 17. That is
about 148,000 residues per second for the filter alone.

**Inferred.** At that rate the filter is about 28 of the estimated 83
B200-hours of the full UniRef50 cut, about a third. Its cost per residue is
fixed while the forward pass's grows with the length, so the filter stops being
the larger cost at around 600 to 800 residues (estimate from the profile and the
rates below).

**Limits and levers.** Linear, so it never collapses. Exact levers, none of
which changes a result:

- The laboratory tuned the number of warps per kernel kind, block and card; the
  port launches every block up to 1,024 lanes with four warps and the split
  kernel with one. The laboratory's measurement on the desktop card was that one
  warp halves the time of the 32- and 64-lane blocks and two warps take 15 % off
  the 128-lane ones; with ``lexico-93k``'s block mix that is about 9 % of the
  plain kernel's time (estimate, not measured on the B200).
- The log-odds table and the block groups are rebuilt twice per batch; they
  depend only on the lexicon and can be built once.

A cheaper prefilter or a tensor-core formulation would be larger gains, but
they may change which candidates survive, so they are method changes to
validate, not optimisations.

The cut: forward in the max semiring and traceback
--------------------------------------------------

**Approach.** Each protein is one profile hidden Markov model over its
candidates' active columns laid end to end: ``S`` states. The forward pass runs
residue by residue in the max semiring, over tiles of 2,048 states, with the
delete chain computed as an associative scan carried across tile edges. Every
residue's match, insert and delete alphas are stored (three float32 values, 12
bytes per state and residue). One Triton program per protein then walks the
traceback with the laboratory's tie rules. A segment is a maximal run of one
theme; a new hit of the same theme starts a new segment.

**Cost model.** ``O(L x S)`` time per protein. The number of states grows with
the length, about 100 to 200 states per residue for ``lexico-93k`` (inferred:
368.7 candidates per protein in the parity sample, 142.8 columns per theme), so
the cost is about ``O(L^2)`` per protein until the per-protein cap binds:

``S <= 8 GB / (16 bytes x L) = 5e8 / L`` states.

Above roughly 1,600 to 2,200 residues (inferred from the states per residue),
every protein costs the same 5e8 state-steps. Memory is ``12 x L x S`` bytes of
stored alphas per protein, at most 6 GB at the cap, so a 120 GB chunk holds
twenty such proteins (a 40 GB one held six). With one program per protein, a
chunk of twenty proteins keeps twenty of the B200's streaming multiprocessors busy
out of about 150.

**Measured.** The cut of the UniRef50 2022_03 sample with ``lexico-93k``
(53,625,855 sequences, 15,195,930,036 residues in 1,808 shards; B200; code
``84f99d7c``). By 2026-11-30 02:30 CET, 1,792 shards were written in 74.1 hours of
shard time. Rates by the shard's mean length (the shard records joined with the
sample's ``shards.json``):

.. list-table::
   :header-rows: 1
   :widths: 22 18 20 20 20

   * - Mean length
     - Residues per second
     - Share of residues
     - Share of the time so far
     - Shards written
   * - below 256
     - 100,421
     - 29.0 %
     - 16.5 %
     - 560 of 560
   * - 256 to 512
     - 94,597
     - 31.9 %
     - 19.2 %
     - 610 of 610
   * - 512 to 724
     - 70,111
     - 13.6 %
     - 11.1 %
     - 260 of 260
   * - 724 to 1,024
     - 45,335
     - 10.3 %
     - 12.9 %
     - 196 of 196
   * - 1,024 to 1,448
     - 25,808
     - 6.7 %
     - 14.9 %
     - 110 of 110
   * - 1,448 to 2,048
     - 14,254
     - 3.7 %
     - 13.3 %
     - 39 of 43
   * - 2,048 to 2,896
     - 9,792
     - 2.2 %
     - 7.0 %
     - 10 of 18
   * - 2,896 to 4,096
     - 12,537
     - 1.0 %
     - 2.4 %
     - 3 of 6
   * - 4,096 to 8,192
     - 21,758
     - 1.2 %
     - 2.4 %
     - 3 of 4
   * - above 8,192
     - 40,480
     - 0.2 %
     - 0.3 %
     - 1 of 1

Shards of mean length 1,024 to 4,096 residues hold 13.7 % of the residues and
took 37.6 % of the time so far; 15 of the 16 shards still running or queued are
in that band. The photos' bank tells the same story with the filter held fixed:
over the same 1.40 G residues the cut took 11.7 hours with ``lexico-93k`` and
12.7 with ``lexico-final``, the theme mass 3.6 hours each, and on shards of mean
length 1,024 to 2,048 and 2,048 to 4,096 the cut ran at 18,269 and 10,417
residues per second where the mass ran at 112,238 and 84,172. Both passes share
the filter, so the gap is the forward pass. At length 241 the profile gives the
forward pass 3.9 s (20 % of the wall) and the traceback 0.04 s.

**Why the rate falls about tenfold, then recovers.** Below the cap the cost per
residue grows with ``S``, so with ``L``; above it the cost per protein is fixed
and the cost per residue falls as ``1 / L``. Near the cap the chunks hold six to
eight proteins, so most of the card waits. The measured curve, falling to about
10,000 residues per second between 2,000 and 3,000 residues and rising again to
40,000 above 8,000, matches both effects (inferred mechanism, measured curve).
The cap is also a method bound: a very long protein keeps only its best
``5e8 / L`` states.

**Determinism.** At a fixed budget and card the cut is byte-identical twice
(jobs 3872903 and 3872961). Larger batch budgets (1,024, 2,048 and 4,096
sequences) changed the table's sha256 on all eight pilot slices while every
segment count stayed equal (job 3872903), and 120 GB chunks did the same against
40 GB on six (job 3877419). The cause, measured on the desktop card on 2026-11-30
with ``lexico-93k``: Triton compiled the forward once per divisibility by 16 of
its integer arguments, eight of which are multiples of the chunk's width ``S``,
and the variants laid the 2,048-state tile out with one (odd ``S``), four (other
even ``S``) or eight (``S`` a multiple of 16) neighbouring states per thread. The
delete chain's scan adds the delete transitions in the order of that layout: one
protein of 879 residues and 109,293 states, its tables only widened, kept every
alpha at odd widths and changed 8.7 to 10.4 million delete alphas by one float32
step at the others, from the first residue on. Over 300 sequences of the UniRef50
sample cut under three budgets, 13 best-path scores moved by one or two steps,
each in a protein whose chunk width changed class, and no segment or column
moved.

Every chunk's width is now 16 k + 2 (``candidates.chunk_width``) and the stride of
its longest protein is not specialised, so each pass compiles once, with four
states per thread: the same 300 sequences write the same bytes under the three
budgets, and half of them are cut in 79 seconds against 87 before (twice each,
interleaved). Against the code before, 25 to 28 of the 300 best-path scores move
by up to four steps and no path does; on the B200, one trough slice of 1,117
sequences lost two of its 10,651 segments (job 3882907 against job 3877419). So a
cut finishes with the code it started with, and the budget stays in every run
record. On the B200 (job 3882907, code ``da5c1d7``) the six trough slices of job
3877419 wrote the same tables at 40 and 120 GB.

**Levers.**

- *Larger chunks on the B200* (done, exact). The budget of 40 GB peaked at 43 GB
  on a card with 179 GiB. On 2026-11-30 the author decided a larger budget for
  future cuts if one B200 job found the same tables, and job 3882907 did: the six
  trough slices took 291 seconds at 120 GB against 585 at 40 (39,809 residues per
  second against 19,819; 1.02 and 1.04 times faster at 241 and 438 residues, 1.87
  to 2.23 at 1,201 to 3,254; 125 GB at the peak). The cut's default is 120 GB; the
  running cuts keep theirs.
- *Decision bits instead of stored alphas* (exact if the tie rules are kept):
  the forward stores which predecessor won, about half a byte per state and
  residue instead of 12, and the traceback follows the bits: 24 times more
  proteins per chunk. Gated on byte parity with the current kernel.
- *The width's remainder on the B200* (exact). Any fixed remainder modulo 16
  keeps the bytes. On the desktop card the four-states-per-thread layout that 2
  gives is the fastest: one chunk of six proteins of 438 residues took 0.154
  seconds, against 0.193 with every shape argument unspecialised (one state per
  thread) and 0.212 at a multiple of 16 (eight). On the B200 the remainder 2 cut
  the six trough slices 5 % faster at 40 GB and 6 % at 120 than the code before
  (584.5 and 291.0 seconds against 614.2 and 308.2, jobs 3882907 and 3877419); the
  remainder 0 was not timed there.

The theme mass: forward in the sum semiring and match counts
------------------------------------------------------------

**Approach.** The same candidates, under a budget of four states per residue.
The forward pass runs in the sum semiring and stores the match alphas; the
backward pass keeps only the betas and each match state's expected count. The
counts are added over the letters on the card in letter order, copied to the host
and summed per candidate in a fixed order (a candidate's states are contiguous:
``numpy.add.reduceat``), then divided by the length and stored sparse: the themes
present and their shares in half precision.

**Cost model.** The filter's ``O(R x Lambda)``, plus ``O(L x min(4 L, 5e8 / L))``
per protein for the dynamic programming. The chunk budget counts 8 bytes per
state and residue. Each protein's state counts (at most ``4 L``) are copied to
the host and summed per candidate.

**Measured.** Over the photos' bank (2,523,987 sequences, 1,402,305,064
residues; B200; the mass shard records): 3.59 hours for ``lexico-93k`` and 3.64
for ``lexico-final``. ``lexico-93k`` ran at 108,635 residues per second overall:
116,746 at 128 to 512 residues, 120,099 at 512 to 1,024, 112,238 at 1,024 to
2,048, 84,172 at 2,048 to 4,096 and 30,931 above 4,096. Against the laboratory
on the desktop card, 279 of 300 rows are identical and none differs by more than
2.44e-4, one half-precision step (``lexico-final``: 253 of 300, 4.88e-4).

**Limits and levers.** The filter bounds the mass up to about 2,000 residues;
above 4,096 the sum-semiring pass dominates, one program per protein. The sums
per theme were atomic additions after a torch sum over the letters, whose order
could change between chunks and runs: on the desktop card, 1 of the 300 sample
proteins changed its shares between two budgets. Summed in a fixed order, the
three budgets write the same bytes, in the same time (56.4 seconds for the three,
before and after). Nothing reads the mass yet (ADR-D63).

Host work between kernels
-------------------------

**Measured.** In the profiled slice, kernels fill 87.5 % of the wall (17.7 of
19.8 s). The host makes 17,141 single-value reads from the card (about two per
sequence), 17,992 small copies and 8,248 negations, one per sequence. Batches
two to eight times larger ran 6.9 to 9.1 % faster (job 3872903), because each
batch pays a fixed cost.

**Inferred.** A least-squares fit over the 32 timed slices of job 3872903
attributes about 84 ms to each batch (the 713 MB log-odds table rebuilt twice,
themes grouped by block in Python) and about 82 microseconds to each sequence's
reads. Together they would be about 64 % of the wall on the shortest shards
(mean length 24), about 11 % at mean length 241, and about 3.8 B200-hours of a
full UniRef50 cut (estimates). Building the per-lexicon tables once, grouping the
positive pairs on the card and reading lengths and scores once per chunk keeps
the bytes and removes most of it.
