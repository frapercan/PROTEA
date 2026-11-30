The lexicon bank and its pilot
==============================

The lexicon bank stage (``protea/core/lexicon_bank/build.py``, run by
``deploy/cluster/lexicon_bank.sh``) applies the decoder of
:doc:`lexicon_decoder` to a whole population on the cluster: every member
sequence of the photos (ADR-D63), or a declared UniRef50 sample for the segment
encoder's pretraining (ADR-D67, decision 3). It is a file stage: it reads and
writes files only, and its manifest is what the platform loads.

.. contents:: On this page
   :local:
   :depth: 1

How the stage runs
------------------

**The population.** A population is a bank's ``sequences.parquet``: one row
per distinct sequence (by md5), in length order, cut into shards of about
8,000,000 tokens, each sequence counted at most 1,024 tokens. The photos'
population has 157 shards; the UniRef50 sample's has 1,808.

**Jobs.** One lexicon on one card per job. A job cuts a range of shards, writes
each shard whole and then its record (rows, seconds, sha256 and run), and skips
any shard that already has a record. Before each shard it checks the clock: if
the time spent plus 1.25 times its slowest shard would pass 6,600 s, it stops,
writes its run record (``stopped_for_time``) and exits with code 4, so the range
is submitted again and resumes where it stopped.

**The pilot.** Before a full pass, the pilot cuts a slice of about 2,000,000
residues from each of sixteen shards placed by mean length
(``protea/core/lexicon_bank/plan.py``): the first shard, the last and six on a
grid even in log length, then eight more, one at a time, each at the middle in
log length of the stretch between two measured slices that the projection so far
gives the most seconds. It fits the rate against the mean length (piecewise
linear in log-log through the slices, held flat beyond them), groups the shards
into ranges of 50 minutes of projected work, one job per range, and records why
each slice was chosen; the ranges are also written one ``FIRST LAST MINUTES``
line each, as submission scripts read them. Nothing it cuts is written into the
bank. Until 2026-11-30 the pilot spread eight slices evenly over the shard
numbers, which put seven of them below 1,000 residues (below).

**The replan.** While the cut runs, ``replan`` projects the shards not yet
written again, through every written shard's measured rate and the plan's
slices where no shard is written, groups them into new ranges, prints the hours
left and records, for each range of the plan it replaces, what its written
shards took against what it projected. It reads records only, so it is a CPU job
of seconds, and a replan's record can be the plan of the next.

**The manifest.** It refuses a missing or changed shard and a bank cut on mixed
cards, software or lexicons, and carries the parity record against the
laboratory.

**Technologies.** Slurm on the Picasso cluster (single B200 jobs of at most two
hours, positional arguments, at most eight cards per user), a CPython 3.14.10
environment (PyTorch 2.11.0 with CUDA 13.0, Triton 3.6.0, NumPy 2.5.5, pyarrow
26.0.1), sha256 records, and the platform's code shipped by
``send_builder_code.sh``.

Cost model
----------

The total time is the sum over shards of the shard's residues divided by the
decoder's rate at its mean length. Because a sequence counts at most 1,024
tokens, a shard of long sequences holds 8,000,000 / 1,024 = 7,813 of them however
long they are, so its residues grow with the length: in the UniRef50 sample,
shards 1,700 to 1,806 hold 7,813 sequences and 9.7 M to 62.4 M residues each,
and each took 393 to 2,286 s to cut.
A two-hour job finishes only two or three of the longest. The host holds one
shard at a time: over the cut's job logs the largest peak of host memory was
2.6 GiB (job 3873455, shards 1,805 and 1,806, the two with the most residues),
and the theme mass peaked at 1.9 GiB (job 3736330, the photos' bank).

Measured
--------

**The UniRef50 cut with** ``lexico-93k``. The pilot (job 3871296, 244 s) cut
slices of mean length 23.8, 154, 241, 331, 438, 596, 880 and 14,924 residues and
projected 59.9 B200-hours in 75 ranges. By 2026-11-30 02:30 CET, 1,792 of the
1,808 shards were written in 74.1 hours of shard time, against 57.7 hours the
pilot projected for the same shards (28 % more). The error is all at the long
end:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Shard mean length
     - Actual over projected
     - Largest single shard
   * - below 1,024
     - 0.95 to 1.04
     - 1.26
   * - 1,024 to 1,448
     - 1.68
     - 2.33
   * - 1,448 to 2,048
     - 3.00
     - 3.89
   * - 2,048 to 2,896
     - 4.32
     - 4.51
   * - 2,896 to 4,096
     - 3.33
     - 3.70
   * - 4,096 to 8,192
     - 1.88
     - 2.57
   * - above 8,192
     - 0.98
     - 0.98

The 75 ranges took 85 jobs: ten stopped for time and were submitted again. At
02:40 CET, ``sacct`` listed 68 of them completed, ten ended with code 4, four
running and three queued, 75.0 hours of job time in all. Because the
projection was low on the long end, the nested ``lexico-final`` cut was
regrouped by hand, its long end multiplied by 2.3 (step log, 2026-11-30 01:32).

**The placement by mean length, replayed.** On the shard records of
2026-11-30 05:05 CET (1,804 shards written, 79.9 hours), with each chosen shard's
measured rate standing for its slice's (the eight real slices matched their
shards within 4 %, and replayed this way job 3871296's own placement gives the
1.35 its real slices gave), the sixteen slices placed by mean length put six
between 800 and 5,000 residues (one of them, shard 1,801, not yet written, took
the rate of its neighbour 1,800) and project the written shards at 80.4 hours:

.. list-table::
   :header-rows: 1
   :widths: 40 30 30

   * - Placement
     - Actual over projected
     - Single shards
   * - Eight slices by shard number (job 3871296's)
     - 1.35; 4.37 between 2,048 and 2,896 residues
     - 0.86 to 4.60
   * - Eight slices by mean length
     - 1.04; 1.58 between 2,048 and 2,896 residues
     - 0.84 to 1.66
   * - Sixteen slices by mean length
     - 0.99; every length band within 0.96 to 1.03
     - 0.92 to 1.09

Grouped into ranges of 50 projected minutes, the sixteen-slice plan has 113
ranges and, with the measured seconds under the passes' stop rule, none of them
needs a second job; the 75 ranges of job 3871296's plan took 85 jobs. Its slices
would take about 18 minutes (inferred from the same rates), against 237 s for
the eight slices by shard number.

**The photos' cut.** On 2026-11-17 a pilot of two shards projected about 7.5
hours of cut and 4.8 of mass per lexicon, with a rate falling as the square root
of the length. The cut took 11.7 hours (``lexico-93k``) and 12.7
(``lexico-final``); the mass 3.6 hours each.

**Output.** The UniRef50 cut so far is 5.2 GB of parquet; the photos' cut is
319 and 324 MB per lexicon and their masses 123 and 124 MB.

Limits and levers
-----------------

**Where the pilot looks.** Spread by shard number, seven of the first pilot's
eight slices fell below 1,000 residues and the eighth at 14,924, so it
interpolated in a straight line across the band where the rate falls tenfold
(:doc:`lexicon_decoder`). The slices are now placed by mean length; those in the
band cost 70 to 195 s each, so a pilot of sixteen takes about 18 minutes. A
replan corrects only lengths some written shard or slice covers: a plan made by a
pilot blind to the band stays blind there until the band's first shards are
written.

**Long tail shards.** Shards of up to 62 M residues end most jobs after two of
them. With the projection low there, the full-length pass ended in
resubmissions and more queue turns (card hours are not lost: the jobs stop
early); with it right, the plan gives those shards ranges they fit in, one or two
each, so the tail is many short jobs instead. Asking for longer limits where the
queue allows, or letting the pass write a long shard in resumable parts, would
pack them into fewer. The population's sharding itself is shared with the
embedding banks and stays.

**Requested memory.** The example submissions of ``lexicon_bank.sh`` and the
runbook ask for 16G, about six times the largest peak measured (2.6 GiB); the
header showed ``--mem=96G`` until 2026-11-30, while the cut waves ran with 16G.
