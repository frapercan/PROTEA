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
residues from each of eight shards spread evenly over the population's shard
numbers, fits the rate against the mean length (linear interpolation in
log-log, held flat beyond the measured slices) and groups the shards into
ranges of 50 minutes of projected work, one job per range. Nothing it cuts is
written into the bank.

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
shard at a time: the cut's peak host memory was 2.0 GB (job log of 3873016).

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

**The photos' cut.** On 2026-11-17 a pilot of two shards projected about 7.5
hours of cut and 4.8 of mass per lexicon, with a rate falling as the square root
of the length. The cut took 11.7 hours (``lexico-93k``) and 12.7
(``lexico-final``); the mass 3.6 hours each.

**Output.** The UniRef50 cut so far is 5.2 GB of parquet; the photos' cut is
319 and 324 MB per lexicon and their masses 123 and 124 MB.

Limits and levers
-----------------

**The pilot is blind where the cost is.** Seven of its eight slices fall below
1,000 residues and the eighth is at 14,924, so it interpolates in a straight
line across the band where the rate falls tenfold (:doc:`lexicon_decoder`).
Placing the slices by mean length rather than by shard number (for example 16
slices, six to eight of them between 800 and 5,000 residues; each costs seconds
to a minute) would measure the band. A replanning mode that regroups the shards
still to cut from the measured seconds in the shard records, prints the hours
left and records each range's actual over projected time would correct the plan
while it runs.

**Long tail shards.** Shards of up to 62 M residues end most jobs after two of
them, so every full-length pass ends in resubmissions and more queue turns
(card hours are not lost: the jobs stop early). Planning the tail by projected
seconds per shard, asking for longer limits where the queue allows, or letting
the pass write a long shard in resumable parts would remove them. The
population's sharding itself is shared with the embedding banks and stays.

**Requested memory.** The header of ``lexicon_bank.sh`` shows ``--mem=96G`` in
its example submission; the cut waves ran with 16G and peaked at 2.0 GB.
