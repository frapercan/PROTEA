Known costs today
=================

What costs more than it should on 2026-11-30, stated plainly, with how big it is
and what has been decided. The chapter documents these costs; the fixes are
separate changes. Four of them were decided by the author on 2026-11-30, after
the efficiency review that produced most of these measurements.

.. list-table::
   :header-rows: 1
   :widths: 30 30 22 18

   * - Cost
     - Size (measured unless marked)
     - Status
     - Page
   * - Donor admission reads every annotation set, and a cold reference pool
       evaluates the evidence-channel predicate twice
     - 70.6 % of S5's time is pool materialisation (60 runs); one evaluation
       101.56 s, 60.8 GiB read
     - Decided: admission once per cold pool and Postgres memory tuned now;
       each annotation's channel stored when its photo loads
     - :doc:`retrieval`
   * - The cut's forward pass collapses for proteins of 1,000 to 4,000 residues
     - 13.7 % of the residues, 37.6 % of the cut time so far
     - Done: 120 GB chunks for future cuts, the same tables as 40 GB on the six
       trough slices and twice their rate (job 3882907); decision bits later
     - :doc:`lexicon_decoder`
   * - The evaluations copy their inputs into the artifact store
     - 49.45 of 51.07 GB under ``eval_artifacts``
     - Decided: reference the shared inputs by hash and delete the existing
       copies (announced first)
     - :doc:`evaluation`
   * - The segment encoder's schedules run on measured seconds, and its steps
       are built protein by protein in Python
     - Not reproducible from its record; host-bound training (inferred)
     - Decided: schedules by steps and a vectorised step construction, before
       the long pretraining
     - :doc:`segment_encoder`
   * - The cut pilot projects straight through the long-sequence band
     - 28 % under overall so far; up to 4.51 times on one shard
     - Fixed: slices placed by mean length (replayed: within 1 %), and a
       replan from the shard records
     - :doc:`lexicon_bank`
   * - The cut's bytes depend on the batch budget, although the decoder's
       docstring says they do not
     - Tables differ on 8 of 8 slices at every larger budget
     - Lever documented; the budget is recorded with every cut
     - :doc:`lexicon_decoder`
   * - Pair alignments are computed one by one in the batch worker
     - First-seen batches four to seven times slower than cached ones
     - Lever documented
     - :doc:`retrieval`
   * - The unified search path searches the whole pool twice
     - 2,611 pairs repaired in three S5 runs
     - Lever documented
     - :doc:`retrieval`
   * - A homology transfer reads its cut's whole table
     - 47.1 of 50.4 s gathering inputs for 2,095 targets
     - Lever documented
     - :doc:`homology`
   * - The evaluator's ``fill`` propagation is a dense matrix of targets by
       terms
     - Peak 9.1 GB on a full window
     - Lever documented (blocked propagation)
     - :doc:`evaluation`
   * - Calibration fits evaluate in process on the 8G training worker, with rows
       held as Python objects
     - Full fitting windows would need more than 8G (inferred; never run)
     - Lever documented
     - :doc:`calibration`
   * - Every fit draws the shared fold assignment again over about 5.3 M pairs
     - About 11 to 15 s and 1.5 to 2.5 GB per fit (inferred)
     - Lever documented
     - :doc:`calibration`
   * - The Monte Carlo doubling of a comparison restarts from zero
     - 62,000 resamples where 32,000 would do
     - Lever documented
     - :doc:`comparisons`
   * - Short jobs wait on a 5 s job pump and a 15 s driver poll
     - A 6.5 s toy evaluation holds the worker about 10 s; one starts every
       15.2 s
     - Lever documented
     - :doc:`evaluation`
   * - The front page's figures come from aggregates computed on request
     - 43.9 to 83.7 s cold, against a 2.5 s budget; dashes after every restart
     - Lever documented
     - :doc:`serving`
   * - Window pages download uncompressed JSON, the comparisons twice
     - 10.9 MB per page on 211->227
     - Lever documented
     - :doc:`serving`
   * - The development Postgres sits at its 3 GiB ceiling with 16 MB of
       ``work_mem``
     - Sorts spill (5.3 GiB of temporary files in one admission)
     - Part of the first decision
     - :doc:`storage`
   * - Vectors are stored twice, and every cold pool re-reads its whole bank
     - 47.8 GB of shards plus about 50 GB in Postgres (inferred)
     - Lever documented
     - :doc:`storage`
   * - Host work between the decoder's kernels; the warps tuning was dropped in
       the port
     - About 84 ms per batch and about 9 % of the filter (estimates)
     - Lever documented
     - :doc:`lexicon_decoder`
   * - ``lexicon_bank.sh``'s example submission asks for 96G of host memory
     - The cut peaked at 2.6 GiB
     - Fixed: 16G
     - :doc:`lexicon_bank`

Nothing in this list trades correctness for speed: each lever keeps the bytes,
or is marked as a change of method or identity that needs a decision.
