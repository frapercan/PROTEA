Paired comparisons and their resampling
=======================================

Two arms of the literature ladder are compared with ``compare_paired_panels``:
a paired bootstrap over the proteins of each cell (panel), with simultaneous
intervals that hold for the nine cells together (Beran 1988), and a resample
count raised until the Monte Carlo error of every bound is below 0.001.

.. contents:: On this page
   :local:
   :depth: 1

How it runs
-----------

1. Load both arms' per-protein grids and gate them: footer, monotone curves,
   population, and parity with each stored cell.
2. Align each panel on the proteins both arms score.
3. For each resample, draw one multinomial count vector over proteins (one
   stream over the union of the panels' proteins, so the intervals are
   simultaneous) and multiply it into both arms' ``n x 99`` components.
4. Select the threshold again inside every resample, or read declared columns.
5. Form percentile intervals (or bias-corrected and accelerated ones); find the
   balanced simultaneous level by bisection; take each bound's Monte Carlo error
   from order statistics.

**Technologies.** NumPy (``Generator.multinomial`` and matrix products),
SciPy's normal distribution functions, pyarrow.

Cost model
----------

- Loading: ``O(sum of n x 99)`` per arm; the float32 grid becomes float64,
  about 1.6 kB per protein row and arm.
- Resampling: ``O(resamples x (U + 4 x 99 x sum of n_p))`` for ``U`` proteins
  in the union and ``n_p`` rows per panel.
- Memory: the count block is at most ``min(256, 5,242,880 / U) x U`` float64
  values, 42 MB, plus ``O(resamples x panels)`` for the estimates.
- A bound's Monte Carlo error shrinks as one over the square root of the
  resamples, so the resamples needed grow as ``(error / limit)^2`` and fall as
  the panels get larger.

Measured
--------

**The toy's early cross-family test** (S4, 3,515 panel rows; job events). The
driver doubled the resamples until the error fell below 0.001:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Resamples
     - Monte Carlo error
     - Job time
   * - 2,000
     - 0.00393
     - 0.67 s
   * - 4,000
     - 0.00301
     - 1.02 s
   * - 8,000
     - 0.00181
     - 1.38 s
   * - 16,000
     - 0.00136
     - 2.37 s
   * - 32,000
     - 0.00080
     - 4.83 s

That is 62,000 resamples and five jobs where one would have done: from the first
job, ``2,000 x (0.00393 / 0.001)^2`` is about 30,900 resamples, so the first
doubling step above it, 32,000, was predictable.

**The full window.** A comparison of two arms on 211->227 at 2,000 resamples
took 67 s on 2026-11-22 (job ``e57b5303``, an earlier version that resampled
panel by panel).

**Synthetic, at the full window's shape** (37,658 proteins, 52,000 panel rows;
generated data). Two runs on the development node, both while stage S5 was
running, gave 2.5 s and about 9 s per 1,000 resamples (the load and the number
of threads of the matrix library differed), with peaks of 310 to 370 MB. In the
second, the multinomial draw took 2.6 s and drawing the same distribution with
integers and ``bincount`` 0.5 s.

Limits and levers
-----------------

The cost is linear in resamples and in panel rows. The doubling restarts from
zero at every step and costs about twice the final count plus four job
overheads. Levers:

- jump straight to the doubling step at or above
  ``resamples x (error / 0.001)^2`` after the first job;
- extend the same random stream inside one job, checking the bounds at each
  doubling;
- draw multiplicities with integers and ``bincount`` under a declared stream
  version (about five times faster draws). It changes the resamples' bytes for a
  given seed, so it is the author's decision.
