Calibration and operating points
================================

The calibration layer (#1318 and #1324) turns raw scores into readings that can
be compared across arms: the per-cell reading of an arm (rung 5), regime
calibration (rung 7) and the calibrated maximum (rung 8), all fitted out of fold
on the benchmark pairs of the fitting windows, then declared thresholds and
operating point readings on the selection window.

**None of the fits, applies, readings or picks has run on the development store
yet** (0 jobs on 2026-11-30); the toy ladder's next stage, S9 (the count maps
and the first calibration fits), will be the first, and samples each job's
memory. This page therefore gives the cost model, synthetic
benchmarks on generated data, and estimates. Only the threshold declaration has
been measured.

.. contents:: On this page
   :local:
   :depth: 1

Declared thresholds and operating point readings
------------------------------------------------

**declare_operating_threshold** pools an arm's fitting-window grids per cell,
each (protein, window) one unit, and takes the lowest threshold that maximises
the pooled weighted micro F: ``O(windows x E x 99)``. Measured: 0.11 to 0.13 s
on the toy (34 jobs in S4).

**read_operating_point** loads a result's grids in both weightings, reads every
metric at the declared column from the per-protein rows, adds ``Smin`` and the
oracle maxima, repeats per stratum of the window's placement, and builds the
table of disagreements between t0 categories from the window's truth and t0
annotations: ``O(E x 99)`` per cell, ``O(strata x n)`` Python work for the
stratum subsets, and ``O(truth rows + t0 annotations)`` for the table. Never run
yet. Each reading loads each grid file twice and rebuilds the disagreement
table, which depends only on the window: loading once and keeping the table per
window are the levers.

Hierarchy restoration
---------------------

**Approach** (``protea/core/operating_point/hierarchy.py``). After a fitted map,
every predicted term raises each of its ancestors (``is_a`` and ``part_of``, the
evaluator's own closure) to the larger of the two scores. Rows are expanded to
(protein, ancestor) integer keys, sorted stably and reduced with a maximum; the
counts of raised and added rows are then computed with pandas group-bys over
the string columns.

**Cost model.** ``O(N x a x log(N x a))`` time and ``O(N x a)`` memory for ``N``
rows and ``a`` ancestors per term. In GO 2022-07-01, counting the term itself,
``a`` is 18.0 in biological process, 7.4 in molecular function and 11.9 in
cellular component (recounted from the ontology file for this chapter).

**Synthetic** (generated data, two runs: the 2026-11-30 review's and this
chapter's). About 12 to 14 microseconds and 2.5 kB per unpropagated input row,
which expands eightfold. On a set that is already consistent, where nothing
changes, 2.8 to 3.4 microseconds and 730 bytes per row; in the review's run,
three quarters of that time went to the counts.

**Inferred.** A fit restores each fitting window two or three times (the stored
rows, the out-of-fold scores, and again inside the grid evaluation), and an
apply twice. At the full window's count-map size, 11.3 M rows, one restoration
of a consistent set is about 38 s and 8 GB of transient memory.

**Levers.** Compute the counts from the integer keys already sorted, with no
strings; skip restoring scores that are already restored; process in blocks of
proteins. Byte-equality tests on the existing fixtures guard each change.

The shared fold assignment
--------------------------

**Approach** (``protea/core/calibration/folds.py``). A union-find over accession
nodes and sequence-md5 nodes, built from the truth and superset members of the
instance's photos; each group's fold is ``sha256(seed | smallest accession)``
modulo 5, and the assignment's digest is taken over its sorted lines. It is
stored once per instance; every fit draws it again to check the stored copy.

**Cost model.** ``O(P x alpha(P))`` for ``P`` member pairs, plus a sort of the
accessions for the digest, in Python objects.

**Synthetic.** 1.1 to 1.5 s for 543,925 pairs and 160,000 accessions (two runs).

**Inferred.** Instance 211 has about 5.3 million pairs (the notes of stage S9), so each
fit would spend about 11 to 15 s on the union-find, plus reading 5.3 M rows from
the database, and 1.5 to 2.5 GB of transient memory.

**Levers.** Integer codes and SciPy's ``connected_components`` give the same
groups and digest; alternatively, trust the stored document keyed by the
photos' manifests (the author's choice).

Regime calibration: fit and apply
---------------------------------

**Approach.** For each source and fitting window, the fit restores the stored
scores and keeps the rows on benchmark pairs, labels them from the window's
gains, and keys each by its calibration stratum (t0 category, aspect, source,
channel, admission route and identity band). Folds come from the shared
assignment. A nested cross-validation chooses the strata merges by the inner
out-of-fold Brier error, one isotonic map per final stratum is fitted, and the
out-of-fold scores are restored, rendered and evaluated with cafaeval per
window, in process, to pool a declared threshold per cell. The apply restores an
input set, keys its rows, maps them, restores again and writes one compact set
per source.

**Cost model.** With ``N`` scoring rows over three windows and ``K`` stratum
keys: rows built in Python, ``O(N)``; merges about six times
``O(K x N)`` plus the group fits; maps ``O(strata x N)``; two or three
restorations; and three evaluations per window and source, each with the
evaluator's ``O(E x T)`` memory (:doc:`evaluation`).

**Synthetic** (generated data, two runs). The isotonic fit takes 0.06 to 0.07 s
per million rows and the Venn-Abers widths 0.33 to 0.38 s per million: cheap.

**Inferred.** Each row is held as Python objects (strings, a tuple, a named-tuple
stratum key and dictionary lookups): roughly 300 to 500 bytes and 2 to 5
microseconds per row. The toy fits of stage S9 read a few million rows and should fit in
the training worker's 8G. A full fitting window has 11.3 M rows of a count map
alone: three windows would hold 10 to 17 GB of row objects before any
evaluation, and the in-process evaluator needs about 9 GB on a full window. The
full run's fits and applies would therefore fail at the first full window on
the 8G training worker.

**Levers.** Blocked ``fill`` propagation in ``cafaeval-protea`` (identical
output, about 0.5 GB instead of 9) or a 16G worker for these operations; rows
kept as columns end to end (integer codes for proteins, terms and stratum
fields); one restoration per window; the key scans grouped once.

The calibrated maximum, its comparators and the pick
----------------------------------------------------

**Approach.** The sub-sources' calibrated rows are joined side by side, one
dictionary entry per (protein, term) and source. They are combined by the
maximum, recording the winner and the runner-up, or by a comparator: an
identity-weighted mix, an e-value cascade, or a convex mix with one weight per
aspect chosen on a grid of 101 values. The result is recalibrated per cell out of
fold, restored and evaluated. The coverage guarantee then raises each target's
best unknown term to the declared threshold, and the pick reads each candidate's
rendered image from its weights document.

**Cost model.** The join is ``O(sources x N)`` in Python; the convex mix sorts
each aspect's rows once per grid value, ``O(101 x n log n)`` per aspect and fold
model, for six models.

**Synthetic.** Choosing the convex weight took 2.6 to 3.0 s per 200,000 rows
(two runs).

**Inferred.** At 10 M rows per aspect, six models and three aspects, about 40
minutes per fit.

**Levers.** Count the rows at or above each threshold with ``searchsorted`` and
``bincount`` instead of sorting: the same counts with the same float
comparisons, ``O(n)`` per grid value, about ten times faster. Join the
sub-sources on integer codes, as columns.
