Evaluation and strata
=====================

Every prediction set is read with one instrument: ``evaluate_prediction_set`` with
``cafaeval-protea`` pinned at ``8eaff9bf`` (cafaeval-protea #29: the ontology
parsed once and each prediction file read once) and LAFA's options, three
settings (no, limited and partial knowledge), 99 thresholds and a per-protein
sink whose curves become the per-protein grid. ``stratify_evaluation`` then
pools the grid by the window's strata. The numbers here come from the toy
ladder's stage S4 (76 evaluations at revision ``7c228678``) and from full-window
evaluations of 211->227 on 2026-11-22, both read with the pin before it,
``203af0a``, under which every call parsed the ontology itself.

.. contents:: On this page
   :local:
   :depth: 1

Staging the inputs
------------------

**Approach.** Guards first (held-out windows, leakage, and a probe that the set
is fully scored), then the window's persisted ground truth through the verified
path, the ontology and the information accretion table from the store (sha256
checked), the truth files, and the set's stored scores streamed with one
``COPY`` filtered to the window's targets, sorted by protein and term, rendered
with four decimals and written as the evaluator's prediction file.

**Cost model.** ``O(N log N)`` for ``N`` stored rows (the sort dominates), plus
the truth rows; memory ``O(N)`` (Arrow columns, and about 100 bytes per row of
rendered strings while rendering).

**Measured.** On the full window (37,658 targets, 39,028 terms of interest),
staging took 5.1 s for 1.0 M rows (job ``9e58a56c``) and 102.3 s for 11.3 M rows
(job ``b1f5e198``), both under the ``percentile_rank`` reading, which rewrites
the file and reads it again with pandas. The probe that a ``go_prediction`` set
is fully scored took 9.1 s on the 11.3 M-row set: it can stop early only when an
unscored row exists, so a fully scored set is read row by row.

**Levers.** Compute the score scale from the table already in memory and write
the percentile file with pyarrow; a partial index for the probe; an exact
vectorised renderer for four decimals.

cafaeval, setting by setting
----------------------------

**Approach.** One ``cafa_eval`` call per setting, on one parse of the ontology
and one read of the prediction file that the three settings share (#1348). The
parse, one graph per aspect with the information accretion, is made once per
evaluation and copied for each call's terms of interest. Each call parses the
truth into dense boolean protein-by-term matrices, propagates the predictions
under ``fill`` through a dense float64 protein-by-term matrix per aspect, and
runs a sparse confusion kernel: each score goes to its highest active threshold
bin, and a reverse cumulative sum gives each protein's curve. It runs on one
core (``n_cpu`` 1), because the per-protein sink needs the sparse kernels.

**Cost model.** Per setting and aspect, with ``E`` targets and ``T`` terms:

- the ontology parse, ``O(terms + edges)``, once per evaluation (three times
  before #1348);
- the truth, ``O(E x T)`` booleans;
- the ``fill`` propagation, ``O(E x T)`` float64 values of memory, and time in
  the predicted rows times their ancestors;
- the kernel, ``O(nnz + E x 99)``.

Memory scales with targets times terms, not with the number of predictions.

**Measured.**

- Toy (S4, the evaluations journal): the 228 calls of the 76 evaluations parsed
  the ontology in 0.65 to 1.01 s each, so about 2.1 s of an evaluation's 6.5 s
  was three parses of the same file; truth 0.15 to 0.38 s; reading and
  propagating the predictions 0.13 to 0.83 s.
- Full window (job events and journal, 2026-11-22): the partial-knowledge
  setting took 25.8 s at 1.0 M rows and 38.1 s at 11.3 M; propagating its
  biological-process aspect over 22,719 targets took 6.3 to 10.6 s; a whole
  evaluation took 51 s at 1.0 M rows and 183 s at 11.3 M.
- Memory: an evaluation of a 1.66 M-pair set on the full window was killed at
  8G in the partial-knowledge setting; given 24G, six such evaluations peaked
  at 9.1 GB (the evaluations drop-in, 2026-11-21). The worker now has 16G.

**Inferred.** The dense ``fill`` matrix for that aspect is about 22,719 targets
times 28,000 to 30,000 terms times 8 bytes, roughly 5 GB, plus boolean masks of
the same shape. CAFA-sized windows would pass 16 GB.

**Levers.** Propagate in blocks of about 2,000 proteins: rows are independent,
so the output is identical and the memory becomes ``O(block x T)``. Parsing the
ontology once per evaluation and reading the prediction file once for the three
settings is done (#1348): on a stored toy evaluation's inputs (the 211->227
window's bank check, a prediction file of 2,000 targets) the three settings took
2.29 s instead of 3.95 s.

The per-protein grid and the evaluation artifacts
-------------------------------------------------

**Approach.** For each setting, the sink's 99-point curves of true-positive and
predicted mass per protein become ``per_protein_grid.parquet`` (both
weightings, fixed-size float32 lists, a footer stamping the evaluation frame).
Every file of the evaluation's working folder, its inputs included, is then
uploaded under ``eval_artifacts/<result>/`` with its sha256 recorded.

**Cost model.** The grid is ``O(E x 99)`` values per setting. The upload is
``O(total bytes)``, dominated by the copied inputs.

**Measured.** The partial-knowledge grid of the full window holds 43,596 rows:
2.0 MB for the 1.0 M-row set and 10.0 MB for the 11.3 M-row set, written in 0.4
and 0.9 s. In the development store (2026-11-30, 425 results under
``eval_artifacts``, 51.07 GB):

.. list-table::
   :header-rows: 1
   :widths: 50 20 30

   * - Object
     - Size
     - What it is
   * - ``known_terms.tsv``
     - 21.69 GB
     - A copy of the window's known terms; never passed to cafaeval
   * - ``predictions/predictions.tsv``
     - 16.34 GB
     - A copy, as text, of rows held in Postgres
   * - ``pk_known_terms.tsv``
     - 8.93 GB
     - A copy of the window's known terms in the partial-knowledge setting
   * - ``gt_NK.tsv``, ``gt_LK.tsv``, ``gt_PK.tsv``
     - 2.31 GB
     - Copies of the window's truth
   * - ``terms_of_interest.txt``
     - 0.18 GB
     - A copy of the window's terms
   * - Grids, curves and best tables per setting
     - 1.63 GB
     - What readers use

So 49.45 GB, 97 %, are copies of inputs; the window's persisted ground truth
they derive from is 56 MB in all. The two full-window evaluations above stored
128 MB and 416 MB.

**Levers.** Upload only the curves, best tables and grids; rebuild an
evaluation's input files on demand from the window's ground truth and the stored
set, refusing when a rebuilt file's sha256 differs from the one the result
recorded. The author accepted stopping these copies and deleting the existing
ones on 2026-11-30 (:doc:`known_costs`).

stratify_evaluation
-------------------

**Approach.** Reads each setting's grid and its published best table, takes the
column at the published threshold, places each protein on the window's axes
(placement and neighbourhoods) and pools the micro sums per cell into
``strata.parquet``.

**Cost model.** ``O(E)`` per setting plus one placement read; memory ``O(E x 99)``
while a grid is loaded.

**Measured.** 0.53 to 2.40 s (median 0.92 s) over 475 jobs on 211->227,
2026-11-21 to 2026-11-23. Linear, and no lever is needed. It reads at the
result's own best threshold; readings at declared thresholds are the job of
``read_operating_point`` (:doc:`calibration`).

Fixed costs around short jobs
-----------------------------

**Measured.** A toy evaluation is 6.51 s of work on average (76 jobs at
``7c228678``; 6.60 s at ``3877a267``, so the recent changes did not slow it). The
worker's job pump rechecks a finished job every 5 s (``_PUMP_SECONDS``), so the
consumer reports job times in multiples of five seconds and a 6.5 s evaluation
holds the worker about 10 s. The toy driver polls each job every 15 s, so S4
started one evaluation every 15.2 s: its 76 evaluations took 19 minutes of wall
clock for about 8 minutes of work.

**Levers.** Wake the pump when the job's thread ends; poll adaptively in the
driver, from 1 s up to 15 s.
