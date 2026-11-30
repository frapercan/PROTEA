ADR-D67: The literature ladder: one instrument, two instances, a toy before the corpus
======================================================================================

:Status: Accepted (2026-11-29, the author: "Me parece perfecto"), as proposed on 2026-11-27.
:Date: 2026-11-27
:Author: Francisco Miguel Perez Canales
:Phase: experimentation restart (the literature ladder)
:Depends on: ADR-D55 (evaluated explorations), ADR-D59 (photos and evidence
             channels), ADR-D60 (one universe, three families), ADR-D61
             (homology table), ADR-D62 (embedding bank), ADR-D64 (methods fitted
             inside the platform, proposed)
:Note: 2026-11-30, PROTEA #1348 moves the cafaeval-protea pin of decision 6
       to ``8eaff9bf`` (cafaeval-protea #29: the ontology parsed once, each
       prediction file read once); this record keeps its original wording.

Context
~~~~~~~

The experimentation restarts clean, in phases. The literature on transferring GO
terms from neighbours (the CAFA baselines, goPredSim, FANTASIA, DeepGOPlus, Zhang
and Freddolino, GOLabeler, NetGO, InterLabelGO+, GOtcha, Venn-Abers) is
reproduced inside PROTEA as an ordered ladder of rungs, each read with one
instrument and compared with the rung below it, cell by cell. The ablation of
2026-11-26 showed raw cosine scores censored at the grid's top edge, oracle
thresholds that move with the arm, and coverage holes in the no- and
limited-knowledge cells. The protocol below makes every rung comparable at a
threshold declared in advance, by stratum, with intervals that hold for the nine
cells together, and says how choices among several candidates are made and how
error is controlled.

Decision
~~~~~~~~

1. **The ladder.** The rungs, in order: 0 term frequency; 1 the protein's own t0
   annotations; 2a homology top-hit identity; 2b the bitscore x identity vote over
   all hits of the cut's homology table; 3 the protein language model nearest
   neighbour; 4 depth and votes; 5 the uncensored reading and the declared
   threshold; 6 search-space normalisation; 6b the eight language models, each
   read under the recipe selected for Ankh base; 7 regime calibration; 8 the
   identity gate (the maximum of calibrated probabilities, and the coverage
   guarantee); 9 the champion refit from 160 with a protein-grouped holdout; 10
   two supervised heads; 11 the platform's reranker over the sources, last; 12
   own representations: SF-JEPA, and the lexicon, through which the label-free
   domain model enters. Ankh base drives every rung. A rung may carry literal
   variants, which reproduce a published method and are never adopted, beside the
   variant that may enter the recipe.

2. **Two axes.** *Donor pool breadth*: four cumulative levels by admission route
   at each opening cut, declared as sets of photo members: experimental;
   experimental or reviewed; plus curated inference; every member. *Transfer
   channels*: the evidence channel of each donated annotation at the cut
   (ADR-D59), named in the donor policy. The recipe reads the five recipe
   channels. Signature electronic is a mirror channel (the author, 2026-11-15):
   stored, measured in one mirror arm, "recipe + signatures", read on 211->227,
   and never read by the recipe, whether the annotation belongs to a donor or to
   the protein itself.

3. **Windows and instances.** Four LAFA windows of about three years: 160->194,
   177->205 and 194->211 are the fitting windows; 211->227 is the selection
   window. Every labelled input of a window (annotation set, ontology snapshot,
   photo, donor states, homology table, count maps, heads) and its space
   statistics are built at the window's opening cut. **Instance 211** fits on the
   three fitting windows, stacked, with every internal validation grouped by
   protein, and selects on 211->227. Selection on 211->227 is allowed; fitting on
   its labels is never allowed, not even cross-fitted. **Instance 227** refits
   the frozen recipe (its rules, not its numbers) on the four windows, 211->227
   included, with every source rebuilt at each window's opening cut, and is read
   on 227->230 once, the decisive held-out test, by the author's word. Nothing
   from GOA 228 onward enters development before that read; the mark stays at
   227. *Label-free encoders are the one exception to building at the opening
   cut*: the eight language models, the lexicon and the SF-JEPA encoder are
   trained once per instance (for instance 211, SF-JEPA is pretrained on
   UniRef50 2022_03, the last UniProt release before 211, as the lexicon is, and
   may then be fine-tuned on the member sequences of photos 160 to 211 as a
   declared variant; the author, 2026-11-28), so the fitting windows see
   encoders trained on sequences after their opening cut. This is not a label leak; calibrators
   fitted on the fitting windows may be over-confident for these sources, so the
   transport diagnostic is read per source.

4. **What is fitted where.**

   .. list-table::
      :header-rows: 1
      :widths: 28 32 22 18

      * - Object
        - Fitted on (instance 211)
        - Chosen on
        - Read on
      * - Space statistics (rung 6)
        - label-free, every member sequence of each opening cut's photo
        -
        - every window
      * - Count-map strengths (rung 12)
        - donors at t0 of each window
        -
        - every window
      * - Supervised heads (rung 10)
        - each opening cut's t0 labels, cross-fitted inside the cut on the
          shared folds
        - penalty or epochs, nested in the folds
        - each window from its own cut
      * - Reading of every arm: per-cell calibration and declared thresholds
          (rung 5)
        - out of fold on the benchmark pairs of the pooled fitting windows
        -
        - 211->227
      * - Regime calibrators (rung 7)
        - the same rows
        - strata merges, nested in the folds
        - 211->227
      * - Recalibrated maximum (rung 8)
        - out of fold on the same rows
        -
        - 211->227
      * - Champion (rung 9)
        - the same rows of the own-annotation candidates
        - rounds and leaves, nested in the folds
        - 211->227
      * - Reranker over the sources (rung 11)
        - the same rows
        - rounds and leaves, nested in the folds
        - 211->227
      * - Recipe choices among several candidates (depth and preset, breadth
          level, admitted channels, transform, homology variant, lexicon
          variant, calibration identity, reranker objective)
        -
        - picked on the fitting windows' out-of-fold readings (decision 10),
          confirmed on 211->227
        -

5. **Sources are separated.** Neighbour retrieval always excludes the query by
   accession (``self_exclusion: "accession"``); its twins under other accessions
   stay donors. The LAFA and CAFA5 literal arms remove the query by accession
   after retrieval, as LAFA's code does (``accession_after_retrieval``): the same
   exclusion, read at LAFA's depth. The protein's own t0 annotations are a
   separate source. InterPro is not a separate source at first: its electronic
   annotations belong to the mirror channel.

6. **Instrument.** cafaeval-protea ``203af0a2`` with LAFA's options
   (``-prop fill -norm cafa -no_orphans``, ``-known`` on PK, ``th_step`` 0.01).
   Per cell: the oracle Fmax with its threshold and edge flags (``f_micro_w``
   headline, ``f_w`` beside it); F, precision, recall and coverage at the
   declared threshold; S at the declared threshold and Smin (information-accretion
   weighted, with its threshold). Readings: raw, for LAFA parity; percentile
   rank, a diagnostic never declared; calibrated per cell, the scale every
   declared threshold lives on. The declared threshold of an arm in a cell,
   ``tau*_c``, is the grid argmax of F on the pooled fitting windows' out-of-fold
   calibrated scores; thresholds declared on raw scores are transport
   diagnostics only. **Every calibrated reading and every fitted set is
   hierarchy-consistent**: after its fitted map, each term takes the maximum of
   itself and its predicted descendants under the window's t0 graph, then scores
   are rendered as the evaluator renders them (``'%.4f'``), then the grid is
   built; so the evaluator's fill propagation and a maximum propagation give the
   same result. A raw literal set keeps the evaluator's fill semantics, as LAFA
   scores it.

7. **Strata and the two categories.** Every result is reported by category x
   aspect x identity band (none, <=30, 30-60, 60-90, >90, from the window
   placement's closest truth member) x length band (<=512, 512-1024, 1024-2048,
   >2048), with n per stratum; strata under 30 proteins are shown flagged, a
   display convention. Reports use the evaluator's category, which depends on t1
   (both ends are trimmed to terms alive at both, and NOT rows of both ends
   count). **A method uses only the t0 category**: partial knowledge in an aspect
   if the protein's closed t0 experimental state has a term in that aspect,
   limited if it has one in another aspect, none otherwise, under the t0 NOT and
   remapping rules. It keys every calibration stratum, every feature that names a
   cell and the coverage guarantee. The disagreement between the two categories
   is counted per window.

8. **Paired comparisons.** A comparison names its arm, its reference, its method
   axis (exactly the method fields in which the two arms differ, as
   ``protea.core.method_seal`` checks, directly or through the readings'
   inputs), its operating point and the effect of interest before it is read. It
   is a protein-level paired bootstrap with one stream of protein resamples
   shared by the nine cells; the differences are read at each arm's own declared
   thresholds (primary) and with the threshold re-selected in every resample
   (secondary). The nine cells get simultaneous 95 % percentile intervals,
   balanced (Beran 1988): one per-cell level, raised until the share of
   replicates with every cell inside its interval reaches 95 %. The number of
   resamples is raised until the Monte Carlo error of every bound, read from its
   order statistics, is below 0.001; the seed is recorded. The minimum detectable
   effect is read from the simultaneous interval at power 0.80. Both arms are
   produced under one deployed revision, or the revision is named in the axis
   with evidence that the reference reproduces byte for byte under the newer
   one. The mean of the nine cells is a summary line, never a criterion.

9. **Adoption rule (the author, 2026-11-27).** An arm replaces its reference in
   the recipe when some cell is resolved in its favour by the simultaneous
   intervals with an estimated gain of at least 0.01, and no cell is resolved
   against it. A cell is resolved when its simultaneous interval excludes zero.
   All cells null with power keeps the simpler arm; underpowered cells are
   reported as such and never read as equality. The family is always the nine
   cells; no other criterion adopts. A rung may report stratum diagnostics
   (identity bands, for example), which never adopt. A verdict never deletes an
   arm: what is not adopted stays in the record, and the author decides what is
   ruled out.

10. **Choices among several candidates.** A recipe choice with several
    candidates declares, before anything is read, its candidates, its reference
    and an order that lists the reference first. The pick is made on the fitting
    windows by the image of the adoption rule: from each candidate's out-of-fold
    reading, the per-cell F at its declared threshold; candidates losing 0.01 or
    more against the reference in some cell are out; among the rest, the most
    cells gaining 0.01 or more; then the largest smallest gain; then the declared
    order. When no candidate gains 0.01 in a cell, the reference stays. The pick
    is then compared with the reference on 211->227 under the adoption rule,
    once; if it is not adopted, the reference stays. 211->227 is read once per
    choice.

11. **Error control.** Error is controlled per comparison: a comparison holds the
    chance of any false resolution in its nine cells at 5 %. The ladder makes
    many comparisons; the record reports their number, and no ladder-wide bound
    is claimed. The 211->227 estimates of adopted arms are conditional on having
    passed the rule and are optimistic. 227->230, read once, is the decisive
    held-out test.

12. **Fitting discipline.** Every fitted object is fitted only on the benchmark
    pairs of the fitting windows, the (protein, aspect) pairs of their NK, LK and
    PK buckets, which are the pairs the evaluator averages over; at application
    it scores every aspect of every target, since a method cannot know t1, and it
    reads only the window's t0 side and its declared target set, never the
    window's truth. One fold assignment, drawn by protein group (accessions
    linked by a shared sequence at any cut of the instance) with one recorded
    seed, is shared by every fit of the instance (rungs 7, 8, 9, the heads'
    cross-fitting in 10, and 11). Every selection a fit makes (merges, rounds,
    leaves, penalties, epochs) is nested: the model that scores a fold never
    chose anything with that fold's labels. Fits run in order: the champion's
    out-of-fold scores, then regime calibration, then the maximum, then the
    reranker, each reading the levels below through their out-of-fold artifacts.
    The heads are fitted on each opening cut's t0 labels only and cross-fitted
    inside the cut on the same folds. Nothing is fitted on 211->227 labels in
    instance 211.

13. **Coverage guarantee.** Rung 8's coverage guarantee (each protein's best
    not-yet-known term raised to the declared threshold) is the recipe's last
    step, a constraint the recipe carries. Every adoption comparison reads arms
    without it. Its effect is read once per stack version as its own declared
    comparison, the recipe with it against the recipe without it, with its
    expected sign on ``f_micro_w`` stated before the read (not positive: a forced
    term lies below the threshold, which sits near half the optimal F), and
    coverage, ``f_w`` and S read beside it.

14. **Toy before corpus.** Every rung first runs on a toy: 2,000 to 3,000 targets
    per window, stratified by cell x identity band x length, drawn with a
    declared seed and declared as query sets, with the window's truth restricted
    to them; the reference corpus is the full photo of each cut. The toy runs one
    declared recipe fixed in advance. Toy numbers decide nothing: the toy proves
    that each rung runs end to end, with parity where a reference exists and with
    declared provenance. The full run, in the public store after the author's
    word, repeats the jobs on the full windows and repeats every choice by
    decision 10.

15. **Records.** Every prediction set names its window, photo, homology table,
    configuration and bank, space statistics, donor policy (breadth set,
    channels, self exclusion), query set, scoring, calibrator and threshold
    artifacts by id and sha256, the code revision and the jobs. Every column and
    meta key a writer puts on a prediction set is classified as method identity
    or as execution in ``protea/core/method_seal.py`` before the writer merges.

16. **Names.** Every new canonical name (contract vocabularies, query set kinds,
    operations, tables, columns, weights kinds, meta keys, feature families,
    record vocabularies) is accepted by the author before any code that carries
    it merges.

Consequences
~~~~~~~~~~~~

Every rung costs one candidate run per window and per source variant, and a fixed
chain of readings. Fitted objects are never evaluated by the platform's evaluator
on their own fitting windows (the leakage guard refuses it); their out-of-fold
reading there is computed inside the fit with the evaluator's own code and kept
as an artifact that later fits read. A fitted method pins only its fitting
windows and weights dated at or before 211; the windows it is applied to are
inputs of a separate apply step, never pins. The intervals are conditional on
the fitted artifacts and carry no fitting-window variance, the right object for
a comparison on a selection window.

Alternatives considered
~~~~~~~~~~~~~~~~~~~~~~~

One long 160->227 window (rejected: the horizon changes the base rate).
Cross-fitting on 211->227 (rejected: card 10 was voided for it). A toy as an
evaluation-time filter (impossible: ``restrict_gt_to_predicted`` is retired; a
toy is a window). Calibration per cell as the recipe (kept as rung 5, the reading
every arm is declared on: a per-cell monotone map cannot raise the per-cell exact
oracle Fmax; on the 0.01 grid it can move the grid oracle when the raw scale is
censored, which is why rung 5 exists). Per-cell 95 % intervals read one cell at a
time (rejected: with nine cells an arm with no effect would be resolved in its
favour in some cell about one time in six). A second adoption path through
identity bands (rejected: two families joined by "or" double the false adoption
rate, and a band is a subset of a cell). Choosing among candidates on 211->227
under one family over candidates x cells (not chosen: wider intervals and a
211->227 estimate biased by the selection; it remains the fallback if the fitting
windows' pick proves unstable across the three windows). Fitting calibrators on
every candidate row (rejected: pairs the evaluator never scores would enter as
negatives).
