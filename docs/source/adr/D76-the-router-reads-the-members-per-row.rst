The router reads the members per row, where the mixture weights them per stratum
================================================================================

Status
------

Proposed. 2026-12-26. Waiting for the author's word on whether the mechanism is
deployed and, separately, on whether it is ever read on the selection frame.

Context
-------

The champion is a stratum mixture over five calibrated members. Its score of a
``(protein, term)`` is ``sum_m w[S(p, a), m] * c_m(p, t)``: one weight vector per
stratum, where a stratum is the knowledge class and aspect, then the identity band
of the closest truth member, then the length band. The weights are on the simplex
and fitted out of fold on the three fitting windows.

Measured on the validation frame, that whole apparatus (four levels of
stratification, 178 strata, a fitted simplex per stratum) is worth **+0.0035**
over its own dominant member read alone, with a 95 % interval of
``[+0.0013, +0.0056]`` over 2,000 paired replicates. The gain is not spread evenly.
It is the cells where the target already had an annotation of the aspect: LK/BPO
``+0.0097`` and LK/MFO ``+0.0049`` exclude zero. In two of the three cells where the
target had no prior annotation of the aspect, **the dominant member alone reads
higher than the mixture**: PK/BPO ``0.1948`` against ``0.1940`` and PK/CCO ``0.3375``
against ``0.3361``.

The weights are not the reason. Mass weighted over the deepest strata, the
champion's simplex already gives ``trees_over_sources`` between ``0.8549`` and
``0.9303`` in every one of the nine cells, so it is not mis-weighted in any gross
sense; the residual tenth is spread over members that read 0.03 to 0.05 below it in
exactly those cells, and a simplex fitted out of fold does not walk all the way to a
corner.

What the measurements say instead is that one weight vector cannot answer two rows
of one stratum differently, and the rows of one stratum disagree:

* the per-protein oracle over the same five members reads ``0.4849`` against the
  mixture's ``0.4223``, and over thirteen members ``0.5424``;
* mixing those same thirteen instead of five moves the mixture by ``+0.0008``,
  nothing, so **members that add nothing to a mixture nearly double the ceiling of a
  router**;
* the oracle picks the strongest member, the trees at ``0.4189``, on 8.4 % of
  proteins, and ``own_annotations`` at ``0.3415`` on 22.6 %;
* the two members that read HIGHEST after the trees, the weighted vote at ``0.3998``
  and the consensus at ``0.3958``, are picked LEAST of the thirteen, 3.9 % and
  2.4 %, because a combination of sources is a good average and therefore almost
  never the uniquely best answer on one protein.

That last line is the shape of the problem. Collapsing sources into a score buys the
average and spends the per-protein distinctness the ceiling is made of.

Decision
--------

Add the **router** as a mechanism of its own, beside the mixture rather than inside
it: one model per fold over a row's whole member vector and the shape of that vector,
trained against the label with the row's information accretion as its weight.

Three choices inside that, each measured rather than preferred.

**Not a third weighting.** ``simplex`` and ``one_member_per_stratum`` both produce
weights per stratum and the apply multiplies by them. A router produces no weights,
so it cannot be expressed in that contract without the apply lying about what it did.

**Trained against the label, not against which member is best.** Of the
parameter-free rules read on the same frame, the one that identified the oracle's
member most often, 24.5 % of rows against the strongest member's 8.4 %, scored
the worst of all, ``0.2140`` against ``0.4189``. A wrong pick toward a member that
emits almost nothing destroys recall; a wrong pick toward the strongest member is
usually only slightly wrong. A router aimed at the member is aimed at the wrong
thing.

**Rows of no mass dropped.** The evaluator's estimator reads nothing of them, so they
can only teach the router to spend effort where no score follows.

What the platform holds
-----------------------

The pure mechanism is ``protea.core.stratum_router``: the columns a row contributes (its member
probabilities, then how many of them are above zero, the largest and second largest, their gap,
the mean and the spread), a booster per fold and one over every fitting row. The first summary is
counted and not called "members proposing": the side-by-side fills an absent member's row with 0
and an isotonic calibration emits an exact 0 for a block with no positive label, so a zero is two
different things and that column cannot tell them apart.

``fit_stratum_router`` fits it on the fitting windows. It assembles its rows through the mixture's
own window machinery, over the same members, the same out-of-fold artifacts, the same fitting
windows and the same fold assignment, which is the point: the two mechanisms are then read against
each other and not against two different assemblies of the rows. The per-fold boosters make the
out-of-fold image the threshold per cell is declared on; the booster over every fitting row is what
an apply reads, because a window the fit never saw has no fold and so none of the per-fold models
is the right one for its rows.

Two guards are worth naming. The boosters name their columns, so a stored model describes what it
reads and an apply refuses one whose columns are not that fit's members in that fit's order. And a
cluster stage's fit is refused rather than accepted silently: there is no cluster script for the
router, so reading one back would hold it to an export no script wrote.

Consequences
------------

**The router does not beat the strongest member.** On the three fitting windows, out
of fold on the champion's own fold assignment, two readings that share no code agree
in the fourth decimal. The fitted documents' own per-cell blocks, which are evaluator
grade (cafaeval, ``prop`` fill, ``cafa`` norm, no orphans, the terms already held at
t0 excluded), pooled over the same 959 to 1,854 protein-window units per cell, put
``trees_over_sources`` at ``0.4016`` on the flat mean of the nine cells and the router
at ``0.3977``. The candidate rows under the evaluator's estimator put them at
``0.4282`` and ``0.4242``. So the router is ``-0.0039`` and ``-0.0040`` behind, winning
four cells of nine in both readings and losing most where the trees are strongest,
LK:MFO and NK:MFO. It levels the cells rather than lifting them.

It is behind the champion mixture too, which reads ``0.4046`` on the same cells, by
``-0.0069``, losing eight of the nine cells to it. That mixture needed no new fit:
over the same thirteen members, the same three windows and the same fold seed, the
operation resolved to a record registered on 2026-12-13 under this fit's own fold
digest, so **the comparator had been in the store for thirteen days before the router
was built**. The mixture is ``+0.0030`` over its dominant member here, which is the
same quantity read as ``+0.0035`` on 211 -> 227 by another script on another window.

What the router does beat is the maximum over the thirteen, ``+0.0279`` on the nine
cells (``0.4242`` against ``0.3963``) and ``+0.0350`` pooled, and that maximum is
itself below the single best member. So the router sits between a poor combination and
the best member, nearer the member, and below the mixture: **last of the three
mechanisms.**

Why it levels them, measured over the same export and without fitting anything
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

**It cannot see which cell a row is in.** The nineteen columns are the thirteen member
probabilities and six summaries of that same vector (``protea.core.stratum_router.columns``).
None of them names the knowledge class, the aspect, the identity band or the length
band, and those four are exactly the levels of the stratum tree: the export records
178 strata, every path of depth four, level 0 in ``{LK, NK, PK}``, level 1 in
``{BPO, CCO, MFO}``, level 2 the five identity bands and level 3 the four length bands.

A member that emitted nothing in a cell would still leak the cell through its zero, so
this is measurable. Over the 8,156,695 rows the fit can teach on, the per cent where
each member emits a nonzero score, largest minus smallest across the three aspects:
``supervised_head_truth`` 8.06 points (15.32 / 18.50 / 10.44), the largest of the
thirteen; ``calibrated_maximum`` 6.46; the other eleven under 6. **Any member at all:
99.99 / 99.92 / 99.84 per cent, a spread of 0.15 points**, so the
``probabilities_above_zero`` column is near constant. By knowledge class the largest is
``calibrated_maximum`` at 11.00 points and PK does carry a signature, every supervised
head firing less there, but LK against NK is nearly nothing.

**And the loss the fit minimises is pooled and lopsided.** It is ``objective: binary``
weighted by the row's information accretion over every row of every cell at once, with
no subsampling beyond dropping the massless. Each cell's share of it against the one
ninth the headline gives it:

.. list-table::
   :header-rows: 1

   * - cell
     - rows
     - share of the loss
     - share of the headline
   * - PK:BPO
     - 3,873,379
     - 45.71 %
     - 11.11 %
   * - LK:BPO
     - 1,343,886
     - 13.98 %
     - 11.11 %
   * - NK:BPO
     - 1,341,258
     - 13.83 %
     - 11.11 %
   * - PK:CCO
     - 398,608
     - 6.12 %
     - 11.11 %
   * - PK:MFO
     - 298,555
     - 5.67 %
     - 11.11 %
   * - LK:MFO
     - 264,119
     - 4.95 %
     - 11.11 %
   * - LK:CCO
     - 235,667
     - 3.56 %
     - 11.11 %
   * - NK:MFO
     - 186,959
     - 3.19 %
     - 11.11 %
   * - NK:CCO
     - 214,264
     - 2.99 %
     - 11.11 %

By aspect that is 73.53 per cent BPO, 12.67 CCO and 13.80 MFO against 33.33 each.
**PK:BPO alone is 45.71 per cent of what the fit minimises and 11.11 per cent of what
the table reports.**

The reading agrees with both facts, and it agrees in all three readings of the table.

.. list-table::
   :header-rows: 1

   * - comparison
     - the three BPO cells
     - the other six
     - gap
     - BPO cells won
   * - router minus the best single member, the fitted documents' blocks
     - **+0.0018**
     - -0.0068
     - +0.0087
     - 3 of 3
   * - router minus the best single member, the candidate rows
     - +0.0008
     - -0.0063
     - +0.0071
     - 2 of 3
   * - router minus the champion mixture, the fitted documents' blocks
     - -0.0029
     - -0.0089
     - +0.0060
     - 0 of 3

**The three cells carrying 73.53 per cent of the loss fare better than the other six in
every reading**, and on the evaluator-grade reading against the strongest member the
router wins all three of them while losing five of the six others. The rank correlation
between a cell's loss share and its difference is ``+0.65``, ``+0.63`` and ``+0.62``
over nine points, which on nine points is suggestive and not proof. The grouped
statement needs no rank arithmetic and is the one that stands.

So the mechanism is not capacity. The mixture minimises the **same** information
accretion weighted cross-entropy, but one node's rows at a time (``tree_pass`` solves
over ``rows.span(tree, node)``), so a node that keeps its own weights reads only its own
rows. The headline is the flat mean of nine cells, a local aggregate, and the router's
objective can carry no locality at all. It was built to escape averaging over sources
and it averages over cells instead. This record does not claim a reweighting would fix
it; it says where a next attempt would have to differ.

How local the mixture actually is, which is less than per stratum
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Saying the mixture fits "per stratum" describes what the mechanism can do, not what the
champion document does. An inner fold keeps a child only where its own weights lower the
loss against inheriting its parent's, and in the adopted document most children do not:

.. list-table::
   :header-rows: 1

   * - level
     - splits on
     - nodes
     - kept their own
     - of the mass
   * - 0
     - every row
     - 1
     - 1 (100 %)
     - 100.0 %
   * - 1
     - t0 category and aspect
     - 9
     - **6 (66.7 %)**
     - 43.7 %
   * - 2
     - identity band
     - 45
     - 4 (8.9 %)
     - 7.1 %
   * - 3
     - length band
     - 178
     - 19 (10.7 %)
     - 3.4 %

**Thirty of 233 nodes keep their own weights, 12.9 per cent.** LK:MFO, PK:BPO and PK:MFO
inherit the root's globally pooled weights, and below the cell level almost everything
does. So the locality that buys the mixture its ``+0.0030`` over its dominant member is
coarse, essentially the cell, and the router has not even that.

The obvious consequence can be checked and the check is weak. If the router loses for
being globally pooled, its deficit against the mixture should be smaller in the three
cells where the mixture is pooled too. The means go that way, ``-0.0054`` against
``-0.0077``, but the three inheriting cells read ``-0.0158``, ``-0.0013`` and ``+0.0009``,
a spread wider than the difference between the group means. **Three cells cannot carry
this, and the figure is recorded as not evidence rather than left out.**

A second asymmetry is worth naming rather than leaving to be found. The router's shape
was never tuned: rounds, leaves, learning rate and the leaf minimum are a first guess
and no fold ever chose among them, while the mixture chooses its pull strength and
which strata keep their own weights per outer fold on an inner fold. This compares a
tuned mechanism with an untuned one, in the mixture's favour. It is the smaller of the
two asymmetries.

.. _d76-the-wrong-member:

The figures this record carried until 2026-12-27
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

It said **+0.0897** and **+0.0885** "against always taking the strongest member",
positive in five folds of five, range ``+0.0828`` to ``+0.0971``, with a
leave-one-window-out replication agreeing to the third decimal. The member was
``nearest_neighbour``, the second weakest of the thirteen, and not
``trees_over_sources``.

The two reading scripts wrote the thirteen members in the PAYLOAD's order and indexed
the export's probability columns with it. Those columns are in the CONTEXT's order,
which is alphabetical, so ``probability_4`` is ``nearest_neighbour`` and the trees are
``probability_12``. The export records its own order, under ``options.members`` in its
``fit-inputs.json``, and the script did not read it. The whole reported gain,
``0.4282 - 0.3222 = 0.1060``, is the distance between the strongest member and the one
the index pointed at.

Every discipline this record relied on was applied to the same wrong column: the
platform's own simplex imported rather than reimplemented, the folds held out, the
replication, the five of five, the caveats carried. A replication replicates the
defect. What caught it was reading the same quantity through a path that shares no
code with it, the platform's own fitted document, whose baseline sat ``0.08`` away;
and then the column itself, which is zero on ``97.07 %`` of rows where the trees' own
out-of-fold artifact is zero on ``0.41 %``.

**Index a member by the order the artifact records and assert it, or name every member
in the output.** A single unlabelled baseline is where a wrong index hides.

The decision stands as a decision: the mechanism is built, deployed and explained, and
the engineering it forced found twelve defects. What does not stand is the claim that
it recovers routing room.

Two things this record does not claim, and they travel with every number in it.

The candidate-row figures pool every row of a window rather than scoring nine cells
and averaging, and nothing in them is propagated to ancestors, normalised per protein
or stripped of the terms the protein already held, all of which the evaluator does.
**They are not an** ``f_micro_w`` **headline and must never be set beside one.** The
per-cell figures from the fitted documents are evaluator grade and are the ones a
reading reports.

194 -> 211 is a fitting window. What replicates is travel between fitting windows,
not arrival at the selection frame. This session has one case the other way already:
our own segment encoder was ``+0.0015`` on 211 -> 227 and ``-0.0007`` across the three
fitting windows, so a single frame has been wrong here before.

And the ceiling is a ceiling. The oracle picks with the truth in hand, so ``0.5424``
bounds what a router could collect and says nothing about what one can learn. That
ceiling is unaffected by the index defect above, because the scripts that measured it
key their tables by member NAME and not by position. What is established is therefore
narrower than this record once claimed: the gap between ceiling and champion is
routing rather than membership or weighting, and **this** router does not reach into
it.

Reading the router on 211 -> 227 spends the selection frame and is a separate
decision from landing the mechanism. Nothing here presumes it.
