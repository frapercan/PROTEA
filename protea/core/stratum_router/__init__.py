"""The router: the members' calibrated probabilities read per row instead of mixed per stratum.

The stratum mixture answers a (protein, term) with ``sum_m w[S(p, a), m] * c_m(p, t)``, one
weight vector per stratum applied to every row of that stratum alike. That is measured to be
worth +0.0035 over its own dominant member, with the whole gain in the cells where the target
already had an annotation of the aspect; in two of the three cells where it did not, the
dominant member alone reads higher than the mixture.

The reason is not the weights. Mass weighted over the deepest strata, the champion's simplex
already gives ``trees_over_sources`` between 0.8549 and 0.9303 in every cell, so it is not
mis-weighted in any gross sense. The reason is that one weight vector per stratum cannot say
different things about two rows of one stratum, and the rows of one stratum disagree: the
per-protein oracle over the same five members reads 0.4849 against the mixture's 0.4223, and
over thirteen members 0.5424, while mixing those thirteen instead of five moves the mixture by
+0.0008. **Members that add nothing to a mixture nearly double the ceiling of a router**, which
is what says the shortfall is routing rather than membership or weighting.

What the router is, then: one model per fold over the row's whole member vector and the shape
of that vector (:func:`~protea.core.stratum_router.columns.features`), trained against the label
with the information accretion as the row's weight. Two rows of one stratum can be answered
from different members, which is the thing the mixture cannot do and the only thing that was
measured to recover the gap.

What it is measured at, and where. **It does not beat the strongest member.** On the three
fitting windows, out of fold on the champion's own fold assignment, two independent readings
agree in the fourth decimal: the fitted documents' own per-cell blocks, which are evaluator
grade, put ``trees_over_sources`` at 0.4016 on the flat mean of the nine cells and the router at
0.3977, and the candidate rows under the evaluator's estimator put them at 0.4282 and 0.4242. The
router is -0.0039 and -0.0040 behind, winning four cells of nine in both readings and losing most
where the trees are strongest, LK:MFO and NK:MFO. It levels the cells rather than lifting them.

It is also behind the champion mixture, which reads 0.4046 on the same cells, by -0.0069, losing
eight of the nine cells to it. That mixture needed no new fit: over the same thirteen members, the
same three windows and the same fold seed it resolved to a record registered on 2026-12-13, under
this fit's own fold digest. The mixture is +0.0030 over its dominant member here, the same
quantity read as +0.0035 on 211 -> 227 by another script on another window.

What the router does beat is the MAXIMUM over the thirteen, by +0.0279 on the nine cells (0.4242
against 0.3963) and +0.0350 pooled. That maximum is itself below the single best member, so the
router sits between a poor combination and the best member, nearer the member, and below the
mixture. **It is last of the three mechanisms.**

Why it levels them, measured and not guessed. Two things hold at once. **It cannot see which cell
a row is in**: the nineteen columns are the thirteen members and six summaries of that same
vector (:mod:`.columns`), and not one of them names the knowledge class, the aspect, the identity
band or the length band, which are the four levels of the 178-stratum tree the mixture fits per
node. The support pattern barely leaks them either: over the 8,156,695 teachable rows of the three
windows the largest spread of a member's nonzero rate across the three aspects is 8.06 percentage
points, and the count of members proposing is 99.99, 99.92 and 99.84 per cent, a spread of 0.15.
**And its loss is pooled and lopsided**: ``objective: binary`` weighted by information accretion
over every row of every cell at once, of which BPO is 73.53 per cent against the metric's 33.33,
and PK:BPO alone 45.71 per cent against 11.11. The table agrees with both, in all three readings
of it. Against the best single member the router is **+0.0018 on the three BPO cells, winning all
three**, and -0.0068 on the six others, on the fitted documents' own blocks; +0.0008 and -0.0063
on the candidate rows; and against the mixture, -0.0029 and -0.0089. The three cells carrying
three quarters of the loss fare +0.0087, +0.0071 and +0.0060 better than the other six, positive
in every reading, and the rank correlation between a cell's loss share and its difference is
+0.65, +0.63 and +0.62. The mixture minimises the SAME loss but over one node's rows at a time
(``tree_pass`` solves over ``rows.span(tree, node)``), so a node that keeps its own weights reads
only its own rows. The headline is the flat mean of nine cells, a local aggregate; one global
booster on a pooled loss optimises a different one and has no column with which to localise.

How local the mixture actually is, which is less than "per stratum" suggests. In the adopted
document **thirty of its 233 nodes keep their own weights, 12.9 per cent**: six of the nine cells
(43.7 per cent of the mass), four of the 45 identity nodes (7.1 per cent) and 19 of the 178 length
nodes (3.4 per cent). LK:MFO, PK:BPO and PK:MFO inherit the root's globally pooled weights. So the
locality that buys the mixture its +0.0030 is coarse, essentially the cell, and the router has not
even that. The obvious consequence, that the router's deficit should be smaller in the three cells
where the mixture is pooled too, goes the right way in the mean (-0.0054 against -0.0077) but
those three read -0.0158, -0.0013 and +0.0009, a spread wider than the difference between the
group means. **Three cells cannot carry it, and it is recorded as not evidence.**

The shape was never tuned either: the rounds, leaves, learning rate and leaf minimum are a first
guess and no fold chose among them, while the mixture chooses its pull strength and which strata
keep their own weights per outer fold on an inner fold. That is a second asymmetry in the
mixture's favour, and the smaller of the two.

A FIGURE THIS RECORD CARRIED UNTIL 2026-12-27 AND NO LONGER DOES. It said +0.0897 and +0.0885
"against always taking the strongest member". The member was ``nearest_neighbour``, the second
weakest of the thirteen. The reading scripts wrote the members in the payload's order and indexed
the export's probability columns with it, while those columns are in the context's order, which is
alphabetical: ``probability_4`` is ``nearest_neighbour`` and the trees are ``probability_12``. The
export records its own order and the script did not read it. The whole reported gain, 0.1060, is
the distance between the strongest member and the one the index pointed at, and the
leave-one-window-out replication replicated the defect with it. What caught it was reading the
same quantity through a path that shares no code with it, the platform's own fitted document,
whose baseline was 0.08 away. **Index a member by the order the artifact records, never by a
list written by hand** (``record.members`` here, ``options.members`` in an export).

The numbers above were read from boosters fitted before ``deterministic`` and ``force_col_wise``
were set (:class:`~protea.core.stratum_router.fit.RouterShape`), so a rerun on the same rows need
not reproduce those boosters exactly. Nothing here is restated from a refit under the flags.

194 -> 211 is a fitting window and so are the other two, so none of this is arrival at the
selection frame. Reading the router on 211 -> 227 is a separate decision.

What an explained row says, then, names no weights and no level, because the router has
neither: it names the booster's input row, the shape of that vector and the score the booster
gave the row, and on request what the model answers about the same row with one member muted,
which is which member the row is answered from (:mod:`.apply`).

The modules are pure, so an operation or a method image imports them without the database.
"""

from protea.core.stratum_router.apply import (
    answered_from,
    is_own_row,
    leading_member,
    muted_explanation,
    muted_scores,
    routed_scores,
    row_explanation,
)
from protea.core.stratum_router.columns import SHAPE_COLUMNS, column_names, features
from protea.core.stratum_router.fit import (
    RouterFit,
    RouterShape,
    fit_router,
)
from protea.core.stratum_router.refusal import RouterUnfittable

__all__ = [
    "SHAPE_COLUMNS",
    "RouterFit",
    "RouterShape",
    "RouterUnfittable",
    "answered_from",
    "column_names",
    "features",
    "fit_router",
    "is_own_row",
    "leading_member",
    "muted_explanation",
    "muted_scores",
    "routed_scores",
    "row_explanation",
]
