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
of that vector (:func:`~protea.core.stratum_router.fit.features`), trained against the label
with the information accretion as the row's weight. Two rows of one stratum can be answered
from different members, which is the thing the mixture cannot do and the only thing that was
measured to recover the gap.

What it is measured at, and where. On the three fitting windows, read out of fold on the
champion's own fold assignment, it is +0.0897 against always taking the strongest member and
+0.0318 against the maximum over the members. Trained on 160 -> 194 and 177 -> 205 only and
read on 194 -> 211, a window it never saw, with the folds kept on top so no sequence group was
shared, +0.0885. Five folds of five positive in both designs. **Those numbers pool every row of
a window rather than scoring nine cells and averaging, so they are not comparable with a
``f_micro_w`` headline and must never be set beside one**, and 194 -> 211 is a fitting window,
so what replicates is travel between fitting windows and not arrival at the selection frame.

The modules are pure, so an operation or a method image imports them without the database.
"""

from protea.core.stratum_router.fit import (
    SHAPE_COLUMNS,
    RouterFit,
    RouterShape,
    RouterUnfittable,
    column_names,
    features,
    fit_router,
)

__all__ = [
    "SHAPE_COLUMNS",
    "RouterFit",
    "RouterShape",
    "RouterUnfittable",
    "column_names",
    "features",
    "fit_router",
]
