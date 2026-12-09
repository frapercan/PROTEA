"""Calibration and the identity gate: rungs 5, 7 and 8 of the literature ladder.

Every fit of an instance reads the benchmark pairs of its fitting windows (the
(protein, aspect) pairs the evaluator averages over), out of fold on one shared
fold assignment, with every choice it makes from labels nested in the folds, and
it keys every stratum by what a method may know: the t0 category, never the
evaluator's. The pieces are pure, so an apply step (and, later, the single method
image's ``predict`` verb) imports them without the database:

- :mod:`~protea.core.calibration.folds`: protein groups and the shared fold
  assignment, with its digest;
- :mod:`~protea.core.calibration.nested`: nested selection, shared by every fit
  that chooses from labels (this package's strata merges; the heads, the ranker,
  the trees and the stratum mixture later);
- :mod:`~protea.core.calibration.calibration_stratum`: the calibration stratum key;
- :mod:`~protea.core.calibration.isotonic`: the monotone step function of a
  stratum, fitted by pool-adjacent-violators;
- :mod:`~protea.core.calibration.merging`: the adaptive merges of strata, chosen
  by out-of-fold Brier score;
- :mod:`~protea.core.calibration.venn_abers`: the Venn-Abers pair of a stratum;
- :mod:`~protea.core.calibration.regime`: one source's regime calibration, fitted
  and applied;
- :mod:`~protea.core.calibration.maximum`: the calibrated maximum and the literature
  comparators of rungs 8 and 11a, with the per-cell recalibration;
- :mod:`~protea.core.calibration.guarantee`: the coverage guarantee;
- :mod:`~protea.core.calibration.artifacts`: the out-of-fold artifact a fit keeps
  and the levels above it read.

The operations that read the database and write the platform's rows live in
``protea.core.operations`` (``fit_regime_calibration``, ``apply_regime_calibration``,
``fit_calibrated_maximum``, ``apply_calibrated_maximum``, ``apply_coverage_guarantee``);
the pick among a choice's candidates is :mod:`protea.core.operating_point.choice`.
"""

from __future__ import annotations
