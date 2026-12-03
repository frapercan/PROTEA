"""The own-annotation ranker: rung 9 of the literature ladder (WP-17, route step C5).

The own annotations method (rung 1, ``run_own_annotations``) scores every term a
target holds of its own at t0 with 1. The ranker scores each of those terms by the
probability that it becomes an experimental gain by t1, from what t0 says about it and
about the target: the evidence codes and channels behind it, how many of the target's
rows imply it, how common it is at t0, how specific it is, how much the target already
knows experimentally, its organism, and how strongly its known terms co-occur with it
in t0's experimental corpus. Gradient-boosted trees (LightGBM) learn that probability
on the fitting windows only, with their leaves, minimum leaf size and rounds chosen by
nested selection in the shared folds.

The pieces, pure unless said:

- :mod:`~protea.core.own_annotation_ranker.features`: the feature table, one row per
  (target, own term), every column declared and documented
  (:data:`~protea.core.own_annotation_ranker.features.FEATURES`);
- :mod:`~protea.core.own_annotation_ranker.coannotation`: the co-annotation bound, the
  95 % Wilson lower bound of P(term | known term) over t0's closed experimental corpus;
- :mod:`~protea.core.own_annotation_ranker.facts`: what the feature table is computed
  from, read from the store at a window's t0 (the one module here that reads the
  database);
- :mod:`~protea.core.own_annotation_ranker.fit`: the nested LightGBM fit on the fitting
  windows' rows (``fit_own_annotation_ranker`` is its operation);
- :mod:`~protea.core.own_annotation_ranker.apply`: the apply, the trees' scores restored
  within a target's candidates, which the fit calls for its out-of-fold scores and the
  method runtime image's predict path calls on its bundle.

It is ported from the laboratory's ``ordena_propias.py`` (2026-11-19 and 2026-11-22),
whose champion was ingested as a reference; the platform's version keys the target's
knowledge by the t0 category, reads the evidence channels of the rows it counts, and is
fitted only on the fitting windows.
"""

from __future__ import annotations
