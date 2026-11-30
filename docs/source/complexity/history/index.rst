History: the chapter of the v226 platform
=========================================

.. admonition:: Superseded on 2026-11-30, kept for provenance
   :class: danger

   These pages are the computational-complexity chapter as it stood after its
   rewrite of 2026-07-10 (#709). They describe the v226 platform: its corpus,
   the research export and its LightGBM re-ranker, the anc2vec features and the
   FARM-EXP.13 grid on one A100. None of them describes how the
   platform runs today. They are kept unchanged in substance, with a dated
   notice on each page; the code they included from the repository is frozen
   as it was at revision ``70721a46``, so that the pages keep showing what they
   showed after that rewrite. The current chapter is :doc:`/complexity/index`.

.. The section's earlier anchor, kept so that links to it still land here.

.. _what-changed-since-july:

What changed since the v226 platform
------------------------------------

- **The representations moved to the cluster.** The photos' vectors are
  computed in padded batches on cluster cards (ADR-D62), and the segmental
  lexicon's cuts by Triton kernels in the lexicon bank stage (ADR-D63). The
  chapter of the v226 platform had no page for either.
- **The search became exact by construction.** The prediction path runs
  ``protea-method``'s search in two passes, a float32 shortlist with a proven
  error bound and a float64 decision, instead of the v226 platform's backends.
- **The evaluation gained its own costs.** Per-protein grids, strata, paired
  comparisons with simultaneous intervals, declared thresholds and the
  calibration layer did not exist on the v226 platform.
- **The re-ranker left the measured path.** The literature ladder fits its
  gradient-boosted rungs inside the platform; they have not run yet.

.. toctree::
   :maxdepth: 1

   introduction
   pipeline_overview
   plm_attention
   faiss_knn
   lightgbm
   anc2vec
   export_pipeline
   measuring
