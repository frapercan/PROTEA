Computational Complexity (the introduction of the v226 platform's chapter)
==========================================================================

.. admonition:: History: the chapter of the v226 platform, moved here on 2026-11-30
   :class: danger

   This was the introduction of the chapter as rewritten on 2026-07-10 (#709).
   It describes the v226 platform: its corpus, the FARM-EXP.13 grid of the
   research export, and a thesis chapter that this documentation no longer
   mirrors. Its table of contents is kept below as a list of the chapter's other
   pages. The current chapter starts at :doc:`/complexity/index`.

This section is the **developer-facing reference** for PROTEA's computational
complexity. It covers the Big-O profile of every pipeline stage, measured hot
paths, and practical advice for profiling.

The corresponding academic narrative (derivations, empirical scaling plots,
and the ablation study that justifies the numpy + FAISS design) lives in
thesis Chapter 5 ("Computational Analysis"), which is outside the Sphinx
tree. The two documents are complementary: this reference tells you *where*
the cost lives and *how* to measure it; the thesis explains *why* the current
design was chosen over the alternatives.

.. rubric:: Division of labour

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - This Sphinx section
     - Thesis Ch. 5
   * - Function signatures + source anchors
     - Formal Big-O derivations
   * - Measured wall-clock numbers (EXP.13)
     - Empirical scaling plots
   * - Profiling recipes (scalene, etc.)
     - Architecture motivation
   * - Forward-ref to PERF.1 flamegraphs
     - Comparison to pgvector / GPU KNN

The chapter's other pages, in their order:

- :doc:`pipeline_overview`
- :doc:`plm_attention`
- :doc:`faiss_knn`
- :doc:`lightgbm`
- :doc:`anc2vec`
- :doc:`export_pipeline`
- :doc:`measuring`
