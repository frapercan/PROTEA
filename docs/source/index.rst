PROTEA
======

**PROtein functional Embedding-based Annotation**

PROTEA is the instrument of a doctoral thesis on protein function prediction.
It rebuilds the published ways of transferring Gene Ontology terms to a protein
as an ordered ladder, the literature ladder, from how often each term occurs to
supervised models and the project's own representations. Every rung runs as a
method of the platform, is measured with one evaluator on the same time
windows, and is compared with the rung below it, cell by cell. PROTEA succeeds
the `Protein Information System (PIS)
<https://github.com/CBBIO/protein-information-system>`_ and `FANTASIA
<https://github.com/CBBIO/FANTASIA>`_, whose code it consolidates.

.. raw:: html

   <div style="margin: 1rem 0;"></div>

.. grid:: 1 2 2 2
   :gutter: 3
   :margin: 2 0 2 0

   .. grid-item-card:: The literature ladder
      :link: adr/D67-the-literature-ladder
      :link-type: doc
      :shadow: md
      :text-align: left

      :bdg-success:`Protocol` The published methods reproduced as rungs, in
      order: the windows, the two instances, what is fitted where, and the rule
      by which a rung replaces its reference in the recipe.

   .. grid-item-card:: The evaluator
      :link: architecture/own-graph-frame
      :link-type: doc
      :shadow: md
      :text-align: left

      :bdg-dark:`Evaluation` Each window's truth built the way LAFA builds its
      own, the windows every method is compared on, and how a result is read by
      stratum at a declared threshold.

   .. grid-item-card:: Quickstart
      :link: appendix/installation_and_quickstart
      :link-type: doc
      :shadow: md
      :text-align: left

      :bdg-primary:`Start here` Bring up the full stack from a fresh checkout
      and run your first job in about ten minutes.

   .. grid-item-card:: Architecture
      :link: architecture/index
      :link-type: doc
      :shadow: md
      :text-align: left

      :bdg-info:`Design` System layers, job lifecycle, data model, the full
      operation catalogue, the CAFA evaluation protocol, and the ADRs that
      explain *why*.

   .. grid-item-card:: API Reference
      :link: reference/index
      :link-type: doc
      :shadow: md
      :text-align: left

      :bdg-secondary:`autodoc` Symbol-level documentation for ``protea.core``,
      ``protea.infrastructure``, the FastAPI routers, and every worker class.

   .. grid-item-card:: Complexity
      :link: complexity/index
      :link-type: doc
      :shadow: md
      :text-align: left

      :bdg-warning:`Performance` How PROTEA approaches cost, the technologies
      it uses, and how each component scales, with measured rates and the
      records they come from.

.. raw:: html

   <div style="margin: 1.5rem 0;"></div>

.. admonition:: The instrument
   :class: tip

   - **A photo of the corpus at each cut.** The Swiss-Prot superset of the
     paired release, the live tiers and their annotated UniRef50 neighbours,
     each member with its donor admission route and each GOA row with its
     evidence channel, under a sha256 manifest
     (:doc:`ADR-D59 </adr/D59-the-corpus-at-a-cut-is-a-photo>`).
   - **One evaluator that follows LAFA's rules.** Each window's truth is built
     the way LAFA builds its own windows (:doc:`/architecture/own-graph-frame`), and
     every method is scored on the same windows (:doc:`/architecture/benchmark`)
     by the CAFA evaluator with LAFA's options, in nine cells: three knowledge
     categories by three GO aspects.
   - **Results stratified and traceable.** A result is read per stratum, by
     knowledge category, GO aspect, sequence identity to the closest annotated
     protein and sequence length, and it records the digest of every file it
     was read from (:doc:`/architecture/evaluation`).

.. admonition:: The five seeds
   :class: note

   Every change is judged against them.

   #. A complete product, which explains and shows its validation and works as
      a tool for other annotation groups.
   #. Its documentation on PyPI, package by package.
   #. The thesis, written from the records the platform keeps.
   #. An ontology: the project's semantics aligned across code, documentation
      and thesis, held by the `semantic model
      <https://github.com/frapercan/protein-function-prediction-semantic-model>`_.
   #. Abstraction quality: the best patterns, one interface for every method.

New here? Start with the :doc:`quickstart </appendix/installation_and_quickstart>`,
then read the protocol in :doc:`ADR-D67 </adr/D67-the-literature-ladder>` and
the :doc:`decisions in force </architecture/decisions-in-force>`. The pages of
the sealed board and of the earlier frames are kept, dated, under
:doc:`History </historical/index>`.

.. toctree::
   :caption: Documentation
   :maxdepth: 2

   related_work
   architecture/index
   complexity/index
   guides/plugin-authoring/index
   operate/join-a-compute-node
   appendix/index
   runbooks/index
   quality/index
   insights
   glossary
   references

.. toctree::
   :caption: API Reference
   :maxdepth: 2
   :hidden:

   reference/index

.. toctree::
   :caption: History
   :maxdepth: 1
   :hidden:

   historical/index
