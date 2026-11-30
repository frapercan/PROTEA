History
=======

.. admonition:: A record, not a current claim
   :class: danger

   The pages and notes below are kept as they were written, each with a dated
   note that says what replaced it. Their figures were measured on frames the
   current protocol does not use, and none of them is a reading of the
   literature ladder. The current story starts on the
   :doc:`front page </index>`, and its protocol is
   :doc:`ADR-D67 </adr/D67-the-literature-ladder>`.

On 2026-11-30 the author decided that the pages of the sealed board and of the
laboratory's frame leave the main documentation and are kept here, dated, so
that the front page tells the current story. A page that moved keeps its old
address, which forwards to its place here for good. Notes that are files in
the repository rather than pages of this site stay where they are, carry the
same kind of dated note, and are listed here. The sections follow the order in
which their frames were used.

The pre-v227 frame
------------------

Until 2026-07-10 the documentation reported an Fmax board on the GOA 220 to 229
window, computed with ESM-C 300M embeddings and a LightGBM re-ranker of three
generations. The sealed board replaced that frame on 2026-07-10, and its two
pages were kept here with a notice of that day.

.. toctree::
   :maxdepth: 1

   pre-v227
   reproduction_guide

The sealed board
----------------

From 2026-07-10 the documentation opened on a board sealed that day and on the
method behind it: a learned retrieval encoder for candidate generation,
followed by a stacked per-category re-ranker. The overview, the abstract and
the introduction framed that board, the results page stated it, the ablation
argued for its method, one page gave the path to reproduce it, and two
runbooks prepared its reproducible evaluation frame and the native
reproduction of its champion. The literature ladder replaced that campaign's
protocol and its method (:doc:`ADR-D67 </adr/D67-the-literature-ladder>`,
accepted on 2026-11-29). The eight pages moved here on 2026-11-30.

.. toctree::
   :maxdepth: 1

   sealed-board/overview
   sealed-board/abstract
   sealed-board/introduction
   sealed-board/results
   sealed-board/ablation
   sealed-board/reproduce-the-sealed-board
   sealed-board/reproducible-eval-frame
   sealed-board/lafa-native-parity

The campaign's findings and incident notes are files in the repository:

- `What a curated NOT was telling us, and what the run did with it
  <https://github.com/frapercan/PROTEA/blob/develop/docs/findings/2026-08-30-what-a-curated-not-was-telling-us.md>`_,
  2026-08-30.
- `What the direct method has to get right
  <https://github.com/frapercan/PROTEA/blob/develop/docs/findings/2026-08-30-what-the-direct-method-has-to-get-right.md>`_,
  2026-08-30.
- `Generation lands an order of magnitude below retrieval, twice
  <https://github.com/frapercan/PROTEA/blob/develop/docs/findings/2026-09-01-generation-lands-an-order-of-magnitude-below-retrieval.md>`_,
  2026-09-01.
- `Prediction set a789582e, frozen
  <https://github.com/frapercan/PROTEA/blob/develop/docs/incidents/2026-08-29-prediction-set-a789582e.md>`_,
  2026-08-29.
- `The depth series, and the five results that were not one
  <https://github.com/frapercan/PROTEA/blob/develop/docs/incidents/2026-08-30-depth-series.md>`_,
  2026-08-30.
- `Where the retrieval ceiling comes from
  <https://github.com/frapercan/PROTEA/blob/develop/docs/incidents/2026-08-30-where-the-ceiling-comes-from.md>`_,
  2026-08-30, corrected the same day.

The laboratory's frame
----------------------

Methods were then built in the laboratory, outside the platform, and read on the
laboratory's own frame, whose windows the platform also held while it was being
adapted to run and score those methods. No page of this site was written for
that frame. Its one note in the repository is the deploy prepared for that
work, written in Spanish:
`The deploy prepared for the laboratory's methods, and not run
<https://github.com/frapercan/PROTEA/blob/develop/docs/DEPLOY-2026-10-27.md>`_,
2026-10-27. The windows of that frame were later superseded by the windows of
LAFA's frame (:doc:`/architecture/benchmark`), on which the literature ladder
reads every method.

Elsewhere
---------

- The computational-complexity chapter of the earlier platform, with the
  research export, its LightGBM re-ranker and the anc2vec features, is kept,
  dated, under :doc:`its own history </complexity/history/index>`.
- The decision records that no longer bind are listed, each with what replaced
  it, in the History part of the :doc:`register </adr/index>`.
