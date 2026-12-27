ADR-D69: Two learned combiners and the world model at the top of the ladder
===========================================================================

:Status: Proposed (2026-11-28), with decision 6 as the author amended it on
         2026-11-30 (route step B1's card, Q10), and the stratum mixture's
         amendment of 2026-12-09. The block design he accepted on
         2026-11-28 drafted it as ADR-D68; it took the next number because
         ADR-D68 records the production policy, accepted on 2026-11-30. It merges
         once he reads it, at route step C1.
:Date: 2026-11-28
:Author: Francisco Miguel Perez Canales
:Phase: experimentation restart (the literature ladder), the top of the ladder
:Depends on: ADR-D60 (one universe, three method families), ADR-D64 (methods
             fitted inside the platform, proposed), ADR-D65 (the explainable
             sources of a cut, proposed), ADR-D67 (the literature ladder),
             ADR-D70 (one method interface, proposed)
:Note: decision 6 read, as first written on 2026-11-28: "Native. Exports as
       store files with manifests, training as cluster file stages, applies as
       operations; no container, no migration, no new table." The author amended
       it on 2026-11-30, for applies only: fits stay native, applies go through
       the runtime image's ``predict`` via ``run_method``, no container fits,
       and the evaluation never leaves PROTEA.

Context
~~~~~~~

The author reopened the top of the literature ladder on 2026-11-28: both learned
combiners, each in its family, and the October world model as its own rung, with
the lexicon, the semantic pieces (GO term codes from text and ontology; the
lexicon's characterizer or thesaurus) and the segments connected to it,
refactored into the platform and retrained on windows ending at or before 211,
with nothing ruled out for retraining.

Decision
~~~~~~~~

1. **Two combiners.** Rung 11 holds the trees over the sources
   (``embedding-reranker``) and the copy-refine-generate reader
   (``world-model``). The reader is compared with the trees on the same
   information: the same rows, labels, folds and columns, and the records behind
   those columns, read as tokens linked by closure; a test recomputes the trees'
   record-derived columns from the tokens. That comparison answers the question
   of mechanism and adopts nothing. Every further input of the reader is its own
   declared comparison. One closing comparison, declared before any read, sets
   the reader with its adopted extras against the recipe's final non-reader arm,
   and the coverage guarantee stays the recipe's last step.

2. **The world model.** Rung 12 holds the count map and the segment encoder as
   decided, and the October annotation world model's holes arm as a source,
   retrained at each opening cut and cross-fitted inside it, its masks
   calibrated on the cut's own past, rebuilt from annotation dates over one span
   at every cut. Research connections (the lexicon with the thesaurus, the
   segment encoder, the count map, transitions, a residue-code front) start only
   on the author's word, each as one change.

3. **Term codes.** Built per opening-cut snapshot from the snapshot's own
   ontology (the reference) and, as candidates, its typed relations and its
   texts, each reduced to the signal subspace of its Ledoit-Wolf shrunk
   covariance. A text encoder released after the instance's cut enters only as
   an extension of ADR-D67 decision 3 that the author grants.

4. **Choices and constants.** Every setting the laboratory chose on 211->227 is
   either a choice among candidates, picked on the fitting windows and confirmed
   once on 211->227, or a constant the author accepted. A reference with a
   laboratory history on 211->227, for either combiner, is recorded as a known
   optimism of its 211->227 estimate; the held-out test window, 227->230,
   decides.

5. **Feature coverage parity** is a rule on presence and on value distributions,
   keyed by the t0 category, checked before any fit reads an input.

6. **Fits native; applies through the image** (amended on 2026-11-30). Exports
   are store files with manifests. Every fit is native: a platform operation on
   ``protea.training`` or a cluster file stage, with the shared folds, nesting,
   the t0 category, coverage parity and the leakage guard; no fit runs in a
   container. A fitted method is applied by the runtime image's ``predict``
   through ``run_method`` (ADR-D70), its fitted outputs packaged by
   ``build_method_bundle``, with an operation wrapper over the same pure function
   where the platform reads it inline. The evaluation never leaves PROTEA. No
   migration and no new table.

7. **Protocol.** ADR-D67 applies unchanged: the fitting windows, the shared
   folds, nested selection, the t0 category, restoration, the readings, choices
   by the fitting-window image, the adoption rule, nothing fitted on 211->227
   labels.

What this does not decide
~~~~~~~~~~~~~~~~~~~~~~~~~

Amended 2026-12-09 (roadmap F1, decisions Q23 to Q28, and the author's answers
of 2026-12-09 on PROTEA #1424: its stored names accepted, ladder position 13 and
order 190, the native apply for stage S10 with the composite predict through the
image after stage S8, the parent pull's grid kept, the explanation rows as
built). The stratum mixture is a learned combiner, the third:
``fit_stratum_mixture`` fits weights on the simplex per stratum at t0 (t0
category and aspect, identity band, length band, read from the window's
placement) over the members' calibrated, restored probabilities, by the
information-accretion weighted cross-entropy on their out-of-fold image, nested
in ``ladder-folds-1``, each stratum pulled toward its parent's weights and kept
only by inner folds. It is native (operations on ``protea.training``, family
``embedding-reranker``), registers ``stratum_mixture_weights``, declares its
threshold per cell, explains each row, and is confirmed once on 211->227 against
the recipe's final arm (direct gate, nine-cell rule) before the coverage
guarantee is applied last. Rung 8's calibrated maximum stays beside it. Its
apply through the runtime image waits for the members' bundles and for the
image's homology search for new queries (Q20).

Consequences
~~~~~~~~~~~~

One new weights kind (``term_ontology_vectors``) beside ``world_model``,
``reader`` and ``term_text_vectors``; two new meta keys, both execution; a world
model per cut and instance, cross-fitted like the heads; more comparisons, each
counted; a full-run card budget stated before the author's word. Under decision
6 as amended, the loaders of the fitted pieces become bundle registration by
``build_method_bundle``, and their applies become the runtime image's
``predict`` for their method codes, run through ``run_method``: one apply
function per method, called by the operation wrapper and by ``predict``.

Alternatives considered
~~~~~~~~~~~~~~~~~~~~~~~

The October models as containers (ADR-D53), set aside by the author; the
transitions export (ADR-D56), one pivot per bundle and three tables missing; the
history arm, whose releases the platform lacks (its date-rebuilt analogue is
research); the lab's calibration blocks, unequal across cuts; the first residue
vocabulary as it is, whose population was chosen with labels at 211; a fixed cap on the ensemble,
replaced by a stopping rule with a budget pause. For decision 6: containers for
the fits too, rejected on 2026-11-30, since the protocol's guards live in
operations and the ladder's driver; and no container at all, decision 6 as first
written, replaced on 2026-11-30, since other annotation groups and LAFA need a
runnable form of each method and one interface serves them and the platform
(ADR-D70).
