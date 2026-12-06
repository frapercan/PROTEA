The supervised heads (rung 10)
==============================

.. contents:: On this page
   :local:
   :depth: 2

Rung 10 of the literature ladder fits, at a cut, a model that scores every GO term of a
vocabulary from a protein's embedding vector, supervised by the experimental state the
cut's photo holds. Two heads are fitted per cut and configuration: **10a**, a logistic
regression per term (``per_term_logistic``), and **10b**, the laboratory's multilayer
perceptron (``multilayer_perceptron``). Both read the same labels, the same shared folds
and the same raw vectors, and each makes its one choice from labels (10a's penalty, 10b's
epochs) by nested selection in those folds. The code is :mod:`protea.core.heads`.

The heads are fitted on a cluster's card from files (ADR-D64): the platform writes a
cut's training set, the cluster stage fits both heads, and the platform registers a
head's six models only after its own apply has reproduced the cluster's scores of a
check set. A head is applied natively (``apply_supervised_head``) and through the method
runtime image (ADR-D70, :doc:`method-interface`), by one function.

What runs where
---------------

.. list-table::
   :header-rows: 1
   :widths: 26 26 48

   * - Step
     - Where
     - Code
   * - Declare the members
     - the platform, ``protea.jobs``
     - ``declare_photo_member_set`` with ``any_of [truth]``: the photo's experimental
       members with a sequence at the cut.
   * - Export the training set
     - the platform, ``protea.training``
     - ``export_head_training_set``
       (:mod:`protea.core.operations.export_head_training_set`).
   * - Fit both heads
     - one cluster job
     - ``deploy/cluster/supervised_head.sh``, which runs
       ``python -m protea.core.heads.train`` (:mod:`protea.core.heads.train`); the
       runbook is :doc:`/runbooks/supervised-heads-on-a-cluster`.
   * - Load
     - the platform, ``protea.jobs``
     - ``load_head_weights`` (:mod:`protea.core.operations.load_head_weights`).
   * - Apply
     - the platform, ``protea.training``, on the processor
     - ``apply_supervised_head`` (:mod:`protea.core.operations.apply_supervised_head`).
   * - Apply through the image
     - ``export_bundle_inputs``, ``build_method_bundle``, ``run_method``
     - ``per-term-logistic-container`` and ``multilayer-perceptron-container``
       (:mod:`protea.core.method_runtime.supervised_head`).

The labels
----------

The label rule is ``own_graph_cut_state`` (:mod:`protea.core.heads.labels`). It reads one
end only, the cut's: the photo's own annotation set and the photo's own ontology
snapshot, so no annotation and no term written after the cut enters a label. Per member,
its experimental rows without ``NOT``, each named under the cut's ontology (an
alternative id by its primary term), each experimental ``NOT`` term and everything under
it taken out, the rest closed upwards through ``is_a`` and ``part_of`` inside each
aspect: the own-graph frame's state of one end
(:func:`protea.core.own_graph_frame.end_state`), the function the frame's windows read.

- **The members** are the entries of a declared ``photo_members`` set of the photo, each
  a truth member with a sequence at the cut, read by that sequence's md5.
- **The pairs** are every (member, term) of that state, the roots included: a member
  holds the root of an aspect exactly when it holds a term there, so the roots carry the
  mask. A member is labelled in an aspect when it holds a term there, negative for every
  term of that aspect it does not hold, and masked in an aspect where it holds none.
- **The vocabulary** is every live (not obsolete) term of the cut's ontology but the three
  roots (the rule ``cut_ontology_live_terms``), with its aspect and how many members hold
  it, whether or not a member holds it, with no frequency cut. It is read from the
  ontology alone, never from a label (:func:`protea.core.heads.labels.cut_vocabulary`): at
  cut 211, whose ontology is GO's release of 2022-07-01, it holds 43,555 terms, 28,139 of
  the biological process, 11,237 of the molecular function and 4,179 of the cellular
  component.

Nothing is fitted or selected on a label after the cut: the labels are the cut's, the
folds are the instance's, the vocabulary is the cut's ontology, and every choice is nested
in those folds, exactly (`Exact nesting`_).

The two heads
-------------

Every constant below is written into the fitted head's record (``head.json``) by the
cluster stage, from :mod:`protea.core.heads.definitions`, so a head names the definition
it was fitted under.

.. list-table::
   :header-rows: 1
   :widths: 22 39 39

   * -
     - 10a, ``per_term_logistic``
     - 10b, ``multilayer_perceptron``
   * - The model
     - One linear layer with a sigmoid per term (NetGO 3.0's LR-ESM, GOLabeler's LR
       components). Summed over the terms its objective decomposes term by term, so its
       optimum is the independent per-term regressions; the one joint L-BFGS run that
       fits it shares its steps and its stopping rule among the terms, so where it stops
       for one term depends on the others.
     - ``LayerNorm``, a linear layer to 1,024, the exact GELU, dropout 0.1, a linear
       layer to the terms: the laboratory's head; its width and dropout are its recorded
       definition, not tuned.
   * - The objective
     - Per term a training protein holds, the mean binary cross-entropy over the proteins
       labelled in its aspect, plus one shared L2 penalty on the weights; the bias is not
       penalised. A term no training protein holds is not fitted.
     - The binary cross-entropy over the labelled (protein, term) pairs of each batch,
       every term of the vocabulary a column, a term no training protein holds a column of
       negatives.
   * - The fit
     - L-BFGS in double precision, at most 500 iterations, gradient tolerance 1e-6 on
       every coordinate, 10 curvature pairs, strong Wolfe line search, no stop on a small
       change, at most 12,500 evaluations (25 per iteration, so the iteration bound and
       not torch's default cap of 625 ends a fit that does not converge). The weights
       start at zero, each bias at the logit of its term's share of positives, held
       between 1e-6 and 1 - 1e-6; a term no training protein holds stays there.
     - AdamW, learning rate 1e-3, weight decay 1e-4, minibatches of 512 proteins, single
       precision.
   * - The choice from labels
     - The penalty, from {1e-6, 1e-5, 1e-4, 1e-3, 1e-2}. A choice whose pick on its own
       curve lies at an edge ranges over the grid extended by one decade on that side,
       once, and the record says so for every choice.
     - The epochs: the argmin of the inner curve, grown up to the bound of 50. A choice
       whose argmin on its own curve is the bound ranges up to twice the bound in the same
       run, its curve grown again by one run whose first epochs must repeat the curve
       read, once, and the record says so for every choice.

Both heads train under seed 0 with torch's deterministic algorithms, and both are chosen
on one loss: the per-label mean binary cross-entropy of the inner fold, each label's mean
over the proteins labelled in its aspect, then the mean over the labels the inner fit's
training folds hold (`Exact nesting`_ says why the others are left out).

Nested selection
----------------

The folds are the instance's shared assignment (:mod:`protea.core.calibration.folds`:
for the ladder's instance 211, the photos of 160, 177, 194 and 211, seed
``ladder-folds-1``, five folds), drawn by protein group, so a member's twins share its
fold. The selection is :func:`protea.core.calibration.nested.nested_grid_selection`, the
platform's one nested module:

1. for each outer fold ``f``, every candidate is trained on the three folds other than
   ``f`` and its inner fold ``g(f) = (f + 1) mod 5``, and read on ``g(f)``; the fold's
   choice is the candidate of least inner loss;
2. the fold model ``fold-f`` is trained on every fold but ``f`` with that choice;
3. the full model ``full`` is trained on every member with the candidate of least pooled
   inner loss.

A grid is widened past an edge by each choice's own curve alone (the selection's
``widen`` rule): the fold's choice by its inner curve, read on ``g(f)`` from models
trained on the folds other than ``f`` and ``g(f)``, and the full choice by the pooled
curve. A candidate the widening adds is read as the grid's are, on the choice's inner
fold (for the full choice, on every inner fold, summed). So the labels of fold ``f``
move neither the fold's choice nor the candidates it ranged over, and the record names,
for each choice, the candidates it ranged over and whether it was widened (10a's
``extended``, 10b's ``argmin_at_the_bound``); the record's top keys say whether any
choice was widened and whether a pick still lies at an edge (10a's
``at_an_edge_after_extension``, 10b's ``at_the_bound_after_doubling``), the case in which
the grid itself is to be revised.

10b grows each inner curve to the bound, one epoch at a time, and once more to twice the
bound for a choice whose own argmin is the bound: a training of ``e`` epochs is the first
``e`` epochs of that run, so a candidate is an epoch count of one run. A head keeps the
five fold models and the full model, and nothing else: the inner fits are recorded
(their losses, iterations, gradients and times) and dropped.

Exact nesting
~~~~~~~~~~~~~

The heads read raw, label-free embedding vectors, so their own fit has no stacked inputs:
the second-order dependence of stacked generalisation
(:mod:`protea.core.calibration.nested`) belongs to a fit that reads the heads'
out-of-fold scores, not to the heads. And every model of a head (each inner fit, each
fold model and the full model) scores one vocabulary, fixed by the cut's ontology and
never by a label, so the width of every layer, the initialisation drawn for it and the
dropout masks drawn after it are the same whatever any fold holds. Every fit reads the
labels of the rows it is given and of no other: its training loss reads its training
rows, and a loss read on an inner fold averages over the terms its training rows hold.

So the labels of fold ``f`` move neither the fold's choice, nor the candidates it ranged
over, nor the fold model ``fold-f`` and its scores of fold ``f``: on one device they come
out bit-identical whatever fold ``f``'s members hold, and in whichever aspects they are
labelled. ``tests/test_supervised_heads.py`` holds this for both heads on a training set
whose vocabulary is given: it changes every label of a fold, its masks included, so that
terms no member held become held in that fold alone, and compares the choice, its
candidates, its curve, 10a's inner fits, the fold model's parameters and its scores of
the fold, bit for bit. That the vocabulary itself reads no label is held apart, by the
test that it is every live term of the cut's ontology but the roots and by the export's
test on Postgres.

A term no protein of a fit's training rows holds, a large share of the vocabulary at a
real cut, is treated in two ways:

- **In the training** each head treats it as its optimiser needs. In 10b it is a column
  of the loss like any other, over the proteins labelled in its aspect, all of them
  negatives: the term's output row is trained on its negatives, so its scores fall from
  the random start, which scores about one half for every protein; left out of the loss,
  the row would keep that start, and every target would receive the term at about one
  half. In 10a it is not a parameter of the run: the column keeps zero weights and the
  logit of 1e-6, the floor of a term's share of positives, so it scores 1e-6 for every
  protein, under the apply's floor of 0.01, and the apply writes no row for it. Leaving it
  out changes no other term's part of the objective, since 10a's objective is a sum of
  one part per term, each with its own weights, so it changes no term's optimum; and it
  keeps the run's shared curvature pairs and line search off the nearly flat directions
  such a column adds. Measured with this head's own fit on synthetic worlds of unit-length
  vectors, isotropic and anisotropic, with those columns in the run the fits took two to
  five times the iterations and more of them stopped unconverged at the bound of 500
  iterations. Leaving them out does not make every fit converge: at the smallest penalty,
  an anisotropic world can still stop at the bound, as a fit without those terms does.
  So each 10a fit records whether it converged, and a sample records its inner fits
  (:doc:`/runbooks/supervised-heads-on-a-cluster`). Which terms a fit holds is read from
  its own training rows, so the nesting stays exact, and each 10a fit records how many
  terms it fitted (``terms_fitted``).
- **In the selection mean** it is left out: an inner curve averages over the terms with
  a positive in the inner fit's training folds, read from those folds alone, which never
  include fold ``f``. The inner fit saw no positive of any other term, so its loss on one
  says how far a candidate pushes toward zero a term it never saw held, not how well it
  learns; at a real cut such terms are many, and would weigh on the choice more than the
  terms the fit learns from. The fold models and the full model are never read by the
  selection.

The price is the width: every model stores and scores every live term of the cut's
ontology, not only the terms a training member holds, and 10b trains every one of them;
10a's run holds only the terms its rows hold, so its optimiser's figures below are an
upper bound. At cut 211 (43,555 terms), in Ankh base's 768 dimensions, the configuration
the ladder reads, the shapes give:

.. list-table::
   :header-rows: 1
   :widths: 28 36 36

   * -
     - 10a
     - 10b
   * - Parameters per model
     - 33.5 million (43,555 terms of 769 each), 0.77 million per thousand terms
     - 45.4 million, 44.6 million of them in the output layer, 1.03 million per thousand
       terms
   * - The optimiser's state on the card
     - at most about 7 GB: ten curvature pairs and a few more copies of the run's
       parameters, at most 268 MB each in double precision (the terms the rows hold)
     - about 0.7 GB: the parameters, their gradients and AdamW's two moments, in single
       precision
   * - The largest blocks on the card
     - at most 1.4 GB per tensor of logits over 4,096 members in double precision, a few
       of them held at once in one gradient evaluation
     - 0.7 GB per tensor of logits over 4,096 members in a selection read; 89 MB per
       minibatch of 512
   * - The labels on the card
     - one byte per member and term: 0.44 GB per 10,000 members
     - the same
   * - ``models.npz`` (six models, single precision)
     - 0.80 GB
     - 1.09 GB

The time grows with the width too: one gradient evaluation of 10a is at most about 6.7e11
multiply-adds per 10,000 members, the forward pass and its gradient together, in double
precision, so the heads need a card of the cluster's, not a desktop's. On the platform,
the load and the apply hold the six models in double precision on the processor (1.6 GB
for 10a, 2.2 GB for 10b) beside the weights file, and one block of 4,096 targets' scores
(1.4 GB). These are counts from the shapes, not measurements: the sample job of the
runbook measures the time and the card's peak memory before the fit is sized
(:doc:`/runbooks/supervised-heads-on-a-cluster`).

The training set and the cluster stage
--------------------------------------

``export_head_training_set`` writes ``labels.parquet`` (the pairs), ``terms.parquet``
(the vocabulary, each term with its aspect and how many members hold it),
``folds.parquet`` (each member, its sequence's md5 and its fold) and the manifest
``head-training.json``: each table's sha256 and rows, the photo by id and manifest, the
ontology's archive sha256, the members' set and their digest, the label rule with its
counts (the vocabulary's terms per aspect and those a member holds among them), the
vocabulary's rule, size and sha256, the fold assignment's record with the members per
fold, and the configuration and the loaded bank the cluster reads the vectors from, by
its manifest's sha256. The four files go to the store under ``head-training/<cut>/<manifest
sha256>/``; the same inputs write the same bytes. It refuses an instance before the cut,
a members' set that is not one of the photo's, an ontology snapshot without its archive,
an unknown configuration and a configuration without exactly one loaded bank covering
the photo (``embedding_bank_id`` names one when several do).

``python -m protea.core.heads.train`` reads the training set and the bank's folder,
refuses inputs that do not hash to what their manifests record and a vocabulary of
another rule than this revision's or other than the one the manifest records (exit 2),
fits the head nested in the folds and writes, into a folder written once, ``models.npz``
(the six models, the vocabulary, the members and their folds), ``check-scores.npz`` (the
scores of the first 20 members of each fold by their fold model and by the full model,
with their vectors) and ``head.json``, its record, last, which names the vocabulary by
its size, the terms a member holds and its sha256. A sample (``--outer-folds``) fits and
times the first outer folds only and writes a record of status ``measurement`` that
projects the full fit's time; nothing of it is ever loaded.

The load
--------

``load_head_weights`` takes the head's folder and the sha256 of its ``head.json``. It
checks the record (it hashes as named, its status is ``complete``, its outputs hash as
it records), the training set it names (the store holds it, and it hashes as named), the
photo, the instance's assignment (the one the store keeps, under the digest the record
names), the models against the record and the training set (kind, folds, vocabulary,
members, configuration, cut; the vocabulary's sha256 is the one the training set's
manifest records) and every member's fold against the assignment. It then
reads the platform's stored vectors of the check's members and applies the head with
:func:`protea.core.heads.apply.reproduce_check`: every fold model and the full model must
give the cluster's scores within 1e-5, or nothing is registered. The record and the check
go to the store under ``supervised-head/<cut>/<record sha256>/``, and ``models.npz`` is
registered once as weights of kind ``supervised_head``, named by the head's code at the
cut (``per-term-logistic-211``), fitted on the cut's annotation set. Loading the same
record again does nothing.

The apply
---------

``apply_supervised_head`` scores the targets a window declares (a toy window's sample,
a full window's one ``evaluation_targets`` set), the window opening at the head's cut,
from the stored vectors of their sequences at the cut, in the configuration and the space
the head was fitted in. It never reads the window's truth, its buckets or its closing
annotation set, and refuses a window that declares no targets. The cross-fitting rule (``model_of`` of :class:`protea.core.heads.apply.Head`):
a target that is one of the head's members is scored by the fold model that excluded its
fold, so no member is scored by a model that read its labels at the cut, where its future
gains are negatives; every other target by the full model. The members' folds are
checked against the instance's assignment before a row is written.

A target's rows are every term whose score renders at or above 0.01 at four decimals,
the first element of the evaluator's grid, with no top-N cap. A target without a vector
gets no rows and is counted. The method is the head's code at the cut, its instance the
cut, pinning the head's weights (``supervised-head``) and the bank its vectors come from
(``embedding-bank``); the set's evidence artifact names the model that scored each
target. The same head on the same window's declared targets again hands back the set the
running code wrote (the same ``code_revision`` and ``dependency_revisions``,
``same_revision`` in the result); under other code, or code that names no revision
(``unknown``, a tree with uncommitted changes), it is applied again, and the job result
names the sets it did not reuse (``sets_not_reused``).

Through the method runtime image
--------------------------------

A set ``apply_supervised_head`` wrote exports, through ``export_bundle_inputs``, the
bundle of its head's image-run method: ``models.npz`` (the head's weights as the store
holds them), ``vectors.parquet`` (the stored vector of each target the window declares
and of each member of the head) and ``embedding.json``, which names the embedding backend those
vectors come from (the configuration's id and recipe, the width, no transform, the bank's
manifest sha256). ``build_method_bundle`` pins the head's weights under ``supervised-head``.
The image's predict reads a query by its sequence's md5, so a member's vector is found
under any accession, and scores it with the native apply's own function; a sequence the
bundle does not hold is embedded by the backend ``embedding.json`` names, with the padded
pass the bank was computed with, when the image holds that pass and the model's weights
offline (a model cache mounted as ``HF_HOME``), and otherwise receives no row, with a
warning. The image installs protea-method with its ``t5`` extra, which brings
protea-backends.

Not in this revision
--------------------

- A transform of the vectors: the heads read the raw vectors, and a payload that names a
  transform is refused.
- Removing a protein's denied terms from its rows: a head's rows are its scores as they
  are.
- A second head of one kind at one cut: the method's and the weights' names are the code
  at the cut, so a head fitted on another configuration or another members' set needs
  codes of its own.
