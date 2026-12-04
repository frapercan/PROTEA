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
- **The vocabulary** is every term a member holds but the three roots, with its aspect
  and how many members hold it, with no frequency cut.

Nothing is fitted or selected on a label after the cut: the labels are the cut's, the
folds are the instance's, and every choice is nested in those folds for the training
set's term list (`The term-list approximation`_ says what that list leaves).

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
     - Per term, the mean binary cross-entropy over the proteins labelled in its aspect,
       plus one shared L2 penalty on the weights; the bias is not penalised.
     - The binary cross-entropy over the labelled (protein, term) pairs of each batch.
   * - The fit
     - L-BFGS in double precision, at most 500 iterations, gradient tolerance 1e-6 on
       every coordinate, 10 curvature pairs, strong Wolfe line search, no stop on a small
       change, at most 12,500 evaluations (25 per iteration, so the iteration bound and
       not torch's default cap of 625 ends a fit that does not converge). The weights
       start at zero, each bias at the logit of its term's share of positives.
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
over the proteins labelled in its aspect, then the mean over the labels.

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
fold (for the full choice, on every inner fold, summed). So, for the training set's term
list, the labels of fold ``f`` move neither the fold's choice nor the candidates it
ranged over, and the record names, for each choice, the candidates it ranged over and
whether it was widened (10a's ``extended``, 10b's ``argmin_at_the_bound``); the record's
top keys say whether any choice was widened and whether a pick still lies at an edge
(10a's ``at_an_edge_after_extension``, 10b's ``at_the_bound_after_doubling``), the case
in which the grid itself is to be revised.

10b grows each inner curve to the bound, one epoch at a time, and once more to twice the
bound for a choice whose own argmin is the bound: a training of ``e`` epochs is the first
``e`` epochs of that run, so a candidate is an epoch count of one run. A head keeps the
five fold models and the full model, and nothing else: the inner fits are recorded
(their losses, iterations, gradients and times) and dropped.

The term-list approximation
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The heads read raw, label-free embedding vectors, so their own fit has no stacked inputs:
the second-order dependence of stacked generalisation
(:mod:`protea.core.calibration.nested`) belongs to a fit that reads the heads'
out-of-fold scores, not to the heads. Their own fit carries only one dependence on the
labels of fold ``f``, recorded as an approximation rather than removed: the term list.

The training set's term list is every term a member holds, those held only in fold ``f``
included, and every model of a head (each inner fit, each fold model and the full model)
scores the whole list. A term whose only positives lie in fold ``f`` therefore enters the
inner fits behind the fold's choice, and the fold model ``fold-f``, as a term with no
positive. It reaches them through:

- **The training loss.** In those fits' training folds the term's pairs are all
  negatives, and they are part of the loss. In 10b they send gradient through the term's
  output row into the shared layers (the layer normalisation and the hidden layer), and
  they add to the labelled pairs each batch's loss is divided by. In 10a the term is part
  of the one joint L-BFGS run, whose steps, curvature pairs and stopping rule every term
  shares, so where that run stops for the other terms moves with it.
- **The selection mean.** The term's loss on the inner fold is one more label in the
  per-label mean an inner curve is read on.
- **10b's output layer.** It is one row wider. The module is built on the processor, its
  initial weights drawn from the processor's seeded generator, so that layer's
  initialisation moves with the width; on the processor the dropout masks, drawn from the
  same generator afterwards, move too. On a card, dropout draws from the card's own
  generator, so there the masks do not move and only the initialisation does; this
  follows from how torch's generators work and was not measured on a card. 10a has no
  such channel: its weights start at zero and each bias at the logit of its term's share
  of positives, and it has no dropout.

So the fold's choice and the fold model's scores of fold ``f`` can move with the labels
of fold ``f``, through a term those labels add to the list or take from it. The
dependence is noise-like, not optimistic: ``fold-f`` never sees a positive of such a
term, so what moves the fold's choice and scores is the term's presence in the list, not
which proteins of fold ``f`` hold it.

Two changes of the design remove it, and both are left to the author. A vocabulary
fixed without the training labels, for example every term of the cut's ontology without
its roots, in place of the term list of `The labels`_ (every term a member holds), keeps
one term list whatever fold ``f`` holds, so no fit behind ``S_f`` or ``fold-f`` reads a label of fold
``f``; the six models keep one vocabulary and every cell keeps a cross-fitted score, at
the cost of a wider output layer and of an all-negative column in each fit's training
loss and selection mean for every term no member holds. A term list per fit, each fit
training and selecting on the terms with a positive in its own training folds, removes it
too, at another cost: the fold models would score different vocabularies, so the
cross-fitting rule would have no score for a member of fold ``f`` on a term whose
positives all lie in fold ``f`` (the full model scores that term, but it read the
member's labels), and the weights file, which holds one vocabulary for the six models,
would need one per model; how those cells would be written is a design point. An
initialisation and dropout draws that do not depend on the output width, with a selection
loss over the terms with a training positive, do not remove it, since such a term would
still be a column of each fit's training loss and, in 10a, of its one joint run.

The training set and the cluster stage
--------------------------------------

``export_head_training_set`` writes ``labels.parquet`` (the pairs), ``terms.parquet``
(the vocabulary), ``folds.parquet`` (each member, its sequence's md5 and its fold) and
the manifest ``head-training.json``: each table's sha256 and rows, the photo by id and
manifest, the ontology's archive sha256, the members' set and their digest, the label
rule with its counts, the fold assignment's record with the members per fold, and the
configuration and the loaded bank the cluster reads the vectors from, by its manifest's
sha256. The four files go to the store under ``head-training/<cut>/<manifest
sha256>/``; the same inputs write the same bytes. It refuses an instance before the cut,
a members' set that is not one of the photo's, an ontology snapshot without its archive,
an unknown configuration and a configuration without exactly one loaded bank covering
the photo (``embedding_bank_id`` names one when several do).

``python -m protea.core.heads.train`` reads the training set and the bank's folder,
refuses inputs that do not hash to what their manifests record (exit 2), fits the head
nested in the folds and writes, into a folder written once, ``models.npz`` (the six
models, the vocabulary, the members and their folds), ``check-scores.npz`` (the scores of
the first 20 members of each fold by their fold model and by the full model, with their
vectors) and ``head.json``, its record, last. A sample (``--outer-folds``) fits and times
the first outer folds only and writes a record of status ``measurement`` that projects
the full fit's time; nothing of it is ever loaded.

The load
--------

``load_head_weights`` takes the head's folder and the sha256 of its ``head.json``. It
checks the record (it hashes as named, its status is ``complete``, its outputs hash as
it records), the training set it names (the store holds it, and it hashes as named), the
photo, the instance's assignment (the one the store keeps, under the digest the record
names), the models against the record and the training set (kind, folds, vocabulary,
members, configuration, cut) and every member's fold against the assignment. It then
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
target. The same head on the same window again is a no-op.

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
- A vocabulary fixed without the training labels, or a term list per fit: the two ways
  to remove the term-list approximation (`The term-list approximation`_), both changes of
  the design.
