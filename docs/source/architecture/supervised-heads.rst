The supervised heads (rung 10)
==============================

.. contents:: On this page
   :local:
   :depth: 2

Rung 10 of the literature ladder fits, at a cut, a model that scores every GO term of a
vocabulary from a protein's embedding vector, supervised by the state the cut's photo
holds. Two heads are fitted per cut and configuration: **10a**, a logistic regression per
term (``per_term_logistic``), and **10b**, the laboratory's multilayer perceptron
(``multilayer_perceptron``). Both read the same labels, the same shared folds and the same
raw vectors, and each makes its one choice from labels (10a's penalty, 10b's epochs) by
nested selection in those folds. The code is :mod:`protea.core.heads`.

A training set is written under one of two label rules (`The labels`_). The experimental
rule labels each member with its closed experimental state, and both heads are fitted on
it. The rule by evidence group keeps every annotation of a member, closed once per
evidence group: 10b alone is fitted on it, with one block of output columns per group, and
each block is applied as a method of its own (`The apply`_). Each rule has a canonical
training population, and a head trained on another population names it in its method code,
as a head fitted on an embedding base other than the canonical one names that base
(`Training populations and method codes`_).

The heads are fitted on a cluster's card from files (ADR-D64): the platform writes a
cut's training set, the cluster stage fits the heads, and the platform registers a head's
six models only after its own apply has reproduced the cluster's scores of a check set. A
head is applied natively (``apply_supervised_head``) and, when it is not grouped by
evidence, through the method runtime image (ADR-D70, :doc:`method-interface`), by one
function.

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
     - ``declare_photo_member_set``: ``any_of [truth]`` for the experimental rule's
       canonical population, the photo's experimental members with a sequence at the cut;
       for another population, a sample of them or a subset by another flag rule (members
       of any flag under the rule by evidence group, which needs no set for its canonical
       population).
   * - Export the training set
     - the platform, ``protea.training``
     - ``export_head_training_set`` with its ``label_rule``
       (:mod:`protea.core.operations.export_head_training_set`).
   * - Fit the heads
     - one cluster job
     - ``deploy/cluster/supervised_head.sh``, which runs
       ``python -m protea.core.heads.train`` (:mod:`protea.core.heads.train`): both heads
       on an experimental training set, 10b alone on one by evidence group. The runbook is
       :doc:`/runbooks/supervised-heads-on-a-cluster`.
   * - Load
     - the platform, ``protea.jobs``
     - ``load_head_weights`` (:mod:`protea.core.operations.load_head_weights`).
   * - Apply
     - the platform, ``protea.training``, on the processor
     - ``apply_supervised_head`` (:mod:`protea.core.operations.apply_supervised_head`):
       once per head and window, and once per head, window and evidence group for a head
       by evidence group.
   * - Apply through the image
     - ``export_bundle_inputs``, ``build_method_bundle``, ``run_method``
     - ``per-term-logistic-container`` and ``multilayer-perceptron-container``
       (:mod:`protea.core.method_runtime.supervised_head`), for a head on the canonical
       population and base that is not grouped by evidence.

The labels
----------

A training set names its label rule (``label_rule`` in its manifest). Both rules read one
end only, the cut's: the photo's own annotation set and the photo's own ontology snapshot,
so no annotation and no term written after the cut enters a label. Both close a member's
rows as the own-graph frame closes the state of one end
(:func:`protea.core.own_graph_frame.end_state`, the function the frame's windows read):
each row named under the cut's ontology (an alternative id by its primary term), each
denied term and everything under it taken out, the rest closed upwards through ``is_a``
and ``part_of`` inside each aspect. In both, the roots carry the mask: a member holds the
root of an aspect exactly when it holds a term there.

The experimental rule
~~~~~~~~~~~~~~~~~~~~~

The label rule ``own_graph_cut_state`` (:mod:`protea.core.heads.labels`) reads, per
member, its experimental rows without ``NOT``, and denies its experimental ``NOT`` terms.

- **The members** are the entries of a declared ``photo_members`` set of the photo, each
  a truth member with a sequence at the cut, read by that sequence's md5.
- **The pairs** are every (member, term) of that state, the roots included. A member is
  labelled in an aspect when it holds a term there, negative for every term of that
  aspect it does not hold, and masked in an aspect where it holds none.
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

The rule by evidence group
~~~~~~~~~~~~~~~~~~~~~~~~~~

The label rule ``own_graph_cut_state_by_evidence_group``
(:mod:`protea.core.heads.evidence_labels`) keeps every annotation of a member at the cut:
a row's evidence channel (:mod:`protea.core.cut_photo.channels`, stored per row as
``protein_go_annotation.evidence_channel`` when the photo's set is loaded) is a signal,
never a filter.

- **The groups** are the six channels that can name a term, in this order: ``truth`` (the
  thirteen experimental codes), ``curated``, ``phylogenetic``, ``orthology_electronic``,
  ``reviewed_field_electronic`` and ``signature_electronic``
  (:data:`~protea.core.heads.evidence_labels.EVIDENCE_GROUPS`). ``no_data`` rows name a
  root only, which carries no label: they are counted (``no_data_rows``) and enter no
  group.
- **Each group is closed on its own**, from the member's rows of that channel without
  ``NOT``. The ``NOT`` rows are every channel's, and each denies in every group: a ``NOT``
  says the protein lacks the term, whoever wrote it, so no group gives a protein a term the
  end denies.
- **Each group carries its own mask**: a member is labelled in an aspect of a group when
  it holds a term there in that group, negative for every other column of that aspect and
  group, and masked there otherwise. A member silent in a group says nothing about that
  group, so its silence is never read as a negative.
- **The truth group** gives the experimental rule's labels whenever a member's ``NOT``
  rows are experimental (``tests/test_head_labels_by_evidence_group.py`` holds it, and
  ``tests/test_supervised_heads_on_postgres.py`` on Postgres); a ``NOT`` of another channel
  denies there too, which the experimental rule does not read.
- **The members**, without a declared set, are every member of the photo whose sequence
  at the cut has the configuration's stored vector and that holds a label in some group:
  the rule's canonical population, every annotated member (decided by the author on
  2026-12-10). With a declared set, they are its entries with such a vector that hold a
  label in some group, whatever their admission route. A member labelled in no group would
  be masked in every column: it is counted (``labelled_in_no_group``) and left out.
- **The vocabulary** (the rule ``evidence_group_held_terms``,
  :data:`~protea.core.heads.definitions.GROUPED_VOCABULARY_RULE`) is one block of columns
  per group, in the groups' order: per group, every live term of the cut's ontology but the
  roots that some member holds in that group's closed state, by GO id, with no frequency
  cut. A column is a (group, term) pair, so a term two groups name is two columns, and a
  term a group never names is no column of its block. The author chose it on 2026-12-10
  over every live term in each of the six blocks (261,330 columns at cut 211) for its
  cost. Unlike the experimental vocabulary it is read from the labels, which
  `Exact nesting`_ weighs.

At cut 211, measured on the development store on 2026-12-10 with the code of this
revision, 1,530,979 members of the photo have a stored vector of Ankh base, the
configuration the ladder reads; 23,338 of them hold a label in no group, so 1,507,641 are
trained on. Their 138,668,702 label rows are 131,340,924 positives and 7,327,778 roots;
7,129 members have a term denied, and 51,391 ``no_data`` rows enter no group. Per group:

.. list-table::
   :header-rows: 1
   :widths: 30 26 28 16

   * - Group
     - Columns (P / F / C)
     - Members labelled (P / F / C)
     - Label rows
   * - ``truth``
     - 31,579 (21,406 / 7,185 / 2,988)
     - 93,132 / 78,413 / 93,232
     - 5,479,651
   * - ``curated``
     - 24,275 (16,835 / 5,260 / 2,180)
     - 80,753 / 71,004 / 75,894
     - 5,482,420
   * - ``phylogenetic``
     - 14,458 (8,973 / 3,938 / 1,547)
     - 345,865 / 339,396 / 351,350
     - 16,074,570
   * - ``orthology_electronic``
     - 26,573 (18,712 / 5,473 / 2,388)
     - 585,249 / 446,265 / 545,547
     - 48,977,228
   * - ``reviewed_field_electronic``
     - 7,776 (2,300 / 4,840 / 636)
     - 330,520 / 406,028 / 399,234
     - 16,036,845
   * - ``signature_electronic``
     - 12,309 (6,863 / 4,221 / 1,225)
     - 1,099,693 / 1,104,157 / 882,046
     - 46,617,988
   * - Every group
     - 116,970
     - 1,507,641 members in some group
     - 138,668,702

Training populations and method codes
-------------------------------------

A head's method code is its kind's (``per-term-logistic`` or ``multilayer-perceptron``),
then the evidence group of the block applied, then its training population where that is
not its rule's canonical one, then the embedding base it was fitted on where that is not
the canonical one (:func:`~protea.core.heads.definitions.method_code`); the method's short
name adds the cut. So two heads of one kind at one cut are two methods when their
populations or their bases differ, and each block of a head by evidence group is a method
of its own.

.. list-table::
   :header-rows: 1
   :widths: 16 32 24 28

   * - Label rule
     - Training population
     - Its name
     - Short name at cut 211
   * - experimental
     - every truth member of the photo with a sequence, declared ``any_of [truth]`` with
       no sample: the canonical one
     - ``every-experimental-member``, left out of the code
     - ``multilayer-perceptron-211``
   * - experimental
     - a sample of the truth members, or a subset of them by another flag rule (the
       export refuses a member that is not truth)
     - ``sample-<size>-<8 hex>`` or ``members-<8 hex>``
     - ``multilayer-perceptron-sample-20000-<8 hex>-211``
   * - by evidence group
     - no declared set, every annotated member: the canonical one
     - ``every-annotated-member``, left out of the code
     - ``multilayer-perceptron-signature-electronic-211``
   * - by evidence group
     - a declared set, whatever its rule
     - ``sample-<size>-<8 hex>`` or ``members-<8 hex>``
     - ``multilayer-perceptron-truth-members-<8 hex>-211``

A population is named by the rule that declared its set, read from the set's declaring
job, a ``declare_photo_member_set`` job whose payload holds a ``cut_photo_id``
(:func:`~protea.core.heads.definitions.population_name`):

- it is the canonical population when that rule is exactly ``any_of [truth]``, with no
  ``all_of``, no ``none_of`` and no sample, under the experimental rule. Under the rule by
  evidence group a declared set is never the canonical population, which has no set;
- otherwise it is ``sample-<size>-<8 hex>`` for a sample and ``members-<8 hex>`` without
  one, the hex the first eight of the sha256 of the rule
  (:func:`~protea.core.heads.definitions.declaration_digest`: ``any_of``, ``all_of`` and
  ``none_of`` each sorted, and the sample with its size and seed, as canonical JSON).

So one rule names one population at every cut, while the members it chooses differ from
cut to cut: a recipe reads a head across windows that open at different cuts, and the
heads of one rule at those cuts carry one code. A set whose declaring job cannot be read
(a set declared before its job was kept, or written by hand) is the canonical population
under the experimental rule when its members are every experimental member of the photo,
and is refused otherwise (``names no declaring job``), as it always is under the rule by
evidence group. A head whose members' set no longer exists is refused (``names a members'
set that no longer exists``).

A head's embedding base is the configuration its training set names. The canonical base
is Ankh base at full length (``ankh_base_full_length``, configuration ``52f3d682``), the
base of the heads and of the nearest-neighbour rungs by the author's decision of
2026-12-11: a head fitted on it adds nothing to its code. Every other base is named in one
declaration, by its configuration's id
(:data:`~protea.core.heads.definitions.EMBEDDING_BASE_CODE`):

.. list-table::
   :header-rows: 1
   :widths: 30 16 24 30

   * - Embedding base
     - Configuration
     - Its part of the code
     - Short name at cut 211
   * - Ankh base at full length: the canonical one
     - ``52f3d682``
     - none
     - ``per-term-logistic-211``
   * - Ankh base cut at 1,022 tokens (``ankh_base``)
     - ``e7ba37da``
     - ``ankh-base-1022-tokens``
     - ``per-term-logistic-ankh-base-1022-tokens-211``

The base is the code's last part, and the short name adds the cut after it, as every
method's does (ADR-D58). A head fitted on a configuration the declaration does not name
has no method code: its apply is refused (``has no accepted base name``) rather than
naming the base ad hoc, so a base is named in the declaration before a head fitted on it
is applied.

The method's recipe records the head's kind, its ladder position, its label rule, its
configuration and transform, the cross-fitting rule and the floor; a block adds its group
(``evidence_group``), and a population other than its rule's canonical one adds itself
(``training_population``: its name and its members' count), so a canonical head keeps the
method id it had before populations were named. A base adds nothing to the recipe, which
already holds its configuration (and the method's pins its bank): a head on the canonical
base keeps the method id it had before bases were named, and on any other base the code
alone carries the base's name. The weights, by contrast, are named by the head's kind at
its cut (``multilayer-perceptron-211``) whatever its rule, population and base: weights
rows of one name are told apart by their sha256, whose first sixteen hexadecimal digits
their store key carries (``model-weights/supervised_head/<name>-<16 hex>.npz``).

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

On a training set by evidence group 10b alone is fitted (decided by the author on
2026-12-10): one model whose output layer holds every group's block over one shared
hidden layer. A column is labelled for a member when the member is labelled in the
column's group and aspect, so the mask has one column per (group, aspect), eighteen in
all; the training loss is the binary cross-entropy over each batch's labelled (protein,
column) pairs, and the selection loss averages each column over the proteins labelled in
its group and aspect, then over the columns the inner fit's training folds hold. The
per-term logistic stays on the experimental rule
(:data:`~protea.core.heads.definitions.LABEL_RULES_OF`): the cluster stage refuses it such
a set by the label rule the set's manifest names, before it reads anything else
(``per_term_logistic is fitted on own_graph_cut_state only``), and the fit refuses grouped
labels handed to it directly (``the per-term logistic is fitted on the experimental label
rule only``).

Nested selection
----------------

The folds are the instance's shared assignment (:mod:`protea.core.calibration.folds`:
for the ladder's instance 211, the photos of 160, 177, 194 and 211, seed
``ladder-folds-1``, five folds), drawn by protein group, so a member's twins share its
fold. The groups are drawn from the members the instance's photos hold as truth or
superset. A member of a training set by evidence group that no photo of the instance
holds so (in this photo, it carries the ``curated`` or the ``neighbour`` flag alone) is
its own group, in the fold its own accession draws, even when it shares a sequence with a
member of a group. None of them is the target of a fitting window, whose targets are
truth members of the instance's photos, and the manifest counts them
(``outside_fold_assignment``). The selection is
:func:`protea.core.calibration.nested.nested_grid_selection`, the platform's one nested
module:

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
out-of-fold scores, not to the heads. And every model of an experimental head (each inner
fit, each fold model and the full model) scores one vocabulary, fixed by the cut's
ontology and never by a label, so the width of every layer, the initialisation drawn for
it and the dropout masks drawn after it are the same whatever any fold holds. Every fit
reads the labels of the rows it is given and of no other: its training loss reads its
training rows, and a loss read on an inner fold averages over the terms its training rows
hold.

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

A head by evidence group gives up part of this. Its vocabulary is drawn from the labels of
every member, fold ``f``'s included (`The rule by evidence group`_), so which columns
exist can depend on fold ``f``'s labels: a (group, term) column that only fold ``f``'s
members hold exists because they hold it, and the fold model ``fold-f``, whose training
rows never hold it, trains it as a column of negatives. With the columns go the output
layer's width, its initialisation and the shared hidden layer's training, so the fold
model's scores of fold ``f`` are not bit-identical whatever fold ``f`` holds. Given the
vocabulary, everything else above holds: every fit reads the labels of its own rows alone,
and the selection mean averages over the columns its training folds hold. The test above
reads ungrouped training sets only.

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
   * - The positives on the card
     - compressed rows (:mod:`protea.core.heads.head_data`): 8 bytes per (member, term)
       pair a member holds and 8 per member, read dense one batch at a time, one byte per
       member and term of the batch (178 MB for 4,096 members)
     - the same (22 MB per minibatch of 512)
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

A head by evidence group is 10b over the grouped vocabulary, on about ten times the
members. At cut 211 (1,507,641 members, 116,970 columns, 131,340,924 positives, 768
dimensions) the shapes give:

.. list-table::
   :header-rows: 1
   :widths: 34 66

   * -
     - 10b by evidence group
   * - Parameters per model
     - 120.7 million, 119.9 million of them in the output layer
   * - ``models.npz`` (six models, single precision)
     - 2.9 GB
   * - On the card: the inputs
     - 4.6 GB of vectors in single precision, 1.06 GB of positives as compressed rows and
       27 MB of masks (one byte per member and (group, aspect))
   * - On the card: the model
     - about 1.9 GB: the parameters, their gradients and AdamW's two moments, in single
       precision; and the six models the fit keeps, 0.48 GB each
   * - On the card: the largest blocks
     - 1.9 GB per tensor of logits over 4,096 members in a selection read, a few of them
       held at once; 240 MB per minibatch of 512
   * - On the platform: the load
     - the six models as read, in single precision (2.9 GB), and the same six in double
       precision for the check (5.8 GB)
   * - On the platform: the apply of one block
     - while it reads the head, the weights' bytes and their arrays at once (2.9 GB
       each); then the block alone, for ``truth``, the widest: its six models in single
       precision (0.8 GB) and in double precision (1.6 GB), and the scores of a block of
       4,096 targets, 1.0 GB per tensor, a few of them held at once in the forward

Measured on the development store on 2026-12-10 at cut 211, with the code of this
revision run read-only into a scratch folder: the export's members, labels and tables,
not the job, so without the instance's fold assignment (the folds were drawn by accession)
and without the store's upload. They took 522 s with a resident peak of 1,783 MiB, read
and wrote the labels in 62 parts of 25,000 members, and wrote ``labels.parquet`` of
228 MB, ``folds.parquet`` of 31 MB and ``terms.parquet`` of 0.47 MB. Reading the set
back as the cluster stage does (:func:`~protea.core.heads.files.read_training_set`), in
the same process, took 187 s with a resident peak of 10,835 MiB, before any vector is
read, so the cluster job for such a head asks for at least 32 GB of host memory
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

A training set by evidence group has the same four files in another form
(:mod:`protea.core.heads.files`):

- ``labels.parquet`` gains a third column, ``evidence_group``: one row per (member, term,
  group) of every group's closed state, the roots of each group included, sorted. It is
  written in parts of 25,000 members in ascending accession order (``LABEL_PART_MEMBERS``),
  the ontology read once, so the platform never holds the photo's labels at once;
- ``terms.parquet`` is ``evidence_group``, ``go_id``, ``aspect`` and ``positives``: one
  block per group in the groups' order, each block's terms by GO id, ``positives`` the
  members holding the term in that group. The manifest's vocabulary names the rule
  ``evidence_group_held_terms``, the columns and their sha256, over the lines
  ``<group>,<GO id>,<aspect>``;
- ``folds.parquet`` is as before;
- the manifest's ``labels`` record is summed over the parts: ``members`` (the candidates
  read), ``labelled_in_no_group``, ``triples`` (the label rows), ``members_denied_a_term``,
  ``parts``, ``no_data_rows`` and, per group, the members labelled per aspect, the label
  rows, the build's counts and the columns per aspect (``terms_held``). ``members``
  adds ``drawn``: how the population was drawn (its rule in words when no set was
  declared), the candidates, those without a vector, those labelled in no group and those
  outside the instance's fold assignment. ``members.query_set_id`` is null for the
  canonical population.

``python -m protea.core.heads.train`` reads the training set and the bank's folder. It
refuses first, from the manifest alone and before any table, vector or folder, a label
rule the head is not fitted on and a vocabulary rule that is not that label rule's
(:func:`~protea.core.heads.train.label_rule_of`); then inputs that do not hash to what
their manifests record and a vocabulary of another rule than this revision's for its kind
(``cut_ontology_live_terms`` for an ungrouped set, ``evidence_group_held_terms`` for a
grouped one) or other than the one the manifest records (exit 2). It fits the head nested
in the folds and writes, into a folder written once (``OUT/<cut>/<kind>/`` in the cluster
job, ``OUT/<cut>/<kind>-<label rule>/`` for a rule other than the experimental one, so the
heads of both rules at one cut share an ``OUT``), ``models.npz`` (the six models, the
vocabulary, the members and their folds), ``check-scores.npz`` (the scores of the first
20 members of each fold by their fold model and by the full model, with their vectors)
and ``head.json``, its record, last, which names the vocabulary by its size, the terms a
member holds and its sha256. A sample (``--outer-folds``) fits and times the first outer
folds only and writes a record of status ``measurement`` that projects the full fit's
time; nothing of it is ever loaded.

A head fitted on a training set by evidence group writes ``models.npz`` in format 2:
format 1 plus ``groups``, each column's group, in the vocabulary's order. An ungrouped
head is written in format 1, as before; a reader refuses format 2 without ``groups`` and
format 1 with them. Its ``head.json`` names its labelled members per mask column
(``members.labelled``, ``<group>:<aspect>``), its vocabulary's grouped digest
(``terms.sha256``) and its label rule (``training_set.label_rule``). Its ``constants``
name the same label rule and that rule's vocabulary rule
(:func:`~protea.core.heads.definitions.constants`,
:data:`~protea.core.heads.definitions.VOCABULARY_RULE_OF`):
``own_graph_cut_state_by_evidence_group`` and ``evidence_group_held_terms``. An
experimental head's ``constants`` are the bytes every experimental head has recorded
(``own_graph_cut_state`` and ``cut_ontology_live_terms``), which a test pins by sha256,
since the development store pins each loaded head's ``head.json`` by its sha256.

The load
--------

``load_head_weights`` takes the head's folder and the sha256 of its ``head.json``. It
checks the record (it hashes as named, its status is ``complete``, its outputs hash as
it records), the training set it names (the store holds it, and it hashes as named), the
photo, the instance's assignment (the one the store keeps, under the digest the record
names), the models against the record and the training set (kind, folds, vocabulary,
members, configuration, cut; the vocabulary's sha256 is the one the training set's
manifest records, over each column's group too for a head by evidence group) and every
member's fold against the assignment. It then reads the platform's stored vectors of the
check's members and applies the head with :func:`protea.core.heads.apply.reproduce_check`:
every fold model and the full model must give the cluster's scores within 1e-5, or
nothing is registered. For a head by evidence group the check covers every column of
every block. The record and the check go to the store under ``supervised-head/<cut>/<record
sha256>/``, and ``models.npz`` is registered once as weights of kind ``supervised_head``,
named by the head's kind at the cut (``per-term-logistic-211``), fitted on the cut's
annotation set. Its description names the labels the training set's label rule reads: the
experimental members' labels over the vocabulary's terms, in the words every experimental
head was registered with, or the annotated members' labels by evidence group over one
block of terms per group. Loading the same record again does nothing.

The apply
---------

``apply_supervised_head`` scores the targets a window declares (a toy window's sample,
a full window's one ``evaluation_targets`` set), the window opening at the head's cut,
from the stored vectors of their sequences at the cut, in the configuration and the space
the head was fitted in. It never reads the window's truth, its buckets or its closing
annotation set, and refuses a window that declares no targets. The cross-fitting rule
(``model_of`` of :class:`protea.core.heads.apply.Head`): a target that is one of the
head's members is scored by the fold model that excluded its fold, so no member is scored
by a model that read its labels at the cut, where its future gains are negatives; every
other target by the full model. The members' folds are checked against the instance's
assignment before a row is written.

A head by evidence group is applied one group's block at a time, each a method of its own
(decided by the author on 2026-12-10), so each block is one source a combination can
read. The payload's ``evidence_group`` names the block; it is required for such a head
and refused for any other. The block is a head of its own
(:func:`protea.core.heads.apply.block_of`): its columns, and each model's output layer
cut to their rows. A logit reads its row of the output layer alone, so the block scores
what the whole head scores in those columns, up to the last bits of the sums, which the
linear algebra library may add in another order for fewer rows
(``tests/test_grouped_head_training_set.py`` holds them within 1e-10 relative), in a
fraction of the memory.

A target's rows are every term whose score renders at or above 0.01 at four decimals,
the first element of the evaluator's grid, with no top-N cap. A target without a vector
gets no rows and is counted. The method's code is the head's
(`Training populations and method codes`_), its instance the cut, pinning the head's
weights (``supervised-head``) and the bank its vectors come from (``embedding-bank``); the
set's evidence artifact names the model that scored each target. The same head on the
same window's declared targets again hands back the set the running code wrote (the same
``code_revision`` and ``dependency_revisions``, ``same_revision`` in the result); under
other code, or code that names no revision (``unknown``, a tree with uncommitted changes),
it is applied again, and the job result names the sets it did not reuse
(``sets_not_reused``). A second head of one kind, population, label rule, group and base
at one cut (another fit on the same configuration) would take the first one's method name
for another method: its apply is refused (``is already another head's``).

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

A head by evidence group has no bundle yet: ``export_bundle_inputs`` refuses a set of one
of its blocks (``grouped by evidence``), and the image's predict path refuses a
``models.npz`` that holds groups, since it scores an ungrouped head. The two image-run
methods reproduce the heads whose code is their kind's alone, so a head named by another
population or another base has no image-run method either, and the bundle of its set is
refused.

Not in this revision
--------------------

- A transform of the vectors: the heads read the raw vectors, and a payload that names a
  transform is refused.
- Removing a protein's denied terms from its rows: a head's rows are its scores as they
  are.
- The per-term logistic on the rule by evidence group, and an image-run method for a
  head by evidence group: the platform applies its blocks natively only.
- A second head of one kind, population, label rule, group and base at one cut: the
  method's name is the code at the cut.
- An image-run method for a head on a population or a base other than the canonical ones.
