The own-annotation ranker (rung 9)
==================================

.. contents:: On this page
   :local:
   :depth: 2

The own annotations method (rung 1) scores every term a protein holds of its own at a
window's start with 1. The own-annotation ranker scores each of those terms by the
probability that it becomes an experimental gain by the window's end, from what the
start says about the term and about the protein: the evidence codes and channels
behind it, how many of the protein's rows imply it, how common it is, how specific it
is, how much the protein already knows experimentally, its organism, and how strongly
its known terms co-occur with it. Gradient-boosted trees (LightGBM) learn that
probability on the fitting windows only. The code is
:mod:`protea.core.own_annotation_ranker`; it is ported from the laboratory's
``ordena_propias.py``, whose champion is the parity reference below.

The feature table
-----------------

One row per own term of a target: the rows the own annotations method writes for the
window's targets (the candidates), each with its explanation (the term's aspect, the
evidence codes of the direct rows that imply it, their channels). Every feature is a
fact of the window's start, about the term or about the target, read by
:mod:`protea.core.own_annotation_ranker.facts` and computed by
:func:`protea.core.own_annotation_ranker.features.feature_table`; a window's truth
never enters it. A fit adds each row's label; the apply reads the table as it is.

**The channel set.** The table is computed for a declared set of own channels, which
the fit's weights record: every feature that counts annotation rows counts only the
rows of the truth and of those channels. The recipe reads four (``curated``,
``phylogenetic``, ``orthology_electronic``, ``reviewed_field_electronic``) and leaves
the mirror, ``signature_electronic``, out; the laboratory read all five. The candidates
must be written under the same channels, so the codes behind a term and the rows
counted agree, and a set written under other channels is refused.

**The state of t0.** A target's known terms, its t0 category, the experimental
frequency and the co-annotation bound read the closed experimental state at t0 as the
window's frame states its start (:func:`protea.core.own_graph_frame.end_state`: each
identifier named under t0's ontology, the protein's ``NOT`` terms and everything under
them out, the closure through ``is_a`` and ``part_of`` within one aspect), the state
the t0 category is read from (:mod:`protea.core.t0_category`).

The key columns are ``accession``, ``go_id`` and ``aspect``. The features, in the order
a fit gives the trees:

.. list-table::
   :header-rows: 1
   :widths: 30 14 56

   * - Column
     - Kind
     - What it says
   * - ``t0_category``
     - categorical
     - The target's t0 category in the term's aspect: ``NK``, ``LK`` or ``PK``.
   * - ``aspect``
     - categorical
     - The term's aspect: ``P``, ``F`` or ``C``.
   * - ``organism``
     - categorical
     - The target's NCBI taxon as the photo of the window's opening cut records it
       (``cut_photo_member.taxon_id``); empty when it records none.
   * - ``code_IEA``, ``code_IBA``, ``code_ISS``, ``code_ISO``, ``code_ISA``,
       ``code_ISM``, ``code_IGC``, ``code_RCA``, ``code_NAS``, ``code_IKR``,
       ``code_IRD``, ``code_IBD``
     - indicator
     - 1 when a direct own row with that evidence code implies the term (its closure
       holds it), in the admitted channels.
   * - ``code_other``
     - indicator
     - 1 when a direct own row with a code outside those twelve implies the term.
   * - ``distinct_codes``
     - count
     - How many distinct evidence codes imply the term.
   * - ``stated_directly``
     - indicator
     - 1 when the term is itself one of the target's direct own terms, 0 when it is
       only implied by one below it.
   * - ``supporting_rows``
     - count
     - How many of the target's own rows imply the term: every direct row in the
       admitted channels whose closure under the window's ontology holds it, one per
       annotation statement (a reference and a qualifier).
   * - ``experimental_frequency``
     - logarithm
     - ``log(1 + n)``, ``n`` the proteins whose closed experimental state at t0 holds
       the term.
   * - ``direct_frequency``
     - logarithm
     - ``log(1 + n)``, ``n`` the proteins with a direct row of the term at t0, any
       evidence code but ``ND``, ``NOT`` rows out, in the truth and the admitted
       channels (every row when every own channel is admitted).
   * - ``ancestors``
     - count
     - How many terms the term's closure under the window's ontology holds, itself
       included: how general it is.
   * - ``own_terms_in_aspect``
     - count
     - How many own terms the target has in the term's aspect.
   * - ``direct_own_terms_in_aspect``
     - count
     - How many distinct terms the target's direct own rows name in the term's aspect.
   * - ``known_terms_in_aspect``
     - count
     - How many terms the target's closed experimental state at t0 holds in the
       term's aspect.
   * - ``known_terms``
     - count
     - How many terms that state holds in every aspect.
   * - ``coannotation_bound``
     - bound
     - The best 95 % Wilson lower bound of P(term | known term) over the target's
       known terms that anchor (below), 0 when none does.
   * - ``channel_curated``, ``channel_phylogenetic``,
       ``channel_orthology_electronic``, ``channel_reviewed_field_electronic``,
       ``channel_signature_electronic``
     - indicator
     - 1 when a direct own row of that channel implies the term; always 0 for a channel
       the channel set leaves out.

**The co-annotation bound** (:mod:`protea.core.own_annotation_ranker.coannotation`).
Over every protein's closed experimental state at t0, the proportion ``p`` of the
``n`` proteins holding a known term ``k`` that also hold ``t`` estimates P(t | k), read
as the lower end of its 95 % Wilson interval,
``(p + z^2/2n - z sqrt(p(1 - p)/n + z^2/4n^2)) / (1 + z^2/n)`` with ``z = 1.96``, so a term
seen on one protein cannot make another certain. Only terms held by 1 to 1,000
proteins anchor (the cap of ``build_go_cooccurrence``, which the laboratory read), and
the bounds are kept at single precision, as the laboratory kept them.

The fit
-------

``fit_own_annotation_ranker`` (a job on ``protea.training``,
:mod:`protea.core.operations.fit_own_annotation_ranker`) fits the trees on the fitting
windows only (role ``training``, the own-graph frame); nothing is fitted on a window
of another role, not even cross-fitted. Its payload names the fitting windows, one own
annotations set per window (``candidate_sets``, each certified by the evaluator's
leakage guard on its window, all of one arm), the channel set
(``evidence_channels``), the shared folds (``count`` and ``seed``) and each window's
information-accretion set.

**The rows.** Each window's feature table is kept to its benchmark pairs (the
(protein, aspect) pairs the evaluator averages over): these are the scoring rows. The
rows fitted on leave out the partial-knowledge known terms, the terms outside the
window's terms of interest and the roots; a row's label is 1 when the term is among the
pair's gains, and its fold is its protein's in the shared assignment
(:mod:`protea.core.calibration.folds`).

**Nested selection** (:mod:`protea.core.own_annotation_ranker.fit`, through
:func:`protea.core.calibration.nested.nested_grid_selection`). A candidate is a point
of the grid (leaves {15, 63} by minimum leaf {50, 200}) and a number of rounds. For each
outer fold and grid point, a booster grows one round at a time on the folds other than
the outer fold and its inner fold, and its log loss on the inner fold is read after
every round (summed by the platform from the booster's raw scores, so the curve is the
same bytes on every run). The five boosters of a grid point grow together and stop
when each curve and their sum have gone 100 rounds without a new least value, or at
5,000 rounds. A fold's choice is the candidate of least inner loss; the full model's,
the candidate of least pooled loss; ties go to the grid's order, then fewer rounds. The
fold model of a fold is trained on every other fold with its choice's rounds rescaled
by the ratio of the rows, and scores its fold: the out-of-fold scores. The full model
is trained on every row. Every booster is LightGBM's binary objective, learning rate
0.05, feature and bagging fractions 0.8 (bagging every round), L2 penalty 1.0, seed 0,
deterministic on eight threads.

**What it keeps.** The out-of-fold scores of every scoring row, restored within the
window's candidates (the restoration, below), are the out-of-fold artifact (labelled
``own_annotation_ranker``), which a regime calibration reads as a source of kind
``own_annotations_ranked``; rendered and evaluated by the evaluator's code, they give the
declared threshold per cell. The weights, of kind ``own_annotation_ranker``, are a JSON
document: the recipe (the features, the channel set, the grid and the constants, the
folds, the fitting windows), the candidates sets, the model's inputs (each feature's
column and the categories: the t0 categories, the aspects, and the organisms of the
fitting rows, most proteins first), the nested record (each fold's choice, the full
choice, every inner and pooled curve), the windows' records (their benchmark pairs,
the pairs no candidate reaches, the t0 category's disagreement with the evaluator's),
the gain share of each feature, the full model and the five fold models (LightGBM text
files stored by sha256) and the declared block. They are registered once per content,
as fitted on the latest fitting window's t1 corpus.

The restoration
---------------

Each candidate takes the maximum of its own score and the scores of the target's
candidates below it, under the window's ancestry: the platform's hierarchy restoration
(:func:`protea.core.hierarchy_restoration.restore`) kept to the candidates. The ranker
writes one row per candidate, the rows the own annotations method wrote; an ancestor
that is no candidate (an aspect's root) is left to the evaluator, whose propagation
fills it with the same maximum. The fit's out-of-fold scores and the image's predictions
are restored by the same function
(:func:`protea.core.own_annotation_ranker.apply.restored_within_candidates`).

The apply, through the method runtime image
-------------------------------------------

The fit writes no prediction set: the ranker is applied by the method runtime image
(:doc:`method-interface`), and nowhere else.

1. ``export_bundle_inputs`` with the fit (``model_weights_id``) and the own annotations
   set of the window the ranker is applied to writes the four files of its bundle: the
   fit's full model (``booster.txt``, as the store holds it), how the model reads the
   table (``model-inputs.json``), the window's feature table read at its t0 under the
   fit's channels (``candidates.parquet``) and each candidate term's ancestors in the
   window's ontology, as the evaluator's parser reads them (``term-ancestors.parquet``).
2. ``build_method_bundle`` packages them. The method it writes is named by the fit:
   ``own-annotation-ranker-<the first twelve characters of the fit's content
   digest>-container`` at the window's cut (the fit's code plus ``-container``, as a
   fitted method's code is spelled), and a code that names another fit is refused. Each
   stage that reads the ranker fits it again, so two fits at one cut are two methods. The
   same fit applied again to the same window finds the method it already has while the
   export writes the same bytes; at a later revision (another pyarrow, which writes its
   version into the parquet files, or other feature code) it can be another bundle under
   the same code, refused as before. The method pins the bundle and the fit (role
   ``own-annotation-ranker``, the weights it applied), so its sets are read at the fit's
   declared thresholds, and names the fit's windows as its training windows, so the
   leakage guard dates them against the window it is applied to.
3. ``run_method`` runs the image's ``predict``: each query's candidates scored by the
   full model and restored within the query's candidates
   (:func:`protea.core.own_annotation_ranker.apply.ranked_rows`, the function the fit
   calls for its out-of-fold scores, with the restoration above). A query the table does
   not name receives no row.

The laboratory parity
---------------------

The laboratory's champion was ingested as a reference, never a result: prediction set
``de5c9f0a-4e70-41f6-a934-e692f3da65a2`` (method ``own-annotations-ranked-coan-lafa-194``,
fitted on the 194 to 211 window and applied to the 211 to 227 window), read raw as
evaluation result ``fc04821a-dce5-40a7-b3e1-b82bdfcd51fa``. The job that ingested it
recorded the sha256 of the file it read and the booster's, which name the laboratory
run. ``scripts/own_annotation_ranker_lab_parity.py`` holds the platform to it without
a fit, read only, on the toy windows (the design's section 3.12):

1. the reference and the run, identified from the store's records and checked by
   sha256;
2. the feature tables of the toy fitting window and the toy selection window against
   the run's, row by row and column by column;
3. the run's booster, read by the platform's scoring function with the platform's
   restoration, against the reference set on the toy selection window's targets, at
   the six decimals the reference holds.

Each comparison is made twice: with the platform's tables, and with the same builder
fed the laboratory's state of t0 (the raw identifiers of the experimental rows closed
under the pivot's graph, an alternative identifier dropped and no ``NOT`` statement
read), which separates what the code computes from what the state is. The booster is
also read on the run's own table, which tests the scoring and the restoration alone.
