CAFA Evaluation Protocol
========================

.. contents:: On this page
   :local:
   :depth: 2

PROTEA implements the evaluation protocol used in the CAFA5 (Critical
Assessment of protein Function Annotation) challenge. This page explains the
protocol, the NK/LK/PK classification, and how to run an evaluation end-to-end
within PROTEA.

Background: the CAFA temporal holdout
--------------------------------------

CAFA evaluates protein function prediction by exploiting the growth of
experimental GO annotations over time:

- **t0.** An older annotation snapshot (the *reference* set). Methods may
  use these annotations as training signal.
- **t1.** A newer annotation snapshot (the *ground truth*). Proteins that
  gained new experimental GO annotations between t0 and t1 form the test set
  (the *delta*).

Only annotations with experimental evidence codes are considered
(EXP, IDA, IMP, IGI, IEP, IPI, and their ECO equivalents). Annotations with a
NOT qualifier (meaning the protein is *not* associated with that term) are
excluded, and their exclusion is propagated to all GO descendants through the
``is_a`` and ``part_of`` relationships.

Formal definition
-----------------

This section gives a rigorous statement of the NK/LK/PK partitioning. The
notation follows :cite:`cafa2013` and matches the reference implementation in
:mod:`protea.core.evaluation`.

Preliminaries
~~~~~~~~~~~~~

Let :math:`\mathcal{P}` denote the universe of UniProt proteins present in
PROTEA and let :math:`\mathcal{N} = \{\mathrm{F}, \mathrm{P}, \mathrm{C}\}`
denote the three GO namespaces (molecular function, biological process and
cellular component). A fixed GO snapshot :math:`\sigma` determines a set of
terms :math:`\mathcal{G}_\sigma` together with an aspect function
:math:`\alpha_\sigma: \mathcal{G}_\sigma \to \mathcal{N}` that assigns each
term to exactly one namespace.

Define the GO children relation under the subset of edges used by the
evaluation protocol (the ``is_a`` and ``part_of`` relationships only):

.. math::

   D_\sigma \;=\; \{(u, v) \in \mathcal{G}_\sigma \times \mathcal{G}_\sigma
      \;:\; v \text{ is a direct } \mathtt{is\_a} \text{ or }
      \mathtt{part\_of} \text{ child of } u \}.

The reflexive transitive closure of :math:`D_\sigma` yields, for every term
:math:`t`, its set of descendants

.. math::

   \mathrm{desc}_\sigma(t) \;=\; \{ v \in \mathcal{G}_\sigma
      \;:\; (t, v) \in D_\sigma^{+} \}.

Let :math:`\mathsf{Exp}` denote the set of experimental evidence codes

.. math::

   \mathsf{Exp} \;=\; \{\mathrm{EXP},\, \mathrm{IDA},\, \mathrm{IPI},\,
      \mathrm{IMP},\, \mathrm{IGI},\, \mathrm{IEP},\, \mathrm{TAS},\,
      \mathrm{IC}\}

together with their ECO equivalents (the mapping is enumerated in
``protea.core.evidence_codes``).

Annotation sets and NOT-propagation
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A raw annotation set :math:`s` loaded into PROTEA is a set of tuples
:math:`(p, t, q, e) \in \mathcal{P} \times \mathcal{G}_\sigma \times Q \times E`
where :math:`q` is a qualifier (possibly containing ``NOT``) and :math:`e` an
evidence code. The *negative closure* of :math:`s` over two annotation sets
:math:`s_0, s_1` sharing the same snapshot :math:`\sigma` is

.. math::

   \mathsf{neg}(s_0, s_1) \;=\; \bigcup_{\substack{(p, t, q, e)\, \in\, s_0\, \cup\, s_1 \\ \texttt{NOT} \,\in\, q}}
       \; \{p\} \times \bigl(\{t\} \cup \mathrm{desc}_\sigma(t)\bigr).

That is: every NOT-qualified annotation for a protein propagates to all
descendants of the negated term through :math:`D_\sigma`, and the resulting
``(protein, term)`` pairs are excluded from both sides of the delta. This
matches the function :func:`protea.core.evaluation._build_negative_keys`.

The set of experimental, non-negated annotations of protein :math:`p` in
namespace :math:`n` at time :math:`t_i` is then

.. math::

   A_i(p, n) \;=\;
      \bigl\{\, g \in \mathcal{G}_\sigma
      \;:\; (p, g, q, e) \in s_i,
      \; e \in \mathsf{Exp},
      \; \texttt{NOT} \notin q,
      \; \alpha_\sigma(g) = n,
      \; (p, g) \notin \mathsf{neg}(s_0, s_1) \bigr\}.

The per-namespace delta is the standard set difference

.. math::

   \Delta(p, n) \;=\; A_1(p, n) \setminus A_0(p, n),

and a protein belongs to the *delta set*
:math:`\mathcal{P}_\Delta \subseteq \mathcal{P}` iff it gained at least one
annotation in at least one namespace:

.. math::

   \mathcal{P}_\Delta \;=\;
      \Bigl\{ p \in \mathcal{P} \;:\; \bigcup_{n \in \mathcal{N}} \Delta(p, n) \neq \emptyset \Bigr\}.

Partitioning
~~~~~~~~~~~~

The NK, LK and PK subsets are defined over :math:`(p, n)` pairs with
:math:`p \in \mathcal{P}_\Delta` and :math:`\Delta(p, n) \neq \emptyset`.
Let the indicator :math:`\kappa(p) \in \{0, 1\}` record whether the protein
had **any** experimental annotation at :math:`t_0`:

.. math::

   \kappa(p) \;=\; \mathbb{1}\!\Bigl[ \bigcup_{n' \in \mathcal{N}} A_0(p, n') \neq \emptyset \Bigr].

**No-Knowledge (NK):** a single per-protein category:

.. math::

   \mathrm{NK} \;=\;
      \bigl\{ (p, g) \;:\; p \in \mathcal{P}_\Delta,\;
         \kappa(p) = 0,\;
         g \in \textstyle\bigcup_{n \in \mathcal{N}} \Delta(p, n) \bigr\}.

**Limited-Knowledge (LK):** a per-``(protein, namespace)`` category:

.. math::

   \mathrm{LK} \;=\;
      \bigl\{ (p, g) \;:\; \kappa(p) = 1,\;
         \exists\, n \in \mathcal{N},\;
         A_0(p, n) = \emptyset,\;
         g \in \Delta(p, n) \bigr\}.

**Partial-Knowledge (PK):** also per-``(protein, namespace)``:

.. math::

   \mathrm{PK} \;=\;
      \bigl\{ (p, g) \;:\; \kappa(p) = 1,\;
         \exists\, n \in \mathcal{N},\;
         A_0(p, n) \neq \emptyset,\;
         g \in \Delta(p, n) \bigr\}.

The associated *known-term exclusion file* used by ``cafaeval`` via the
``-known`` flag on the PK pass is

.. math::

   \mathrm{PK}_{\text{known}} \;=\;
      \bigl\{ (p, g) \;:\; (p, n) \in \mathrm{PK}_\text{keys},\;
         g \in A_0(p, n) \bigr\},

where :math:`\mathrm{PK}_\text{keys} = \{(p, n) : \exists\, g,\,
(p, g) \in \mathrm{PK} \wedge \alpha_\sigma(g) = n\}`.

Properties
~~~~~~~~~~

The partition has three properties that make the protocol well-defined and
directly testable against the implementation.

**Disjointness of NK from LK and PK.**
A protein classified as NK satisfies :math:`\kappa(p) = 0`, which means
:math:`A_0(p, n) = \emptyset` for every namespace :math:`n`. The LK and PK
conditions both require :math:`\kappa(p) = 1`, so no protein appears in both
NK and LK ∪ PK. Formally:

.. math::

   \{p : (p, g) \in \mathrm{NK}\} \;\cap\;
   \{p : (p, g) \in \mathrm{LK} \cup \mathrm{PK}\} \;=\; \emptyset.

**LK / PK mutual exclusion per namespace.**
For a fixed namespace :math:`n`, the conditions :math:`A_0(p, n) = \emptyset`
and :math:`A_0(p, n) \neq \emptyset` are mutually exclusive. Therefore no
``(protein, namespace)`` pair can be simultaneously LK and PK.

**LK and PK are *not* mutually exclusive across namespaces.**
A protein with :math:`A_0(p, \mathrm{F}) \neq \emptyset` and
:math:`A_0(p, \mathrm{P}) = \emptyset` can gain new annotations in *both*
namespaces at :math:`t_1`; it then contributes PK pairs in :math:`\mathrm{F}`
and LK pairs in :math:`\mathrm{P}` simultaneously. This is not a bug of the
protocol: it reflects the per-``(protein, namespace)`` granularity that
distinguishes CAFA5 from earlier rounds.

**Relation to the implementation.**
The definitions above correspond line-by-line to the classification loop of
:func:`protea.core.evaluation.compute_evaluation_data`:

- :math:`A_i(p, n)` ← ``_load_experimental_annotations_by_ns``;
- :math:`\mathsf{neg}(s_0, s_1)` ← ``_build_negative_keys``;
- :math:`\kappa(p)` ← ``had_anything_old = bool(old_ns_map)``;
- the per-namespace ``delta_ns = new_ns - old_ns`` computes :math:`\Delta(p, n)`;
- the branches ``if not old_ns`` and ``else`` realise the LK / PK separation;
- :math:`\mathrm{PK}_{\text{known}}` is accumulated in the ``pk_known`` dict.

NK / LK / PK classification
-----------------------------

A key feature of CAFA5 is that test proteins are not treated uniformly.
Classification is determined **per (protein, namespace)**, where namespace is
one of Molecular Function (MFO), Biological Process (BPO), or Cellular
Component (CCO).

**NK. No-Knowledge.**
   The protein had **no** experimental annotations in **any** namespace at t0.
   All its new annotations across all namespaces form the NK ground truth.
   Evaluating NK targets tests a method's ability to make predictions from
   sequence alone, without any prior functional signal.

**LK. Limited-Knowledge.**
   The protein had experimental annotations in **some** namespaces at t0, but
   **not** in namespace S. It gained new annotations in S at t1. Those new
   annotations in S are the LK ground truth for that (protein, S) pair.
   Evaluating LK tests transfer across namespaces.

**PK. Partial-Knowledge.**
   The protein already had experimental annotations in namespace S at t0, and
   gained **additional** annotations in S at t1. Only the novel terms are
   ground truth; the old terms are collected in a ``pk_known_terms.tsv`` file
   and passed to ``cafaeval`` with the ``-known`` flag, which excludes them
   from scoring. This prevents credit for simply repeating prior annotations.

.. important::
   A single protein can be **LK in one namespace and PK in another
   simultaneously**. For example, a protein with MFO and BPO annotations at t0
   that gains new CCO and BPO annotations at t1 will be LK for CCO and PK for
   BPO.

Toy example
~~~~~~~~~~~

.. code-block:: text

   Protein P1 at t0:  MFO={GO:0003674}   BPO={}       CCO={}
   Protein P1 at t1:  MFO={GO:0003674}   BPO={GO:0008150}  CCO={GO:0005575}

   had_anything_old = True (had MFO)

   Namespace BPO: old_BPO={}  → LK (empty at t0, gained GO:0008150)
   Namespace CCO: old_CCO={}  → LK (empty at t0, gained GO:0005575)
   Namespace MFO: no new terms → not in test set for this namespace

   Protein P2 at t0:  BPO={GO:0006355}   (all others empty)
   Protein P2 at t1:  BPO={GO:0006355, GO:0045893}

   Namespace BPO: old_BPO={GO:0006355}  delta={GO:0045893}
     → PK ground truth = {GO:0045893}
     → pk_known = {GO:0006355}  (passed as -known)

   Protein P3 at t0:  (no annotations in any namespace)
   Protein P3 at t1:  MFO={GO:0003674}   BPO={GO:0008150}

   had_anything_old = False → NK
   NK ground truth = {GO:0003674, GO:0008150} (all new terms)

Evaluation flow in PROTEA
--------------------------

.. code-block:: text

   1. Load two GOA annotation sets (old = t0, new = t1).
   2. POST /annotations/evaluation-sets/generate
      → queues generate_evaluation_set job
      → computes delta and creates EvaluationSet row with stats
   3. Download delta-proteins.fasta (all NK+LK+PK sequences).
   4. POST /jobs  (compute_embeddings, query_set_id=...)
      → compute ESM-2 embeddings for delta proteins
   5. POST /embeddings/predict  (predict_go_terms, query_set_id=...)
      → run kNN GO transfer; creates a PredictionSet of candidates
   6. POST /jobs  (score_prediction_set, prediction_set_id=..., scoring_config_id=...)
      → scores each candidate once and stores the scores; creates the scored set
   7. POST /annotations/evaluation-sets/{id}/run  (prediction_set_id = the scored set)
      → queues evaluate_prediction_set job
      → runs cafaeval for NK, LK, PK over the window's terms of interest;
        creates EvaluationResult
   8. View results in the Evaluation UI or download artifacts.zip.

The ``cafaeval`` command equivalent, on the files ``artifacts.zip`` holds, with
the pivot's OBO and the IA table the run was given. The zip is built when it is
asked for: the window's inputs come from the one copy every result on the window
shares, and the prediction file is rebuilt from the prediction set through the
writer that staged it, refused when its sha256 is not the one the result
recorded (:doc:`operations`, "What a result stores"):

.. code-block:: bash

   python -m cafaeval go-basic.obo predictions/ gt_NK.tsv -ia ia.tsv \
     -toi terms_of_interest.txt -prop fill -norm cafa -no_orphans -th_step 0.01 -out_dir results/NK
   python -m cafaeval go-basic.obo predictions/ gt_LK.tsv -ia ia.tsv \
     -toi terms_of_interest.txt -prop fill -norm cafa -no_orphans -th_step 0.01 -out_dir results/LK
   python -m cafaeval go-basic.obo predictions/ gt_PK.tsv -ia ia.tsv \
     -toi terms_of_interest.txt -prop fill -norm cafa -no_orphans -th_step 0.01 \
     -known pk_known_terms.tsv -out_dir results/PK

A prediction set may declare the knowledge categories it writes rows for, under
``covered_knowledge_categories`` in its record (``protea.core.declared_coverage``):
co-annotation writes no row for a target without knowledge and declares limited
and partial knowledge, and a set derived from others carries their declaration
on. A setting outside the declaration is not run: the evaluator checks that the
set holds no row on that setting's targets, writes no file for it and records it
under ``knowledge_categories_outside_the_declared_coverage``, which the
comparison, the operating point and the other readers read as outside the
coverage, never as a failure or a missing file. A setting inside the declaration
that scores nothing still fails the job, and a set without the key covers all
three.

Where each target sits: the window's placement
----------------------------------------------

Results are reported per stratum (:mod:`protea.core.strata`), and three of the
axes describe a target's sequence rather than a method: its length, its identity
to the closest protein whose function had been measured when the window opened,
and how much of it that protein's alignment covers. ``place_window_targets``
reads them once per window and stores them (``window_placement`` declares the
placement, ``window_placement_target`` holds one row per target), so two methods
evaluated on one window place every protein in the same band.

- **Length** is the length of the target's sequence in the full photo of the
  opening cut (ADR-D59).
- **Identity** is to the closest OTHER protein of that photo with a truth row
  (the thirteen experimental evidence codes LAFA scores on). An identical
  sequence under another accession places the target at 100, through the
  membership table (ADR-D61, decision 3). Otherwise the best hit of the cut's
  homology table among the truth
  members' sequences decides: highest bit score, then identity, e-value and
  md5. With neither, the target is in the ``none`` band, a population and not
  a missing value.
- The bit score ranks first because it grows with the length of the alignment.
  The highest identity alone would let a short local alignment at 100 % place
  a protein among the near-identical ones.
- Identity is MMseqs2's ``fident`` as it was printed, three decimals, so the
  percentage is rounded to one decimal. Stored as float32, 0.300 reads
  0.30000001, which would otherwise cross the edge of the twilight band.
- **Coverage** is the share of the target the same closest protein's alignment
  covers: MMseqs2's ``qcov``, the target being the query, read from the same
  row as the identity and rounded the same way (0.800 stored as float32 would
  otherwise cross into full length). A twin covers the whole target, 100; with
  no closest protein the target is in the coverage band ``none``, the same
  targets as the homology band ``none``. The bands are ``<=50`` (one region of
  the target), ``50-80`` (partial) and ``>80`` (full length, the overlap MMseqs2
  clusters at by default and UniRef asks of a member). Identity alone does not
  say this: a local alignment of one domain at 45 % and a full-length one at
  45 % fall in the same homology band.
- No threshold is applied, neither by the homology table (ADR-D61, decision 4)
  nor here.

Every reader of the three axes reads the placement: ``stratify_evaluation``, a
paired comparison restricted to a stratum, ``read_operating_point``, and the two
stratum pages. A window with no placement is refused with the operation to run.
Only the three retrieval axes (donor evidence, taxonomy and propagation) read a
method's own neighbours, and only when they are asked for; they describe that
method's retrieval and are crossed with the homology band like any other pair
of axes.

The coverage band is crossed when a run asks for it: ``stratify_evaluation``
and ``read_operating_point`` keep their default crossing (category, aspect,
length and homology), so a reading made before the band existed reads the same
cells. A result is read once per weights, so a reading asked again with a
stratum axis its first reading did not cross is refused rather than returned
without it. The window panel's profiles pool every protein along each placement
axis whatever the run crossed, so the coverage profile is there beside the
homology and length ones, and they pool the window's population: a run that
crosses a retrieval axis leaves the proteins with no aligned donor out of its
cells, and its profiles keep them, so every arm's profiles pool the same
proteins.

What made a partial-knowledge target's gains: the gain origin
-------------------------------------------------------------

The own-graph frame closes each end of a window under its own ontology
(:mod:`protea.core.own_graph_frame`), so an edit to the ontology between the two
ends can make a partial-knowledge gain no new annotation explains: a term the
protein's unchanged annotations reach only through an edge the later ontology
added. The evaluator propagates under the window's pivot, so nothing the protein
already held implies such a gain, and only a method that names the term itself can
hit it. On the toy window 211 -> 227, 547 of the 1,503 partial-knowledge pairs of
target and aspect with information-accretion weight gained only such terms
(molecular function 209 of 479, biological process 248 of 608, cellular component
90 of 416). A partial-knowledge cell that pools them with the rest reads a
retrieval failure where there is a graph edit, so the strata carry a window axis
that separates them, the gain origin (:class:`protea.core.strata.GainOrigin`):

- ``graph_only``: a partial-knowledge target whose every gain in the aspect the
  ontology alone made. A gain is explained when it is an ancestor, under the t1
  ontology, of a direct term the protein holds at t1 and did not hold at t0; the
  rule is the one the window's ``own_graph_pk_proteins_made_by_the_ontology`` count
  reads, written once (``_made_by_the_ontology_alone``).
- ``new_annotation``: a partial-knowledge target with at least one gain in the
  aspect a new direct annotation explains.
- ``not_partial_knowledge``: every no-knowledge and limited-knowledge target. The
  rule is about gains new against known terms, so these are placed in a band of
  their own, never dropped and never folded into the other two.

``place_window_targets`` reads it once per window and keeps it beside the
placement, in ``window_placement_target.graph_only_aspects``: the aspect codes, in
the order P, F, C, in which the target is graph-only, empty when it is graph-only
in none, and ``NULL`` when the window keeps none (its truth is built by another
profile). Each gain's aspect is the pivot's, the cell the evaluator scores it in,
and the frame's inputs are its own: each end's rows of the window's
partial-knowledge targets, named under that end's ontology, with the ``NOT`` rows of
both ends taken out by the window's ``not_codes``. A placement written before the
column is completed when ``place_window_targets`` is asked for its window again:
it writes that one column of the window's rows and nothing else.

Unlike the placement's three axes, the gain origin is read from the window's END,
since it needs the annotations at t1. It is an evaluation stratum, kept out of
``placement_of_window`` (which a method's calibration reads) and read through its
own reader, ``kept_graph_only_aspects``, by ``stratify_evaluation``,
``read_operating_point``, a paired comparison restricted to a stratum and the
strata comparison route. Each reads it only when the axis is asked for, and keeps
its default crossing. A paired comparison reads it per panel, from the panel's
category and aspect, so a restriction to ``graph_only`` leaves the no-knowledge and
limited-knowledge panels empty, and each says so.

Data model
----------

``EvaluationSet``
   Stores the (old\_annotation\_set\_id, new\_annotation\_set\_id) pair and a
   JSONB ``stats`` dict with delta/NK/LK/PK protein and annotation counts.
   Created by ``generate_evaluation_set``.

   Two fields make it a window of a frame (ADR-D60, decision 1):

   - ``window_role``: ADR-D40's ``valid`` and ``test``, and the three roles of a
     frame, ``training`` (its gains may be fitted on), ``validation`` (a method
     instance is selected and read on it, never fitted on it) and
     ``held_out_test`` (the held-out test, on which only the final frozen method
     is evaluated, once, by the author's word).
   - ``truth_rules``: the rules the build applied, as ``profile``,
     ``toi_rule``, ``not_codes`` and ``closure``. They are read from the path
     the build took and the graphs it resolved, never copied from the payload:
     when both corpora and every graph are one snapshot, the same-snapshot path
     reads none of the three payload rules, and the row says so. The closure
     says how the graphs relate to the window's own ends (``per_side``,
     ``t0_graph``, ``t1_graph``), which is the form that compares across cuts.
     Rows built before the column hold NULL and read as legacy.

   A payload can name a rule set instead of spelling the rules out.
   ``truth_rule_set: "t0-graph-frame"`` is the author's choice of 2026-11-15 for
   the four training windows, the rules of the laboratory's headline window
   ``ea0f4334``: ``projected``, ``live_in_both_ends``, ``experimental``, and both
   sides closed under the graph of t0, which is also the pivot. Its earlier name,
   ``october-headline-frame``, stays an alias of it, so the job records that cite
   that name still resolve to the same rules; a window stores its rules and never
   their name. ``truth_rule_set: "own-graph-frame"`` names the own-graph frame,
   which builds a window by LAFA's rules (:doc:`own-graph-frame`). Its earlier
   name, ``lafa-frame``, likewise stays an alias of it: the author renamed it on
   2026-11-30, when he decided that no name carries a competition's name
   (:ref:`no-competition-names`). A build that would apply anything else is
   refused before the delta is computed.
   :func:`protea.core.window_declarations.common_truth_rules` refuses a list of
   windows whose stored rules differ, or cannot be compared at all.

``EvaluationResult``
   Stores per-setting (NK/LK/PK) and per-namespace (MFO/BPO/CCO) metrics:
   Fmax, precision, recall, τ (threshold), and coverage. Created by
   ``evaluate_prediction_set``. Multiple ``EvaluationResult`` rows can exist per
   ``EvaluationSet``, one per (prediction\_set, run).

   Each result carries the leakage role of ADR-D40: ``select`` (it may feed a
   selection), ``test`` (a report-once measurement) or ``probe`` (exploratory).
   A request that names none takes it from the window's role: ``training``,
   ``validation`` and ``valid`` give ``select``; ``test`` and ``held_out_test``
   give ``test``. A result on a ``held_out_test`` window is always ``test``, and
   a request for another role is refused before anything is scored. A ``test``
   result feeds no fit and no selection: ``declare_operating_threshold`` refuses
   it, and so does a ``compare_paired_panels`` whose ladder declaration has an
   adoption role. A comparison that decides nothing reads it, which is how the
   held-out test is reported.

See :doc:`../reference/infrastructure` for the full ORM schema.

Benchmark: PROTEA vs external tools
-------------------------------------

This page is the home of the *protocol*, not of any result. The boards the
platform reported before the literature ladder are part of its history and are
not restated here: the sealed board (:doc:`/results`) was measured on a frame
the current protocol does not use, and the earlier Fmax board on the GOA 220 to
229 window (ESM-C 300M embeddings plus a three-generation LightGBM re-ranker),
together with its external-tool comparison and the quantified data-leakage
analysis, is kept verbatim under a superseded banner in
:doc:`/historical/pre-v227`. Neither is a current result. The literature
ladder's readings follow the protocol of this page, at a threshold declared in
advance, per cell and stratum (:doc:`ADR-D67 </adr/D67-the-literature-ladder>`).

**Why an external-tool comparison needs a temporal caveat.** Any tool scored
against its *current* reference database has access to functional knowledge
published after t0, and that knowledge is part of the ground truth. PROTEA
enforces temporal integrity by design: the reference set is frozen at t0, the
ground truth is the delta gained by t1, and every snapshot is versioned in the
database. Pannzer2, InterProScan, and eggNOG-mapper cannot be pinned to a
historical release (the Pannzer2 web server offers no version selection,
eggNOG publishes no historical orthology snapshots, and InterProScan uses the
latest InterPro release at run time), so their scores are an optimistic upper
bound under data leakage rather than a fair comparison. The exact
``(protein, GO term)`` match rates that quantify that leakage are preserved
with the superseded board in :doc:`/historical/pre-v227`.

Evaluating external tools
~~~~~~~~~~~~~~~~~~~~~~~~~~

External tools can be evaluated against the same ground truth using
``scripts/evaluate_external_tool.py``:

.. code-block:: bash

   poetry run python scripts/evaluate_external_tool.py \
       --evaluation-set-id <uuid> \
       --tool emapper \
       --input /path/to/annotations.emapper.annotations

   poetry run python scripts/evaluate_external_tool.py \
       --evaluation-set-id <uuid> \
       --tool pannzer2 \
       --input /path/to/anno.out

Supported formats: ``emapper``, ``pannzer2``, ``interproscan``, ``blast``.

.. _eval-band-registry:

.. rubric:: Per-band canonical (ontology snapshot, IA) registry

A *band* is a GOA evaluation window (for example ``v226`` or ``v227``). Each
band binds two derived artefacts that are pinned rather than free-floated:

1. An ``OntologySnapshot`` identified by its ``obo_version``. The snapshot
   governs True-Path propagation, the term universe, and orphan handling.
   Every cell in the band scores against the same snapshot.
2. An Information Accretion (IA) artefact. The IA weights each GO term by its
   information content on the t0 corpus of that band. A table this platform
   computed is identified by its content sha256, the
   ``InformationAccretionSet.content_sha256`` its row records
   (``Band.ia_sha256s``): the row id is a uuid4 minted by the database that
   computed it, so the same table rebuilt in another universe keeps its digest
   and gets another id. A table supplied from outside is identified by its
   file name (``Band.ia_tokens``), and a pinned one also by its bytes
   (``protea.core.supplied_ia_tables``).

The registry is ``protea.core.band_registry.BANDS``. Authoritative pairs:

.. list-table::
   :header-rows: 1
   :widths: 10 28 28 20

   * - Band
     - GOA t0
     - Canonical ``obo_version``
     - Canonical IA
   * - v226
     - goa 226 (2025-05-03)
     - ``releases/2025-03-16``
     - ``IA_cafa6.tsv``, supplied by the operator, sha256 ``e5421386...``
   * - v211
     - goa 211 (2022-09-16)
     - ``releases/2022-07-01``
     - the production row ``80bbc9e4``, by set id (legacy)
   * - v227
     - goa 227 (2025-09-04)
     - ``releases/2025-07-22``
     - ``IA.tsv`` / ``IA-swissprot-exp-v227.txt``; the production row
       ``1aaff913``, by set id (legacy)

No computed table is pinned by content yet. The two production tables were
pinned by the set id of their rows before the digest was the identity; those
ids stay in ``Band.legacy_ia_set_ids`` so the evaluations that pinned them keep
resolving, and nothing new is added there. When a run pins its IA by
``information_accretion_set_id``, the guard reads that row's digest and checks
the band by it; the set id still resolves a legacy row.

**The CAFA 6 table is supplied, not shipped.** ``IA_cafa6.tsv``, band ``v226``'s
IA, is the information accretion table of the CAFA 6 challenge. It comes from the
challenge's files on Kaggle, which need a sign-in, and the conditions attached to
those files could not be read without one, so the platform does not redistribute
it: the repository's history keeps the copy it used to ship
(``git show b7b36a14:data/benchmarks/IA_cafa6.tsv``). No public URL serves it.
The operator keeps a copy and sets the ontology snapshot's ``ia_url``, or a run's
``ia_file``, to its local path or ``s3://`` URI. Both readers, the evaluation and
the prediction feature, check the copy against the sha256 pinned in
``protea.core.supplied_ia_tables``, 40122 lines hashing to
``e5421386844b537dc400840d467ada7ec21215d79cc2c9d47af67d83ed15535d``, and
refuse any other bytes under that name. The resolved event reports the sha256
it checked.

Adding a new band requires one new ``Band`` row in ``BANDS``. No
``obo_version`` and no IA identity may be shared by two bands; the CI guard
(``scripts/check_band_registry.py``, wired into ``lint.yml``) enforces this.
No band may open after the mark (227): a ``Band`` named for a later release
cannot be built.

**Why a snapshot/IA mismatch inflates a phantom gap.** If a cell declared for
one band is scored with the snapshot or IA of another band, the comparison
measures artefact drift rather than prediction quality. A cross-band snapshot
changes the propagation closure and the term universe; a cross-band IA
reweights ``f_micro_w`` against a foreign corpus. The ``v226`` ``IA_cafa6.tsv``
and the ``v227`` ``IA.tsv`` disagree by up to 14.6 on shared terms. The
registry fix binds both artefacts to the band and rejects any mix.

**Dispatching a banded evaluation.** Pass the band name in the
``evaluate_prediction_set`` payload and supply the canonical IA for that band:

.. code-block:: json

   {
     "evaluation_set_id": "<eval set>",
     "prediction_set_id": "<pred set>",
     "band": "v227",
     "ia_file": "/path/to/lafa_t0_Sep_2025/IA.tsv"
   }

The operation resolves the pivot snapshot from the ``EvaluationSet``, verifies
its ``obo_version`` is canonical for the declared band, verifies the IA token,
emits ``evaluate_prediction_set.band_verified``, and only then calls ``cafaeval``.
A cross-band cell raises ``BandMismatchError`` and the job fails immediately.

.. _eval-lafa-parity:

.. rubric:: LAFA evaluation parity

PROTEA's ``evaluate_prediction_set`` operation uses the same ``cafaeval`` fork
binary as LAFA (CAFA_forever). When the same prediction is scored on both
sides, the headline metric must agree within LAFA's 3-decimal rounding
(epsilon about 5e-4). This section documents the alignment.

**Headline metric.** Both pipelines report ``f_micro_w``: the IA-weighted
micro-averaged F-measure, taken per namespace (BPO / CCO / MFO) at the
threshold that maximises it. LAFA reads it from column 31 of
``evaluation_best_f_micro_w.tsv``; PROTEA reads it from
``dfs_best["f_micro_w"]`` in ``parse_results``.

**cafaeval flag alignment.** The table below lists every flag where LAFA and
PROTEA were previously misaligned and the current state after the fix
(PRs #599, #601):

.. list-table::
   :header-rows: 1
   :widths: 20 15 20 30

   * - Flag
     - LAFA
     - PROTEA (after fix)
     - Impact
   * - ``th_step``
     - ``0.01`` (default)
     - ``0.01`` (was ``0.001``)
     - Dominant gap: finer grid inflated ``f_micro_w`` by up to +0.0144
   * - ``max_terms``
     - unlimited (default)
     - ``None`` (was ``500``)
     - Inert for KNN-style predictions; removed for mechanical identity
   * - ``ia``
     - t0 ``IA.tsv``
     - payload ``ia_file``
     - Must point at the same IA artefact as LAFA used for the band
   * - ``toi``
     - ``groundtruth_terms_of_interest.txt``
     - the window's terms, by its gain rule (a request has not named them since 2026-11-20)
     - The own-graph frame derives LAFA's own terms (:doc:`own-graph-frame`); the residual up to 0.004 on MFO was the pivot's terms
   * - ``prop``
     - ``fill``
     - ``fill``
     - Already matched
   * - ``norm``
     - ``cafa``
     - ``cafa``
     - Already matched
   * - ``no_orphans``
     - on
     - on
     - Already matched

**How to run a LAFA-comparable evaluation.** In the ``evaluate_prediction_set``
payload, leave ``th_step`` and ``max_terms`` at their defaults (``0.01`` and
``None``) and name the IA table the own-graph frame scores with, LAFA's. The
terms of interest and the population are the window's: a window of the
own-graph frame derives LAFA's own terms (:doc:`own-graph-frame`), and every
evaluation scores all the window's targets, an unpredicted one as a failure,
with coverage beside the number.

**Persisted metrics.** ``evaluate_prediction_set`` persists, per aspect, the
IA-weighted ``f_micro_w`` (headline), ``fmax_w``, ``f_micro``, and the
weighted micro ``precision_w`` / ``recall_w`` / ``coverage_w_at_tau``. The
last is the coverage at the threshold ``f_micro_w`` was reported at, cafaeval's
``cov_w`` and the coverage LAFA prints beside it. ``coverage_w`` is the largest
coverage over every threshold, cafaeval's ``cov_max``, as ``coverage`` is for
the unweighted ``coverage_at_tau``; results made before 2026-11-21 carry only
``coverage_w``. Each cell also records its size in each variant, ``n_targets``
and ``n_targets_w``: the proteins with ground truth among its terms of
interest, and those with positive weighted ground truth. They are the
denominators of the cell and of its coverage, counted from the rows of the
per-protein grid, so the record and the file agree. ``n_proteins`` is
cafaeval's ``n``, the proteins with a prediction at the reported threshold, and
it moves with the threshold. The ``_w``
keys appear only when a real IA file was supplied; under the uniform IC=1
fallback they are omitted. The ``/v1/benchmark/matrix`` endpoint ranks every
cell by ``f_micro_w`` (falling back to ``fmax`` for legacy IC=1 rows, flagged
via ``primary_metric``) and exposes a ``per_task`` mean and 95% CI.

**Where each figure was read on the threshold grid.** cafaeval reports each F at
the threshold where its curve peaks, on a grid of step ``th_step``. Each cell
records, per F variant, that threshold and whether it is an edge:
``maxima.f_micro_w.tau`` is the threshold of the headline, and
``maxima.f_micro_w.edge`` is ``"top"`` when the curve peaks at the highest
threshold that kept a prediction, ``"bottom"`` at the lowest, and null for an
interior maximum. A figure at an edge is not a maximum and no verdict is read
from it (ADR-D55, section 6); the window page marks it beside the figure and
says so in its tooltip. The cell's own ``tau`` is the threshold of the
unweighted ``fmax``, not of the headline: on 211 -> 227, LK's cellular component
reads 0.97 there and 0.99 for ``f_micro_w``. How the scores were read before
the grid (``results.reading``): ``score_reading``, ``raw`` (LAFA's reading) or
``percentile_rank`` (ADR-D55's comparison reading), and the grid's ``th_step``.
Two results of one scored set can differ in these alone, and the window page
names each result's reading; a result written before 2026-11-21 takes it from
the payload of the job that evaluated it.

**The files behind each figure.** A result records every file the run wrote:
``results.artifacts.keys`` lists their keys in the artifact store, and since
2026-11-21 ``results.artifacts.sha256`` holds the digest of each file as it was
uploaded. A cell's ``f_micro_w`` and ``cov_w`` are read from its category's
``evaluation_best_f_micro_w.tsv``, and its size from the category's
``per_protein_grid.parquet``. ``GET
/annotations/evaluation-sets/{id}/results/{rid}/artifacts/{path}`` serves one
recorded file by itself, with the recorded digest in the ``X-Recorded-SHA256``
header, so whoever downloads it can check that the bytes are the ones the
figures were read from. The window page names the file and the digest behind
each cell. Results made before 2026-11-21 record the keys only.

**Paired comparisons on the window page.** ``compare_paired_panels`` writes no
row of its own; its job is its record. ``GET
/annotations/evaluation-sets/{id}/paired-comparisons`` reads, from those jobs,
the latest whole-panel comparison of each pair of the window's results: the
method axis it declared, its operating point and resampling, and per panel the
difference of ``f_micro_w`` (the arm under test minus the baseline), its
interval and the interval's method, the verdict and the number of paired
proteins. The window page shows them against a baseline the reader picks, and
marks a cell where either side's headline peaks at an edge of the threshold
grid. Each result in the list also names its arm: the model of its set, the
scoring it read and its method.

**Obsolete metrics.** Unweighted ``fmax`` / ``f_micro`` (equal weight on all
GO terms) are superseded by IA-weighted ``f_micro_w``; they are kept for
history but are not LAFA-comparable. Numbers from the v226 evaluation window
are also kept for history but should not be compared head-to-head with LAFA
v227 results (different band, different ground truth shape).

Reading a result at a declared threshold
----------------------------------------

The oracle ``Fmax`` of a cell is the maximum over the threshold grid, chosen with the
truth it is scored on. A reading of the literature ladder is instead read at a threshold
each cell declared before the read, on the scale its reading lives on, and every
comparison between two arms reads both at their declared thresholds.

**One path to the grid.** A stored set and the out-of-fold scores of a fit reach the
per-protein threshold grid by the same code
(:mod:`protea.core.operating_point.grid`): ``evaluate_setting`` calls cafaeval with
LAFA's options and the per-protein sink (``evaluate_prediction_set`` scores through it), and
``evaluate_to_grid`` renders in-memory scores as the evaluator renders a stored set
(``'%.4f'``, ordered by protein and term) and evaluates them. A fixture holds the two
byte-identical. A result also records S's minimum in both weightings with its threshold
(``smin``, ``tau_smin``, ``smin_w``, ``tau_smin_w``), read from cafaeval's curve.

**Hierarchy restoration.** Before a calibrated reading or a fitted set is rendered and
evaluated, every ancestor of a predicted term takes the maximum of its own score and the
term's (:mod:`protea.core.operating_point.hierarchy`), with the ancestors cafaeval-protea's
own parser reads from the window's OBO. The evaluator's ``fill`` and a ``max``
propagation then read the same set, and give byte-identical per-protein grids. A raw
literal set is not restored: LAFA scores it under ``fill``.

**The t0 category.** The evaluator's category of a (protein, aspect) depends on t1. A
method that keys anything by category uses the t0 category instead
(:mod:`protea.core.t0_category`): partial knowledge when the protein's closed t0
experimental state holds a term in the aspect, limited when it holds one elsewhere only,
none otherwise, read from the window's t0 side alone. ``read_operating_point`` records how
often the two disagree on the window's benchmark pairs.

**Declared thresholds and readings.** ``declare_operating_threshold`` pools one arm's
raw fitting-window grids into a threshold per cell (a transport diagnostic on raw
scores); ``read_operating_point`` reads a result at the thresholds a weights row declares
and writes one ``evaluation_operating_point`` row, per cell and per stratum.

**A flat grid.** An arm whose every predicted term scores at or above the grid's top
threshold (the own annotations score every term 1) holds the same masses at every
threshold of its per-protein grid: one operating point. Those are the bytes of a
single-threshold table broadcast across the grid, which the grid loader refuses on its
content, so ``declare_operating_threshold`` declares no threshold for such an arm and
``read_operating_point`` reads none. ``compare_paired_panels`` reads it when it re-selects
the threshold: every resample's maximum ties at every threshold and the evaluator's tie
rule takes the lowest, so the selection is replayed rather than skipped. The side is read
only where its evaluation published, for every requested panel it predicts anything on,
the cell of the comparison's estimator (``f_micro_w``, or ``f_micro`` when unweighted),
which the parity control checks the grid against, and where that cell records the same
tie: its ``tau`` is the grid's lowest threshold (cafaeval breaks a full tie by taking the
lowest), so is the estimator's own peak in ``maxima`` where the cell carries it, and where
it records both, ``coverage_w`` equals ``coverage_w_at_tau``. Parity
alone would let through a slice taken beside the optimum, since it accepts anything
within half a unit of the cell's fourth decimal. A flat side is recorded per setting in
the result's ``systems.<side>.flat_grid`` and in the ``compare_paired_panels.grid``
event, at warning level. At a fixed operating point a flat side is refused: the published
cell is the panel's maximum, which a flat grid holds at every threshold, so nothing could
check that the number read belongs to the declared threshold.

**Simultaneous intervals.** ``compare_paired_panels`` takes ``declared_threshold_id`` and
``baseline_declared_threshold_id``, which read each arm at its own declared threshold in
each panel, and ``interval_family``. Under ``simultaneous`` the comparison asks for the
nine panels (a subset is refused: a family of chosen panels needs less widening than the
nine, so its intervals would not hold together with the ones left out), the panels share
one stream of protein multiplicities over the union of their paired proteins, and each panel's
interval is a balanced percentile interval (Beran 1988): its bounds are the order
statistics of ranks ``ceil(g/2 B)`` and ``ceil((1 - g/2) B)`` of its ``B`` replicate
differences, with one level ``g`` for every panel, the largest between ``alpha / k`` and
``alpha`` at which the share of replicates with every panel inside its interval reaches
the confidence. The result records ``g`` (``simultaneous_level``), the joint coverage
reached, and each bound's Monte Carlo error, half the distance between the order
statistics one binomial deviation of the rank either side; the caller doubles ``B``
until every error is small enough. The detectable effect and the verdict are read from
the simultaneous bounds, and ``bca`` is refused with the family. Without these fields a
comparison is what it was.

**Declaring the rung.** A reading (``read_operating_point``) and a comparison
(``compare_paired_panels``) may carry a ``ladder_declaration``
(:mod:`protea.core.ladder_declaration`): the rung of the literature ladder it belongs to, a
reading's variant or a comparison's role, the label that tells it from its siblings, the
stack version where the rung reads one, and for a choice's confirmation the job of its
pick. It is written before the read and recorded with the job, its payload and its
result, so the record of each rung can be found later; the paired comparisons route
returns it. The rungs, roles, variants and labels are constants in code; a test pins the
rungs to a committed fixture of the semantic model's release v0.2.0, and nothing reads the
model at run time. Unset, a job is what it was.

Calibration, the identity gate and choices among candidates
-----------------------------------------------------------

Every reading of an arm and every fitted level of the literature ladder is fitted on the
benchmark pairs of the fitting windows (role ``training``) only, out of fold, and nothing
is fitted on the selection window's labels, not even cross-fitted. Each fitting window's
grid is weighted by its own information-accretion set, computed on its graph from a
corpus dated at or before its start; every row an input read is dated by its window's
start, and a source's sets at the fitting windows are one arm.

**One fold assignment.** The folds are drawn by protein group (accessions linked by a
shared sequence at any cut of the instance, :mod:`protea.core.calibration.folds`) with a
recorded seed (``ladder-folds-1`` for instance 211), drawn by every fit and checked
against the one the store keeps for the instance, and every fit records the
assignment's digest and refuses an input fitted under another.

**Nested selection.** Every choice a fit makes from labels is nested in the folds
(:mod:`protea.core.calibration.nested`): the model that scores a fold never chose
anything with that fold's labels, and a fold model that would be trained on no row is
refused.

**Feature coverage parity.** Before a fit reads an input, the input covers the read window as
it covers the fitting windows (:mod:`protea.core.input_coverage`; ADR-D69, decision 5, in
draft). An input's table holds, per window and per stratum (the t0 category by aspect, read
from each window's t0 side alone), the share of its units holding each field, each
category's share among them and each numeric field's values. The read window is checked
against the fitting windows field by field and stratum by stratum. A share outside the
fitting range by more than its binomial bound, below (partial coverage) or above (an input
only the read window holds), is a flag; so is a numeric distribution whose
Kolmogorov-Smirnov distance to the pooled fitting windows exceeds the largest distance of
one fitting window to the others by more than the two-sample bound. The level is 5 % split
by Bonferroni over the checks the table defines, and no other tolerance exists. Every flag
carries its reason; fitting windows that differ among themselves are reported as unstable,
a diagnostic that flags nothing. The GAF qualifier's relation, copy-token ages and any
history input cannot exist alike at every window, so they are excluded on parity grounds:
tabled, never checked, and read by no fit. An exclusion silences the checks and nothing else,
so it is a declaration the fit must honour: the reranker reads the qualifier as one of its
categorical features, and a fit that declares the qualifier excluded leaves that feature
out. A flag pauses the ladder before the fit until a fix in the writer, a declared change of
the input or the author's acceptance, recorded in the stage record, resolves it. The seal
declares two execution keys for an apply: ``meta["input_coverage"]``, its window's t0-keyed
table and the inputs flagged on it, and ``meta["input_artifacts"]``, the other files it
read. No apply writes them yet.

**Regime calibration (rungs 5 and 7).** ``fit_regime_calibration`` fits, per source, an
isotonic map per calibration stratum (the t0 category by aspect, never the evaluator's
category; the sub-source; its channel; the best donor's admission route; its identity
band), with adjacent bands, then routes, then channels merged where a pooled map is no
worse out of fold. A stratum without a positive or a negative row in some outer fold's
training folds, each taken whole, is then coarsened inside its sub-source's cell: its
nearest band in its channel and route, else its channel with the routes pooled, else its
whole cell (levels ``forced_band``, ``forced_route``, ``forced_channel``, logged apart
from the Brier merges). Only a cell degenerate as one stratum takes the category step,
joining the same sub-source's cell in another category along the author's rule (no
knowledge toward limited; limited toward no knowledge, then partial; partial toward
limited), and it is refused only when no such cell exists in any direction. The out-of-fold calibrated scores are restored,
rendered and evaluated by the evaluator's own code, and pooled into each source's
declared threshold per cell; they are kept as the out-of-fold artifact the levels above
read. A reading of one arm (rung 5) is the same fit with one source and the cell as its
only key. ``apply_regime_calibration`` applies the full maps to a window's declared
targets, reading its t0 side only, to a set of the arm the source was fitted on; on one
of the fit's own fitting windows only as a declared check against the fit. Like the fit,
it restores each input under the window's ancestry before the map, and again after it.
Its set's ``written_counts`` record both: ``rows_read``, the input's stored rows;
``restoration_before_the_map``, in the keys a fit records per window (``rows_in``,
``rows_out``, ``raised``, ``added``); and ``restoration``, what the one after the map
moved. A raw set that stores parents below their children, or direct terms only, is
read restored, so its reading as stored understates what the calibration maps. One calibration is one
method, whatever its name: the method's code is its weights kind with its content
digest, and its weights are registered once per content. A fit may declare
``keep_raw_order_within_blocks`` (off by default): its merges and maps are the plain
fit's, each map also records its blocks' ends, and every read of the maps, out of fold
and on an apply, keeps the source's order within a merged block, each score moved inside
a band centred on its block's level by its place between the block's start and end
(:mod:`protea.core.calibration.isotonic`). The recipe records the key only when it is on,
and a comparison through the reading between a fit with it and one without declares the
reading.

**The identity gate (rung 8).** ``fit_calibrated_maximum`` combines the sub-sources'
calibrated probabilities (their out-of-fold artifacts) by the recipe's maximum, or by one
of three literature comparators (InterLabelGO+'s identity-weighted mix, Schutze et al.'s
cascade, DeepGOPlus's convex mix per aspect), recalibrates the result per cell out of
fold and declares its threshold; ``apply_calibrated_maximum`` applies it. The same fit
holds the two comparators of rung 11a, GOLabeler's ensembles over every sub-source: the
weighted vote ``sum_k x_k S_k / sum_k x_k`` with ``x_k`` the sub-source's average
precision on the training folds' rows of the row's aspect
(``weighted_vote_by_out_of_fold_average_precision``), and the consensus
``1 - prod_k (1 - S_k)`` (``consensus``).

The recipe takes the maximum because homology and embeddings both encode sequence
similarity, so reading them as independent evidence would be over-confident. That reason
has been measured and it holds for the case it names, not as a general rule. The consensus
is the noisy-OR of the same probabilities and is at or above the maximum on every row, so
it only adds mass, which the pooled estimator prices at half the cell's own F. Against the
champion plus a supervised head the added mass clears that bar at all three fitting
windows (+0.0029, +0.0058 and +0.0052 as the flat mean of the nine cells, each interval
excluding zero at 2,000 paired bootstrap replicates over the targets); against the champion
plus the alignment arm it is a coin (-0.0001, +0.0010, +0.0034), which is the arm that
reads the same sequence similarity the champion already reads.

The platform has since run the pair over the recipe's whole stack, which is the reading to
prefer: one fit of 25 calibrated sub-sources under each rule, from the same out-of-fold
artifacts, the same fold assignment and the same three fitting windows. The consensus reads
0.3958 against the maximum's 0.3819, +0.0140 and positive in 8 of 9 cells, at +0.0132 with
a 95 % interval of [+0.0064, +0.0202] over 2,000 paired replicates. Which aspect the gain
lands in does not carry between the two readings and is a property of the sub-sources
combined, not of the rule: over the whole stack it is LK/CCO and LK/MFO whose intervals
exclude zero, over the two-arm pair the biological-process cells, and PK/MFO is weakest in
both. ``weighted_vote_by_out_of_fold_average_precision`` is above both on that stack at
0.3998, and it fits a weight per sub-source and aspect where the consensus fits nothing.

So the rule to reach for is the maximum where the sub-sources read the same evidence and
the consensus where one of them carries evidence of its own and states it as a calibrated
probability; :mod:`protea.core.calibration.maximum` records the readings.

**The trees over the sources (rung 11a).** A stack of sub-sources is declared as rung 8
declares it, each feeding one of the contract's sources (protea-contracts 2.0.0), and the
trees rerank the stack's candidates from what every sub-source stored about them: the 57
columns of nine source families (:mod:`protea.core.reranker_sources`), computed by one
function (``candidate_features``) from each sub-source's calibrated probability, its raw
score, the homology vote's best voter, the donors' admission route and identity band, the
protein's placement band and the term's information accretion.
``export_reranker_dataset_from_sources`` writes them for the candidates of the fitting
windows (rung 8's rows inside the benchmark pairs, each sub-source's probability out of
fold), with labels, folds and a group per window, protein and aspect, one parquet file per
window; ``fit_reranker_over_sources`` fits LightGBM on that export, one objective a fit
(``binary``, or ``lambdarank`` with one minus the NDCG at 30 as its inner loss), its
leaves, minimum leaf and rounds nested in the shared folds, maps its out-of-fold scores per
cell by isotonic maps fitted out of fold and declares a threshold per cell. A fit too large
for the platform's node is made by a cluster stage on a copy of the export, with the same
code, and read back instead of fitted, held to the export
(:doc:`/runbooks/trees-over-the-sources-on-a-cluster`): its document is the one a fit made
on the platform registers, with ``cluster_fit`` naming the run, which is not part of the
fit's identity.
``pick_on_fitting_windows`` picks the objective on the two fits' images.
``apply_reranker_over_sources`` reads the stack's calibrated sets on a window's declared
targets, in every aspect, and the raw set each one calibrated, computes the same columns
with the same function and no truth, and scores them with the full model and its cell
maps; it records each column's share of rows with a value, which the fit records per
fitting window.

**The stratum mixture (routing by stratum).** ``fit_stratum_mixture`` mixes its members'
out-of-fold scores (their out-of-fold artifacts, 0 where a member wrote no row; a member
is a regime calibration, the calibrated maximum, the own-annotation ranker or the trees
over the sources, fitted on the mixture's fitting windows under its folds; all but the
ranker hold probabilities, and the recipe gives a member without a calibration of its own
a regime calibration before the fit) by weights on the simplex per stratum at t0: every row, then the t0 category and aspect, then
the identity band of the closest truth member, then the length band, both read from the
window's placement (:mod:`protea.core.stratum_mixture`). The weights minimise the
information-accretion weighted cross-entropy of the mixed score, each stratum's pulled
toward its parent's with a strength chosen in inner folds and kept only when it lowers the
inner-fold loss against its parent's, nested in the shared folds; the mixed score is
restored and its threshold declared per cell. The table (each stratum's weights, rows,
mass and gain) is in the weights document with its sha256, and as parquet beside it.
``apply_stratum_mixture`` applies it to a window's declared targets and explains every row
it writes: the protein's stratum, the level and weights that mixed it and its top
contributing member. The one-member-per-stratum selector is the same fit with one-hot
weights, applied only as a check on its own fitting windows. Which members a mixture takes
is a choice (``mixture_members``), picked by ``pick_on_fitting_windows`` among mixtures
that differ in their members alone, each read on its own fitting-window image: the cells
of its declared block.

**How a fit holds its rows.** A fit's rows are columns: each row is a protein code and a
term code (one vocabulary of each per fit), its score in float64 (the precision the maps'
block starts are written in), its fitting flag and label as booleans and the index of its
stratum key, numbered in order of first appearance as a list of keys would number them;
no row is a Python object. A source is read window by window, in batches of whole targets
(a raw set, about half a million rows a batch) or of whole proteins (a lower level's
out-of-fold artifact, read one source and window at a time from its checked bytes), and
each batch is restored, kept on the window's benchmark pairs and keyed before the next is
read; a homology source's routes and bands are read batch by batch. The fit itself needs
every window's rows at once, because the folds are drawn by protein over the windows and a
map pools every fold's rows; everything after it is done one window at a time. Once a
source is fitted its frame releases the fitting flags and the labels, which only the fit,
its records and the coverage record read; rung 8 reads its records right after its fit
and drops the combination's input, the labels, the folds and the fitting flags. Each
window's rows are then scored out of fold, restored and written as codes to the fit's
working folder (16 bytes a row); the rows are dropped, and each window is evaluated from
its files batch by batch (the evaluator's prediction file written batch by batch, and
removed once read); the out-of-fold artifact is written in its order, row group by row
group, reading the windows' files one at a time. The working folder is the node's scratch
folder (``operation.method_scratch_dir``), which a node whose temporary folder is a tmpfs
sets to a folder on disk: a file on a tmpfs is memory.
An isotonic map pools the ties of 0 and 1 labels by counting, on one sorted copy of the
scores (the label sums are the positive rows' counts, exact in float64), so the largest
map, the source's on every training row, needs two arrays as long as its rows, not six;
-0.0 and 0.0 pool as one score, written 0.0 (the row-object code wrote whichever its sort
met first, the same number). None of this changes a number: the documents and artifacts
are byte-identical to those of the row-object code (``tests/test_calibration_operations.py``,
a fit read in batches of a few rows is the fit read whole; and
``tests/test_calibration_columns_match_the_row_code.py``, each columnar piece beside the
row code it replaces on random inputs). On a fit shaped like stage S6's term-frequency reading
(9,283,424 stored rows) the peak resident memory was 1.61 GB with the rows as columns,
116 bytes per stored row above the process's baseline, where the row-object code needed
7.03 GB. Keeping the finished windows in files on disk and dropping what only the fit reads
lowers the peak of the memory the kernel cannot drop (anonymous and tmpfs pages) on that
fit from about 120 to about 89 bytes per stored row above the baseline, and on two sources
(18,566,356 rows) from about 69 to about 56; rung 8's peak is inside its fit, which they do
not reach.

**A calibration fit on a cluster.** A regime calibration, a calibrated maximum or a stratum
mixture too large for the platform's node is fitted by a cluster stage
(:doc:`/runbooks/calibration-fits-on-a-cluster`). With ``export_inputs`` the fit writes the
rows it would fit on to the store and fits nothing (:mod:`protea.core.calibration_files`):
per source, or per fitting window, the scores, keys, labels, fitting flags and folds, no
accession and no term, and only the fitting windows' truth (a window that ends after cut 211
is refused before any of its truth is read). The stage fits a copy with the platform's own
core and writes the fit with a record; the same operation, given the fit's folder and its
record's sha256, reads it back instead of fitting, holds it to the export it would write
now (the rows written again must hash as the export's, the models must have trained on the
rows the folds give and reproduce the stored scores of a sample in each window, and the
model the weights serve must be the one fitted on those rows), to the code of its own
checkout (every ``protea/`` file the stage loaded, which the record names with its sha256)
and to its 211 bound, and computes everything after it as for a fit made on the platform. Its document is that fit's, with
``cluster_fit`` naming the run, which is not part of the fit's identity; held to a fit made
on the platform (``reproduces_weights_id``), it is refused unless it is that fit to the
byte. The sums the fits take over long arrays are pairwise, never a BLAS dot product, whose
result depends on the machine's kernel and threads.

**Thresholds are a set's own.** A set is read at a declared threshold (a reading, a
comparison at a fixed point, the coverage guarantee) only when the threshold is its own:
the calibration it was applied from (its method pins the weights as the weights it
applied, and a regime calibration's block is read at the source the set applied, never
for a raw set), or the transport threshold of its own arm; and only on a window that
starts at or after the labels the threshold was declared on end
(:mod:`protea.core.operating_point.declared_for`).

**The coverage guarantee.** ``apply_coverage_guarantee`` is the recipe's last step: each
target's best term not known at t0, read as the evaluator reads it (written with four
decimals), is raised to the smallest four-decimal value the evaluator counts at its
cell's declared threshold (or the reserve's best term is forced). It completes only a set
applied from the weights of a fit that can be the final arm (the calibrated maximum, the
trees over the sources or the stratum mixture), at the thresholds that fit declared, the
ones the completed set is read at; no apply reads a set it wrote, and every adoption
comparison reads arms without it, at any depth of their inputs; its cost is read by its
own comparison (role ``coverage_guarantee_cost``) of the delivered set against the set it
completed. The two differ in their method and inputs (``method_id``,
``input_identities``) and, for a set of the trees, in ``information_accretion_set``, the
table the trees weighted their columns by, which the delivered set holds only inside its
input's identity. The delivered set writes no explanations; a mixture's stay with the set
it completed.

**Choices among candidates.** ``pick_on_fitting_windows`` picks among a choice's declared
candidates on their fitting-window images (:mod:`protea.core.operating_point.choice`); the
pick is confirmed once on the selection window by a comparison whose ladder declaration has
the role ``choice_confirmation`` and names the pick's job, which ``compare_paired_panels``
holds to the picked candidate's set and the reference's at their declared thresholds, on
the selection window, with simultaneous intervals. The selection window is read once per
choice. Which comparisons count as a read of the selection window: every other
``compare_paired_panels`` job that is queued, running or done (QUEUED, RUNNING,
SUCCEEDED) whose ladder declaration has an adoption role (``against_reference``,
``choice_confirmation``, ``sub_source_calibration``, ``comparator``,
``against_previous_stack_version``). A confirmation is refused when one of them read the
same pair either way round (the same two declared-threshold weights or the same two
evaluation results), when another confirmation confirms the same choice on the same
selection window, or when another confirmation names a pick of the same declaration
(its ``choice_digest``, over the canonical declaration: the reference first, the other
candidates sorted, the declared order kept). Once a pair is confirmed, every later
comparison of an adoption role of it, either way round, is refused. The
calibration identity of a regime calibration of several sources is one choice, picked on
the image of rung 8's calibrated maximum fitted under each identity. The regime
calibration declares two more choices: ``co_annotation_reading``, the reading of
co-annotation from known GO terms (its join and its shrinkage,
``run_co_annotation``), picked among the calibrations of each reading's sets; and
``order_within_blocks``, a calibration whose maps keep the raw order within their
blocks (``keep_raw_order_within_blocks``) against the plain one. Both take the pick's
general path, which checks that the candidates were fitted on the same windows, folds,
grid and accretion sets, and not, as the identity's path does, that they differ in the
choice alone. The stratum mixture declares one choice, ``mixture_members``: which members
a mixture takes. Every candidate is a stratum mixture with weights on the simplex, read on
its own fitting-window image, which its fit records as every other candidate's fit does;
the candidates differ in their members alone (the rest of their recipes, the combination
rule and its version, the objective, the weighting, the levels of the strata, the folds
and the fitting windows, is the same in each, and a key that differs is named), no two
take the same members, and the result records each candidate's members (``members``).
Weights of another kind, the one-member-per-stratum selector (a diagnostic never applied to
the selection window) and a stratum mixture under any other choice are refused. Its
confirmation declares rung ``stratum_mixture``, which reads no stack version.

**The gate through a reading.** ``compare_paired_panels`` takes ``method_gate``:
``direct`` holds the two sets to the declared axis; ``through_reading`` holds two readings
to the same recipe (unless the axis names ``reading``), each to weights fitted on its
input's own arm, and to the same fields but their method and their inputs, and then
applies the axis to the two inputs it read. The leakage
guard follows every set's ``input_sets``, so an input fitted too late cannot pass through
a reading.

Checked against a second implementation
---------------------------------------

The evaluator is checked against the lab's: ``sfjepa.eval.cafa.evaluate_cell``
in the thesis' lab repository, a separate call of ``cafaeval-protea`` with
LAFA's flags, written for the lab's own campaigns. When the check below was
made, both pinned ``cafaeval-protea`` 203af0a, the commit that names each NK and
LK per-protein row by the truth protein it came from. The platform's pin has
since moved to ``8eaff9bf`` (cafaeval-protea #29: the ontology parsed once and
each prediction file read once).

The check reads one evaluation result back through the API: the files the run
stored (``artifacts.zip``), the information accretion table it was given, and
the ontologies of the window's pivot and two ends. It evaluates every cell with
the lab's evaluator on those files, and compares, protein by protein:

- the IA-weighted true-positive and predicted mass at every threshold, and the
  truth mass. The platform stores the per-threshold grid in float32 and the
  scalars in float64 (the contract in
  ``protea/core/operations/_paired_panels_artifact.py``), so the grid is
  compared with the lab's float64 masses cast to float32. That is equality
  when both computed the same values;
- each protein's masses at the cell's chosen threshold, in float64;
- the published ``f_micro_w``, which the platform stores to four decimals.

It also asks, input by input, whether a reader outside could rerun every cell
from the public API alone. On the development store, for the ESM-2 650M
nearest-neighbour set at cut 211 scored with ``embedding_only``, on the window
211 -> 227 of the own-graph frame:

.. literalinclude:: ../_data/lab-evaluator-parity-211-227.json
   :language: json

Every cell agrees, protein by protein. The record names the three-column export
by the route it had then, ``predictions-cafa.tsv``, which still answers beside
its current name, ``predictions-three-columns.tsv``.

Two cells, PK's biological process and cellular component, are compared at
the chosen threshold only. When the record was made, the platform did not store
their grid, because its weighted and unweighted branches score different
proteins: 38 and 4 PK proteins whose remaining truth carries no information
accretion. The grid held one row per protein for both variants, so it refused
those namespaces and recorded the refusal (``per_protein_grid_namespace_dropped``,
``variant_populations_differ``). Since 2026-11-21 each variant has its own
population in the grid. The rows are the unweighted population, a protein
outside the weighted one carries zeros in its weighted columns, and every
reader of the weighted variant keeps the rows with positive weighted ground
truth, so evaluations made since then store both cells.

Every input has a door:

- The three-column export restricted to the window, and the three ground-truth
  downloads, are byte-identical to the files the run read.
- The known-terms download is a superset of the PK cell's known terms. Its
  extra rows lie in aspects where the protein has no PK truth, and it gives
  the same PK numbers.
- The terms of interest are the window's rule applied to the two ends'
  ontologies.

The record names the platform's revision, the lab's, and the
``cafaeval-protea`` commit on both sides. The check is repeated whenever the
evaluator or that commit changes.

Implementation reference
-------------------------

- Core logic: :mod:`protea.core.evaluation` (``EvaluationData``,
  ``compute_evaluation_data``)
- Band registry: ``protea/core/band_registry.py`` (``BANDS``,
  ``assert_band_consistency``); CI guard ``scripts/check_band_registry.py``
- Operations: :mod:`protea.core.operations.generate_evaluation_set`,
  :mod:`protea.core.operations.evaluate_prediction_set`
- API router: ``protea/api/routers/annotations.py`` (download endpoints,
  generate and run routes)

.. seealso::

   - :doc:`/results`: the sealed board, which an earlier form of this
     protocol produced on a frame the current protocol does not use; it is
     part of the platform's history.
   - :doc:`/historical/pre-v227`: the superseded GOA 220 to 229 Fmax figures,
     retained for provenance only.
   - :doc:`/operate/reproduce-the-sealed-board`: the path that reproduced the
     sealed board, kept with it.
   - :doc:`operations`: the ``generate_evaluation_set`` and
     ``evaluate_prediction_set`` operations that implement the protocol live.
     Booster training has moved out-of-tree to ``protea-reranker-lab``
     and is registered through ``POST /reranker-models/import``; see
     :ref:`Register a reranker from protea-reranker-lab
     <howto-register-reranker>`.
