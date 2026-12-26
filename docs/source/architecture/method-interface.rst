The method interface
====================

.. contents:: On this page
   :local:
   :depth: 2

A method is fitted inside the platform, natively, and applied from one runtime
image per PROTEA revision through three verbs, reading a bundle that the platform
built and registered by sha256. This page is the contract, documented once; the
decision and its reasons are :doc:`ADR-D70 </adr/D70-one-method-interface>`, and the
code is :mod:`protea.core.method_runtime`.

.. code-block:: text

   fit (native)               package                      apply                        read (PROTEA only)
   operation on        -->    build_method_bundle    -->   run_method runs the    -->   ingest_method_predictions,
   protea.training or         (platform job): inputs       image's predict from         evaluation, operating point,
   a cluster file stage       by sha256, MANIFEST.json,    the method's bundle pin      comparisons, explanations
   (a registered output)      compartment, method pin      (no network)

Fits stay operations on ``protea.training`` or cluster file stages, with the
ladder's shared folds, nesting, the t0 category, coverage parity and the leakage
guard. No fit runs in a container, a container never reads truth, and the
evaluation never leaves PROTEA. A method is run through the image by ``run_method``
(below), and held equal to its native set by the parity gate,
``check_method_parity``, before any reading goes through the image; the LAFA form of
``predict`` is route step B4.

The image
---------

``protea-method-runtime:<revision>`` is built from ``apps/method_runtime/Dockerfile``
by ``deploy/method_runtime/build_image.sh <revision>``: podman over a clean copy of
that revision's tree (``git archive``, never the working tree), with the
``protea-method`` commit the revision's ``pyproject.toml`` pins and the CUDA build of
torch the Dockerfile pins. The image declares its revision
(``PROTEA_CODE_REVISION``, which ``protea.core.code_revision`` reports, and the
``org.opencontainers.image.revision`` label), and the script prints the build's
record: the tag, the image id and digest, the commit and its tree, the
``protea-method`` commit, the torch build, the host and the time. A release
publishes the same Dockerfile as ``ghcr.io/frapercan/protea/method-runtime``; there is
no second image name.

The image holds PROTEA's database-free modules only: its Dockerfile copies the
import closure of the entry point inside ``protea/``, which
``tests/test_method_runtime_image.py`` holds to the code. The entry point is
``python -m protea.core.method_runtime``. A laboratory image that follows the same
contract is the same interface at another image id.

The three verbs
---------------

No verb opens a network connection; bundles, inputs and queries are bind mounted.
Each prints a JSON document on standard output and exits 0 when done, 1 when it
refuses (the reason on standard error) and 2 on a call the command line does not
take.

.. list-table::
   :header-rows: 1
   :widths: 14 40 46

   * - Verb
     - Call
     - What it reads and writes
   * - ``describe``
     - ``describe [--method CODE] [--bundle DIR]``
     - Without a method, the codes this revision's runtime declares
       (``methods``). With one, the method's document (below). With a bundle, the
       bundle is verified first, and its root sha256, instance and files are added;
       the method is the bundle's.
   * - ``build``
     - ``build --method CODE --inputs DIR/manifest.json --out DIR``
     - Reads only the files the inputs manifest lists, from the manifest's folder,
       and writes the bundle into an empty folder; prints the bundle's record. It
       packages and never fits.
   * - ``predict``
     - ``predict --bundle DIR --query_file FASTA --output TSV [--method_id UUID]``
     - Verifies the bundle before it reads a query, runs the method's predict path
       and writes the platform form: the TSV and, beside it, the record of the run
       (``predictions.json`` for ``predictions.tsv``).

The describe document
~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Key
     - Meaning
   * - ``contract_version``
     - The version of the interface's documents; an image reads bundles of its own
       version only.
   * - ``revision_seal``
     - ``code_revision``, the revision the process loaded, and
       ``sibling_revisions``, the commit of every sibling package installed from
       git (ADR-D60, decision 4).
   * - ``method``
     - ``code``, ``family``, ``runtime`` (``container``) and ``explains``.
   * - ``inputs``
     - Each file the method's bundle holds: its ``path`` and what it is
       (``about``).
   * - ``resources``
     - ``device``: ``cpu`` or ``gpu``, the values of an operation's ``resource``;
       ``memory_gb``, the container's memory ceiling; and on the card
       ``min_free_card_mib``, the free card memory the run waits for. They are
       ceilings set per method, to be replaced by the peaks a run measures.
   * - ``determinism``
     - ``same-bytes``: the same bundle and queries give the same bytes, and a
       query's rows do not depend on the other queries. The image's tests check
       both.
   * - ``output``
     - The prediction file's ``columns`` and the score's
       ``score_significant_digits`` (9).
   * - ``bundle``
     - With ``--bundle``: its ``bundle_sha256``, its ``instance`` and its
       ``files``.

The bundle
----------

The inputs manifest
~~~~~~~~~~~~~~~~~~~

``build`` reads one folder: ``manifest.json`` and, beside it, one file per input at
the path the manifest gives it. A file in the folder that the manifest does not
list is refused, and so is an input the method does not declare, or a declared one
that is missing.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Key
     - Meaning
   * - ``contract_version``
     - As above.
   * - ``method``
     - The method's code.
   * - ``instance``
     - The ``release`` and the ``ontology_snapshot_id`` of the cut the bundle
       belongs to.
   * - ``inputs``
     - Each input's ``path`` in the bundle (relative, ``/``-separated, each part of
       letters, digits, ``.``, ``_`` and ``-``, not starting with a dot), its
       ``sha256``, its ``size`` and its ``refs``.

A reference names what an input was computed from. The platform's leakage guard
dates each one before anything is fetched, and refuses a build when one ends after
the window's t0 or cannot be dated:

.. list-table::
   :header-rows: 1
   :widths: 34 66

   * - Reference
     - Dated by
   * - ``cut_photo:<uuid>``
     - The photo's cut; it reaches the photo's annotation set.
   * - ``annotation_set:<uuid>``
     - The set's release.
   * - ``evaluation_set:<uuid>``
     - The release the window ends at. The windows the inputs name become the
       training windows of the method that applies the bundle.
   * - ``model_weights:<uuid>``
     - The annotation set the weights were fitted on; a row that declares none
       makes no claim (label-free weights). An input whose store key is a
       registered weights file is dated by that row whether or not its references
       name it.
   * - anything else
     - A locator (a store key, a repository): it dates nothing.

The files of a bundle
~~~~~~~~~~~~~~~~~~~~~

``build`` copies each input to its path and checks the copy's sha256 and size, and
writes three files of its own:

- ``inputs.json``, the inputs manifest as read, in the one spelling a record gets
  (sorted keys, indented, a final newline);
- ``SHA256SUMS``, one line per file in the form ``sha256sum`` prints (the sha256,
  two spaces, the path), sorted;
- ``MANIFEST.json``, the record of the build.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - ``MANIFEST.json`` key
     - Meaning
   * - ``contract_version``
     - As above.
   * - ``method``
     - The method's ``code`` and ``family``.
   * - ``files``
     - Every file under the root, with its ``path``, ``sha256`` and ``size``: the
       inputs and ``inputs.json``.
   * - ``bundle_sha256``
     - The bundle's root: the sha256 of the sorted lines, that is, of
       ``SHA256SUMS``.
   * - ``inputs_manifest_sha256``
     - The sha256 of ``inputs.json``.
   * - ``revision_seal``
     - The revision of the code that built it, as above.
   * - ``environment``
     - The software versions, the card and the host, as the cluster's banks
       record them (``protea.core.file_stage.environment``).

The root covers the inputs and ``inputs.json``, so it names the bytes together
with what they were built from: the same inputs give the same root whatever order
they are listed in, and other references or another instance give another one.
``MANIFEST.json`` stays outside the root, since its revision and host would
otherwise make the same bytes two bundles. ``sha256sum SHA256SUMS`` computes the
root and ``sha256sum -c SHA256SUMS`` checks the files, with standard tools.

Before anything reads a bundle, it is verified against its record: the record is of
this contract version, the folder holds exactly the files it lists (and
``SHA256SUMS``), every file has the size and sha256 listed, ``SHA256SUMS`` holds
their lines and hashes to the root, and ``inputs.json`` is the manifest the record
names. A link or a special file is refused.

The compartment and the rows
----------------------------

``build_method_bundle`` stores a bundle under
``methods/<family>/<code>/bundle/<bundle_sha256>/``, ``SHA256SUMS`` last, and the
compartment holds its own files only. It is named by the bundle, not by a method:
a method's id derives from its pins, among them this bundle's, and one compartment
can serve several methods of one code. Rows point in; nothing inside points out:

- one ``model_weights`` row of kind ``method_bundle``, whose ``uri`` is the
  compartment's ``SHA256SUMS`` and whose ``sha256`` is therefore the root; its
  ``trained_on_annotation_set_id`` is the latest corpus the inputs reach (none for
  a label-free bundle), which the evaluator's guard reads through the method's pin;
  its ``meta`` holds the ``compartment``, the ``files``, their ``bytes`` and the
  ``inputs_manifest_sha256``;
- one ``method`` row from its spec: the declared family and code at the window's
  instance, the payload's recipe, the runtime ``container``, and one pin of role
  ``bundle`` naming the root and the weights row (``model_weights:<uuid>``), with
  the windows the inputs name as its training windows. A method the image applies in
  place of a native apply (its declaration's ``applies_weights``: the own-annotation
  ranker's ``own_annotation_ranker``, a supervised head's ``supervised_head``, a regime
  calibration's source's ``regime_calibration``) also pins the native fit whose model
  the bundle holds, under the role its kind spells (``own-annotation-ranker``,
  ``supervised-head``, ``regime-calibration``): the role by which a set's method names
  the weights it applied; the ranker's sets are read at its fit's declared thresholds.
  Its inputs must name exactly one weights row of that kind.

An image-run method is a method of its own. Its spec's runtime differs from the
native method it reproduces, and so does its code, since a method's short name is
its code and instance release, unique among methods (ADR-D58): its code ends in
``-container``. A method whose only apply is the image's, its fit native and writing
no prediction set (the own-annotation ranker, rung 9), is named by its fit: its code is
the fit's code (the weights kind and the first twelve characters of the fit's content
digest, as every fitted method's code) plus ``-container``,
``own-annotation-ranker-<12 hex>-container``. Each stage that reads the ranker fits it
again, so a second fit at one cut is a second method under a code of its own. The same
fit applied again to the same window finds the method it already has while the export
writes the same bytes; at a later revision (another pyarrow, which writes its version
into the parquet files, or other feature code) it can be another bundle under the same
code, refused as before. The runtime declares every fit by the form of its code, and
``build_method_bundle`` refuses a code that names another fit than the one whose model
the bundle holds. A composite method pins its members' bundle sha256 values and copies
nothing.

The record of a run
-------------------

``predict`` writes the TSV under the header ``protein``, ``go_id``, ``aspect``,
``score`` (what ``ingest_method_predictions`` reads), the score at nine significant
digits, and refuses a row for a protein no query names, an aspect other than ``P``,
``F`` or ``C``, or a score outside 0 to 1. The record beside it:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Key
     - Meaning
   * - ``contract_version``
     - As above.
   * - ``name`` and ``cut``
     - The method's code and the instance release, as ADR-D53's record states them.
   * - ``method_id``
     - The method id the caller gave (``run_method`` gives the one it runs).
   * - ``bundle_sha256``
     - The root of the bundle it read.
   * - ``query_file``
     - The query file and its sha256.
   * - ``predictions``
     - The TSV's ``sha256`` and ``rows``.
   * - ``queries``
     - How many were ``read`` and how many received a row (``with_rows``).
   * - ``revision_seal``
     - As above.

Running a method: ``run_method``
--------------------------------

``run_method`` (its page is generated from its code, :doc:`/reference/components/index`)
is the platform's job that runs a method through the image. Its payload names the method (``method_id``) and what it is asked about: a window
(``evaluation_set_id``) or a query set (``query_set_id``).

- **Identity from the spec.** The method must be of runtime ``container`` with one pin
  of role ``bundle``; on a window, everything it declares (its instance cut, its
  training windows, its dated pins, the bundle's weights row among them) must end by
  the window's t0, as the evaluator certifies a method.
- **The image** is ``protea-method-runtime:<revision>`` of the revision the worker
  runs; its id and digest are read on the node. Its ``describe`` document gives the
  resources the container is given.
- **The bundle** is synced from its compartment into
  ``operation.method_bundle_root/<bundle sha256>`` when absent, verified against its
  record and the pinned root, and mounted read only.
- **The queries** are written by the platform, one record per protein sorted by
  accession, with its sequence at the window's opening cut (a query set's entries'
  own); a protein without a sequence is a record with an empty sequence, which a method
  that reads residues gives no row and one that reads accessions does.
- **The record** must state the method's code, the instance release, the query file's
  sha256, the TSV's sha256, the bundle's root and the method id, each equal to what
  the platform gave or measured.
- **The receipt.** The set ``ingest_method_predictions`` writes names the method
  (``prediction_set.method_id``) and the window (``evaluation_set_id``); its producer's
  record, which the method seal reads as identity, is the record the image wrote (naming
  ``bundle_sha256`` and ``method_id``) with the digest of the image that ran it
  (``image_digest``), read on the node. How the platform ran the image is
  ``method_run`` in the set's ``source``.

The run's files are stored under
``methods/<family>/<code>/<method_id>/runs/<query sha256>/``: the query file, and the
TSV, the record and the container's log, each under a name that carries its sha256.

The parity gate: ``check_method_parity``
----------------------------------------

An image-run method is a method of its own, so its set is held equal to the native set
it reproduces before any reading goes through the image.
:func:`protea.core.method_runtime.parity.check_method_parity` is pure: it compares two
sides (:class:`~protea.core.method_runtime.parity.ParitySide`), and
:func:`protea.core.method_parity.compare_sets` reads them from two stored sets, whichever
way each stores its scores.

- **Rows**, in the contract's spelling: each side written as the prediction file's body
  (protein, GO id, aspect, the score at nine significant digits), sorted by protein and
  term; the two are equal byte for byte when those lines are, and each side's lines are
  named by their sha256.
- **Provenance**: the same instance release, window, corpus, ontology snapshot and
  population; the image side's code is the native code plus ``-container``; its receipt
  names the image digest, the bundle root and the method id the set names.
- **Every difference is named**, by kind: ``code``, ``fact``, ``receipt``, ``repeated``
  (a pair given twice), ``only_in_native``, ``only_in_image``, ``aspect``, ``score``.
- **Restricted to proteins**, both sides are read on those proteins only and the
  population and the window are not compared: a run on a subset of a window's targets is
  held equal to the native set restricted to them.
- **An earlier spelling** of a code renamed by its content is read under its current
  name, as every reader reads it (:mod:`protea.core.earlier_names`): ``side_of`` compares
  a set its method row stores as ``term-frequency-lafa-direct`` as
  ``term-frequency-direct-reviewed-experimental``, and the report's ``earlier_codes``
  names each side it resolved, with its earlier and current spellings. A resolution is
  stated, not counted as a difference.

What this revision declares
---------------------------

The runtime of this revision declares the native arms of rungs 0, 1, 2a and 2b, the
count maps of rung 12a and the segment encoder's nearest donor of rung 12b that the
ladder's toy windows read, each through the image, with a predict path that reads its
bundle and calls the one apply its native operation calls, rung 9, whose native fit
the image applies, rung 10's two supervised heads, which the image applies as their
native apply does, and the five sources of the regime calibration route step C2 fitted
(rung 7), whose maps the image applies by the functions its native apply calls. The
bundle of an unfitted transfer holds what its native operation read at the cut for the
targets of the window it was built for, so it answers those proteins; a count map's
bundle holds what its native operation reads at the cut for the photo's truth and
superset members besides, so it answers any of them, whichever window it was built for.
A calibrated source's bundle holds its rows on the window it was built for, so it
answers that window's targets.

.. list-table::
   :header-rows: 1
   :widths: 30 34 36

   * - Methods
     - Bundle files
     - Predict path and apply
   * - ``term-frequency-direct-reviewed-experimental-container``,
       ``term-frequency-propagated-reviewed-experimental-container``,
       ``term-frequency-propagated-experimental-container`` (rung 0)
     - ``term-frequency.parquet``: the count table ``run_term_frequency`` writes as a
       set's evidence artifact for a window that opens at the instance cut.
     - :mod:`protea.core.method_runtime.term_frequency`: every query receives the
       vector (each term with a score), through ``vector_rows``.
   * - ``own-annotations-nonexp-own-graph-container``,
       ``own-annotations-recipe-channels-own-graph-container`` (rung 1)
     - ``own-annotations.parquet``: per target, every term ``run_own_annotations``
       writes for it, with its aspect, codes and channel mask.
     - :mod:`protea.core.method_runtime.own_annotations`: a query receives its own
       terms, each scored 1, through ``own_annotation_rows``; a query the table does
       not name, none.
   * - ``top-hit-211-reviewed-experimental-truth-container``,
       ``top-hit-211-experimental-truth-container`` (rung 2a);
       ``homology-bits-container``, ``homology-bits-identity-same-aspect-container``,
       ``homology-bits-identity-top-100-container``, and the S2 arms named by their
       donors: ``bits-identity-211-experimental-truth-container``,
       ``bits-identity-211-<experimental, experimental-or-reviewed,
       plus-curated-inference or every-member>-recipe-container``,
       ``bits-identity-211-every-member-<truth, curated, phylogenetic, orthology or
       reviewed-field>-container`` (rung 2b)
     - ``transfer-rule.json`` (the rule, its variants, the self exclusion, the donor
       policy as a record), ``hits.parquet``, ``donors.parquet`` (each donor's state
       by the sequence it donates through), ``sequences.parquet`` (lengths and self
       scores).
     - :mod:`protea.core.method_runtime.homology_transfer`: a query's md5 is read from
       its residues and the transfer scored by ``score_all``
       (:mod:`protea.core.homology.transfer`); a query whose sequence the bundle does
       not hold receives no row.
   * - ``count-map-themes-lexico-93k-own-graph-container``,
       ``count-map-families-permissive-lexico-93k-own-graph-container``,
       ``count-map-themes-lexico-final-own-graph-container``,
       ``count-map-families-permissive-lexico-final-own-graph-container`` (rung 12a)
     - ``count-map.npz`` (the map the native run fitted and registered as ``count_map``
       weights, unchanged), ``reading.json`` (the units, what a reading leaves out, the
       depth, and the native code it reproduces), ``units.parquet`` (each held sequence's
       units: the lexicon's themes, or the families of the scope), ``donors.parquet``
       (each donor's state at t0 within the map's columns) and ``denials.parquet`` (each
       protein's denied terms at t0 within them).
     - :mod:`protea.core.method_runtime.count_map`: a query's units are its sequence's (the
       md5 of its residues), its exclusion and its denials its accession's, read by
       :func:`~protea.core.count_map.reading.read` over the targets
       :func:`~protea.core.count_map.reading.target_view` builds, as ``run_count_map``
       reads them; a query with no residues is read from the prior alone, and one whose
       sequence the bundle does not hold receives no row.
   * - ``jepa-segments-6ef9e94010ae-211-every-member-recipe-container``,
       ``jepa-segments-e35a0d966b26-211-every-member-recipe-container`` (rung 12b)
     - ``vectors.parquet`` (the encoder's vector of each donor and held target, by md5, in
       half precision as the photo's bank gives it), ``donors.parquet`` (each donor's
       admitted rows, unpropagated), ``denials.parquet`` (each held target's denied terms
       at t0) and ``retrieval.json`` (the configuration, 30 neighbours per aspect, the
       target's own accession out, depth 1 read with ``embedding_only``).
     - :mod:`protea.core.method_runtime.segment_encoder`: the donors in accession order,
       normalised as the reference cache normalises them, searched per aspect with
       protea-method's exact ``search_knn``, their terms transferred by ``pipeline.predict``
       with the native configuration, and the rows at depth 1 scored one minus half the
       distance, the denied terms out; a query whose sequence has no vector in the bundle
       receives no row.

   * - ``own-annotation-ranker-<12 hex of the fit's content digest>-container`` (rung 9,
       one method per fit)
     - ``booster.txt`` (the fit's full model), ``model-inputs.json`` (each feature's
       column and the categories), ``candidates.parquet`` (the window's own terms with
       their features at its t0), ``term-ancestors.parquet`` (each candidate term's
       ancestors in the window's ontology).
     - :mod:`protea.core.method_runtime.own_annotation_ranker`: a query's own terms,
       scored by the booster and restored within its candidates, through
       ``ranked_rows`` (:mod:`protea.core.own_annotation_ranker.apply`), the function its
       fit calls; a query the table does not name, none.
   * - ``per-term-logistic-container``, ``multilayer-perceptron-container`` (rung 10)
     - ``models.npz`` (the head's six models as ``load_head_weights`` registered them,
       with the vocabulary and the training members' folds), ``vectors.parquet`` (the
       stored vector of each target of the window and each training member, by md5) and
       ``embedding.json`` (the configuration's id and recipe, the width, no transform,
       the bank's manifest sha256: the backend the vectors come from).
     - :mod:`protea.core.method_runtime.supervised_head`: a query's vector is its
       sequence's, scored by the cross-fitting rule through ``floor_rows``
       (:mod:`protea.core.heads.apply`), the native apply's function; a sequence the
       bundle does not hold is embedded by the named backend when the image can, and
       otherwise receives no row (:doc:`supervised-heads`). A head grouped by evidence
       has no bundle in this revision: ``export_bundle_inputs`` refuses a set of one of
       its blocks, and the image refuses a ``models.npz`` that holds groups.
   * - ``regime-calibration-60a95e96e3b7-<truth, curated, phylogenetic, orthology or
       reviewed-field>-container`` (rung 7)
     - ``calibration.json`` (the fit's document as its weights store it: the strata and,
       per source, its maps and the stratum values its fitting windows held),
       ``source.json`` (the fit's code and the source's label), ``rows.parquet`` (the
       source's rows on the window's targets as the apply reads them, restored, each with
       the route and the identity band its evidence gives at t0), ``categories.parquet``
       (each target's t0 category per aspect) and ``term-ancestors.parquet`` (each row
       term's ancestors in the window's ontology).
     - :mod:`protea.core.method_runtime.regime_calibration`: a query's rows keyed by their
       stratum as ``apply_regime_calibration`` keys them, mapped by
       :func:`~protea.core.calibration.regime.apply_maps`, restored by
       :func:`~protea.core.hierarchy_restoration.restore` and held to [0, 1]; a stratum
       value its fitting windows never held is refused; a query the table does not name
       receives no row.

**The donors go in the code.** A native homology transfer keeps its donors in its set's
receipt, so the ladder's arms of the top hit and of S2 that differ only in their donors
share one native code, and one native method, at one cut. Through the image the donors
are in each arm's bundle, so each arm is a method of its own, and a method's short name
is its code and its cut, unique among methods (ADR-D58). Every arm that shares a native
code with another arm is named by what its donors are (the author, 2026-11-30):
``<rule>-<cut>-<who donates>-<evidence>-container``, where the rule is the native code
without ``homology-``, the cut is the knowledge cut the donor set is taken at, who
donates is the donor pool's breadth (``experimental``, ``experimental-or-reviewed``,
``plus-curated-inference``, ``every-member``) or ``reviewed-experimental`` (the members
both reviewed and experimental), and the evidence is the channels they donate through
(``truth``, the experimental evidence codes; ``recipe``, the five recipe channels; or one
channel by its code word). Its declaration states those donors, the cut among them, so a
code is never built at another cut. An arm whose native code no other arm shares keeps
the native code plus ``-container``.

Every native code says what its method is (the author, 2026-11-30; the codes it replaced
are in :mod:`protea.core.earlier_names`, and their methods stay as history), so these arms'
image-run codes are their native codes plus ``-container``:
``term-frequency-direct-reviewed-experimental-container`` (term frequency over the direct
rows of the reviewed experimental members), ``own-annotations-nonexp-own-graph-container``
and ``own-annotations-recipe-channels-own-graph-container`` (a target's own annotations
stated as the ``own_graph`` truth profile states an end: named and closed under the cut's
own ontology, each NOT term and everything under it removed first).

**A count map keeps its units, its lexicon and its frame in the code.** A native count
map's code names its units, its lexicon, the frame its window states t0 in, what a
reading leaves out and the depth (``count-map-<units>-<lexicon>-<frame>-accession-grid``),
and with ``-container`` the longest of them would not fit the 64 characters a
compartment's key gives a code. Its image-run code keeps what tells one map from another
at a cut, ``count-map-<units>-<lexicon>-own-graph-container``, and its declaration names
the native code it reproduces, whose exclusion and depth the bundle's ``reading.json``
states and the predict path checks. A second reading of one map at one cut (another
exclusion or depth) through the image would need a code of its own.

**A nearest-neighbour arm is named by its configuration and its donors.** Rung 12b's
native arm is ``predict_go_terms`` over an embedding configuration followed by
``score_prediction_set``; its sets name the configuration and no method row. It is read
under the code its configuration and donors name
(:func:`~protea.core.method_runtime.methods.configuration_code`):
``<model>-<the weights' sha256, first twelve characters>-<cut>-<who donates>-<evidence>``
in the words of the codes named by their donors, and its image-run method's code adds
``-container``. ``export_bundle_inputs`` takes the window such a set was read on
(``evaluation_set_id``) when its query set does not name one, and the parity gate reads
the set as a side of that code (:func:`protea.core.method_parity.configuration_side`); a
set that names no window is compared restricted to the window's targets. Two encoders are
declared at cut 211, both with every member donating through the recipe channels: the
segment encoder pretrained on the full UniRef50 sample (``6ef9e94010ae``) and the encoder
the route carries into its bundles (``e35a0d966b26``: segments with their residues, a
learned summary and homologous pairs).

**A regime calibration's sources are methods of their own.** Rung 7's apply writes one
calibrated set per source of its fit, every one under the fitted method's code
(``regime-calibration-<the fit's content digest, first twelve characters>``) and each
naming its input by the source's label. Through the image each source is a method of
its own, ``<the fit's code>-<the source's name>-container``, the name being the channel's
word for the homology vote's channel sub-sources; its declaration names the fit's code
and the source's label (``source_label``), which the bundle's ``source.json`` must name,
and applies the fit (``applies_weights``). ``export_bundle_inputs`` takes a calibrated
set with its fit (``model_weights_id``), as it takes the ranker's: the set's label picks
the image-run method
(:func:`~protea.core.method_runtime.methods.calibrated_declaration`), the inputs are read
on the set's window at its t0 by the apply's own functions, the fit and its fitting
windows are named among the references (so the method pins the fit and trains on those
windows), and the input set is certified on the window, as the evaluator certifies a
set's inputs, since the image-run set names none. A set that checks the fit on one of
its fitting windows is refused: the fit's labels end past that window's t0. A fit is
declared by its code, so another fit, or a source this revision does not name, has no
image-run method.

**A nearest-neighbour arm's inputs are read where its batch reads its reference.** They
are the whole reference of the search: every donor's admitted rows and every donor's
vector, besides the held targets'. ``export_bundle_inputs`` stays a job on
``protea.training``, where every export is posted; for such a set it checks the set, its
window, the image-run method and the search and reading the image takes, before any donor's
row or vector is read, then publishes its stage ``export_segment_encoder_inputs`` on
``protea.predictions.batch`` and waits (deferred, one stage counted). The stage reads the
inputs by the same functions in that queue's worker, stores them and closes the export's job
with the export's result, carried by its ``job.succeeded`` event as any job's result is. A
queue carries Job ids or operation messages, never both, so the export cannot move whole to
the batch's queue; the stage runs inside the broker's heartbeat window, as the batches of
that queue do.

A native set's bundle inputs are written by ``export_bundle_inputs``, which reads what
the native operation read for the set through the same functions and returns the
payload of ``build_method_bundle``; the image-run code is the one declared for the set's
native code and its donors, read from its receipt and from the job that declared its
donor set. A set whose method row stores an earlier spelling of its code serves its
current code's image-run method: the export reads the code under its current name, holds
the set to the method its operation rebuilds under the stored spelling, and writes the
recipe as the native operation writes it today (a term frequency variant by its current
name). A bundle for rung 0 at a window, from the native set's evidence artifact:

.. code-block:: json

   {
     "method_code": "term-frequency-direct-reviewed-experimental-container",
     "evaluation_set_id": "<the window>",
     "recipe": {"...": "the native method's recipe"},
     "inputs": [
       {
         "path": "term-frequency.parquet",
         "uri": "<the set's evidence_artifact uri>",
         "sha256": "<its sha256>",
         "refs": ["cut_photo:<the photo the window opens on>"]
       }
     ]
   }

The own-annotation ranker has no native set: ``export_bundle_inputs`` given its fit
(``model_weights_id``) and the own annotations set of the window it is applied to
writes its four files (:doc:`own-annotation-ranker`), and the payload's recipe is the
fit's. Given a regime calibration's fit and one of the sets its apply wrote, it writes
that source's five files, and the payload's recipe is the fit's too.

The runtime image's closure needs, outside the standard library, pyarrow for these
parquet files, numpy and scipy for the count map's reading and a regime calibration's
maps (scipy 1.12 or later, whose ``scipy.optimize.isotonic_regression`` the maps' module
imports), protea-method for the segment encoder's search and transfer, and LightGBM for
the own-annotation ranker's booster; the image installs them, LightGBM at the version
``poetry.lock`` pins, so the booster a platform fit writes is read by the same LightGBM.

The interface's schemas live in PROTEA for now; they move into protea-contracts
2.0.0 within the chain of its feature contract (work package WP-20).
