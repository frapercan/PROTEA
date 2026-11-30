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
evaluation never leaves PROTEA. ``run_method`` and the parity gate,
``check_method_parity``, are route step B2; the LAFA form of ``predict`` is route
step B4.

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
     - ``device``: ``cpu`` or ``gpu``, the values of an operation's ``resource``.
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
  the windows the inputs name as its training windows.

An image-run method is a method of its own. Its spec's runtime differs from the
native method it reproduces, and so does its code, since a method's short name is
its code and instance release, unique among methods (ADR-D58): its code ends in
``-container``. A composite method pins its members' bundle sha256 values and
copies nothing.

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
     - The method id the caller gave (``run_method`` gives the one it ran).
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

What this revision declares
---------------------------

The runtime of this revision declares rung 0 through the image, for each native
variant of term frequency: ``term-frequency-direct-reviewed-experimental-container``,
``term-frequency-propagated-reviewed-experimental-container`` and
``term-frequency-propagated-experimental-container``. Each bundle holds one file,
``term-frequency.parquet``: the count table ``run_term_frequency`` writes as a set's
evidence artifact for a window that opens at the instance cut. No method has a
predict path yet: route step B2 adds them for rungs 0, 1, 2a and 2b, over the pure
functions their native operations call, with ``run_method`` and the parity gate.

A bundle for rung 0 at a window, from the native set's evidence artifact:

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

The interface's schemas live in PROTEA for now; they move into protea-contracts
2.0.0 within the chain of its feature contract (work package WP-20).
