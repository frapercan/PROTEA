ADR-D70: One method interface: a runtime image per revision, three verbs, bundles in compartments
=================================================================================================

:Status: Proposed (2026-11-30). The author accepted its four decisions on
         2026-11-30 (route step B1's card, questions Q10 to Q13, "accepted, with
         the renumbering"); the text waits for his reading. When it is accepted,
         ADR-D53's status line names the amendment.
:Date: 2026-11-30
:Author: Francisco Miguel Perez Canales
:Phase: experimentation restart (the literature ladder), stage B: one method
        interface
:Amends: ADR-D53 (a method in a container runs as a platform job): the
         contract the image follows, the image itself, where the bundle comes
         from and what the run's record states. Its job, queue, confinement, card
         guard, stored outputs and child ingestion stay.
:Depends on: ADR-D53, ADR-D54 (the weights registry, which already lists the kind
             ``method_bundle``), ADR-D58 (short and long descriptors), ADR-D60 (the
             method contract, the revision seal, file stages), ADR-D64 (methods
             fitted inside the platform, proposed), ADR-D67 (the literature ladder;
             decision 16, names), ADR-D69 (decision 6: fits native, applies through
             the image; proposed)

Context: two contracts, bundles by hand, an identity from a name
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

ADR-D53 runs a laboratory method's container as a platform job, under one
contract: ``--cut C --query_file F --output O.tsv``. LAFA runs a method's container
under another (its own flags, three columns, data bind mounted). The October
SF-JEPA image spoke both by dispatching on LAFA's flags, from a bundle assembled by
hand from a trace of the files it opened; the method entered the platform as an
``ingested-method`` configuration whose id derives from its name; and the payload
typed the bundle's path.

On 2026-11-28 the author proposed to containerise the methods, automate each
method's bundle, give every method one interface, keep sha256 values in bounded
compartments, and run the same container in LAFA. On 2026-11-30 he decided how far
the container goes (route step B1's card): fits stay native, applies go through the
runtime image's ``predict`` via ``run_method``, no container fits, and evaluation
never leaves PROTEA (Q10); the interface gets its own record, this one (Q11); its
schemas live in PROTEA now and move into protea-contracts 2.0.0 within the chain of
its feature contract (Q12); and he accepted the interface's names (Q13): the image
``method-runtime`` tagged by revision (``protea-method-runtime:<revision>``), the
``method_bundle`` compartment, the verbs ``describe``, ``build`` and ``predict``,
``run_method`` (with the alias ``run_lab_method``) and ``check_method_parity``.

Decision
~~~~~~~~

1. **One runtime image per revision.** ``protea-method-runtime:<revision>`` is
   built from ``apps/method_runtime/Dockerfile`` by
   ``deploy/method_runtime/build_image.sh <revision>``: podman over a clean copy of
   that revision's tree, with the ``protea-method`` commit the revision pins and the
   CUDA build of torch the Dockerfile pins. The image declares its revision, and
   the build's record keeps its digest and the revision's tree. It holds PROTEA's
   database-free modules only, the import closure of its entry point, which a test
   holds to the code. A release publishes the same Dockerfile as
   ``ghcr.io/frapercan/protea/method-runtime``; there is no second image name. A
   method's code path lives in the image and everything method-specific lives in
   its bundle; a laboratory image that follows the contract is the same interface
   at another image id.

2. **Three verbs, no network.** ``python -m protea.core.method_runtime``:
   ``describe`` (what the runtime declares for a method, and a bundle's identity
   once verified), ``build`` (packages the inputs an inputs manifest lists into a
   bundle; never fits) and ``predict`` (runs a method from its verified bundle on a
   query FASTA, and writes a TSV and the record of the run). The documents carry a
   contract version, and an image reads bundles of its own version only.

3. **The bundle.** The inputs manifest names the method, the instance (release and
   ontology snapshot) and each input by path, sha256, size and references. The
   bundle holds the inputs, ``inputs.json`` (the manifest as read),
   ``SHA256SUMS`` (one ``sha256sum`` line per file, sorted) and ``MANIFEST.json``
   (every file with its sha256 and size, the root, the inputs manifest's sha256,
   the revision seal of ADR-D60 decision 4 and the environment). The root,
   ``bundle_sha256``, is the sha256 of the sorted lines; it covers the inputs and
   ``inputs.json`` and leaves ``MANIFEST.json`` out, so the same inputs give the
   same root and the revision or host of a build cannot make two bundles of the
   same bytes. A bundle is verified against its record before anything reads it,
   and holds the files its method declares and nothing else.

4. **Compartments and rows.** A bundle is stored under
   ``methods/<family>/<code>/bundle/<bundle_sha256>/`` and registered as one
   ``model_weights`` row of kind ``method_bundle``, whose key is the compartment's
   ``SHA256SUMS`` (so its sha256 is the root) and whose training corpus is the
   latest one its inputs reach. The method that applies it is a method of its own,
   of runtime ``container``, written from its spec with one pin of role ``bundle``
   naming the root and the weights row; the windows its inputs name are its
   training windows. Its code ends in ``-container``, since a method's short name is
   its code and instance release and two methods cannot share one (ADR-D58). The
   compartment is named by the bundle, not by a method: a method's id derives from
   its pins, among them this bundle's. A composite method pins its members' bundle
   sha256 values and copies nothing. A compartment is exported or deleted as one
   unit.

5. **The platform builds bundles.** ``build_method_bundle``, a job on
   ``protea.training``, packages a fit's registered outputs or label-free inputs for
   a method the runtime declares. The window it names gives the instance, and its t0
   bounds every input: the leakage guard dates each reference (a photo by its cut,
   an annotation set by its release, a window by its end, a weights row by its
   training corpus, and the weights row that registers an input's store key) before
   anything is fetched. The bundle is built in-process by the same function as the
   image's ``build`` verb, so the platform and the image build the same bytes from
   the same inputs. Built again, it finds its compartment and stores nothing.

6. **Fits native, applies through the image** (ADR-D69, decision 6, as the author
   amended it). Every fit is a platform operation or a cluster file stage; no fit
   runs in a container; a fitted method is applied by the image's ``predict``
   through ``run_method``, with an operation wrapper over the same pure function
   where the platform reads it inline; the evaluation never leaves PROTEA. A
   container holds no database credential and never reads truth.

7. **run_method.** ``run_lab_method`` becomes ``run_method``, the old name kept as
   an alias for stored jobs: the payload names a ``method_id`` and a window or query
   set, the bundle is resolved from the method's ``bundle`` pin and synced from the
   store into ``operation.method_bundle_root/<bundle sha256>`` on the node, the
   resources come from ``describe``, and the method's identity comes from its spec
   instead of a configuration named after it. It keeps ADR-D53's job, queue,
   confinement, card guard, stored outputs and child ingestion; the record a run
   must state gains the bundle's root and the method id. Before a method is
   evaluated through the image, ``check_method_parity`` holds its image output on
   the toy equal to its native set.

8. **The LAFA form.** ``predict`` dispatches on LAFA's flags to the form LAFA reads
   (three columns, no header), with LAFA's t0 files recorded by sha256 and not read
   by a frozen bundle, so LAFA runs the same image unchanged.

9. **Schemas.** The interface's documents are defined in PROTEA
   (:mod:`protea.core.method_runtime`) and documented once
   (:doc:`/architecture/method-interface`); they move into protea-contracts 2.0.0
   within the chain of its feature contract.

What this does not amend
~~~~~~~~~~~~~~~~~~~~~~~~

* **ADR-D44**, which ADR-D68 superseded. Its one idea that survives, that the LAFA
  container runs the same ``predict`` as the platform, is decision 8 here; the
  record itself stays as it is.
* **ADR-D68.** That record decides how the public instance follows ``develop``: the
  follower, its gates, its stops, its backups and the declared revision. This one
  decides what a method run executes. They meet in two places, and neither needs a
  change: the runtime image is built by the node that runs methods, at the revision
  that node runs, and is not a release artifact (ADR-D68's decision 1 keeps the
  published images to releases, and this image is still published by the release
  workflow); and the follower's stops (migrations, packages outside git,
  ``docker-compose*``, ``docker/``, ``deploy/systemd/``) need not cover
  ``apps/method_runtime`` or ``deploy/method_runtime``, because the public instance
  runs no method container. Should it run one, building the image at every hop
  would change the follower and ADR-D68, decided then.

Consequences
~~~~~~~~~~~~

* Route step B1 adds :mod:`protea.core.method_runtime`, the three verbs in the
  existing image, ``build_method_bundle`` and the build script; no migration and no
  table (``method_bundle`` is an existing kind, ``bundle`` a pin role). Route step
  B2 adds ``run_method``, ``check_method_parity`` and the predict paths of rungs 0,
  1, 2a and 2b; B3 the own representations; B4 the LAFA form, after which the
  October-era LAFA images and their bundle exporter retire.
* The image's entry point is the verbs. The earlier FASTA-in, TSV-out CLI stays in
  the image, by path, for the LAFA images built on it until B4.
* A bundle is a reproducible object: its root names its bytes and what they were
  built from, ``sha256sum -c SHA256SUMS`` checks it with standard tools, and the
  platform's guard dates it through its weights row wherever it is pinned.
* A method applied through the image is compared with its native set before any
  reading uses it, and the two are two methods with two codes.
* The image's documents are part of the contract: changing them is a new contract
  version, and a bundle of one version runs on the images of that version.

Alternatives considered
~~~~~~~~~~~~~~~~~~~~~~~

* **Containers for fits too.** Rejected by the author on 2026-11-30 (Q10): the
  protocol's guards (folds by protein group, nested selection, the t0 category,
  coverage parity, the leakage guard, nothing fitted on 211->227) live in
  operations and the ladder's driver; a container fit path would need them all
  again, inside or around it.
* **No container at all** (ADR-D69's decision 6 as first written). Replaced on
  2026-11-30 (Q10): other annotation groups and LAFA need a runnable form of each
  method, and one interface serves the platform, them and LAFA.
* **An image per method.** Rejected: one image per revision holds every method's
  code path, and a bundle holds what is method-specific, so the image is built and
  checked once per revision.
* **A compartment named by the method id.** Rejected: the id derives from the
  method's pins, among them the bundle's, so the bundle cannot be named by it, and
  one compartment would be copied for every method of one code that reads it.
* **The root over MANIFEST.json, or over the content files alone.** Rejected: the
  first would make the same bytes two bundles at two revisions or hosts; the second
  would let one compartment hold bundles built from different inputs or for
  different instances, with the first build's record.
* **Registering the bundle under MANIFEST.json's key with the root as its sha256.**
  Rejected: a weights row says which file a key holds, by that file's sha256, and
  ``SHA256SUMS`` is the file whose sha256 is the root.
* **Bundles assembled by hand** (the October bundle, from a trace). Replaced by
  ``build_method_bundle``, whose inputs are listed, dated and hashed before
  anything is stored.

References
~~~~~~~~~~

- The contract: :doc:`/architecture/method-interface`; the operation:
  ``build_method_bundle`` in :doc:`/architecture/operations`.
- The experimentation route, stage B, steps B1 to B4 (the author's working notes),
  and its maps of ranking and routing (section 4, the single method interface) and
  of the fronts.
