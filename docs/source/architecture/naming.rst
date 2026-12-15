Names and the semantic model
============================

.. contents:: On this page
   :local:
   :depth: 2

PROTEA takes its names from the `semantic model of protein function prediction
<https://github.com/frapercan/protein-function-prediction-semantic-model>`_: one card
per concept, with its canonical name, its definition, its labels and the names it has
today, place by place. ADR-D67, decision 16, sets the rule: every new canonical name
(operations, tables, columns, payload and record keys, weights kinds, meta keys,
feature families, record vocabularies) is accepted by the author before any code that
carries it merges. This page says how a name travels from the author to a merge, where
the platform keeps the model, how each piece of code says which concept it implements,
and what checks that.

How a new name enters
---------------------

Four steps, in this order:

1. **The author accepts the name.** A pull request that introduces a name proposes it:
   a new card in the model when the name is a concept the model does not have, or a
   current name of an existing card. Names may be accepted one by one or in bulk, as an
   addendum.
2. **The model releases it.** A pull request on the model records the accepted name on
   its card, with a where label naming the place that carries it, bumps the model's
   version and rebuilds its generated files; the author merges it and tags the release,
   such as ``v0.2.9``.
3. **PROTEA bumps its pin.** The pull request that carries the name, or one before it,
   vendors that release::

      python scripts/sync_semantic_model.py --tag v0.2.9 --commit <the commit the tag names>

   and commits ``protea/core/semantic_model/concepts.json`` and ``pin.json`` with
   ``apps/web/lib/ladderStatus.json``, whose ``semanticModelVersion``, the version the
   front page names, the script moves to the new version and no other byte. The lint
   gate's ``scripts/sync_semantic_model.py --check`` and
   ``apps/web/tests/frontPageStory.test.ts`` refuse a version other than the pin's, so a
   pin moved by hand without it fails.
4. **The pull request merges.** Its names gate shows no name the pinned model does not
   record, and its checks are green.

The model's own repository holds the history of every accepted name in its changelog
of versions (its ``README.md``, "Status").

The platform's copy of the model
--------------------------------

``protea/core/semantic_model/`` holds the one copy, and
:mod:`protea.core.semantic_model` is its one reader:

- ``concepts.json`` is the model's ``data/concepts.yaml`` at the pinned tag, converted to
  JSON so that any reader parses it without YAML (the web's tests read it too);
- ``pin.json`` is the pin record: the repository, the tag, the commit the tag names, the
  model's version, and for each vendored file the sha256 of its source at the tag and
  of the copy.

``scripts/sync_semantic_model.py --tag <tag>`` fetches the tag alone, resolves its commit
(with ``--commit``, refuses a tag that names another one), refuses a tag whose concepts
declare another version, and writes both files; the same tag gives the same bytes.
``--check`` verifies the copy offline, which the lint job and
``tests/test_the_semantic_model_is_vendored.py`` run, and ``--check --remote`` asks the
repository whether the tag still names the pinned commit.

Nothing at run time reads the copy: no operation, route or worker imports
:mod:`protea.core.semantic_model`, and a test keeps it that way. The checks below, the
documentation's generated pages and the tests that keep a vocabulary of the code equal
to the model's (the literature ladder's rungs) read it.

Every piece declares the concept it implements
----------------------------------------------

The code declares, beside each piece, the concepts of the model it implements, by their
identifiers; the model holds concepts only, with no card per piece:

- an operation in its catalog row, ``OperationSpec.implements``
  (:mod:`protea.core.operation_catalog`), for example
  ``replace(_DERIVED, implements=("cut_photo",))``;
- a table in its model class, ``implements_concepts``, for example
  ``implements_concepts: ClassVar[tuple[str, ...]] = ("closest_identity",)``.

:mod:`protea.core.semantic_model.declarations` checks them against the copy: every
registered operation and every table in scope declares at least one concept the model
holds; an operation that implements a rung whose card carries a method family names
that family or none; the account and job tables and the job system's probe ``ping``,
which the author left out of the model on 2026-11-30, declare nothing. ``tests/test_every_piece_declares_its_concept.py``, the
lint step ``scripts/check_concept_declarations.py`` (which also prints the coverage) and
the documentation's build refuse anything it finds.

**The allowance.** A piece whose concept is still a proposal to the author declares
nothing and waits in ``AWAITING_A_CONCEPT``, with the concept proposed for it
(``PROPOSED_CONCEPTS``: its recommended name and its definition). It empties as the
author decides: once a release of the model holds the proposed concept and the pin is
bumped, the check asks each of its pieces to declare it and leave the allowance. The
six concepts proposed for its first 27 pieces are cards of the model from version
0.2.10, and the job system's probe ``ping`` stays outside the model with the job tables
(``OPERATIONS_OUTSIDE_THE_MODEL``). The concept proposed for the operation that computes
the word statistics of the standardised residue words, ``compute_residue_word_statistics``
(ADR-D71), is a card of the model from version 0.2.18, ``standardised_residue_words``, and
the operation declares it. The concept proposed for ``run_co_annotation``, the source for
partial knowledge of stage S8, is a card of the model from version 0.2.22,
``co_annotation_from_known_terms`` (co-annotation from known GO terms), and the operation
declares it. The knowledge presence store's two tables, ``knowledge_presence_set`` and
``knowledge_presence_snapshot``, and its loader ``load_knowledge_presence`` (ADR-D74)
declare the two concepts the knowledge-state data model names, ``knowledge_presence_store``
and ``knowledge_snapshot``, cards of the model from version 0.2.34. Six pieces wait today:
the tables and loaders of the three stores built beside it (ADR-D75),
``ontology_history_set`` with ``load_ontology_history``, ``protein_facts_set`` with
``load_protein_facts`` and ``observation_set`` with ``load_observation_store``, for the
concepts proposed for them, ``ontology_history_store``, ``protein_facts_store`` and
``observation_store``, which enter the model in one names release after the version-2
train.

**The labels the web shows.** A concept that public pages show carries a label in each of the
five locales of the user interface (``label_en``, ``label_es``, ``label_de``, ``label_pt`` and
``label_zh``; route question Q29). ``scripts/build_model_labels.py`` writes them from the pinned
copy into ``apps/web/messages/model/<locale>.json``, one file per locale with the same keys,
the concept ids; the web merges each into its locale's messages as the ``model`` namespace
(``apps/web/i18n/request.ts``), so a component asks ``useTranslations("model")`` for a
concept's label by its id, as the front page's ladder and the comparison's chip do. The files
are committed, and the lint job's ``--check`` refuses a stale one; a new label enters through
a model release and the pin bump, like a name.

**The component key.** The concept id is the one key a component is found by (route
question Q30). ``scripts/build_components.py`` joins the pinned copy with the declarations
and writes ``protea/core/semantic_model/components.json``: every operation and every table
with the concept ids it implements or stores, for each concept id the components that
declare it, what stays outside the model, and the family registry's slugs mapped to the
concept they are values of (``method_family``). It is committed, and the lint job's
``--check`` refuses a stale one. ``GET /components`` serves it (``?concept=<id>`` and
``?kind=operation|table`` narrow the list), ``GET /components/{kind}/{name}`` serves one
component, and ``GET /ladder`` serves the rung cards in ladder order with their position,
family, labels, definition and operations. They are the only platform modules that read the
copy; no operation or worker does.

**A new operation or table** declares its concept in the same pull request that adds it:
a ``description``, a module docstring (or, for a table, a class docstring) and
``implements``. The pages of :doc:`/reference/concepts/index` and
:doc:`/reference/components/index` are generated from these declarations at every build.

The names gate
--------------

The workflow ``.github/workflows/names-gate.yml`` runs on every pull request. It fetches
the pinned model at its tag, runs the model's names report
(``scripts/names_absent_from_the_model.py`` in the model's repository) on the pull
request's base and on its head, and writes to the job's summary every public name the
head introduces that the pinned model does not record: operations, payload fields,
weights kinds, tables, columns, declared keys and declared values. Names that predate
the model are absent at the base too, so the backlog never shows, only what the pull
request adds (``scripts/new_names_absent_from_the_model.py``).

**It is a report**, as WP-S4 starts every strict check: the step exits 0 whatever it
finds, and the check is not among ``develop``'s required checks. To make it required:

1. pass ``--strict`` to the report step of ``names-gate.yml``, so that it exits 1 when
   the head introduces a name the pinned model does not record;
2. add the check ``new names absent from the model`` to the required status checks of
   ``develop``'s branch protection (Settings, Branches, or
   ``gh api -X POST repos/frapercan/PROTEA/branches/develop/protection/required_status_checks/contexts -f "contexts[]=new names absent from the model"``).

.. _no-competition-names:

No name carries a competition's name
------------------------------------

On 2026-11-30 the author decided that a name says what a thing is, and that no code,
field, value, setting, route, slug or label carries the name of a competition, a
benchmark or a campaign (CAFA, CAFA5, LAFA). A competition is a source a thing may cite,
never what the thing is: the frame that builds a window by LAFA's rules is the
:doc:`own-graph frame <own-graph-frame>`, named for closing each end under its own graph,
and the operation that scores a prediction set is ``evaluate_prediction_set``. Prose may
still name a competition where it cites one, as these pages do.

Three kinds of name keep a competition's name:

- **A source, cited by its own name.** The evaluator package ``cafaeval``, its entry
  point ``cafa_eval`` and its fork ``cafaeval-protea``; LAFA's workflow
  (``CAFA_forever``) and package (``democafa_package``), whose commits
  ``LAFA_WORKFLOW`` and ``LAFA_PACKAGE`` pin and every window of the own-graph frame
  records in its stats as ``lafa_workflow`` and ``lafa_package``; the information
  accretion table CAFA 6 published, ``IA_cafa6.tsv``; the scripts that run LAFA's own
  pipeline beside the platform's, ``scripts/lafa_check/``; and the pages whose subject
  is a competition itself, such as ADR-D23 (the submission to LAFA) and the parity
  runbooks.
- **An earlier name a stored record cites.** A stored row keeps the spelling it was
  written with: a job row its operation, an event its name, a window its binding rule
  and its stats, an information accretion table its evidence regime, a result its
  frame, a method its code. No row is rewritten; migration ``3c8f1a6d2b94`` only widens
  the check constraints that close the binding rule and the result's frame, so a row
  may hold either spelling.
- **A path that retires with route step B4.** The images submitted to LAFA
  (``apps/lafa_*``), their workflows and tests, and ``scripts/export_lafa_bundle.py``
  keep their names until the step that retires them.

:mod:`protea.core.earlier_names` holds every earlier name with its current one, one
mapping per vocabulary (operations, truth rule sets, binding rules, evidence regimes,
window modes and stats keys, result frames, term frequency variants, ladder labels,
routes, settings, method codes; the :doc:`core reference </reference/core>` lists them).
It is where a reader resolves them: ``current`` gives the current name of an earlier one,
and ``spellings`` every spelling a stored row may hold, for a query that must find the
rows written before 2026-11-30 as well as after. Every writer writes the current name.
For example, an
information accretion table stored with the evidence regime ``lafa`` reads as
``experimental_evidence_codes``, and a window stored with the binding rule ``cafa``
reads as ``binding_and_ancestors_t1``.

**Method codes.** A method's code is part of its identity
(:mod:`protea.core.contracts.method`, ADR-D60, decision 3), so a renamed code names a new
method: the methods registered under an earlier code stay as history, with their
results. ``method_code_successor(code)`` tells a reader which current code replaces an
earlier one, and the readers of a set's method resolve it: a native set stored under an
earlier code serves its current code's image-run method (``export_bundle_inputs``), and
the parity gate compares it under the current code and states the spelling it resolved
(the author's decision of 2026-11-30). ``term-frequency-lafa-direct`` became
``term-frequency-direct-reviewed-experimental``, and the own-graph frame's marker in an
own annotation channel set's code and in a count map's, ``-lafa``, became
``-own-graph``. The marker is five characters longer, so the author widened ADR-D58's
limit to the longest short name the platform derives, 77 characters, rather than
shorten it (ADR-D58's note of 2026-11-30, PROTEA #1373): no channel set and no count
map of the two lexicons the store keeps is refused for its length.

**The guard.** ``tests/test_no_name_carries_a_competition.py`` reads every name the code
declares or uses and every value it spells without a space, in the Python under
``protea/``, ``scripts/``, ``tests/`` and the migrations written from 2026-11-30 on, in
the web's TypeScript and in the keys of its messages. It refuses any that carries a
competition's name unless it is a cited source, an earlier name spelled as a value (never
declared again as a name), or a path listed with the reason it keeps one. Prose is not
read: a docstring, a comment or a sentence may cite a competition.
