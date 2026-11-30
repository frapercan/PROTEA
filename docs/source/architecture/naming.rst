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

   and commits ``protea/core/semantic_model/concepts.json`` and ``pin.json``.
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
bumped, the check asks each of its pieces to declare it and leave the allowance. It is
empty today: the six concepts proposed for its first 27 pieces are cards of the model
from version 0.2.10, and the job system's probe ``ping`` stays outside the model with
the job tables (``OPERATIONS_OUTSIDE_THE_MODEL``).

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
