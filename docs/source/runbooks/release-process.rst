Release process: trunk + snapshot promotion
===========================================

PROTEA uses two long-lived branches. ``develop`` is the trunk: development
happens there, and the public instance follows it after every merge. ``main``
carries the releases, snapshots of ``develop`` cut on purpose and kept as
archived versions. The model is chosen so that the work merged into
``develop`` reaches the public site at once, while the heavy build machinery
fires only for a release.

The two branches
----------------

``develop`` (trunk, development environment and public instance)
    Every change lands here through a PR (gated by the test / lint / docs /
    integration checks). The development box tracks ``develop`` HEAD and
    redeploys from source (``scripts/manage.sh``), and the public instance
    follows it (next section). A push to ``develop`` runs the cheap test gates
    only: it never builds a container and never publishes a package.

``main`` (archived releases)
    A clean sequence of single-commit snapshots of ``develop``'s tree, versioned
    by release-please. A release tagged from ``main`` is an archived version
    (Zenodo, PyPI, containers). The public instance does not run it.

The public instance follows develop
-----------------------------------

Decided by the author on 2026-11-30: the public instance on the laptop follows
``develop`` and is deployed after every merge, migrations included. Exposing
the best of the development matters more than a quiet instance. The deploy is
agent-farm's develop follower, ``scripts/services/protea-follow-develop.sh``
in that repository, run by a systemd user timer every five minutes; its runbook
is ``scripts/services/README-follow-develop.md`` beside it.

It follows by fast-forward only, and deploys a merge once these gates hold:

* the tip of ``develop`` is at least ten minutes old, so a burst of merges
  lands as one hop;
* every pull request of the hop is green on ``develop``'s required checks,
  read from the pull request's head;
* no message is unacknowledged in the broker, and no job is ``QUEUED`` or
  ``RUNNING`` when the hop changes what the API or a worker loads;
* at least 50 GB are free.

Three kinds of hop stop and wait for the author's approval instead:

* a migration that touches a table over 1 GiB or carries a data statement;
* a package that does not come from git moving in a lock;
* any change under ``docker-compose*``, ``docker/`` or ``deploy/systemd``.

Backups: one baseline dump of the database (the whole schema and every table's
data except ``sequence_embedding``, ``go_prediction``,
``protein_go_annotation`` and ``prediction_score``), kept on the laptop and
copied to the desktop; then a catalog dump of the same shape before every
deploy that carries migrations, checked with ``pg_restore --list``, recorded
with its sha256, the newest five kept.

A deploy moves the declaration (``coordinator`` and ``schema-applied`` in
agent-farm's ``plans/DECLARED-REVISION.txt``) by a pull request of its own,
before it starts the workers, whose revision guard reads it. A failure before
that point puts the previous commit back, its schema included when the
downgrade is safe; a failure after it is held for the author.

Why a snapshot, not a merge
---------------------------

A release is a snapshot of ``develop``'s tree copied wholesale onto ``main`` as
one commit. This is intentional and is not the same as merging the two
histories:

* It is O(1) and conflict-free no matter how far the branches have diverged,
  because nothing is three-way-merged. A ``git merge develop`` would instead
  raise a conflict for every file both branches touched.
* The single clean commit keeps the commit-attribution guard green regardless of
  what is in ``develop``'s history.
* ``main`` stays a readable list of releases rather than a tangle of merges.

Cut a release
-------------

.. code-block:: bash

   scripts/promote.sh           # open the promotion PR
   scripts/promote.sh --auto    # open it and arm auto-merge

``promote.sh`` snapshots ``develop`` onto a ``release/promote-<sha>`` branch,
keeps the release-lineage files (``CHANGELOG.md``, the release-please manifest,
the ``pyproject`` / ``__init__`` version markers) at ``main``'s released version,
and opens the promotion PR. After it merges:

1. release-please opens a release PR on ``main`` (the version bump + changelog).
2. Merge the release PR. This cuts the tag and is the only event that builds and
   publishes containers (``docker.yml`` and the ``*-container.yml`` workflows are
   gated to ``release: published``).
3. If the release PR sits ``BLOCKED`` with no checks running, close and reopen it
   once to re-trigger them (a known release-please quirk).

Where the heavy machinery fires
-------------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Event
     - What runs
   * - PR to ``develop``
     - test / lint / docs / integration gates
   * - Push to ``develop``
     - gates only; the dev box redeploys from source, and the public instance
       follows once the merge passes the develop follower's gates
   * - Promotion PR merged
     - nothing heavy; release-please opens the release PR
   * - Release PR merged (tag)
     - container builds + package publish: an archived version, which the
       public instance does not run

Containers can still be built on demand from any of these workflows through the
``workflow_dispatch`` trigger.
