ADR-D68: The public instance follows develop after every merge
==============================================================

:Status: Accepted (2026-11-30, the author: "Ahora mismo mantener produccion
         estable nos da igual. Queremos tener expuesto lo mejor de nuestro
         desarrollo constantemente").
:Date: 2026-11-30
:Author: Francisco Miguel Perez Canales
:Phase: production: the public instance and the archived releases
:Supersedes: ADR-D44 (continuous local deployment of the LAFA container),
             and the rule of ADR-D60's decision 7 that a merge on ``develop``
             does not move production by itself
:Depends on: ADR-D29 (the release pipeline), ADR-D60 (the revision seal and
             the declared revision)

Context: the public instance served a revision that development had left behind
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

ADR-D60 (decision 7) kept production on its declared revision and its database
until a promotion milestone: a merge on ``develop`` did not move production by
itself. ADR-D44 had proposed a loop that kept a deployment one authorised
redeploy away from the current best. The release runbook said that production
runs a tagged release from ``main``.

Meanwhile the work moved on. The public instance on the laptop served revision
``08f2f447``, while ``develop`` carried the literature ladder, its readings and
five schema migrations that the public database did not have. The public face
of the project showed earlier material, and the work a reader should see lived
only in development.

On 2026-11-30 the author decided that exposing the best of the development, all
the time, matters more than a stable public instance, and that the public
instance is deployed after every merge into ``develop``, migrations included.

Decision
~~~~~~~~

**1. The public instance follows** ``develop``. Every merge into ``develop`` is
deployed to the public instance on the laptop, migrations included. Releases
tagged from ``main`` stay, as archived versions (Zenodo, PyPI, container
images); the public instance does not run them.

**2. A follower deploys, by fast-forward only.** The follower is agent-farm's
``protea-follow-develop``, run by a systemd user timer every five minutes. It
reads the tip of ``develop`` and moves the instance by fast-forward only, so a
burst of merges lands as one hop.

**3. Gates, asked again at every tick, touching nothing.** A hop is deployed
once all of these hold:

- the tip of ``develop`` is at least ten minutes old;
- every pull request of the hop is green on ``develop``'s required checks, read
  from the pull request's head;
- the queues are quiet: no message is unacknowledged in the broker, and no job
  is ``QUEUED`` or ``RUNNING`` when the hop changes what the API or a worker
  loads;
- at least 50 GB are free.

**4. Stops for the author.** Three kinds of hop wait for the author's approval
instead of deploying:

- a migration that touches a table over 1 GiB, carries a data statement, or
  runs SQL the follower's audit cannot read;
- a package that does not come from git moving in a lock (``poetry.lock`` or
  ``apps/web/package-lock.json``);
- any change under ``docker-compose*``, ``docker/`` or ``deploy/systemd/``.

**5. Backups.** One baseline dump of the database, the whole schema and the data
of every table except ``sequence_embedding``, ``go_prediction``,
``protein_go_annotation`` and ``prediction_score``, kept on the laptop and
copied to the desktop. Then a catalog dump of the same shape before every deploy
that carries migrations, read back with ``pg_restore --list`` and recorded with
its sha256; the newest five are kept.

**6. The declaration moves with the deploy.** The follower moves the declared
revision (``coordinator`` and ``schema-applied`` in agent-farm's
``plans/DECLARED-REVISION.txt``) by a pull request of its own before it starts
the workers, whose revision guard reads it. A failure before that point puts
the previous commit back, its schema included when every pending downgrade is
safe; a failure after it is held for the author.

Consequences
~~~~~~~~~~~~

- The public instance shows what ``develop`` holds, a few minutes after each
  merge, so the documentation, the front page and the readings stay current
  with the work.
- A defect merged into ``develop`` reaches the public instance unless a gate or
  a stop holds it. The required checks, the quiet queues and the rollback bound
  the damage; the stability of the public instance is no longer the goal.
- Migrations run on the public database with the hop that carries them. The
  dumps are the way back, and a schema is downgraded only when every pending
  downgrade is safe.
- ``main`` keeps its role in the release pipeline of ADR-D29: a release is a
  snapshot cut on purpose and archived (Zenodo, PyPI, container images), and
  cutting one deploys nothing.
- The release runbook says how the public instance follows ``develop``, and a
  tagged release no longer deploys production.

Alternatives considered
~~~~~~~~~~~~~~~~~~~~~~~

- **Production on a declared revision until a promotion milestone** (ADR-D60,
  decision 7). Rejected by the author on 2026-11-30: it left the public
  instance on work that development had replaced.
- **Deploy tagged releases only.** Rejected: a release is an archive cut on
  purpose; the public instance follows the trunk.
- **One authorised redeploy per promotion** (ADR-D44). Rejected: the follower's
  gates replace the manual redeploy, and the author is asked only at the stops.
- **Deploy every push at once, without gates.** Rejected: a hop waits for green
  required checks, quiet queues and a settled tip.

References
~~~~~~~~~~

- The release runbook, :doc:`/runbooks/release-process`, and its section on how
  the public instance follows ``develop``, added by `PROTEA pull request #1336
  <https://github.com/frapercan/PROTEA/pull/1336>`_.
- The follower, ``scripts/services/protea-follow-develop.sh`` in agent-farm,
  with its checks, its dumps, its timer and its runbook, added by `agent-farm
  pull request #451 <https://github.com/frapercan/agent-farm/pull/451>`_.
