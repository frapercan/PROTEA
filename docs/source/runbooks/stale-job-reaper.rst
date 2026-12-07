Stale Job Reaper
================

``StaleJobReaper`` (``protea/workers/stale_job_reaper.py``) runs on a
60-second timer and transitions stuck RUNNING jobs to FAILED. It applies
two thresholds:

- ``timeout_seconds`` (default 21600s / 6 h): a job must have been running
  longer than this before the reaper considers it a candidate.
- ``stall_seconds`` (default 1800s / 30 min): even if the wall-clock threshold
  is exceeded, the reaper skips jobs that have emitted a ``JobEvent`` row
  within the last stall window (coordinator jobs legitimately run for hours
  while child batch messages make forward progress).

Both thresholds are configurable via tuning knobs
``PROTEA_TUNING__WORKER__REAPER_MAIN_TIMEOUT_SECONDS`` and
``PROTEA_TUNING__WORKER__REAPER_STALL_SECONDS``.

Symptoms
--------

- ``GET /jobs?status=running`` returns jobs whose ``started_at`` is many hours
  in the past and whose ``finished_at`` is ``null``.
- Workers appear idle in ``bash scripts/manage.sh status`` (no CPU / GPU
  activity) yet the DB still shows a RUNNING job.
- ``logs/worker-reaper.log`` emits repeated ``Reaper cycle failed`` errors,
  meaning the reaper itself has crashed.
- A job transitions to FAILED with ``error_code = "JobTimeout"`` unexpectedly
  fast, indicating thresholds may be set too aggressively.

Diagnosis
---------

1. **Identify stuck jobs:**

   .. code-block:: sql

      -- Jobs RUNNING for more than 1 hour
      SELECT id, operation, status, started_at,
             EXTRACT(EPOCH FROM (now() - started_at))/3600 AS hours_running
      FROM job
      WHERE status = 'running'
        AND started_at < now() - interval '1 hour'
      ORDER BY started_at;

2. **Check the most recent JobEvent for each candidate:**

   .. code-block:: sql

      -- Last activity timestamp per stuck job
      SELECT j.id, j.operation, j.started_at,
             max(je.ts) AS last_event_ts,
             EXTRACT(EPOCH FROM (now() - max(je.ts)))/60 AS minutes_silent
      FROM job j
      LEFT JOIN job_event je ON je.job_id = j.id
      WHERE j.status = 'running'
        AND j.started_at < now() - interval '1 hour'
      GROUP BY j.id, j.operation, j.started_at
      ORDER BY last_event_ts;

3. **Inspect reaper logs:**

   .. code-block:: bash

      bash scripts/manage.sh logs reaper
      # or tail directly:
      tail -100 logs/worker-reaper.log

4. **Confirm the reaper process is alive:**

   .. code-block:: bash

      bash scripts/manage.sh status
      # Look for: worker-reaper  running

5. **Check current tuning values** (defaults shown if no override):

   .. code-block:: bash

      poetry run python -c "
      from protea.config.tuning import get_tuning
      w = get_tuning().worker
      print('timeout:', w.reaper_main_timeout_seconds, 's')
      print('stall:  ', w.reaper_stall_seconds, 's')
      "

Fix
---

1. **If the reaper worker is dead, restart it:**

   .. code-block:: bash

      bash scripts/manage.sh stop
      bash scripts/manage.sh start
      # The reaper is started automatically as 'worker-reaper'.

   Or restart only the reaper without cycling the whole stack:

   .. code-block:: bash

      # Stop existing reaper if any
      pkill -f "worker.py --queue reaper" || true
      # Start a new one
      poetry run python scripts/worker.py --queue reaper \
          >> logs/worker-reaper.log 2>&1 &

2. **If the reaper is running but has not yet fired** (job is under the
   ``timeout_seconds`` threshold): wait, or manually force-fail the job
   if you are certain it is stuck:

   .. code-block:: sql

      UPDATE job
      SET status      = 'failed',
          finished_at  = now(),
          error_code   = 'ManualTimeout',
          error_message = 'Manually marked FAILED by operator'
      WHERE id = '<job-uuid>'
        AND status = 'running';

      INSERT INTO job_event (job_id, ts, level, event, message, fields)
      VALUES (
          '<job-uuid>',
          now(),
          'error',
          'job.timeout',
          'Manually marked FAILED by operator',
          '{}'::jsonb
      );

3. **If the thresholds are too aggressive** for your workload, increase them
   via environment variables before restarting the reaper:

   .. code-block:: bash

      export PROTEA_TUNING__WORKER__REAPER_MAIN_TIMEOUT_SECONDS=172800  # 48h
      export PROTEA_TUNING__WORKER__REAPER_STALL_SECONDS=3600           # 1h
      poetry run python scripts/worker.py --queue reaper >> logs/worker-reaper.log 2>&1 &

4. **Verify the fix:**

   .. code-block:: sql

      -- Confirm no jobs remain stuck
      SELECT count(*) FROM job
      WHERE status = 'running'
        AND started_at < now() - interval '1 hour';

   .. code-block:: bash

      # Watch reaper log for "Reaped N stale job(s)." or "Reaper skipped live job."
      tail -f logs/worker-reaper.log

A worker process that ends while it runs a job
-----------------------------------------------

A worker the kernel kills (its unit's ``MemoryMax`` reached), that receives
``SIGKILL`` or whose interpreter crashes records nothing: its job stays RUNNING with a
lease nobody renews. The broker redelivers the unacknowledged message, most often to
the worker systemd restarts, whose claim finds the job RUNNING and acknowledges the
message without running it, as before.

``job.started`` records the claiming process: ``pid``, ``process_start_ticks``,
``boot_id`` and ``pid_namespace`` (``protea/workers/worker_process.py``; all four are
empty when the process's ``/proc/self`` does not name its own pid). Every pass (60 s),
the reaper reads the latest ``job.started`` of each RUNNING job that holds a lease (a
deferred coordinator clears its lease on purpose and is not judged) and judges that
claimer. It judges only a claimer that ran on the reaper's own host, kernel boot and
pid namespace and recorded its pid, start ticks and boot id. Any other claim is
*unknown*, and the job keeps the lease path above. The judgment:

- ``kill(pid, 0)`` fails with ``ESRCH``: no process holds the pid, and the claimer is
  **gone**. ``EPERM`` means a process holds it (another user's). Whether a pid is held
  is never inferred from ``/proc``, where a ``hidepid`` mount hides other users'
  processes.
- The process holding the pid has exited (state ``Z``) and ``/proc/<pid>/task`` holds no
  task but its leader: **gone**. A process whose leader thread exited while other
  threads run also shows ``Z``, and it is judged by its start ticks.
- Its start ticks (``/proc/<pid>/stat``, field 22) equal the recorded ones: the claimer
  **runs**, and the job keeps the lease path.
- Other start ticks: the pid was handed out again and the claimer is **gone**, provided
  the process holding it shares the reaper's time namespace. ``/proc`` shifts start
  times by the reader's time namespace, so otherwise the result is *unknown*. The time
  namespace matters only when the start ticks differ.
- A stat file or task list the reaper cannot read for a pid that exists (another user's
  process under ``hidepid``) is *unknown*.

A claimer that is gone settles the job at that pass (``protea/workers/worker_died.py``,
event ``job.worker_died``):

- **Killed at its own memory limit.** This boot's kernel log, from the job's
  ``started_at`` on, holds the out-of-memory killer's summary for the claimer's pid,
  ``oom-kill:constraint=CONSTRAINT_MEMCG,...,oom_memcg=<cgroup>,task_memcg=<cgroup>,
  task=<name>,pid=<pid>,uid=<uid>``, and its two cgroups are the same: the cgroup whose
  limit was met is the one the worker ran in, its unit (the pid is the last ``,pid=``
  before ``,uid=``, since a task's name may itself hold ``,pid=``). The job fails at
  once with ``error_code = 'worker_died'``, level ``error``, and a message naming the
  worker, its pid and host and that cgroup ("killed at its own memory limit"). It is
  **not** run again: it would only meet the same limit. A parent whose children all
  ended without a success fails, as after any child's failure.
- **Any other end** (``SIGKILL``, a crash, a kill the kernel log does not show, a kill
  at an ancestor's limit, a victim's line without its summary). The job is re-queued
  with a neutral message ("re-queued, attempt n of m", level ``warning``). Its first
  death (no earlier ``job.worker_died`` or lease re-queue) is re-queued at that pass,
  unless the same queue re-queued another job's first death within
  ``event_grace_seconds`` (45 minutes): **per queue**, at most one first death is
  re-queued at once within the grace. That one, and any later death, waits until the
  job's last event is older than the grace, the lease path's spacing. A worker's unit
  restarts after each death, and systemd stops restarting it past its start limit
  (``StartLimitBurst=3`` in ``StartLimitIntervalSec=900``, with ``RestartSec=30``). A job
  that kills its worker every time dies twice, then waits. Two such jobs in one queue
  die three times, the first claim of each and one re-queue, and the other re-queue
  waits: re-queued at once, it would be the fourth start. The per-queue count is read
  from the stored ``job.worker_died`` events of the queue's jobs inside the grace (level
  ``warning``, ``prior_requeues`` 0), the pass's own included; no field or setting of
  its own. These re-queues and the lease path's share ``max_lease_requeues``, and both
  events count (``lease_requeue_attempts``). Past the budget the job fails with
  ``worker_died``, a neutral message saying how many times it was re-queued, and the
  same parent rule. A reaper without a broker fails the job the same way.

**Only the unit's own limit fails the job at once.** A slice can hold less than its
units together: the dev slice has ``MemoryMax=50G`` over workers capped at 44G, 16G and
16G. When a slice meets its limit, the kernel kills a task in one of its units, and the
summary names the slice as ``oom_memcg`` and the worker's unit as ``task_memcg``. That
job may well fit its own unit, so its death is an ordinary one. The victim's line,
``Memory cgroup out of memory: Killed process <pid> (<name>)``, names no cgroup, and the
kernel limits the rate of the summary and not of the victim's line: a victim's line
without its summary is an ordinary death too.

The kernel log is read with ``journalctl --dmesg``, once per claim: at the pass that
first finds the claimer gone. The answer is kept in the reaper's memory, by job, pid and
start ticks, for as long as each pass asks for it again (a later death waiting for the
grace); a restarted reaper reads again. It is read only when the reaper runs in the
initial pid namespace: the kernel's log names a process by its pid there, which is the
pid a worker in that namespace records. When ``journalctl`` is missing, exits non-zero,
or cannot read the kernel's messages (a user outside the ``systemd-journal``, ``adm``
and ``wheel`` groups reads only his own journal), the reaper says so in one log line per
process, and every death takes the re-queue of any other end.

**Every write is conditional.** The reaper moves a RUNNING job only as it read it,
``UPDATE job ... WHERE id = :id AND status = 'running' AND started_at = <the value
read>``, on this path and on the lease path alike. A worker that settles the job
between the reaper's read and its write (it succeeds, it is re-queued on shutdown, a new
claim starts it) wins: no row matches, and the reaper records and publishes nothing. A
re-queued job is published once, after the pass commits. The orphaned-QUEUED sweep of
the same pass leaves the jobs that pass re-queued: their rows read QUEUED before the
commit, and under the sessions production gives the reaper (no autoflush) their new
events are not visible to the sweep yet. A publish that fails leaves the row QUEUED for
the sweep of a later pass.

**Why the kernel's summary.** It is the one record that names the process killed, the
cgroup whose limit was met and the cgroup the process ran in, and it outlives the
restart: the restarted
unit's ``Result`` property is reset to ``success`` and its new cgroup's
``memory.events`` starts from zero, while the slice's counters add every unit's kills
and name no process. The systemd journal line of the unit ("The kernel OOM killer
killed some processes in this unit", message id ``fe6faa94e7774663a0da52717891d8ef``)
names the unit but not the process.

**Containers.** A job is judged only when its claimer ran on the reaper's host, kernel
boot and pid namespace, so workers in containers with pid namespaces of their own keep
the lease path. A reaper in a container without ``journalctl`` or the host's kernel log
never identifies a memory-limit kill, and every death it finds takes the re-queue of
any other end.

Read what was settled with:

.. code-block:: sql

   SELECT j.id, j.operation, j.status, e.level, e.ts, e.message
   FROM job j
   JOIN job_event e ON e.job_id = j.id AND e.event = 'job.worker_died'
   ORDER BY e.ts DESC;

and confirm a memory-limit kill in the kernel log (``journalctl --dmesg --grep
'oom-kill:constraint=CONSTRAINT_MEMCG'``: ``oom_memcg`` and ``task_memcg`` both the
worker's unit) and the unit's limit (``systemctl --user show <worker unit> -p MemoryMax
-p MemoryPeak``). To run such a job again, give the worker
more memory or the job less to hold, and submit it anew.

Prevention
----------

- Keep the reaper worker in the process table at all times. The
  ``manage.sh start`` command launches it as ``worker-reaper``.
- Monitor the ``job`` table for long-running RUNNING rows via a cron or
  alerting query; the presence of RUNNING jobs older than 2x
  ``timeout_seconds`` indicates the reaper has crashed.
- Coordinator operations (``compute_embeddings``, ``predict_go_terms``)
  emit child ``JobEvent`` rows regularly. If a coordinator goes silent,
  inspect the child batch queue (``protea.embeddings.batch``,
  ``protea.predictions.batch``) for depth or OOM events before concluding
  that the coordinator itself is stuck.
- Related source: ``protea/workers/stale_job_reaper.py``,
  ``protea/config/tuning.py`` (``WorkerTuning``).
