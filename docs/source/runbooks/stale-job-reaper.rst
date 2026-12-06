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
``SIGKILL`` or whose interpreter crashes records nothing: its job stays RUNNING and the
broker redelivers the unacknowledged message, most often to the worker systemd
restarts. That worker's claim finds the job RUNNING. If the job holds a lease (a
deferred coordinator clears its lease on purpose and is left alone), the worker reads
the job's latest ``job.started``, which names the claiming process (``pid``,
``process_start_ticks``, ``boot_id``, ``pid_namespace``;
``protea/workers/worker_process.py``), and settles the job at once
(``protea/workers/worker_died.py``):

- **Killed at a memory cgroup's limit.** The claiming process is gone and this boot's
  kernel log holds the out-of-memory killer's line for its pid with
  ``constraint=CONSTRAINT_MEMCG`` (read with ``journalctl --dmesg`` from the job's
  start on). The job fails with ``error_code = 'worker_died'``, event
  ``job.worker_died`` (level ``error``), a message naming the worker, its pid and host
  and the cgroup (the unit) whose limit it met, and it is **not** run again: it would
  only meet the same limit. A parent whose children all ended without a success fails
  as after a child's failure.
- **Ended otherwise** (``SIGKILL``, a crash, a kill the kernel log does not show, the
  kernel's log unreadable). What the reaper would do 45 minutes later, done now: the
  job is re-queued (event ``job.worker_died``, level ``warning``, "re-queued at once,
  attempt n of m") and the worker that received the message claims and runs it. These
  re-queues and the reaper's own count against one budget, ``max_lease_requeues``
  (``lease_requeue_attempts``); past it the job fails with ``worker_died``, saying how
  many times it was re-queued.
- **The claiming process still runs** (a duplicate delivery, a claimer whose broker
  connection dropped): the message is handed back once, after ``LOOK_AGAIN_SECONDS``
  (5 s, through the consumer's delayed re-publish), so a claimer that was dying is
  looked at again; the next delivery is acknowledged as before. The wait ends before
  the worker's shutdown grace (it is cut below a grace of 5 s or less), so a shutdown
  watchdog armed during it never acts on a job another process runs; a lease renewal by
  the waiting consumer could only repeat the live claimer's own.
- **Nothing can be known**, and the message is acknowledged as before, leaving the job
  to the reaper above: a claim recorded on another host, before a reboot, in another
  pid namespace, before these fields were recorded, or by a process in another time
  namespace; a ``/proc`` mounted with ``hidepid``.

**Why the kernel's line.** It is the one record that names the process killed and says
it was killed at a memory cgroup's limit, and it outlives the restart: the restarted
unit's ``Result`` property is reset to ``success`` and its new cgroup's
``memory.events`` starts from zero, while the slice's counters add every unit's kills
and name no process. The systemd journal line of the unit ("The kernel OOM killer
killed some processes in this unit", message id ``fe6faa94e7774663a0da52717891d8ef``)
names the unit but not the process. Reading the kernel's messages needs a user in the
``systemd-journal``, ``adm`` or ``wheel`` group; a worker that cannot read them sees no memory-limit
kill, and its jobs take the re-queue path.

**Containers.** The check needs the claiming process and the worker that receives the
message on one host, kernel boot, pid namespace and time namespace, with a ``/proc``
that belongs to that pid namespace: a process whose ``/proc/self`` does not name its own
pid records no process fields at all. Workers in separate containers (separate pid
namespaces) cannot see each other's processes, and a container without ``journalctl``
or the host's kernel log never identifies a memory-limit kill; their jobs are left to
the reaper as before.

Read what was settled with:

.. code-block:: sql

   SELECT j.id, j.operation, j.status, e.level, e.ts, e.message
   FROM job j
   JOIN job_event e ON e.job_id = j.id AND e.event = 'job.worker_died'
   ORDER BY e.ts DESC;

and confirm a memory-limit kill in the kernel log (``journalctl --dmesg --grep
'oom-kill:constraint=CONSTRAINT_MEMCG'``) and the unit's limit (``systemctl --user show
<worker unit> -p MemoryMax -p MemoryPeak``). To run such a job again, give the worker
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
