Measuring cost
==============

Every number in this chapter can be measured again from records the platform
already writes. This page says where those records are and how to read them,
and how to profile a worker when the records are not enough.

.. contents:: On this page
   :local:
   :depth: 1

Job events
----------

Every job writes events to the ``job_event`` table: ``ts`` (stamped by Postgres
when the event is written, not by the emitting process), ``level``, ``event``,
``message`` and ``fields`` (JSON). A job starts with ``job.started`` (host,
Python, worker, code revision) and ``provenance.libraries`` (the versions it
ran with), then writes one event per phase. The time between two consecutive
events is the duration of the phase between them.

.. code-block:: sql

   SELECT ts, event, fields
   FROM   job_event
   WHERE  job_id = '<job uuid>'
   ORDER  BY ts;

The same list is served by ``GET /v1/jobs/{job_id}/events``. Phase events used
in this chapter:

- ``evaluate_prediction_set``: ``computing_delta``, ``start``, ``writing_predictions``,
  ``score_scale``, ``evaluating`` and ``setting_done`` per setting,
  ``artifacts_uploaded``;
- ``run_homology_transfer``: ``inputs`` (hits and targets gathered) and ``done``;
- ``compare_paired_panels``: ``start`` (resamples), one ``pairing`` and one
  ``panel`` per cell, and the Monte Carlo error in the job's result.

A prediction batch reports only its total (queries, predictions, elapsed
seconds); its phases are read from the worker's journal.

Worker journals
---------------

Each development worker is a systemd unit that logs JSON lines:

.. code-block:: bash

   journalctl --user -u 'protea-dev-worker@protea.predictions.batch' \
       --since '2026-11-29 16:30' -o cat

- The prediction batch worker logs ``loading_reference``,
  ``load_references_done`` (with the donors and whether the pool came from the
  bank shards or the disk cache), ``per_aspect_all_done`` and each batch's done
  line: the pool, aspect and batch times of :doc:`retrieval` come from these.
- The evaluations worker carries the evaluator's own lines: ``obo parsed``,
  ``ground truth parsed``, ``pred_parser propagated`` per aspect and
  ``compute_metrics`` with the kernel's time.
- The consumer's ``Job finished`` line gives the time a job held the worker,
  rounded up by the job pump's 5 s cycle.

Cluster stage records
---------------------

A file stage on the cluster writes, next to its outputs:

- **a shard record** per shard: ``shard``, ``rows``, ``seconds``, ``sha256``,
  ``run``;
- **a run record** per job: ``budget``, ``environment`` (card, host and
  software versions), ``range``, ``shards_done``, ``shards_left``,
  ``stopped_for_time`` and ``seconds``;
- **a pilot record**: the measured slices (sequences, residues, mean length,
  seconds, rates) and the projection (hours, seconds per shard, ranges);
- **a manifest**: the shards' sha256 and the bank's identity.

A rate by length, as in :doc:`lexicon_decoder`, is the shard records joined with
the population's ``shards.json`` (each shard's residues and rows): the mean
length is residues over rows, and the rate is the band's residues over its
seconds. The cluster's accounting gives each job's state, exit code and
elapsed time:

.. code-block:: bash

   sacct -X -n -P -j <job ids> --format=JobID,State,ExitCode,ElapsedRaw

Each job log ends with a ``peak memory`` line for the host side.

Memory
------

Every development worker has a memory ceiling with no swap, so a job that does
not fit fails at once and says so. A unit's current and peak memory:

.. code-block:: bash

   systemctl --user show protea-dev-worker@protea.evaluations \
       -p MemoryCurrent -p MemoryPeak -p MemoryMax

The toy ladder's driver also samples the worker's memory while each job runs
and keeps the samples, and the peak, in its state file.

Profiles
--------

**On a cluster card.** The cut was profiled by running the decoder on one pilot
slice under ``torch.profiler`` and recording the plain and profiled wall times,
the kernel time and its share, and the top operations by card and by host time
(record ``profile-shard-516.json``, :doc:`lexicon_decoder`). Batch budgets were
measured by cutting the same eight pilot slices under each budget and recording
the rate, the card's peak memory and each table's sha256, so a speed-up that
changes bytes is seen at once.

**A worker on the development node.** The optional profiling group installs
``scalene`` and ``py-spy``:

.. code-block:: bash

   poetry install --with profiling
   # dispatch exactly one job to the queue, then profile its worker:
   poetry run scalene --cpu --gpu --memory scripts/worker.py --queue protea.training
   # or sample a running worker without stopping it:
   py-spy record --pid <worker pid>

The worker is a continuous consumer, so a profile also contains its idle wait on
the queue; stop it with Ctrl+C once the job has finished. There is no
command-line runner for a single job; ``BaseWorker.handle_job(job_id)`` in
``protea/workers/base_worker.py`` is the internal entry point.

Rules for a number in this chapter
----------------------------------

- Name the record it was read from, with its job, revision or date.
- Mark anything derived from code, arithmetic or generated data as inferred or
  as an estimate.
- Say the units: GB is 10\ :sup:`9` bytes, GiB 2\ :sup:`30`; a rate in residues
  per second counts the residues of the sequences read.
- When a number changes as a run progresses, give the time it was read.
