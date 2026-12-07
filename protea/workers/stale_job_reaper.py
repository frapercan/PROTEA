# protea/workers/stale_job_reaper.py
"""Periodic reaper that marks long-running jobs as FAILED.

Workers are single-threaded and cannot be interrupted mid-operation without
risking data corruption.  Instead, this lightweight reaper runs on a timer
and transitions any job that has been in RUNNING status for longer than
``timeout_seconds`` to FAILED with error_code ``JobTimeout``.

Progress-aware grace period
---------------------------
Deferred coordinator jobs (e.g. ``compute_embeddings``, ``predict_go_terms``)
may legitimately run longer than ``timeout_seconds`` because the actual work
is done by child batch messages on downstream queues.  Killing these jobs
at the global wall-clock threshold would drop hours of successful work on
the floor.

To avoid that, the reaper applies a second check to every candidate: if the
job has produced any ``JobEvent`` within the last ``stall_seconds`` window,
it is considered *alive* and left in place.  Only truly stalled jobs (no
events for ``stall_seconds``) are marked FAILED.  The hard ``timeout_seconds``
still acts as the lower bound (a job under the timeout is never touched),
so this is strictly more permissive than the previous behaviour.

Event-based liveness backstop (C4 / NFR-INFRA)
----------------------------------------------
The lease heartbeat that keeps ``leased_until`` in the future runs in a
daemon thread.  During long single-threaded GPU/numpy splits (multi-hour
``export_research_dataset`` / ``predict_go_terms`` work whose progress
events are 30-40 min apart) that thread can starve under sustained GIL
contention, so the 120s claim lease lapses on a job that is plainly still
computing.  To stop the reaper re-enqueuing such a healthy job as a phantom
duplicate (an idle worker could then claim the duplicate and run a
CONCURRENT export, risking OOM), a leased candidate whose lease has expired
is still treated as ALIVE when it emitted any ``JobEvent`` within the wider
``event_grace_seconds`` window.  The same grace guards the orphaned-QUEUED
re-publish path.  The ``max_lease_requeues`` / ``max_queue_requeues`` budgets
stay the real backstop for jobs that have genuinely stopped emitting.

A claimer that is gone
----------------------
Every pass also judges the process that claimed each RUNNING job holding a
lease, from the job's latest ``job.started``
(:func:`~protea.workers.worker_process.claimer_state`), whether or not the lease
has expired. A claimer that is gone is settled (:mod:`protea.workers.worker_died`,
event ``job.worker_died``): failed with ``error_code`` ``worker_died`` at once
when the kernel killed it at its own memory cgroup's limit (its log read once per
claim); otherwise re-queued, within the ``max_lease_requeues`` budget the lease
path shares, and failed past it. A job's first death is re-queued at that pass
unless its queue re-queued another first death within ``event_grace_seconds``;
that one, and any later death, waits until the job's last event is older than
the grace. A claimer that runs, or one that cannot be judged here (another host,
boot or pid namespace, a start recorded before the process fields, other start
ticks seen from another time namespace), keeps the lease path above.

Every write is conditional
--------------------------
The reaper moves a RUNNING job only as it read it: ``UPDATE ... WHERE id = :id
AND status = 'running' AND started_at = <the value read>``. A worker that
settled the job between the reaper's read and its write (it succeeded, it was
re-queued on shutdown, a new claim started it) wins: no row matches, and the
reaper records and publishes nothing. A re-queued job is published only once
the pass has committed, and the orphaned-QUEUED sweep of that pass leaves it be.

Usage::

    reaper = StaleJobReaper(session_factory, timeout_seconds=21600)
    reaper.run(interval_seconds=60)  # checks every minute
"""

from __future__ import annotations

import logging
import signal
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import func
from sqlalchemy import update as sa_update
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session, sessionmaker

from protea.core.utils import utcnow
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.queue.publisher import pending_message_count, publish_job
from protea.workers.base_worker import fail_parent_if_no_child_succeeded
from protea.workers.worker_died import (
    WORKER_DIED_EVENT,
    KernelLog,
    MemoryLimitKills,
    first_death_requeues_since,
    kernel_log_since,
    latest_start,
    outcome_of_a_worker_death,
)
from protea.workers.worker_process import Claimer, claimer_state

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StaleJobReaperConfig:
    """Configuration for StaleJobReaper timeout windows and requeue budgets."""

    timeout_seconds: int = 3600
    stall_seconds: int = 1800
    queued_stall_seconds: int = 600
    max_lease_requeues: int = 3
    max_queue_requeues: int = 5
    #: Event-based liveness grace. A RUNNING job whose lease has expired is
    #: still treated as ALIVE (never requeued or failed) if it emitted a
    #: JobEvent within this window. The lease heartbeat is a daemon thread
    #: that can starve under sustained GIL contention during long
    #: single-threaded GPU/numpy splits (events arrive 30-40 min apart),
    #: so a fresh JobEvent is a reliable secondary proof the operation is
    #: still doing work. Defaults to 2700s (45 min) so a job that emits a
    #: progress event every 30-40 min is never mistaken for dead. The
    #: requeue budget (``max_lease_requeues``) remains the real backstop
    #: for genuinely dead jobs that stop emitting entirely.
    event_grace_seconds: int = 2700
    #: ``stall_seconds`` for a DEFERRED coordinator, recognised by its
    #: ``job.dispatched`` event. Its own work is finished when it defers -- the
    #: children do the rest on another queue -- so the silence this measures is
    #: not the coordinator failing to make progress, it is somebody else's pause.
    #: A compute node that cedes its card for two hours leaves the coordinator
    #: without events while nothing is wrong with it. Defaults to 21600s (6h),
    #: the same order as ``timeout_seconds``, rather than the 1800s a job that
    #: is doing its own work gets.
    deferred_stall_seconds: int = 21600

    def to_timedeltas(self) -> tuple[timedelta, timedelta, timedelta, timedelta]:
        """Return (timeout, stall, queued_stall, event_grace) as timedeltas."""
        return (
            timedelta(seconds=self.timeout_seconds),
            timedelta(seconds=self.stall_seconds),
            timedelta(seconds=self.queued_stall_seconds),
            timedelta(seconds=self.event_grace_seconds),
        )


#: What ``base_worker`` writes when an operation returns ``deferred``: the one
#: place that event is emitted, so its presence is the only honest way to tell a
#: coordinator waiting on its own children from a row that predates leasing.
#: Both have ``leased_until IS NULL``, and until this constant was read here the
#: reaper judged them by the same 1800s window.
DISPATCHED_EVENT = "job.dispatched"

#: Event name written every time the reaper re-enqueues a lease-expired job.
#: Counted by :meth:`StaleJobReaper._lease_requeue_attempts` to honour the
#: ``max_lease_requeues`` budget before falling back to ``lease_expired``.
LEASE_REQUEUE_EVENT = "job.lease_expired_requeue"

#: Event written when the reaper gives up after exhausting requeue attempts.
LEASE_EXPIRED_FAILED_EVENT = "job.lease_expired"

# ``WORKER_DIED_EVENT`` (``job.worker_died``, imported above from
# :mod:`protea.workers.worker_died`) is written when the reaper finds the process that
# claimed a RUNNING job gone. Its re-queues count against ``max_lease_requeues`` with the
# lease path's own (:func:`lease_requeue_attempts`).

#: Event written each time the reaper re-publishes a job orphaned in QUEUED
#: (DB row QUEUED but no live broker message, e.g. a delayed-retry message
#: lost when a worker was killed). Counted to honour ``max_queue_requeues``.
QUEUE_STALL_REQUEUE_EVENT = "job.queue_stall_requeue"


def lease_requeue_attempts(session: Session, job_id) -> int:
    """The job's re-queues so far against ``max_lease_requeues``: one budget for both kinds.

    The lease path's re-queues (:data:`LEASE_REQUEUE_EVENT`) and those of a job whose
    claimer was found gone (:data:`WORKER_DIED_EVENT`), so a job is not re-queued more
    often by the two together than by either alone.
    """
    count = (
        session.query(func.count(JobEvent.id))
        .filter(
            JobEvent.job_id == job_id,
            JobEvent.event.in_((LEASE_REQUEUE_EVENT, WORKER_DIED_EVENT)),
        )
        .scalar()
        or 0
    )
    return int(count)


def _moved(session: Session, job: Job, values: dict[str, Any]) -> bool:
    """Write ``values`` to a RUNNING job as the reaper read it, and say whether it matched.

    ``WHERE id = :id AND status = 'running' AND started_at = <the value read>``: a job a
    worker settled or started again since the read is not matched, and the caller records
    and publishes nothing. The session's copy of the job is left as it was read.
    """
    moved: CursorResult[Any] = session.execute(  # type: ignore[assignment]
        sa_update(Job)
        .where(Job.id == job.id, Job.status == JobStatus.RUNNING, Job.started_at == job.started_at)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    return moved.rowcount == 1


def _last_event_ts(session: Session, job_id: UUID) -> datetime | None:
    return session.query(func.max(JobEvent.ts)).filter(JobEvent.job_id == job_id).scalar()


def _waits_for_the_grace(session: Session, job: Job, prior: int, grace_cutoff: datetime) -> bool:
    """Whether a job whose claimer ended, not at its own memory limit, waits for its re-queue.

    A job's first death (``prior`` 0) is re-queued at once, unless its queue re-queued
    another first death since ``grace_cutoff`` (:func:`first_death_requeues_since`); that
    one, and any later death, waits until the job's last event is older than the grace, the
    lease path's spacing. A worker unit restarts on each death, and systemd stops restarting
    it past its start limit (``StartLimitBurst=3`` in 900 s): two jobs of a queue that each
    kill their worker every time die three times before they wait, and both re-queued at
    once they would make the fourth start.
    """
    if prior == 0 and first_death_requeues_since(session, job.queue_name, grace_cutoff) == 0:
        return False
    last_event_ts = _last_event_ts(session, job.id)
    return last_event_ts is not None and last_event_ts > grace_cutoff


def _publish_all(amqp_url: str | None, requeued: list[tuple[str, UUID]]) -> None:
    """Publish the jobs a pass re-queued, once their QUEUED rows are committed."""
    if amqp_url is None:
        return
    for queue_name, job_id in requeued:
        try:
            publish_job(amqp_url, queue_name, job_id)
        except Exception as exc:
            # The row stays QUEUED: the orphaned-QUEUED sweep re-publishes it once its
            # queue is drained, and a sibling consumer that holds a message recovers it.
            logger.error(
                "Re-publish of a re-queued job failed; its row stays QUEUED. job_id=%s error=%s",
                job_id,
                exc,
            )


def _by_queue(jobs: list[Job]) -> dict[str, list[Job]]:
    """Group candidates by the queue they were published to."""
    agrupado: dict[str, list[Job]] = defaultdict(list)
    for job in jobs:
        agrupado[job.queue_name].append(job)
    return dict(agrupado)


def _queue_is_drained(amqp_url: str, queue_name: str, candidates: int) -> bool:
    """True only when the broker holds NOTHING for this queue.

    "Orphaned in QUEUED" is a fact about the BROKER, and until 2026-09-22 this
    module asserted it without ever asking one. Its only evidence was a row
    that had been QUEUED for ``queued_stall`` -- ten seconds short of eleven
    minutes -- and had emitted no recent event. A job waiting its turn behind a
    long one satisfies both.

    It cost seventeen loads in a night. Twenty-two GOA releases were queued
    against a single consumer at prefetch 1, each taking 1.7 hours on average;
    everything behind the head was flagged within ten minutes, republished five
    times and then CANCELLED. Nothing was orphaned. The queue was simply deep,
    which is what a queue is for.

    The check is cheap and exact where it matters: if the broker holds any
    message for this queue, a QUEUED row may well be one of them and nothing is
    republished. Only an empty queue proves that a QUEUED row has nothing to
    pick it up.

    ``None`` -- the broker could not be asked -- returns False, because not
    knowing is not the same as knowing there is nothing, and the wrong guess
    here destroys work.
    """
    pendientes = pending_message_count(amqp_url, queue_name)
    if pendientes is None:
        logger.warning(
            "Skipping orphaned-QUEUED sweep for %s: the broker could not be asked "
            "how many messages it holds, and %d candidate(s) cannot be judged without it.",
            queue_name,
            candidates,
        )
        return False
    if pendientes > 0:
        logger.info(
            "Skipping orphaned-QUEUED sweep for %s: broker holds %d message(s), so the "
            "%d QUEUED row(s) are waiting, not orphaned.",
            queue_name,
            pendientes,
            candidates,
        )
        return False
    return True



class StaleJobReaper:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        amqp_url: str | None = None,
        config: StaleJobReaperConfig | None = None,
        kernel_log: KernelLog | None = None,
    ) -> None:
        self._factory = session_factory
        self._amqp_url = amqp_url
        cfg = config or StaleJobReaperConfig()
        (
            self._timeout,
            self._stall,
            self._queued_stall,
            self._event_grace,
        ) = cfg.to_timedeltas()
        self._deferred_stall = timedelta(seconds=cfg.deferred_stall_seconds)
        self._max_lease_requeues = max(0, int(cfg.max_lease_requeues))
        self._max_queue_requeues = max(0, int(cfg.max_queue_requeues))
        #: Reads the kernel's log for a claimer's memory-limit kill; tests give their own.
        self._memory_limit_kills = MemoryLimitKills(kernel_log or kernel_log_since)
        #: The jobs this pass re-queued, published once it commits.
        self._to_publish: list[tuple[str, UUID]] = []
        self._stop = False

    def run(self, interval_seconds: int = 60) -> None:
        signal.signal(signal.SIGINT, self._handle_stop)
        signal.signal(signal.SIGTERM, self._handle_stop)

        logger.info(
            "StaleJobReaper started. timeout=%ss stall=%ss interval=%ss",
            self._timeout.total_seconds(),
            self._stall.total_seconds(),
            interval_seconds,
        )
        while not self._stop:
            try:
                reaped = self._reap()
                if reaped:
                    logger.info("Reaped %d stale job(s).", reaped)
            except Exception as exc:
                logger.error("Reaper cycle failed: %s", exc)
            time.sleep(interval_seconds)

        logger.info("StaleJobReaper stopped.")

    def _handle_stop(self, *_: object) -> None:
        self._stop = True

    def _reap(self) -> int:
        now = utcnow()
        cutoff = now - self._timeout
        stall_cutoff = now - self._stall
        self._to_publish = []
        self._memory_limit_kills.new_pass()
        session = self._factory()
        try:
            # Every RUNNING job holding a lease, for its claimer's judgment, and the
            # legacy rows past the cutoff. F-OPS-JOBS.1: liveness is tracked by the
            # lease heartbeat column. A RUNNING job whose lease is in the future is
            # treated as alive even if started_at is older than the global timeout
            # (long exports legitimately heartbeat for many hours). Legacy rows that
            # pre-date the leasing column (leased_until IS NULL) still fall back to
            # the started_at cutoff so the reaper keeps recovering them.
            running = (
                session.query(Job)
                .filter(
                    Job.status == JobStatus.RUNNING,
                    (Job.leased_until.isnot(None)) | (Job.started_at < cutoff),
                )
                .all()
            )
            reaped = sum(
                self._reap_running(session, job, now, cutoff, stall_cutoff) for job in running
            )
            reaped += self._reap_orphaned_queued(session, now)
            session.commit()
        except Exception:
            try:
                session.rollback()
            except Exception:
                pass
            raise
        finally:
            session.close()
        requeued, self._to_publish = self._to_publish, []
        _publish_all(self._amqp_url, requeued)
        return reaped

    def _reap_running(
        self, session: Session, job: Job, now: datetime, cutoff: datetime, stall_cutoff: datetime
    ) -> int:
        """One RUNNING job: its claimer judged when it holds a lease, then the lease path.

        A deferred coordinator clears its lease on purpose once its own part is done, so
        whoever claimed it is not judged; nor is a legacy row.
        """
        if job.leased_until is not None:
            started = latest_start(session, job.id)
            if started is not None and claimer_state(started) is Claimer.GONE:
                return self._after_its_claimer_died(session, job, started, now)
            if job.leased_until >= now:
                return 0
        elif job.started_at is None or job.started_at >= cutoff:
            return 0
        return self._reap_one_candidate(session, job, now, stall_cutoff)

    def _after_its_claimer_died(
        self, session: Session, job: Job, started: dict[str, Any], now: datetime
    ) -> int:
        """Settle a RUNNING job whose claimer is gone (:mod:`protea.workers.worker_died`).

        A kill at its own memory limit since the job started fails it at once (the kernel's
        log is read once per claim). Any other end re-queues it once
        :func:`_waits_for_the_grace` lets it, and past the budget fails it.
        """
        since = job.started_at
        kill = None if since is None else self._memory_limit_kills.of_claim(job.id, started, since)
        prior = self._lease_requeue_attempts(session, job.id)
        if kill is None and self._can_requeue(prior):
            if _waits_for_the_grace(session, job, prior, now - self._event_grace):
                return 0
        can_publish = self._amqp_url is not None
        budget = self._max_lease_requeues
        outcome = outcome_of_a_worker_death(started, kill, prior, budget, can_publish, now)
        if not _moved(session, job, outcome.values):
            return 0
        session.add(outcome.event(job.id))
        if outcome.requeues:
            self._to_publish.append((job.queue_name, job.id))
        elif job.parent_job_id is not None:
            fail_parent_if_no_child_succeeded(session, job.parent_job_id)
        logger.warning(
            "A RUNNING job's worker process is gone; job %s. job_id=%s operation=%s",
            "re-queued" if outcome.requeues else "failed",
            job.id,
            job.operation,
        )
        return 1

    def _reap_one_candidate(
        self,
        session: Session,
        job: Job,
        now: datetime,
        stall_cutoff: datetime,
    ) -> int:
        """Recover one stalled candidate. Returns 1 if recovered, 0 if alive or moved since."""
        last_event_ts = (
            session.query(func.max(JobEvent.ts)).filter(JobEvent.job_id == job.id).scalar()
        )
        if job.leased_until is None and self._is_deferred_coordinator(session, job.id):
            if self._deferred_is_waiting(job, now, last_event_ts):
                return 0
        # Legacy ``stall_seconds`` grace: only honoured when the row has
        # no lease (pre-F-OPS-JOBS.1). A legacy row that has not emitted any
        # event inside the stall window is stalled.
        elif job.leased_until is None and last_event_ts is not None and last_event_ts > stall_cutoff:
            logger.debug(
                "Reaper skipped live legacy job. job_id=%s operation=%s last_event=%s",
                job.id,
                job.operation,
                last_event_ts,
            )
            return 0

        # Event-based liveness backstop for LEASED jobs (C4 / NFR-INFRA).
        # The lease heartbeat runs in a daemon thread that can starve under
        # sustained GIL contention during long single-threaded GPU/numpy
        # splits, so ``leased_until`` can lapse on a job that is plainly
        # still working. A JobEvent emitted within ``event_grace`` is a
        # reliable secondary liveness signal: a job that is emitting
        # progress is alive and must NOT be requeued (a duplicate message
        # could be claimed by an idle worker -> concurrent export -> OOM).
        # The requeue budget below stays the backstop for jobs that have
        # genuinely stopped emitting.
        event_grace_cutoff = now - self._event_grace
        if (
            job.leased_until is not None
            and last_event_ts is not None
            and (last_event_ts > event_grace_cutoff)
        ):
            logger.info(
                "Reaper skipped lease-expired job with recent event "
                "(heartbeat starved but operation alive). "
                "job_id=%s operation=%s last_event=%s leased_until=%s",
                job.id,
                job.operation,
                last_event_ts,
                job.leased_until,
            )
            return 0

        prior_requeues = self._lease_requeue_attempts(session, job.id)
        if self._can_requeue(prior_requeues):
            moved = self._requeue_lease_expired(session, job, now, prior_requeues, last_event_ts)
        else:
            moved = self._fail_lease_expired(session, job, now, prior_requeues, last_event_ts)
        return 1 if moved else 0

    def _reap_orphaned_queued(self, session: Session, now: datetime) -> int:
        """Re-publish jobs orphaned in QUEUED with no live broker message.

        A job can end up QUEUED in the DB with nothing to pick it up: a
        delayed-retry message lost when a worker was killed, or a re-publish
        that failed after a lease expiry. ``_claim_job`` only ever flips a
        row out of QUEUED via an atomic ``WHERE status='queued'`` UPDATE, so
        re-publishing such a job can never double-execute it (a duplicate
        message simply finds the row already claimed and returns).

        Only rows stalled for ``queued_stall`` with no recent JobEvent are
        touched, so actively-retrying jobs (which keep emitting
        ``job.retry_later``) are left alone. A per-job cap stops a genuinely
        unrunnable job from being re-published forever; once spent it is left
        QUEUED for an operator rather than failed (failing a recoverable job
        is worse than leaving it parked).
        """
        if self._amqp_url is None:
            return 0
        queued_cutoff = now - self._queued_stall
        candidates = (
            session.query(Job)
            .filter(Job.status == JobStatus.QUEUED, Job.created_at < queued_cutoff)
            .all()
        )
        # A job this pass re-queued reads QUEUED here, before the commit, and its new event
        # may not be visible (no autoflush): it is published once the pass commits.
        requeued_here = {job_id for _, job_id in self._to_publish}
        candidates = [job for job in candidates if job.id not in requeued_here]
        recovered = 0
        for queue_name, jobs in _by_queue(candidates).items():
            if not _queue_is_drained(self._amqp_url, queue_name, len(jobs)):
                continue
            recovered += sum(
                self._try_republish_orphaned_queued_job(session, job, queued_cutoff, now)
                for job in jobs
            )
        return recovered

    def _queued_job_is_alive(
        self,
        job: Job,
        last_event_ts: datetime | None,
        queued_cutoff: datetime,
        now: datetime,
    ) -> bool:
        """Return True when an orphaned-QUEUED candidate is still alive.

        Two guards, either of which spares the row from re-publish:

        - ``queued_stall``: the row was created (or last emitted) inside the
          short queued-stall window, so it is freshly queued / still emitting.
        - ``event_grace`` (C4 / NFR-INFRA): a job flipped back to QUEUED by the
          lease-requeue path (or one whose real worker is still mid-flight
          after a heartbeat starve) can keep emitting JobEvents 30-40 min
          apart. The much shorter ``queued_stall`` window would otherwise
          re-publish a DUPLICATE message while the original worker is still
          computing, risking a concurrent export and OOM. Honour the wider
          ``event_grace`` window so a job with ANY recent event is left alone;
          only genuinely silent QUEUED rows are re-published.
        """
        ref_ts = last_event_ts or job.created_at
        if ref_ts > queued_cutoff:
            return True  # still emitting / freshly created: not orphaned
        if last_event_ts is not None and last_event_ts > (now - self._event_grace):
            logger.debug(
                "Reaper skipped QUEUED job with recent event (still alive). "
                "job_id=%s operation=%s last_event=%s",
                job.id,
                job.operation,
                last_event_ts,
            )
            return True
        return False

    def _try_republish_orphaned_queued_job(
        self, session: Session, job: Job, queued_cutoff: datetime, now: datetime
    ) -> int:
        """Try to republish one orphaned QUEUED job. Returns 1 if published, 0 if skipped."""
        assert self._amqp_url is not None  # guarded by _reap_orphaned_queued caller
        last_event_ts = (
            session.query(func.max(JobEvent.ts)).filter(JobEvent.job_id == job.id).scalar()
        )
        if self._queued_job_is_alive(job, last_event_ts, queued_cutoff, now):
            return 0

        prior = (
            session.query(func.count(JobEvent.id))
            .filter(
                JobEvent.job_id == job.id,
                JobEvent.event == QUEUE_STALL_REQUEUE_EVENT,
            )
            .scalar()
            or 0
        )
        if prior >= self._max_queue_requeues:
            return 0  # budget spent; leave QUEUED for manual recovery

        session.add(
            JobEvent(
                job_id=job.id,
                event=QUEUE_STALL_REQUEUE_EVENT,
                message=(
                    f"Orphaned in QUEUED; re-published attempt "
                    f"{int(prior) + 1}/{self._max_queue_requeues}"
                ),
                fields={
                    "prior_requeues": int(prior),
                    "queue": job.queue_name,
                    "last_event_ts": (last_event_ts.isoformat() if last_event_ts else None),
                },
                level="warning",
            )
        )
        try:
            publish_job(self._amqp_url, job.queue_name, job.id)
            logger.warning(
                "Re-published orphaned QUEUED job. job_id=%s operation=%s queue=%s attempt=%d/%d",
                job.id,
                job.operation,
                job.queue_name,
                int(prior) + 1,
                self._max_queue_requeues,
            )
            return 1
        except Exception as exc:
            logger.error(
                "Re-publish of orphaned QUEUED job failed. job_id=%s error=%s", job.id, exc
            )
            return 0

    def _deferred_is_waiting(
        self, job: Job, now: datetime, last_event_ts: datetime | None
    ) -> bool:
        """Whether a deferred coordinator is inside its own, much longer window.

        A DEFERRED COORDINATOR IS NOT A LEGACY ROW, and until this method existed
        both were judged by ``stall_seconds``. ``leased_until IS NULL`` names two
        different things: a row written before the leasing column, and a
        coordinator that cleared its lease on purpose because its own work is
        done and its children carry the rest on another queue (``base_worker``
        sets ``job.leased_until = None`` once ``result.deferred``, with a comment
        saying the event path is what should keep it alive).

        For the second one, silence measures ANOTHER machine's pause. Measured:
        ``b185a6d0`` started 2026-10-30 at 11:26 and was failed here at 17:26,
        six hours to the minute, with ``error_code = lease_expired``; seven of
        its batches were then discarded on 10-31 as ``parent_not_running``. The
        compute node cedes its card for two and three hours at a time, four
        times the 1800s a coordinator doing its own work is allowed, so that
        window was never the right size for this shape of job.

        Returning False does not fail anything: the caller falls through to the
        same ladder as any other candidate, so this is a window and not an
        exemption.
        """
        if last_event_ts is not None and last_event_ts > now - self._deferred_stall:
            logger.debug(
                "Reaper skipped deferred coordinator inside its own window. "
                "job_id=%s operation=%s last_event=%s window=%ss",
                job.id,
                job.operation,
                last_event_ts,
                self._deferred_stall.total_seconds(),
            )
            return True
        logger.warning(
            "Deferred coordinator silent past its window; falling through to the "
            "requeue ladder. job_id=%s operation=%s last_event=%s window=%ss",
            job.id,
            job.operation,
            last_event_ts,
            self._deferred_stall.total_seconds(),
        )
        return False

    def _is_deferred_coordinator(self, session: Session, job_id) -> bool:
        """Whether this job ever deferred, which is the only record that it did.

        One ``EXISTS`` against ``ix_job_event_job_id_event``, which covers
        ``(job_id, event)``, so this costs an index probe per candidate and
        candidates are rare by construction.
        """
        return (
            session.query(JobEvent.id)
            .filter(JobEvent.job_id == job_id, JobEvent.event == DISPATCHED_EVENT)
            .first()
            is not None
        )

    def _lease_requeue_attempts(self, session: Session, job_id) -> int:
        """Count prior re-enqueues for ``job_id`` (:func:`lease_requeue_attempts`)."""
        return lease_requeue_attempts(session, job_id)

    def _can_requeue(self, prior_requeues: int) -> bool:
        """Return True when re-enqueue should be tried for this attempt.

        Re-enqueue requires (a) an AMQP URL so the publisher can put the
        job back on its source queue, and (b) the prior re-enqueue count
        being strictly below ``max_lease_requeues``. The cap prevents an
        infinitely flapping job from looping through reap/dispatch
        forever; once exhausted the job lands in FAILED with error_code
        ``lease_expired`` so an operator can intervene.
        """
        if self._amqp_url is None:
            return False
        return prior_requeues < self._max_lease_requeues

    def _requeue_lease_expired(
        self,
        session: Session,
        job: Job,
        now: datetime,
        prior_requeues: int,
        last_event_ts: datetime | None,
    ) -> bool:
        """Flip a lease-expired job back to QUEUED, published once the pass commits.

        Whether it did: a job that moved since the reaper read it is left as it is.
        """
        assert self._amqp_url is not None  # guarded by ``_can_requeue``
        values = {"status": JobStatus.QUEUED, "started_at": None, "leased_until": None}
        if not _moved(session, job, values):
            return False
        session.add(
            JobEvent(
                job_id=job.id,
                event=LEASE_REQUEUE_EVENT,
                message=(
                    f"Lease expired; re-enqueued attempt "
                    f"{prior_requeues + 1}/{self._max_lease_requeues}"
                ),
                fields={
                    "prior_requeues": prior_requeues,
                    "max_requeues": self._max_lease_requeues,
                    "last_event_ts": (last_event_ts.isoformat() if last_event_ts else None),
                },
                level="warning",
            )
        )
        logger.warning(
            "Re-enqueuing lease-expired job. job_id=%s operation=%s queue=%s attempt=%d/%d",
            job.id,
            job.operation,
            job.queue_name,
            prior_requeues + 1,
            self._max_lease_requeues,
        )
        self._to_publish.append((job.queue_name, job.id))
        return True

    def _fail_lease_expired(
        self,
        session: Session,
        job: Job,
        now: datetime,
        prior_requeues: int,
        last_event_ts: datetime | None,
    ) -> bool:
        """Mark a job FAILED with ``lease_expired`` after the requeue budget is spent.

        Whether it did: a job that moved since the reaper read it is left as it is.
        """
        message = (
            f"Lease expired after {prior_requeues} re-enqueue attempt(s) "
            f"(max={self._max_lease_requeues}); no heartbeat in "
            f"{self._timeout.total_seconds():.0f}s window."
        )
        values = {
            "status": JobStatus.FAILED,
            "finished_at": now,
            "error_code": "lease_expired",
            "error_message": message,
        }
        if not _moved(session, job, values):
            return False
        session.add(
            JobEvent(
                job_id=job.id,
                event=LEASE_EXPIRED_FAILED_EVENT,
                message=message,
                fields={
                    "prior_requeues": prior_requeues,
                    "max_requeues": self._max_lease_requeues,
                    "timeout_seconds": self._timeout.total_seconds(),
                    "stall_seconds": self._stall.total_seconds(),
                    "last_event_ts": (last_event_ts.isoformat() if last_event_ts else None),
                },
                level="error",
            )
        )
        logger.warning(
            "Marking lease-expired job FAILED. job_id=%s operation=%s started_at=%s last_event=%s",
            job.id,
            job.operation,
            job.started_at,
            last_event_ts,
        )
        return True
