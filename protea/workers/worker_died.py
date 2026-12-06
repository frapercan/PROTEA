"""A RUNNING job whose worker process ended while it ran the job is settled at its next claim.

A worker killed mid-operation leaves its job RUNNING and its message unacknowledged; the
broker redelivers the message, most often to the same unit's restarted worker, whose
claim finds the job RUNNING. Until this module that claim returned, the message was
acknowledged without a word, and the job waited for the stale job reaper: its lease
expiry and then the reaper's 45-minute event grace, after which the reaper re-queued it
(at most ``max_lease_requeues`` times) or failed it as ``lease_expired``.

That claim now calls :func:`after_a_lost_claim`. For a RUNNING job that holds a lease
(a deferred coordinator clears its lease on purpose and is left alone), it reads the
claiming process from the job's latest ``job.started``
(:func:`~protea.workers.worker_process.claimer_state`) and:

- **the claimer is gone and the kernel killed it at a memory cgroup's limit**
  (:func:`memory_limit_kill`): the job fails at once (``error_code`` :data:`WORKER_DIED`,
  event :data:`WORKER_DIED_EVENT`) with a message that says so, and is not run again,
  since it would only meet the same limit;
- **the claimer is gone otherwise**: what the reaper would do, done now: the job is
  re-queued (event :data:`WORKER_DIED_EVENT`, level ``warning``) and this delivery claims
  it, while the re-queues the reaper and this module made of it stay below
  ``max_lease_requeues``; past that it fails with :data:`WORKER_DIED`, saying so;
- **the claimer still runs**: the message is handed back once, after at most
  :data:`LOOK_AGAIN_SECONDS` (the consumer's delayed re-publish), so a claimer that was
  dying is looked at again; the next time it is acknowledged as before;
- **nothing is known** (another host, boot or namespace, a start recorded before the
  process fields): as before, the message is acknowledged and the reaper is the backstop.
"""

from __future__ import annotations

import logging
import subprocess
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import update as sa_update
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session

from protea.config.tuning import get_tuning
from protea.core.contracts.operation import RetryLaterError
from protea.core.utils import utcnow
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.workers.stale_job_reaper import WORKER_DIED_EVENT, lease_requeue_attempts
from protea.workers.worker_process import PROCESS_FIELDS, Claimer, claimer_state

logger = logging.getLogger(__name__)

#: The error code of a job whose worker process ended while it ran the job.
WORKER_DIED = "worker_died"

#: How long a message whose claimer still runs waits before it is looked at again, at most
#: (:func:`_look_again_seconds` ends the wait before the worker's shutdown grace).
LOOK_AGAIN_SECONDS = 5

#: How long reading the kernel log may take.
_JOURNAL_SECONDS = 10

#: Jobs whose message this process handed back once because their claimer still ran.
_looked_at_once: set[UUID] = set()


def memory_limit_kill(pid: int, since: datetime) -> str | None:
    """The kernel's record of process ``pid`` killed at a memory cgroup's limit since ``since``.

    Read from this boot's kernel log (``journalctl --dmesg``). The out-of-memory killer's
    summary line, ``oom-kill:constraint=CONSTRAINT_MEMCG,...,task_memcg=<cgroup>,
    task=<name>,pid=<pid>,uid=<uid>``, is the one record that names the process it killed
    and says it killed it at a memory cgroup's limit (a unit's ``MemoryMax``) rather than
    for the machine as a whole (``CONSTRAINT_NONE``); it outlives the unit's restart,
    where the unit's ``Result`` is reset and its new cgroup's ``memory.events`` start
    from zero. None when there is no such line, or when the log cannot be read (no
    ``journalctl``, a user who may not read the kernel's messages, a container): the
    death is then not identified.
    """
    moment = since if since.tzinfo is not None else since.replace(tzinfo=UTC)
    try:
        read = subprocess.run(
            [
                "journalctl",
                "--dmesg",
                "--no-pager",
                "--quiet",
                "--output=cat",
                f"--since=@{int(moment.timestamp()) - 1}",
            ],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=_JOURNAL_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    for line in read.stdout.splitlines():
        if "oom-kill:" in line and "constraint=CONSTRAINT_MEMCG" in line and f",pid={pid}," in line:
            return line.strip()
    return None


def _latest_start(session: Session, job_id: UUID) -> dict[str, Any] | None:
    """The fields of the job's latest ``job.started``, the claim that is running it."""
    started = (
        session.query(JobEvent)
        .filter(JobEvent.job_id == job_id, JobEvent.event == "job.started")
        .order_by(JobEvent.id.desc())
        .first()
    )
    fields = getattr(started, "fields", None)
    return fields if isinstance(fields, dict) else None


def _claimer(started: Mapping[str, Any]) -> dict[str, Any]:
    """The claiming process as ``job.started`` named it, under the names it used there."""
    return {k: started.get(k) for k in ("worker", "host", *PROCESS_FIELDS)}


def _look_again_seconds() -> int:
    """The wait before a message whose claimer still runs is looked at again.

    :data:`LOOK_AGAIN_SECONDS`, cut to end before the worker's shutdown grace. The
    consumer tracks the job while it waits, and a shutdown watchdog armed during the wait
    re-queues or fails the job it tracks once the grace runs out: here a job another
    process runs. A lease renewal by the waiting consumer (every 5 s at the least, 30 s by
    default) would only repeat the live claimer's own.
    """
    grace = get_tuning().worker.worker_shutdown_grace_seconds
    return max(0, min(LOOK_AGAIN_SECONDS, grace - 1))


def _who(started: Mapping[str, Any]) -> str:
    return f"worker {started.get('worker')!s}, pid {started.get('pid')} on {started.get('host')!s}"


def _memcg(kill: str) -> str:
    """The memory cgroup the kernel's line names the killed task in (its unit, at the end)."""
    for part in kill.split(","):
        if part.startswith("task_memcg="):
            return part.split("=", 1)[1]
    return "its memory cgroup"


def memory_limit_message(started: Mapping[str, Any], kill: str) -> str:
    """The error message of a job whose worker the kernel killed at its memory limit."""
    return (
        f"the worker running this job was killed at its memory limit: the kernel's "
        f"out-of-memory killer killed it ({_who(started)}) in {_memcg(kill)}; the job needs "
        "more memory than that limit allows and is not run again"
    )


def ended_message(started: Mapping[str, Any], prior: int, budget: int) -> str:
    """What a job whose worker process ended says, re-queued or, past the budget, failed."""
    if prior < budget:
        return (
            f"the worker process running this job ended while running it ({_who(started)}); "
            f"re-queued at once, attempt {prior + 1} of {budget}"
        )
    return (
        f"the worker process running this job ended while running it ({_who(started)}), "
        f"and the job was already re-queued {prior} time(s), the most allowed "
        f"(max_lease_requeues {budget}); it is not run again"
    )


def _settle(
    session: Session,
    job: Job,
    values: dict[str, Any],
    event: tuple[str, dict[str, Any], str],
) -> bool:
    """Move the RUNNING job to ``values`` unless a claim raced it, and record ``event``.

    Whether it did: the update is conditional on the status and start it read.
    """
    moved: CursorResult[Any] = session.execute(  # type: ignore[assignment]
        sa_update(Job)
        .where(Job.id == job.id, Job.status == JobStatus.RUNNING, Job.started_at == job.started_at)
        .values(**values)
    )
    if moved.rowcount != 1:
        session.rollback()
        return False
    message, fields, level = event
    session.add(
        JobEvent(
            job_id=job.id, event=WORKER_DIED_EVENT, message=message, fields=fields, level=level
        )
    )
    return True


def _fail(session: Session, job: Job, message: str, fields: dict[str, Any]) -> bool:
    return _settle(
        session,
        job,
        {
            "status": JobStatus.FAILED,
            "finished_at": utcnow(),
            "error_code": WORKER_DIED,
            "error_message": message,
        },
        (message, {**fields, "error_code": WORKER_DIED}, "error"),
    )


def _after_a_lost_claim(
    session: Session, job_id: UUID, fail_parent: Callable[[Session, UUID], None]
) -> bool:
    job = session.get(Job, job_id)
    started = None
    if job is not None and job.status == JobStatus.RUNNING and job.leased_until is not None:
        started = _latest_start(session, job_id)
    state = Claimer.UNKNOWN if started is None else claimer_state(started)
    if state is not Claimer.RUNS:
        _looked_at_once.discard(job_id)
    if started is None or job is None or state is Claimer.UNKNOWN:
        return False
    if state is Claimer.RUNS:
        if job_id in _looked_at_once:
            _looked_at_once.discard(job_id)
            return False
        _looked_at_once.add(job_id)
        wait = _look_again_seconds()
        raise RetryLaterError(
            f"the process that claimed job {job_id} still runs ({_who(started)}); "
            f"its message is looked at again once, in {wait} s",
            delay_seconds=wait,
        )
    claimer = _claimer(started)
    since = job.started_at
    kill = None if since is None else memory_limit_kill(int(started["pid"]), since)
    if kill is not None:
        done = _fail(session, job, memory_limit_message(started, kill), claimer)
        requeued = False
    else:
        prior = lease_requeue_attempts(session, job_id)
        budget = get_tuning().worker.max_lease_requeues
        message = ended_message(started, prior, budget)
        counts = {**claimer, "prior_requeues": prior, "max_requeues": budget}
        requeued = prior < budget
        if requeued:
            values = {"status": JobStatus.QUEUED, "started_at": None, "leased_until": None}
            done = _settle(session, job, values, (message, counts, "warning"))
        else:
            done = _fail(session, job, message, counts)
    if not done:
        return False
    if not requeued and job.parent_job_id is not None:
        fail_parent(session, job.parent_job_id)
    session.commit()
    logger.warning(
        "A job's worker process ended while it ran the job: %s. job_id=%s",
        "re-queued" if requeued else "failed",
        job_id,
    )
    return requeued


def after_a_lost_claim(
    factory: Callable[[], Session],
    job_id: UUID,
    fail_parent: Callable[[Session, UUID], None],
) -> bool:
    """Settle a job whose claim found it no longer QUEUED, when its worker process ended.

    What :meth:`~protea.workers.base_worker.BaseWorker.handle_job` calls when its claim
    fails, in a session of its own. True when the job was re-queued, for this delivery to
    claim it now; raises :class:`~protea.core.contracts.operation.RetryLaterError` the
    first time its claimer still runs; False otherwise (failed, or left as it was, the
    message then acknowledged). A check that fails is logged and leaves the job as it was.
    ``fail_parent`` fails a parent whose children all ended without a success.
    """
    session = factory()
    try:
        return _after_a_lost_claim(session, job_id, fail_parent)
    except RetryLaterError:
        raise
    except Exception as exc:
        logger.warning(
            "Could not check whether a RUNNING job's worker process ended. job_id=%s error=%s",
            job_id,
            exc,
        )
        try:
            session.rollback()
        except Exception:
            pass
        return False
    finally:
        session.close()


__all__ = [
    "LOOK_AGAIN_SECONDS",
    "WORKER_DIED",
    "WORKER_DIED_EVENT",
    "after_a_lost_claim",
    "ended_message",
    "memory_limit_kill",
    "memory_limit_message",
]
