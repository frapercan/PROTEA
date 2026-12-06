"""A RUNNING job whose worker died while it ran the job fails at once, and never runs again.

A worker killed mid-operation (most often by the kernel at its unit's memory limit)
leaves its job RUNNING and its message unacknowledged; the broker redelivers the message
to the restarted worker, whose claim finds the job RUNNING. That claim calls
:func:`fail_job_whose_worker_died`, which fails the job when the process its latest
``job.started`` names is known to be gone
(:func:`~protea.workers.worker_process.claiming_process_gone`).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import update as sa_update
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session

from protea.core.utils import utcnow
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.workers.worker_process import claiming_process_gone, this_process

if TYPE_CHECKING:
    from protea.workers.base_worker import WorkerConfig

logger = logging.getLogger(__name__)

#: The error code of a job whose worker died while it ran the job.
WORKER_DIED = "worker_died"

#: The event that records it, at level ``error``.
WORKER_DIED_EVENT = "job.worker_died"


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


def worker_died_message(started: dict[str, Any]) -> str:
    """What the job's ``error_message`` says: which worker died, and the likely cause."""
    return (
        f"the worker running this job died while running it: worker {started.get('worker')!s} "
        f"(pid {started.get('pid')} on {started.get('host')!s}) is gone, most likely killed at "
        "its memory limit by the kernel's out-of-memory killer; the job is not run again"
    )


def fail_job_whose_worker_died(
    session: Session,
    job_id: UUID,
    worker: str,
    fail_parent: Callable[[Session, UUID], None],
) -> bool:
    """Fail ``job_id`` when its claiming process is gone, and commit; whether it did.

    Only a RUNNING job that holds a lease (it was running its operation: a deferred
    coordinator cleared its lease on purpose and is left alone) and whose latest
    ``job.started`` names a process this one can see is gone. The job is failed
    (``error_code`` :data:`WORKER_DIED`, event :data:`WORKER_DIED_EVENT`) and not run
    again, so an operation that does not fit is never retried into the same limit;
    ``fail_parent`` then fails a parent whose children all ended without a success.
    Any other job (claimed by a live process, on another machine, before a reboot)
    is left as it is. ``worker`` names the worker that saw it.
    """
    job = session.get(Job, job_id)
    if job is None or job.status != JobStatus.RUNNING or job.leased_until is None:
        return False
    started = _latest_start(session, job_id)
    if started is None or not claiming_process_gone(started):
        return False
    message = worker_died_message(started)
    failed: CursorResult[Any] = session.execute(  # type: ignore[assignment]
        sa_update(Job)
        .where(Job.id == job_id, Job.status == JobStatus.RUNNING, Job.started_at == job.started_at)
        .values(
            status=JobStatus.FAILED,
            finished_at=utcnow(),
            error_code=WORKER_DIED,
            error_message=message,
        )
    )
    if failed.rowcount != 1:
        session.rollback()
        return False
    session.add(
        JobEvent(
            job_id=job_id,
            event=WORKER_DIED_EVENT,
            message=message,
            fields={
                "error_code": WORKER_DIED,
                "claimed_by": {k: started.get(k) for k in ("worker", "host", "pid")},
                "seen_by": {"worker": worker, **this_process().fields()},
            },
            level="error",
        )
    )
    if job.parent_job_id is not None:
        fail_parent(session, job.parent_job_id)
    session.commit()
    logger.error("Job failed: its worker died while running it. job_id=%s", job_id)
    return True


def fail_if_its_worker_died(
    factory: Callable[[], Session],
    config: WorkerConfig,
    job_id: UUID,
    fail_parent: Callable[[Session, UUID], None],
) -> bool:
    """:func:`fail_job_whose_worker_died` in a session of its own, for a worker's claim.

    What :meth:`~protea.workers.base_worker.BaseWorker.handle_job` calls when its claim
    finds the job no longer QUEUED. Never raises: a check that fails is logged and
    leaves the job as it was.
    """
    session = factory()
    try:
        return fail_job_whose_worker_died(session, job_id, config.worker_name, fail_parent)
    except Exception as exc:
        logger.warning(
            "Could not check whether a RUNNING job's worker died. job_id=%s error=%s",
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
    "WORKER_DIED",
    "WORKER_DIED_EVENT",
    "fail_if_its_worker_died",
    "fail_job_whose_worker_died",
    "worker_died_message",
]
