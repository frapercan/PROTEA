"""What follows when the process that claimed a RUNNING job is gone, for the stale job reaper.

A worker killed while it runs a job (the kernel's out-of-memory killer at its unit's
``MemoryMax``, a ``SIGKILL``, a crash of the interpreter) leaves the job RUNNING with a
lease nobody renews. The broker redelivers the unacknowledged message, and the claim that
receives it finds the job RUNNING and acknowledges the message without running it.
Until this module the job then waited for the reaper's lease path: the lease expiry, then
the reaper's 45-minute event grace, then a re-queue (at most ``max_lease_requeues``
times) or a failure as ``lease_expired``.

The reaper now judges, every pass, the claimer of each RUNNING job that holds a lease,
from the job's latest ``job.started``
(:func:`~protea.workers.worker_process.claimer_state`). For a claimer that is gone, this
module reads how it ended and words what follows (:func:`outcome_of_a_worker_death`); the
reaper writes it:

- **killed by the kernel at a memory cgroup's limit** (:class:`MemoryLimitKills`, the
  kernel's line for that pid since the job started): the job fails at once with
  ``error_code`` :data:`WORKER_DIED` and a message naming the limit, since it would only
  meet the same limit again;
- **any other end**: the job is re-queued with a neutral message, within the
  ``max_lease_requeues`` budget the lease path shares; past it the job fails with
  :data:`WORKER_DIED`, saying so.
"""

from __future__ import annotations

import logging
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from protea.infrastructure.orm.models.job import JobEvent, JobStatus
from protea.workers.worker_process import PROCESS_FIELDS, this_process

logger = logging.getLogger(__name__)

#: The error code of a job whose worker process ended while it ran the job.
WORKER_DIED = "worker_died"

#: The event the reaper writes when it finds the process that claimed a RUNNING job gone:
#: a re-queue (level warning) or the job's failure (level error).
WORKER_DIED_EVENT = "job.worker_died"

#: ``readlink /proc/self/ns/pid`` in the initial pid namespace (the kernel's
#: ``PROC_PID_INIT_INO``, 0xEFFFFFFC; namespaces made later are numbered from 0xF0000000).
#: Only there is the pid a worker records the pid the kernel's log names.
INITIAL_PID_NAMESPACE = "pid:[4026531836]"

#: How long one read of the kernel log may take.
_JOURNAL_SECONDS = 10

#: The two kernel lines that name a process killed at a memory cgroup's limit.
_SUMMARY = "oom-kill:constraint=CONSTRAINT_MEMCG,"
_VICTIM = "Memory cgroup out of memory: Killed process "

#: Reads the kernel's messages since a moment, one per line; None when they cannot be read.
KernelLog = Callable[[datetime], "list[str] | None"]


def _journalctl(*options: str) -> list[str] | None:
    """This boot's kernel messages as ``journalctl --dmesg`` prints them; None when it fails."""
    try:
        read = subprocess.run(
            ["journalctl", "--dmesg", "--no-pager", "--quiet", "--output=cat", *options],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=_JOURNAL_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if read.returncode != 0:
        return None
    return read.stdout.splitlines()


def kernel_log_since(since: datetime) -> list[str] | None:
    """This boot's kernel messages since ``since`` (one second earlier), or None when unreadable.

    Read with ``journalctl --dmesg``. It cannot be read without ``journalctl`` (a
    container), when it exits non-zero or times out, or when it opens none of the system
    journal's files: a user outside the ``systemd-journal``, ``adm`` and ``wheel`` groups
    reads only his own journal, which holds no kernel message, and ``journalctl`` still
    exits 0. So an empty answer is checked against the boot's latest kernel message, which
    a log that can be read always holds.
    """
    moment = since if since.tzinfo is not None else since.replace(tzinfo=UTC)
    lines = _journalctl(f"--since=@{int(moment.timestamp()) - 1}")
    if lines is None or lines:
        return lines
    return [] if _journalctl("--lines=1") else None


def _number(text: str) -> int | None:
    return int(text) if text.isascii() and text.isdigit() else None


def killed_at_a_memory_limit(line: str) -> int | None:
    """The pid a kernel line says the out-of-memory killer killed at a memory cgroup's limit.

    Two lines say it. The summary, ``oom-kill:constraint=CONSTRAINT_MEMCG,...,task=<name>,
    pid=<pid>,uid=<uid>``, ends with the pid and the uid, and the task's name before them
    may hold anything, ``,pid=4242,`` included: the pid is the last ``,pid=`` before the
    last ``,uid=``. The victim's line, ``Memory cgroup out of memory: Killed process <pid>
    (<name>) ...``, gives the pid before the name. None for any other line, a kill for the
    machine as a whole (``CONSTRAINT_NONE``, ``Out of memory: Killed process``) included.
    """
    text = line.strip()
    if text.startswith(_SUMMARY):
        head, at_uid, uid = text.rpartition(",uid=")
        _, at_pid, pid = head.rpartition(",pid=")
        if at_uid and at_pid and _number(uid) is not None:
            return _number(pid)
        return None
    if text.startswith(_VICTIM):
        pid, named, _ = text[len(_VICTIM) :].partition(" (")
        return _number(pid) if named else None
    return None


class MemoryLimitKills:
    """The kernel's record of a claimer killed at a memory cgroup's limit.

    ``read_log`` gives the kernel's messages since a moment, or None when it cannot read
    them (:func:`kernel_log_since`). A log that cannot be read is said once per reader,
    and the reaper holds one reader for its process.
    """

    def __init__(self, read_log: KernelLog = kernel_log_since) -> None:
        self._read_log = read_log
        self._said_unreadable = False

    def of(self, pid: int, since: datetime) -> str | None:
        """The kernel's line for process ``pid`` killed at a memory cgroup's limit since ``since``.

        Read only in the initial pid namespace (:data:`INITIAL_PID_NAMESPACE`): the
        kernel's log names a process by its pid there, and a claimer judged from another
        namespace recorded its pid in that one. None when no line names it, or when the
        log cannot be read: the death is then not identified.
        """
        if this_process().pid_namespace != INITIAL_PID_NAMESPACE:
            return None
        lines = self._read_log(since)
        if lines is None:
            if not self._said_unreadable:
                self._said_unreadable = True
                logger.warning(
                    "The kernel log cannot be read (journalctl --dmesg): a job whose worker "
                    "process is gone is not told apart as killed at its memory limit, and "
                    "takes the re-queue of any other end."
                )
            return None
        return next((line.strip() for line in lines if killed_at_a_memory_limit(line) == pid), None)


def latest_start(session: Session, job_id: UUID) -> dict[str, Any] | None:
    """The fields of the job's latest ``job.started``: the claim that runs it now."""
    started = (
        session.query(JobEvent)
        .filter(JobEvent.job_id == job_id, JobEvent.event == "job.started")
        .order_by(JobEvent.id.desc())
        .first()
    )
    fields = getattr(started, "fields", None)
    return fields if isinstance(fields, dict) else None


def claimer_fields(started: Mapping[str, Any]) -> dict[str, Any]:
    """The claiming process as ``job.started`` named it, under the names it used there."""
    return {k: started.get(k) for k in ("worker", "host", *PROCESS_FIELDS)}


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


def ended_message(started: Mapping[str, Any], prior: int, budget: int, can_publish: bool) -> str:
    """What a job whose worker process ended says: re-queued, or failed and why."""
    ended = f"the worker process running this job ended while running it ({_who(started)})"
    if prior >= budget:
        return (
            f"{ended}, and the job was already re-queued {prior} time(s), the most allowed "
            f"(max_lease_requeues {budget}); it is not run again"
        )
    if not can_publish:
        return f"{ended}; this reaper has no broker to re-queue it on, so it is not run again"
    return f"{ended}; re-queued, attempt {prior + 1} of {budget}"


@dataclass(frozen=True)
class WorkerDeathOutcome:
    """What the reaper writes for a RUNNING job whose claimer is gone: the row and the event."""

    values: dict[str, Any]
    message: str
    level: str
    fields: dict[str, Any] = field(default_factory=dict)

    @property
    def requeues(self) -> bool:
        return self.values["status"] == JobStatus.QUEUED

    def event(self, job_id: UUID) -> JobEvent:
        """The ``job.worker_died`` event that records it."""
        return JobEvent(
            job_id=job_id,
            event=WORKER_DIED_EVENT,
            message=self.message,
            fields=self.fields,
            level=self.level,
        )


def outcome_of_a_worker_death(
    started: Mapping[str, Any],
    kill: str | None,
    prior: int,
    budget: int,
    can_publish: bool,
    now: datetime,
) -> WorkerDeathOutcome:
    """The job's failure or its re-queue, after its claimer ``started`` is gone.

    ``kill`` is the kernel's line for the claimer's memory-limit kill, if any; ``prior`` is
    the job's re-queues so far, the lease path's and this one's, against ``budget``
    (``max_lease_requeues``); ``can_publish`` says whether the reaper has a broker.
    """
    claimer = claimer_fields(started)
    if kill is not None:
        message = memory_limit_message(started, kill)
        fields = {**claimer, "error_code": WORKER_DIED}
    else:
        message = ended_message(started, prior, budget, can_publish)
        fields = {**claimer, "prior_requeues": prior, "max_requeues": budget}
        if can_publish and prior < budget:
            requeue: dict[str, Any] = {
                "status": JobStatus.QUEUED,
                "started_at": None,
                "leased_until": None,
            }
            return WorkerDeathOutcome(requeue, message, "warning", fields)
        fields["error_code"] = WORKER_DIED
    failure: dict[str, Any] = {
        "status": JobStatus.FAILED,
        "finished_at": now,
        "error_code": WORKER_DIED,
        "error_message": message,
    }
    return WorkerDeathOutcome(failure, message, "error", fields)


__all__ = [
    "INITIAL_PID_NAMESPACE",
    "WORKER_DIED",
    "WORKER_DIED_EVENT",
    "KernelLog",
    "MemoryLimitKills",
    "WorkerDeathOutcome",
    "claimer_fields",
    "ended_message",
    "kernel_log_since",
    "killed_at_a_memory_limit",
    "latest_start",
    "memory_limit_message",
    "outcome_of_a_worker_death",
]
