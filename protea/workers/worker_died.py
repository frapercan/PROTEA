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

- **killed by the kernel at its own memory cgroup's limit** (:class:`MemoryLimitKills`:
  the kernel's summary line for that pid since the job started, whose cgroup at its limit
  is the one the claimer ran in): the job fails at once with ``error_code``
  :data:`WORKER_DIED` and a message naming that cgroup, since it would only meet the same
  limit again;
- **any other end**, a kill at an ancestor's limit included: the job is re-queued with a
  neutral message, within the ``max_lease_requeues`` budget the lease path shares; past it
  the job fails with :data:`WORKER_DIED`, saying so.
"""

from __future__ import annotations

import logging
import re
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func
from sqlalchemy.orm import Session

from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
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

#: The kernel's one-line summary of a kill at a memory cgroup's limit (``mm/oom_kill.c``):
#: ``oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=...,cpuset=...,mems_allowed=...,
#: oom_memcg=<the cgroup whose limit was met>,task_memcg=<the cgroup the killed task ran
#: in>,task=<name>,pid=<pid>,uid=<uid>``.
_SUMMARY = "oom-kill:constraint=CONSTRAINT_MEMCG,"
#: The summary's two cgroups. A cgroup path systemd makes holds no comma; a path that holds
#: one does not match, and the kill is then not identified.
_CGROUPS = re.compile(r",oom_memcg=(?P<limit>/[^,]*),task_memcg=(?P<task>/[^,]*),task=")

#: A claim of a job by one process: the job, the claimer's pid and its start ticks.
_Claim = tuple[UUID, int, int | None]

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


def _summary(line: str) -> tuple[int, str, str] | None:
    """The pid, the cgroup at its limit and the task's cgroup of the kernel's summary line."""
    text = line.strip()
    if not text.startswith(_SUMMARY):
        return None
    head, at_uid, uid = text.rpartition(",uid=")
    before_pid, at_pid, digits = head.rpartition(",pid=")
    cgroups = _CGROUPS.search(before_pid)
    pid = _number(digits)
    if not (at_uid and at_pid and cgroups) or _number(uid) is None or pid is None:
        return None
    return pid, cgroups["limit"], cgroups["task"]


def killed_at_its_own_memory_limit(line: str) -> int | None:
    """The pid a kernel line says was killed at the limit of the memory cgroup it ran in.

    Only the kernel's summary of the kill says it, and only when the cgroup whose limit was
    met (``oom_memcg``) is the one the task ran in (``task_memcg``): the task's unit met its
    own ``MemoryMax``, which the job would only meet again. A kill at an ancestor's limit (a
    slice over several units, such as ``protea-dev.slice`` over the dev workers) chose this
    task among the slice's, and the job may well fit its own unit. The victim's line,
    ``Memory cgroup out of memory: Killed process <pid>``, names no cgroup, and the kernel
    limits the rate of the summary and not of it. Both are an ordinary death, and so is a
    kill for the machine as a whole (``CONSTRAINT_NONE``): None. The task's name may hold
    anything, ``,pid=4242,`` included: the pid is the last ``,pid=`` before the last
    ``,uid=``.
    """
    summary = _summary(line)
    if summary is None:
        return None
    pid, limit, task = summary
    return pid if limit == task else None


class MemoryLimitKills:
    """The kernel's record of a claimer killed at its own memory limit, read once per claim.

    ``read_log`` gives the kernel's messages since a moment, or None when it cannot read
    them (:func:`kernel_log_since`). A claim is looked up at the pass that first finds its
    claimer gone, and the answer is kept in this process's memory for as long as each pass
    asks for it again (a later death waits for the event grace); a restarted reaper reads
    again. A log that cannot be read is said once per reader, and the reaper holds one
    reader for its process.
    """

    def __init__(self, read_log: KernelLog = kernel_log_since) -> None:
        self._read_log = read_log
        self._said_unreadable = False
        self._last_pass: dict[_Claim, str | None] = {}
        self._this_pass: dict[_Claim, str | None] = {}

    def new_pass(self) -> None:
        """Keep the answers only for the claims the coming pass asks for again."""
        self._last_pass, self._this_pass = self._this_pass, {}

    def of_claim(self, job_id: UUID, started: Mapping[str, Any], since: datetime) -> str | None:
        """:meth:`of` the claimer ``started`` names, read at the first pass that asks for it."""
        pid = int(started["pid"])
        claim = (job_id, pid, started.get("process_start_ticks"))
        if claim not in self._this_pass:
            known = claim in self._last_pass
            self._this_pass[claim] = self._last_pass[claim] if known else self.of(pid, since)
        return self._this_pass[claim]

    def of(self, pid: int, since: datetime) -> str | None:
        """The kernel's summary of process ``pid`` killed at its own memory limit since ``since``.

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
        return next(
            (line.strip() for line in lines if killed_at_its_own_memory_limit(line) == pid), None
        )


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


def memory_limit_message(started: Mapping[str, Any], kill: str) -> str:
    """The error message of a job whose worker the kernel killed at its own memory limit.

    ``kill`` is the kernel's summary of it (:func:`killed_at_its_own_memory_limit`), whose
    cgroup at its limit is the one the worker ran in: its unit.
    """
    summary = _summary(kill)
    cgroup = summary[2] if summary is not None else "the memory cgroup it ran in"
    return (
        "the worker running this job was killed at its own memory limit: the kernel's "
        f"out-of-memory killer killed it ({_who(started)}) at the limit of {cgroup}, the "
        "memory cgroup it ran in; the job needs more memory than that limit allows and is "
        "not run again"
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


def first_death_requeues_since(session: Session, queue_name: str, since: datetime) -> int:
    """How many jobs of ``queue_name`` were re-queued at their claimer's first death since ``since``.

    Read from the stored ``job.worker_died`` events: a re-queue is written at level
    ``warning`` (a failure at ``error``) with the job's re-queues before it in
    ``prior_requeues``, 0 at the first death. The session is flushed first, so the count
    holds the pass's own re-queues under a factory that does not autoflush.
    """
    session.flush()
    count = (
        session.query(func.count(JobEvent.id))
        .join(Job, Job.id == JobEvent.job_id)
        .filter(
            JobEvent.event == WORKER_DIED_EVENT,
            JobEvent.ts > since,
            JobEvent.level == "warning",
            JobEvent.fields["prior_requeues"].astext == "0",
            Job.queue_name == queue_name,
        )
        .scalar()
    )
    return int(count or 0)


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

    ``kill`` is the kernel's summary of the claimer killed at its own memory limit, if any;
    ``prior`` is the job's re-queues so far, the lease path's and this one's, against
    ``budget`` (``max_lease_requeues``); ``can_publish`` says whether the reaper has a
    broker.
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
    "first_death_requeues_since",
    "kernel_log_since",
    "killed_at_its_own_memory_limit",
    "latest_start",
    "memory_limit_message",
    "outcome_of_a_worker_death",
]
