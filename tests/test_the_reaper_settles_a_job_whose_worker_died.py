"""The stale job reaper settles a RUNNING job whose worker process is gone at its next pass.

MEASURED, which is why this file exists: stage S6's first ``fit_regime_calibration``
(job ``eefe35ba``) grew past the training worker's memory limit and the kernel killed the
worker. The broker redelivered the unacknowledged message to the restarted worker, whose
claim found the job RUNNING and acknowledged the message without a word: the row stayed
RUNNING, waiting for the reaper's lease path (its lease, then the 45-minute event grace).

``job.started`` now records the claiming process (pid, start ticks, kernel boot, pid
namespace), and every reaper pass judges the claimer of each RUNNING job that holds a
lease. A claimer the kernel killed at its own memory cgroup's limit fails the job at once
(the kernel's log is read once per claim); any other end re-queues it within the
``max_lease_requeues`` budget the lease path shares: a job's first death at once, unless
its queue re-queued another first death within the event grace, and any other death once
the job's last event is older than the grace. Every reaper write is conditional on the
row it read, and a re-queued job is published once, after the commit.

The first tests pin the process check against real processes and the kernel's lines; the
rest run the reaper on Postgres, on the sessions production gives it (no autoflush), one
of them after a real worker process killed by ``SIGKILL`` mid-operation. No test reads
the host's journal: the reader is injected.
"""

from __future__ import annotations

import errno
import logging
import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.orm import Session, sessionmaker

from protea.core import queues
from protea.core.contracts.operation import OperationResult
from protea.core.contracts.registry import OperationRegistry
from protea.core.host import compute_host
from protea.core.operation_spec import OperationSpec
from protea.core.utils import utcnow
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.session import build_session_factory
from protea.workers import stale_job_reaper, worker_died, worker_process
from protea.workers.base_worker import BaseWorker, WorkerConfig
from protea.workers.stale_job_reaper import (
    LEASE_EXPIRED_FAILED_EVENT,
    LEASE_REQUEUE_EVENT,
    QUEUE_STALL_REQUEUE_EVENT,
    StaleJobReaper,
    StaleJobReaperConfig,
    lease_requeue_attempts,
)
from protea.workers.worker_died import (
    INITIAL_PID_NAMESPACE,
    WORKER_DIED,
    WORKER_DIED_EVENT,
    MemoryLimitKills,
    kernel_log_since,
    killed_at_its_own_memory_limit,
)
from protea.workers.worker_process import (
    Claimer,
    claimer_state,
    process_start_ticks,
    this_process,
)

ROOT = Path(__file__).resolve().parents[1]
_PING_SPEC = OperationSpec("infrastructure", "job", queues.PING, "database", "cpu")
_SLEEPER = [sys.executable, "-c", "import time; time.sleep(120)"]

#: The kernel's summary line for a process killed at its own unit's memory limit (from a
#: real kill on this kind of machine, the pid and the unit changed).
_SUMMARY_LINE = (
    "oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=/,mems_allowed=0,"
    "oom_memcg=/user.slice/user-1000.slice/user@1000.service/app.slice/{unit},"
    "task_memcg=/user.slice/user-1000.slice/user@1000.service/app.slice/{unit},"
    "task=python,pid={pid},uid=1000"
)
#: The dev slice, whose ``MemoryMax`` (50G) is below the sum of its workers' (44G, 16G, 16G).
_SLICE = "/user.slice/user-1000.slice/user@1000.service/protea.slice/protea-dev.slice"
#: The summary of a kill at the slice's limit: the kernel chose a task in one of its units.
_ANCESTOR_LINE = (
    "oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=/,mems_allowed=0,"
    f"oom_memcg={_SLICE},task_memcg={_SLICE}/{{unit}},task=python,pid={{pid}},uid=1000"
)
#: The kernel's line for either kill, naming its victim and no cgroup.
_VICTIM_LINE = (
    "Memory cgroup out of memory: Killed process {pid} (python) total-vm:1351392kB, "
    "anon-rss:405376kB, file-rss:46592kB, shmem-rss:0kB, UID:1000 pgtables:1024kB "
    "oom_score_adj:0"
)
_UNIT = "protea-dev-worker@protea.training.service"


def _started(pid: int) -> dict[str, Any]:
    """What ``job.started`` records of process ``pid``, claimed from this machine."""
    return {
        "worker": "queue-worker",
        "host": compute_host(),
        **this_process().fields(),
        "pid": pid,
        "process_start_ticks": process_start_ticks(pid),
    }


@pytest.fixture(autouse=True)
def _kernel_pids_are_this_processs(monkeypatch: pytest.MonkeyPatch) -> None:
    """The kernel log is read where this process runs, inside a container or not."""
    monkeypatch.setattr(worker_died, "INITIAL_PID_NAMESPACE", this_process().pid_namespace)


@pytest.fixture()
def sleeper() -> Iterator[subprocess.Popen[bytes]]:
    child = subprocess.Popen(_SLEEPER)
    deadline = time.monotonic() + 10
    while process_start_ticks(child.pid) is None and time.monotonic() < deadline:
        time.sleep(0.01)
    yield child
    if child.poll() is None:
        child.kill()
    child.wait()


def _killed_child() -> dict[str, Any]:
    """The fields ``job.started`` would record of a child process, once it is killed and reaped."""
    child = subprocess.Popen(_SLEEPER)
    try:
        fields = _started(child.pid)
    finally:
        child.kill()
        child.wait()
    return fields


def _zombie_of(child: subprocess.Popen[bytes]) -> None:
    """Kill ``child`` and wait until it is a zombie (killed, not yet reaped)."""
    child.kill()
    deadline = time.monotonic() + 10
    while worker_process._status(child.pid)[0] != "Z":  # type: ignore[index]
        assert time.monotonic() < deadline, "the killed child never became a zombie"
        time.sleep(0.01)


# ---------------------------------------------------------------------------
# The process check
# ---------------------------------------------------------------------------


def test_this_process_runs() -> None:
    assert claimer_state(_started(os.getpid())) is Claimer.RUNS


def test_a_live_child_recorded_as_the_claimer_runs(sleeper: subprocess.Popen[bytes]) -> None:
    assert claimer_state(_started(sleeper.pid)) is Claimer.RUNS


def test_a_killed_child_not_yet_reaped_is_gone(sleeper: subprocess.Popen[bytes]) -> None:
    started = _started(sleeper.pid)
    _zombie_of(sleeper)
    assert claimer_state(started) is Claimer.GONE  # its entry is left until it is reaped


def test_a_killed_and_reaped_child_is_gone() -> None:
    assert claimer_state(_killed_child()) is Claimer.GONE


def test_a_live_process_that_started_at_another_time_is_another_process(
    sleeper: subprocess.Popen[bytes],
) -> None:
    started = _started(sleeper.pid)
    earlier = {**started, "process_start_ticks": started["process_start_ticks"] - 1}
    assert claimer_state(earlier) is Claimer.GONE


_LEADER_EXITS = r"""
import ctypes, threading, time
threading.Thread(target=time.sleep, args=(120,)).start()
time.sleep(0.2)
ctypes.CDLL(None).pthread_exit(None)
"""


def test_a_process_whose_leader_thread_exited_while_another_runs_still_runs() -> None:
    child = subprocess.Popen([sys.executable, "-c", _LEADER_EXITS])
    try:
        deadline = time.monotonic() + 10
        while process_start_ticks(child.pid) is None:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        started = _started(child.pid)
        while worker_process._status(child.pid)[0] != "Z":  # type: ignore[index]
            assert time.monotonic() < deadline, "the leader thread never exited"
            time.sleep(0.01)
        assert len(os.listdir(f"/proc/{child.pid}/task")) > 1
        assert claimer_state(started) is Claimer.RUNS
    finally:
        child.kill()
        child.wait()


def test_a_zombie_whose_tasks_cannot_be_listed_is_not_known(
    sleeper: subprocess.Popen[bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    started = _started(sleeper.pid)
    _zombie_of(sleeper)
    monkeypatch.setattr(worker_process, "_tasks", lambda pid: None)
    assert claimer_state(started) is Claimer.UNKNOWN


def _kill_answers(monkeypatch: pytest.MonkeyPatch, pid: int, error: OSError | None) -> list[int]:
    """``kill(pid, 0)`` raises ``error`` for ``pid``; every other call is the real one."""
    asked: list[int] = []
    real = os.kill

    def kill(target: int, signal_number: int) -> None:
        if target == pid and signal_number == 0:
            asked.append(target)
            if error is not None:
                raise error
            return
        real(target, signal_number)

    monkeypatch.setattr(worker_process.os, "kill", kill)
    return asked


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (ProcessLookupError(errno.ESRCH, "No such process"), Claimer.GONE),
        (PermissionError(errno.EPERM, "Operation not permitted"), Claimer.RUNS),
        (None, Claimer.RUNS),
        (OSError(errno.EINVAL, "Invalid argument"), Claimer.UNKNOWN),
    ],
    ids=["ESRCH is gone", "EPERM is a process", "signalled", "another answer"],
)
def test_the_kernel_says_whether_a_process_holds_the_pid(
    sleeper: subprocess.Popen[bytes],
    monkeypatch: pytest.MonkeyPatch,
    error: OSError | None,
    expected: Claimer,
) -> None:
    started = _started(sleeper.pid)  # a live process, whose stat file this process reads
    asked = _kill_answers(monkeypatch, sleeper.pid, error)
    assert claimer_state(started) is expected
    assert asked == [sleeper.pid]


def test_a_process_that_exists_but_cannot_be_read_is_not_known(
    sleeper: subprocess.Popen[bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    # another user's process under a hidepid mount: kill answers EPERM, /proc shows nothing
    started = _started(sleeper.pid)
    _kill_answers(monkeypatch, sleeper.pid, PermissionError(errno.EPERM, "not permitted"))
    status = worker_process._status
    monkeypatch.setattr(
        worker_process, "_status", lambda pid: None if pid == sleeper.pid else status(pid)
    )
    assert claimer_state(started) is Claimer.UNKNOWN


def test_a_pid_nobody_holds_is_gone_whatever_proc_shows(monkeypatch: pytest.MonkeyPatch) -> None:
    started = _killed_child()
    # /proc is never asked whether the pid is held: a stacked hidepid mount once hid that
    monkeypatch.setattr(worker_process, "_status", lambda pid: ("S", 1))
    assert claimer_state(started) is Claimer.GONE


@pytest.mark.parametrize(
    "change",
    [
        {"host": "another-machine"},
        {"boot_id": "another-boot"},
        {"pid_namespace": "pid:[1]"},
        {"pid": None},
        {"process_start_ticks": None},
        {"boot_id": None},
        {"pid": True},
        {"pid": 0},
        {"pid": -1},
    ],
    ids=[
        "another host",
        "another boot",
        "another pid namespace",
        "no pid",
        "no start",
        "no boot id",
        "a bool",
        "pid 0",
        "a negative pid",
    ],
)
def test_nothing_is_known_from_elsewhere(change: dict[str, object]) -> None:
    assert claimer_state({**_killed_child(), **change}) is Claimer.UNKNOWN


def test_an_event_written_before_the_fields_tells_nothing() -> None:
    assert claimer_state({"worker": "queue-worker", "host": compute_host()}) is Claimer.UNKNOWN


def _another_clock_for(monkeypatch: pytest.MonkeyPatch, pid: int) -> None:
    """Process ``pid`` reads as in another time namespace."""
    readlink = worker_process._readlink
    monkeypatch.setattr(
        worker_process,
        "_readlink",
        lambda path: "time:[1]" if path == f"/proc/{pid}/ns/time" else readlink(path),
    )


def test_a_process_in_another_time_namespace_is_not_compared(
    sleeper: subprocess.Popen[bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    started = _started(sleeper.pid)
    earlier = {**started, "process_start_ticks": started["process_start_ticks"] - 1}
    _another_clock_for(monkeypatch, sleeper.pid)
    assert claimer_state(earlier) is Claimer.UNKNOWN  # its start ticks read here are shifted
    assert claimer_state(started) is Claimer.RUNS  # the same ticks need no clock


def test_a_proc_of_another_pid_namespace_records_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    readlink = worker_process._readlink
    monkeypatch.setattr(
        worker_process,
        "_readlink",
        lambda path: "1" if path == "/proc/self" else readlink(path),
    )
    assert this_process().fields() == dict.fromkeys(worker_process.PROCESS_FIELDS)
    assert claimer_state(_killed_child()) is Claimer.UNKNOWN


def test_a_reaper_that_cannot_read_its_pid_namespace_compares_no_claimer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = {**_killed_child(), "pid_namespace": None}
    readlink = worker_process._readlink
    monkeypatch.setattr(
        worker_process,
        "_readlink",
        lambda path: None if path == "/proc/self/ns/pid" else readlink(path),
    )
    assert claimer_state(started) is Claimer.UNKNOWN


# ---------------------------------------------------------------------------
# The kernel's record of a memory-limit kill
# ---------------------------------------------------------------------------


_OWN = _SUMMARY_LINE.format(unit="w.service", pid=4242)
#: The summary of a kill for the machine as a whole: no cgroup met a limit.
_GLOBAL = _OWN.replace("_MEMCG", "_NONE").replace(
    "oom_memcg=/user.slice/user-1000.slice/user@1000.service/app.slice/w.service", "global_oom"
)


@pytest.mark.parametrize(
    ("line", "pid"),
    [
        (_OWN, 4242),
        ("  " + _OWN + "  ", 4242),
        (_ANCESTOR_LINE.format(unit="w.service", pid=4242), None),
        (_VICTIM_LINE.format(pid=4242), None),
        (_GLOBAL, None),
        (_OWN.replace("_MEMCG", "_NONE"), None),
        (_VICTIM_LINE.format(pid=4242).replace("Memory cgroup out", "Out"), None),
        ("oom_reaper: reaped process 4242 (python), now anon-rss:0kB, file-rss:0kB", None),
        ("python invoked oom-killer: gfp_mask=0xcc0(GFP_KERNEL), order=0", None),
        (_OWN.replace(",uid=1000", ""), None),
        (_OWN.replace("oom_memcg=", "x=").replace("task_memcg=", "y="), None),
        (_OWN.replace("w.service", "w,1.service"), None),
    ],
    ids=[
        "the summary of a kill at the unit's own limit",
        "padded",
        "the summary of a kill at an ancestor's limit",
        "the victim's line, which names no cgroup",
        "the summary of a kill for the whole machine",
        "another constraint, naming cgroups",
        "the victim of a kill for the whole machine",
        "the reaper's line",
        "the killer's first line",
        "a summary without its uid",
        "a summary without its cgroups",
        "a cgroup with a comma",
    ],
)
def test_only_a_kill_at_the_tasks_own_limit_names_its_pid(line: str, pid: int | None) -> None:
    assert killed_at_its_own_memory_limit(line) == pid


@pytest.mark.parametrize(
    ("line", "pid"),
    [
        (
            "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/x.service,task_memcg=/x.service,"
            "task=a,pid=4242,,pid=999999,uid=1000",
            999999,
        ),
        (
            "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/x.service,task_memcg=/x.service,"
            "task=x,uid=7,pid=4242,uid=1000",
            4242,
        ),
        (  # a kill at the slice's limit; the task named itself ",task_memcg=/s" (14 bytes)
            "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/s,task_memcg=/s/x.service,"
            "task=,task_memcg=/s,pid=4242,uid=1000",
            None,
        ),
    ],
    ids=["a pid in the task's name", "a uid in the task's name", "a cgroup in the task's name"],
)
def test_a_task_name_cannot_pass_for_the_pid_or_the_cgroup(line: str, pid: int | None) -> None:
    assert killed_at_its_own_memory_limit(line) == pid


def test_the_initial_pid_namespace_is_the_kernels_own() -> None:
    # PROC_PID_INIT_INO (include/linux/proc_ns.h). The name was imported before any fixture
    # ran: the autouse fixture above patches the module's attribute, not this name.
    assert INITIAL_PID_NAMESPACE == f"pid:[{0xEFFFFFFC}]" == "pid:[4026531836]"


class _Journalctl:
    """``journalctl --dmesg`` over lines stamped in epoch seconds, honouring --since and --lines."""

    def __init__(self, *entries: tuple[int, str], returncode: int = 0) -> None:
        self.entries = list(entries)
        self.returncode = returncode
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        self.calls.append(argv)
        assert argv[:2] == ["journalctl", "--dmesg"]
        lines = [line for _, line in self.entries]
        for option in argv[2:]:
            if option.startswith("--since=@"):
                since = int(option.removeprefix("--since=@"))
                lines = [line for at, line in self.entries if at >= since]
            if option.startswith("--lines="):
                lines = lines[-int(option.removeprefix("--lines=")) :]
        out = "".join(f"{line}\n" for line in lines)
        return subprocess.CompletedProcess(argv, self.returncode, stdout=out, stderr="")


def test_the_kernel_log_is_read_from_the_moment_given(monkeypatch: pytest.MonkeyPatch) -> None:
    since = datetime(2026, 12, 6, 12, 58, 20, 500000, tzinfo=UTC)
    at = int(since.timestamp())
    journal = _Journalctl(
        (at - 3600, "an hour before"), (at - 1, "a second before"), (at + 152, "the kill")
    )
    monkeypatch.setattr(worker_died.subprocess, "run", journal)
    assert kernel_log_since(since) == ["a second before", "the kill"]
    assert journal.calls[0][-1] == f"--since=@{at - 1}"
    assert kernel_log_since(since.replace(tzinfo=None)) == ["a second before", "the kill"]


def test_a_quiet_kernel_log_is_told_from_one_that_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        worker_died.subprocess, "run", _Journalctl((int(time.time()) - 3600, "an hour before"))
    )
    assert kernel_log_since(utcnow()) == []
    # a user outside the journal's groups reads only his own journal: no kernel line, exit 0
    monkeypatch.setattr(worker_died.subprocess, "run", _Journalctl())
    assert kernel_log_since(utcnow()) is None


@pytest.mark.parametrize("failure", ["exit 1", "no journalctl", "a timeout"])
def test_a_kernel_log_that_cannot_be_read_is_none(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    def run(argv: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if failure == "no journalctl":
            raise FileNotFoundError("journalctl")
        if failure == "a timeout":
            raise subprocess.TimeoutExpired(argv, 10)
        return subprocess.CompletedProcess(argv, 1, stdout="the kill\n", stderr="")

    monkeypatch.setattr(worker_died.subprocess, "run", run)
    assert kernel_log_since(utcnow()) is None


# ---------------------------------------------------------------------------
# The reaper, on Postgres
# ---------------------------------------------------------------------------


@pytest.fixture()
def factory(postgres_url: str) -> Iterator[sessionmaker[Session]]:
    """The sessions production gives the reaper and the workers (``build_session_factory``).

    Without autoflush: what a pass adds is not seen by its own later queries.
    """
    sessions = build_session_factory(postgres_url)
    engine = sessions.kw["bind"]
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield sessions
    Base.metadata.drop_all(engine)
    engine.dispose()


class _Journal:
    """The kernel's log as the reaper reads it: lines stamped when the kernel wrote them."""

    def __init__(self, *entries: tuple[datetime, str], readable: bool = True) -> None:
        self.entries = list(entries)
        self.readable = readable
        self.asked: list[datetime] = []

    def __call__(self, since: datetime) -> list[str] | None:
        self.asked.append(since)
        if not self.readable:
            return None
        return [line for at, line in self.entries if at >= since]


class _Broker:
    """``publish_job``: each job published, with its status as another session reads it then."""

    def __init__(self, factory: sessionmaker[Session]) -> None:
        self._factory = factory
        self.published: list[tuple[uuid.UUID, JobStatus]] = []

    def __call__(self, amqp_url: str, queue_name: str, job_id: uuid.UUID) -> None:
        with self._factory() as session:
            job = session.get(Job, job_id)
            assert job is not None
            self.published.append((job_id, job.status))


@pytest.fixture()
def broker(factory: sessionmaker[Session], monkeypatch: pytest.MonkeyPatch) -> _Broker:
    published = _Broker(factory)
    monkeypatch.setattr(stale_job_reaper, "publish_job", published)
    # the broker holds messages, so the orphaned-QUEUED sweep re-publishes nothing
    monkeypatch.setattr(stale_job_reaper, "pending_message_count", lambda url, queue: 1)
    return published


def _reaper(factory: sessionmaker[Session], journal: _Journal, amqp: str | None) -> StaleJobReaper:
    return StaleJobReaper(factory, amqp_url=amqp, config=StaleJobReaperConfig(), kernel_log=journal)


def _reap(
    factory: sessionmaker[Session], journal: _Journal, *, amqp: str | None = "amqp://t/"
) -> int:
    return _reaper(factory, journal, amqp)._reap()


class _Ping:
    name = "ping"

    def __init__(self) -> None:
        self.runs = 0

    def execute(self, session: Session, payload: dict[str, Any], *, emit: Any) -> OperationResult:
        self.runs += 1
        return OperationResult(result={"pong": True})


def _worker(factory: sessionmaker[Session]) -> tuple[BaseWorker, _Ping]:
    operation = _Ping()
    registry = OperationRegistry()
    registry.register(operation, _PING_SPEC)
    return BaseWorker(factory, registry, WorkerConfig("queue-worker")), operation


def _running(
    factory: sessionmaker[Session],
    *starts: dict[str, Any],
    leased: bool = True,
    expired: bool = False,
    age: timedelta = timedelta(0),
    parent: uuid.UUID | None = None,
    prior: tuple[str, ...] = (),
    queue: str = queues.PING,
) -> uuid.UUID:
    """A RUNNING job of ``queue`` created and claimed ``age`` ago by the processes ``starts``
    name, the last one now.

    Its events, ``prior`` and then one ``job.started`` per start, are ``age`` old or older.
    """
    now = utcnow()
    began = now - age
    leased_until = None
    if leased:
        leased_until = now - timedelta(seconds=60) if expired else now + timedelta(seconds=120)
    job = Job(
        operation="ping",
        queue_name=queue,
        status=JobStatus.RUNNING,
        payload={},
        created_at=began,
        started_at=began,
        leased_until=leased_until,
        parent_job_id=parent,
    )
    with factory() as session:
        session.add(job)
        session.flush()
        for event in prior:
            ts = began - timedelta(minutes=5)
            session.add(JobEvent(job_id=job.id, event=event, level="warning", ts=ts))
        for started in starts:
            session.add(JobEvent(job_id=job.id, event="job.started", fields=started, ts=began))
        session.commit()
        return job.id


def _read(factory: sessionmaker[Session], job_id: uuid.UUID) -> tuple[Job, list[JobEvent]]:
    with factory() as session:
        job = session.get(Job, job_id)
        assert job is not None
        events = (
            session.query(JobEvent).filter(JobEvent.job_id == job_id).order_by(JobEvent.id).all()
        )
        return job, events


def _named(events: list[JobEvent], name: str) -> list[JobEvent]:
    return [event for event in events if event.event == name]


#: Every name the event's fields may use: the names ``job.started`` and the reaper use.
_KNOWN_FIELDS = {"worker", "host", *worker_process.PROCESS_FIELDS} | {
    "prior_requeues",
    "max_requeues",
    "error_code",
}

#: What the reaper writes when it moves a RUNNING job.
_REAPER_EVENTS = (WORKER_DIED_EVENT, LEASE_REQUEUE_EVENT, LEASE_EXPIRED_FAILED_EVENT)


def _kill(
    started: dict[str, Any], *, ago: timedelta = timedelta(0), line: str = _SUMMARY_LINE
) -> tuple[datetime, str]:
    """The kernel's ``line`` for the claimer ``started``, killed ``ago`` (by default, at its
    unit's own memory limit)."""
    return utcnow() - ago, line.format(unit=_UNIT, pid=started["pid"])


def _settled_before(
    factory: sessionmaker[Session],
    *,
    queue: str,
    ago: timedelta,
    prior: int = 0,
    level: str = "warning",
) -> None:
    """A job of ``queue`` the reaper settled ``ago`` when its claimer died: its event only.

    Level ``warning`` with ``prior`` 0 is a re-queue at the job's first death.
    """
    with factory() as session:
        job = Job(operation="ping", queue_name=queue, status=JobStatus.SUCCEEDED, payload={})
        session.add(job)
        session.flush()
        fields = {"prior_requeues": prior, "max_requeues": 3}
        session.add(
            JobEvent(
                job_id=job.id,
                event=WORKER_DIED_EVENT,
                level=level,
                fields=fields,
                ts=utcnow() - ago,
            )
        )
        session.commit()


def _orphaned(factory: sessionmaker[Session]) -> uuid.UUID:
    """A job QUEUED an hour ago whose message was lost: the orphaned-QUEUED sweep's own."""
    with factory() as session:
        job = Job(
            operation="ping",
            queue_name=queues.PING,
            status=JobStatus.QUEUED,
            payload={},
            created_at=utcnow() - timedelta(hours=1),
        )
        session.add(job)
        session.commit()
        return job.id


_WORKER = """
import os, sys, time
from pathlib import Path
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from protea.core import queues
from protea.core.contracts.operation import OperationResult
from protea.core.contracts.registry import OperationRegistry
from protea.core.operation_spec import OperationSpec
from protea.workers.base_worker import BaseWorker, WorkerConfig


class Grows:
    name = "ping"

    def execute(self, session, payload, *, emit):
        Path(sys.argv[2]).write_text("running")
        time.sleep(600)
        return OperationResult(result={})


registry = OperationRegistry()
registry.register(Grows(), OperationSpec("infrastructure", "job", queues.PING, "database", "cpu"))
engine = create_engine(os.environ["PROTEA_KILLED_WORKER_DATABASE_URL"], future=True)
worker = BaseWorker(sessionmaker(bind=engine, future=True), registry, WorkerConfig("queue-worker"))
worker.handle_job(__import__("uuid").UUID(sys.argv[1]))
"""


@pytest.mark.integration
def test_a_worker_killed_mid_operation_is_requeued_at_the_next_pass_and_run(
    factory: sessionmaker[Session], postgres_url: str, tmp_path: Path, broker: _Broker
) -> None:
    with factory() as session:
        job = Job(operation="ping", queue_name=queues.PING, status=JobStatus.QUEUED, payload={})
        session.add(job)
        session.commit()
        job_id = job.id
    marker = tmp_path / "running"
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(ROOT), os.environ.get("PYTHONPATH", "")]),
        "PROTEA_KILLED_WORKER_DATABASE_URL": postgres_url,
    }
    killed = subprocess.Popen([sys.executable, "-c", _WORKER, str(job_id), str(marker)], env=env)
    try:
        deadline = time.monotonic() + 60
        while not marker.exists():
            assert killed.poll() is None, "the worker exited before its operation ran"
            assert time.monotonic() < deadline, "the worker never started its operation"
            time.sleep(0.1)
        os.kill(killed.pid, signal.SIGKILL)
    finally:
        killed.wait(timeout=30)

    # the broker redelivers the dead worker's message: acknowledged unrun, as before
    worker, operation = _worker(factory)
    worker.handle_job(job_id)
    left, _ = _read(factory, job_id)
    assert left.status == JobStatus.RUNNING and operation.runs == 0

    journal = _Journal()  # the kernel log holds no memory-limit kill: a SIGKILL is none
    assert _reap(factory, journal) == 1
    requeued, events = _read(factory, job_id)
    assert requeued.status == JobStatus.QUEUED
    assert broker.published == [(job_id, JobStatus.QUEUED)]  # after the commit
    assert journal.asked == [left.started_at]
    (died,) = _named(events, WORKER_DIED_EVENT)
    assert died.level == "warning"
    assert f"pid {killed.pid}" in died.message and "attempt 1 of 3" in died.message
    assert "memory" not in died.message
    assert died.fields["pid"] == killed.pid and died.fields["prior_requeues"] == 0
    assert set(died.fields) <= _KNOWN_FIELDS

    worker.handle_job(job_id)  # the published message
    done, events = _read(factory, job_id)
    assert done.status == JobStatus.SUCCEEDED and operation.runs == 1
    assert [s.fields["pid"] for s in _named(events, "job.started")] == [killed.pid, os.getpid()]


@pytest.mark.integration
def test_a_kill_at_the_units_own_memory_limit_fails_the_job_at_once(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    started = _killed_child()
    job_id = _running(factory, started)
    journal = _Journal(_kill(started), _kill(started, line=_VICTIM_LINE))
    assert _reap(factory, journal) == 1
    job, events = _read(factory, job_id)
    assert journal.asked == [job.started_at]
    assert job.status == JobStatus.FAILED and job.error_code == WORKER_DIED
    assert "killed at its own memory limit" in job.error_message
    assert f"pid {started['pid']}" in job.error_message
    unit = f"/user.slice/user-1000.slice/user@1000.service/app.slice/{_UNIT}"
    assert f"at the limit of {unit}, the memory cgroup it ran in" in job.error_message
    (died,) = _named(events, WORKER_DIED_EVENT)
    assert died.level == "error" and died.fields["error_code"] == WORKER_DIED
    assert set(died.fields) <= _KNOWN_FIELDS
    assert broker.published == []


@pytest.mark.integration
@pytest.mark.parametrize(
    "lines",
    [(_ANCESTOR_LINE, _VICTIM_LINE), (_VICTIM_LINE,)],
    ids=["a kill at the slice's limit", "the victim's line without its summary"],
)
def test_any_other_memory_kill_is_an_ordinary_death(
    factory: sessionmaker[Session], broker: _Broker, lines: tuple[str, ...]
) -> None:
    first, later = _killed_child(), _killed_child()
    first_id = _running(factory, first)
    later_id = _running(factory, later, prior=(WORKER_DIED_EVENT,), age=timedelta(minutes=10))
    journal = _Journal(*(_kill(started, line=line) for started in (first, later) for line in lines))
    assert _reap(factory, journal) == 1
    job, events = _read(factory, first_id)
    assert job.status == JobStatus.QUEUED  # a first death, at the next pass
    assert "memory" not in _named(events, WORKER_DIED_EVENT)[0].message
    waiting, events = _read(factory, later_id)
    assert waiting.status == JobStatus.RUNNING  # a later one, after the grace
    assert len(_named(events, WORKER_DIED_EVENT)) == 1
    assert broker.published == [(first_id, JobStatus.QUEUED)]


@pytest.mark.integration
def test_another_processs_kill_is_not_the_claimers(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    started = _killed_child()
    another = {**started, "pid": started["pid"] + 1}
    job_id = _running(factory, started)
    journal = _Journal(_kill(another), _kill(another, line=_VICTIM_LINE))
    assert _reap(factory, journal) == 1
    job, events = _read(factory, job_id)
    assert len(journal.asked) == 1 and job.status == JobStatus.QUEUED
    assert "memory" not in _named(events, WORKER_DIED_EVENT)[0].message


@pytest.mark.integration
def test_the_kernel_log_is_read_from_the_jobs_start(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    started = _killed_child()
    job_id = _running(factory, started)
    # a kill of a process that held the same pid, ten minutes before this job started
    journal = _Journal(_kill(started, ago=timedelta(minutes=10)))
    assert _reap(factory, journal) == 1
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.QUEUED  # not identified: the neutral re-queue
    assert "memory" not in _named(events, WORKER_DIED_EVENT)[0].message


@pytest.mark.integration
def test_the_kernel_log_is_read_only_in_the_initial_pid_namespace(
    factory: sessionmaker[Session], broker: _Broker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(worker_died, "INITIAL_PID_NAMESPACE", "pid:[4026532999]")
    started = _killed_child()
    job_id = _running(factory, started)
    journal = _Journal(_kill(started))
    assert _reap(factory, journal) == 1
    job, _ = _read(factory, job_id)
    assert journal.asked == []  # its pids would not be this namespace's
    assert job.status == JobStatus.QUEUED


@pytest.mark.integration
def test_a_kernel_log_that_cannot_be_read_identifies_nothing_and_is_said_once(
    factory: sessionmaker[Session], broker: _Broker, caplog: pytest.LogCaptureFixture
) -> None:
    reaper = _reaper(factory, _Journal(readable=False), "amqp://t/")
    # first deaths, each in a queue of its own: each is re-queued at once
    jobs = [_running(factory, _killed_child(), queue=queue) for queue in (queues.PING, queues.JOBS)]
    with caplog.at_level(logging.WARNING, logger=worker_died.__name__):
        assert reaper._reap() == 2
        jobs.append(_running(factory, _killed_child(), queue=queues.EMBEDDINGS))
        assert reaper._reap() == 1
    assert [_read(factory, job_id)[0].status for job_id in jobs] == [JobStatus.QUEUED] * 3
    said = [r for r in caplog.records if "kernel log cannot be read" in r.getMessage()]
    assert len(said) == 1


@pytest.mark.integration
def test_the_first_death_is_requeued_at_once_and_a_later_one_after_the_grace(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    first = _running(factory, _killed_child())
    later = _running(factory, _killed_child(), prior=(WORKER_DIED_EVENT,))
    spaced = _running(
        factory, _killed_child(), prior=(LEASE_REQUEUE_EVENT,), age=timedelta(minutes=46)
    )
    assert _reap(factory, _Journal()) == 2
    assert _read(factory, first)[0].status == JobStatus.QUEUED
    waiting, events = _read(factory, later)
    assert waiting.status == JobStatus.RUNNING and len(_named(events, WORKER_DIED_EVENT)) == 1
    requeued, events = _read(factory, spaced)
    assert requeued.status == JobStatus.QUEUED
    assert "attempt 2 of 3" in _named(events, WORKER_DIED_EVENT)[0].message
    assert sorted(job_id for job_id, _ in broker.published) == sorted([first, spaced])


@pytest.mark.integration
@pytest.mark.parametrize("silent", [10, 44], ids=["10 minutes", "44 minutes"])
@pytest.mark.parametrize("earlier", [WORKER_DIED_EVENT, LEASE_REQUEUE_EVENT])
def test_a_later_death_waits_while_the_jobs_last_event_is_inside_the_grace(
    factory: sessionmaker[Session], broker: _Broker, silent: int, earlier: str
) -> None:
    job_id = _running(factory, _killed_child(), prior=(earlier,), age=timedelta(minutes=silent))
    assert _reap(factory, _Journal()) == 0
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING and broker.published == []
    assert len(_named(events, WORKER_DIED_EVENT)) == (earlier == WORKER_DIED_EVENT)


@pytest.mark.integration
def test_a_queue_requeues_one_first_death_at_once_within_the_grace(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    pair = [_running(factory, _killed_child()) for _ in range(2)]
    other = _running(factory, _killed_child(), queue=queues.PREDICTIONS_BATCH)
    reaper = _reaper(factory, _Journal(), "amqp://t/")
    assert reaper._reap() == 2  # one pass: its own re-queue counts, though not yet committed
    status = {job_id: _read(factory, job_id)[0].status for job_id in [*pair, other]}
    (requeued,) = [job_id for job_id in pair if status[job_id] == JobStatus.QUEUED]
    (waiting,) = [job_id for job_id in pair if status[job_id] == JobStatus.RUNNING]
    assert status[other] == JobStatus.QUEUED  # a queue of its own
    assert sorted(broker.published) == sorted(
        [(requeued, JobStatus.QUEUED), (other, JobStatus.QUEUED)]
    )
    assert reaper._reap() == 0  # the next pass: its last event is still inside the grace
    assert _read(factory, waiting)[0].status == JobStatus.RUNNING


@pytest.mark.integration
@pytest.mark.parametrize(
    ("before", "waits"),
    [
        ({"ago": timedelta(minutes=10)}, True),
        ({"ago": timedelta(minutes=44)}, True),
        ({"ago": timedelta(minutes=46)}, False),
        ({"ago": timedelta(minutes=10), "queue": queues.PREDICTIONS_BATCH}, False),
        ({"ago": timedelta(minutes=10), "prior": 1}, False),
        ({"ago": timedelta(minutes=10), "level": "error"}, False),
    ],
    ids=[
        "a first death re-queued 10 minutes before",
        "44 minutes before",
        "46 minutes before, past the grace",
        "in another queue",
        "a later death re-queued",
        "a first death failed for want of a broker",
    ],
)
def test_a_first_death_waits_when_its_queue_requeued_another_within_the_grace(
    factory: sessionmaker[Session], broker: _Broker, before: dict[str, Any], waits: bool
) -> None:
    _settled_before(factory, **{"queue": queues.PING, **before})
    job_id = _running(factory, _killed_child())
    assert _reap(factory, _Journal()) == (0 if waits else 1)
    job, _ = _read(factory, job_id)
    assert job.status == (JobStatus.RUNNING if waits else JobStatus.QUEUED)


@pytest.mark.integration
def test_a_first_death_that_waited_the_grace_is_requeued(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    _settled_before(factory, queue=queues.PING, ago=timedelta(minutes=10))
    job_id = _running(factory, _killed_child(), age=timedelta(minutes=46))
    assert _reap(factory, _Journal()) == 1
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.QUEUED
    assert "attempt 1 of 3" in _named(events, WORKER_DIED_EVENT)[0].message


@pytest.mark.integration
def test_the_kernel_log_is_read_once_per_claim_and_again_by_a_restarted_reaper(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    job_id = _running(
        factory, _killed_child(), prior=(WORKER_DIED_EVENT,), age=timedelta(minutes=10)
    )
    journal = _Journal()
    reaper = _reaper(factory, journal, "amqp://t/")
    assert reaper._reap() == 0 and reaper._reap() == 0  # a later death, waiting for the grace
    assert len(journal.asked) == 1
    with factory() as session:  # a new claim of the job, by another process gone too
        job = session.get(Job, job_id)
        assert job is not None
        job.started_at = claimed = utcnow()
        session.add(JobEvent(job_id=job_id, event="job.started", fields=_killed_child()))
        session.commit()
    assert reaper._reap() == 0 and reaper._reap() == 0
    assert journal.asked[1:] == [claimed]
    assert _reaper(factory, journal, "amqp://t/")._reap() == 0  # a restarted reaper
    assert journal.asked[1:] == [claimed, claimed]


def test_a_claim_no_pass_asks_for_is_forgotten() -> None:
    since = utcnow()
    journal = _Journal((since, _OWN))
    kills, job_id = MemoryLimitKills(journal), uuid.uuid4()
    started = {"pid": 4242, "process_start_ticks": 7}
    for _ in range(2):  # asked at two passes in a row: read at the first
        kills.new_pass()
        assert kills.of_claim(job_id, started, since) == _OWN
    assert len(journal.asked) == 1
    kills.new_pass()  # a pass that does not ask for it: the claim was settled
    kills.new_pass()
    assert kills.of_claim(job_id, started, since) == _OWN
    assert len(journal.asked) == 2


@pytest.mark.integration
def test_a_memory_limit_kill_does_not_wait_for_the_grace(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    started = _killed_child()
    job_id = _running(factory, started, prior=(WORKER_DIED_EVENT,))
    assert _reap(factory, _Journal(_kill(started))) == 1
    job, _ = _read(factory, job_id)
    assert job.status == JobStatus.FAILED and "killed at its own memory limit" in job.error_message


@pytest.mark.integration
def test_requeues_share_the_lease_paths_budget_and_past_it_the_job_fails(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    last = _running(
        factory,
        _killed_child(),
        prior=(LEASE_REQUEUE_EVENT, WORKER_DIED_EVENT),
        age=timedelta(minutes=46),
    )
    spent = _running(
        factory,
        _killed_child(),
        prior=(LEASE_REQUEUE_EVENT, WORKER_DIED_EVENT, LEASE_REQUEUE_EVENT),
    )
    with factory() as session:
        assert lease_requeue_attempts(session, spent) == 3
    assert _reap(factory, _Journal()) == 2
    job, events = _read(factory, last)
    assert job.status == JobStatus.QUEUED
    assert "attempt 3 of 3" in _named(events, WORKER_DIED_EVENT)[-1].message
    job, events = _read(factory, spent)
    assert job.status == JobStatus.FAILED and job.error_code == WORKER_DIED
    assert "re-queued 3 time(s), the most allowed" in job.error_message
    assert "memory" not in job.error_message
    died = _named(events, WORKER_DIED_EVENT)[-1]
    assert died.level == "error"
    assert died.fields["prior_requeues"] == 3 and died.fields["max_requeues"] == 3
    assert set(died.fields) <= _KNOWN_FIELDS
    assert [job_id for job_id, _ in broker.published] == [last]


@pytest.mark.integration
def test_a_reaper_without_a_broker_fails_what_it_cannot_requeue(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    job_id = _running(factory, _killed_child())
    assert _reap(factory, _Journal(), amqp=None) == 1
    job, _ = _read(factory, job_id)
    assert job.status == JobStatus.FAILED and job.error_code == WORKER_DIED
    assert "no broker" in job.error_message and broker.published == []


@pytest.mark.integration
@pytest.mark.parametrize("failure", ["a memory-limit kill", "the budget spent"])
def test_a_parent_whose_only_child_failed_so_fails(
    factory: sessionmaker[Session], broker: _Broker, failure: str
) -> None:
    parent_id = _running(factory, _started(os.getpid()), leased=False)
    started = _killed_child()
    prior = (LEASE_REQUEUE_EVENT,) * 3 if failure == "the budget spent" else ()
    child_id = _running(factory, started, parent=parent_id, prior=prior)
    kills = (_kill(started),) if failure == "a memory-limit kill" else ()
    assert _reap(factory, _Journal(*kills)) == 1
    child, _ = _read(factory, child_id)
    parent, _ = _read(factory, parent_id)
    assert child.status == JobStatus.FAILED and child.error_code == WORKER_DIED
    assert parent.status == JobStatus.FAILED and parent.error_code == "AllChildrenFailed"


@pytest.mark.integration
@pytest.mark.parametrize("order", ["dead, then live", "live, then dead"])
def test_the_latest_start_is_the_claim_judged(
    factory: sessionmaker[Session],
    broker: _Broker,
    sleeper: subprocess.Popen[bytes],
    order: str,
) -> None:
    dead, live = _killed_child(), _started(sleeper.pid)
    job_id = _running(factory, *((dead, live) if order == "dead, then live" else (live, dead)))
    journal = _Journal()
    _reap(factory, journal)
    job, _ = _read(factory, job_id)
    if order == "dead, then live":
        assert job.status == JobStatus.RUNNING and journal.asked == []
    else:
        assert job.status == JobStatus.QUEUED


@pytest.mark.integration
def test_a_claimer_that_runs_keeps_its_job(
    factory: sessionmaker[Session], broker: _Broker, sleeper: subprocess.Popen[bytes]
) -> None:
    job_id = _running(factory, _started(sleeper.pid))
    journal = _Journal()
    assert _reap(factory, journal) == 0
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING and [e.event for e in events] == ["job.started"]
    assert journal.asked == [] and broker.published == []


@pytest.mark.integration
def test_a_deferred_coordinator_is_not_judged(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    # it cleared its lease once its own part was done; its children carry the rest, and
    # two hours in it is still inside its own window, whoever claimed it
    job_id = _running(
        factory,
        _killed_child(),
        leased=False,
        age=timedelta(hours=2),
        prior=(stale_job_reaper.DISPATCHED_EVENT,),
    )
    journal = _Journal()
    assert _reap(factory, journal) == 0
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING
    assert [e.event for e in events] == [stale_job_reaper.DISPATCHED_EVENT, "job.started"]
    assert journal.asked == []


def _not_judged_here(
    case: str, sleeper: subprocess.Popen[bytes], monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """A claim this process cannot judge, for each reason it cannot."""
    if case == "another time namespace":
        live = _started(sleeper.pid)
        _another_clock_for(monkeypatch, sleeper.pid)
        return {**live, "process_start_ticks": live["process_start_ticks"] - 1}
    if case == "a start before the fields":
        return {"worker": "queue-worker", "host": compute_host()}
    field, value = {
        "another host": ("host", "another-machine"),
        "another boot": ("boot_id", "another-boot"),
        "another pid namespace": ("pid_namespace", "pid:[1]"),
    }[case]
    return {**_killed_child(), field: value}


@pytest.mark.integration
@pytest.mark.parametrize(
    "case",
    [
        "another host",
        "another boot",
        "another pid namespace",
        "another time namespace",
        "a start before the fields",
    ],
)
@pytest.mark.parametrize("lease", ["held", "expired long ago"])
def test_a_claimer_not_judged_here_keeps_the_lease_path(
    factory: sessionmaker[Session],
    broker: _Broker,
    sleeper: subprocess.Popen[bytes],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    lease: str,
) -> None:
    started = _not_judged_here(case, sleeper, monkeypatch)
    expired = lease == "expired long ago"
    age = timedelta(hours=2) if expired else timedelta(0)
    job_id = _running(factory, started, expired=expired, age=age)
    journal = _Journal()
    _reap(factory, journal)
    job, events = _read(factory, job_id)
    assert journal.asked == [] and _named(events, WORKER_DIED_EVENT) == []
    if expired:  # the lease path's re-queue, after its lease and the event grace
        assert job.status == JobStatus.QUEUED and len(_named(events, LEASE_REQUEUE_EVENT)) == 1
        assert broker.published == [(job_id, JobStatus.QUEUED)]
    else:
        assert job.status == JobStatus.RUNNING and broker.published == []


# ---------------------------------------------------------------------------
# Every reaper write is conditional on the row it read
# ---------------------------------------------------------------------------


def _a_worker_moves(
    how: str, factory: sessionmaker[Session], job_id: uuid.UUID
) -> Callable[[], None]:
    """What a worker does to the job between the reaper's read and its write."""
    worker, _ = _worker(factory)

    def move() -> None:
        if how == "its claimer settles it":
            worker._execute_with_session(job_id)  # SUCCEEDED, under the same start
        elif how == "a new claim starts it":
            assert worker.requeue_on_shutdown(job_id) and worker._claim_job(job_id)
        else:  # the interleaving found in review: re-queued, claimed and run to success
            assert worker.requeue_on_shutdown(job_id)
            worker.handle_job(job_id)

    return move


@pytest.mark.integration
@pytest.mark.parametrize(
    "how", ["its claimer settles it", "a new claim starts it", "it is re-queued, claimed and run"]
)
@pytest.mark.parametrize(
    "path",
    [
        "the lease path's re-queue",
        "the lease path's failure",
        "a dead claimer's re-queue",
        "a dead claimer's memory-limit failure",
    ],
)
def test_a_worker_that_moves_the_job_between_the_reapers_read_and_write_wins(
    factory: sessionmaker[Session],
    broker: _Broker,
    monkeypatch: pytest.MonkeyPatch,
    how: str,
    path: str,
) -> None:
    if path.startswith("the lease path"):
        started = {**_killed_child(), "host": "another-machine"}  # not judged: the lease path
        prior = (LEASE_REQUEUE_EVENT,) * 3 if path.endswith("failure") else ()
        job_id = _running(factory, started, expired=True, age=timedelta(hours=2), prior=prior)
    else:
        started = _killed_child()
        job_id = _running(factory, started)
    kills = (_kill(started),) if path.endswith("memory-limit failure") else ()
    before, events = _read(factory, job_id)
    reaper_events = [e.event for e in events if e.event in _REAPER_EVENTS]
    move = _a_worker_moves(how, factory, job_id)
    original = StaleJobReaper._lease_requeue_attempts

    def interleaved(self: StaleJobReaper, session: Session, job: uuid.UUID) -> int:
        move()  # after the reaper read the job, before it writes
        return original(self, session, job)

    monkeypatch.setattr(StaleJobReaper, "_lease_requeue_attempts", interleaved)
    assert _reap(factory, _Journal(*kills)) == 0
    job, events = _read(factory, job_id)
    assert [e.event for e in events if e.event in _REAPER_EVENTS] == reaper_events
    assert broker.published == []
    if how == "a new claim starts it":
        assert job.status == JobStatus.RUNNING and job.started_at != before.started_at
    else:
        assert job.status == JobStatus.SUCCEEDED


@pytest.mark.integration
@pytest.mark.parametrize("path", ["the lease path", "a claimer that is gone"])
def test_the_sweep_of_a_drained_queue_leaves_the_jobs_its_pass_requeued(
    factory: sessionmaker[Session],
    broker: _Broker,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
) -> None:
    # the broker holds nothing, so the orphaned-QUEUED sweep of the same pass runs
    monkeypatch.setattr(stale_job_reaper, "pending_message_count", lambda url, queue: 0)
    if path == "the lease path":
        elsewhere = {**_killed_child(), "host": "another-machine"}  # not judged here
        job_id = _running(factory, elsewhere, expired=True, age=timedelta(hours=2))
    else:  # silent past the grace: only the pass's own re-queue tells the sweep to leave it
        job_id = _running(factory, _killed_child(), age=timedelta(minutes=50))
    orphan = _orphaned(factory)
    assert _reap(factory, _Journal()) == 2
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.QUEUED and _named(events, QUEUE_STALL_REQUEUE_EVENT) == []
    assert [p for p in broker.published if p[0] == job_id] == [(job_id, JobStatus.QUEUED)]
    _, events = _read(factory, orphan)  # the sweep still re-publishes what is orphaned
    assert len(_named(events, QUEUE_STALL_REQUEUE_EVENT)) == 1
    assert (orphan, JobStatus.QUEUED) in broker.published and len(broker.published) == 2


@pytest.mark.integration
def test_a_requeued_job_is_published_after_the_commit(
    factory: sessionmaker[Session], broker: _Broker
) -> None:
    elsewhere = {**_killed_child(), "host": "another-machine"}
    lease = _running(factory, elsewhere, expired=True, age=timedelta(hours=2))
    death = _running(factory, _killed_child())
    assert _reap(factory, _Journal()) == 2
    assert sorted(broker.published) == sorted(
        [(lease, JobStatus.QUEUED), (death, JobStatus.QUEUED)]
    )
