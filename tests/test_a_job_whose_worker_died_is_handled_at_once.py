"""A RUNNING job whose worker process ended is settled at its next claim, not 45 minutes later.

MEASURED, which is why this file exists: stage S6's first ``fit_regime_calibration``
(job ``eefe35ba``) grew past the training worker's memory limit and the kernel killed the
worker. The broker redelivered the unacknowledged message to the restarted worker, whose
claim found the job RUNNING, returned, and acknowledged the message without a word: the
row stayed RUNNING, waiting for the stale job reaper.

``job.started`` now records the claiming process (pid, start time, kernel boot, pid
namespace), and a claim that finds the job RUNNING settles it when that process ended:
failed at once when the kernel killed it at a memory cgroup's limit, otherwise re-queued
at once within the reaper's ``max_lease_requeues`` (failed past it); a claimer that still
runs gets its message handed back once, after a short delay.

The first tests pin the process check itself, against real processes; the rest run on
Postgres, the first of them with a real worker process killed by ``SIGKILL`` mid-operation.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from protea.core import queues
from protea.core.contracts.operation import OperationResult, RetryLaterError
from protea.core.contracts.registry import OperationRegistry
from protea.core.host import compute_host
from protea.core.operation_spec import OperationSpec
from protea.core.utils import utcnow
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.workers import worker_died, worker_process
from protea.workers.base_worker import BaseWorker, WorkerConfig
from protea.workers.stale_job_reaper import LEASE_REQUEUE_EVENT, lease_requeue_attempts
from protea.workers.worker_died import (
    LOOK_AGAIN_SECONDS,
    WORKER_DIED,
    WORKER_DIED_EVENT,
    memory_limit_kill,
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

#: The kernel's line for a process killed at a memory cgroup's limit (from a real kill on
#: this kind of machine, the pid and the cgroup changed).
_KERNEL_LINE = (
    "oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=/,mems_allowed=0,"
    "oom_memcg=/user.slice/user-1000.slice/user@1000.service/app.slice/{unit},"
    "task_memcg=/user.slice/user-1000.slice/user@1000.service/app.slice/{unit},"
    "task=python,pid={pid},uid=1000"
)


def _started(pid: int) -> dict[str, Any]:
    """What ``job.started`` records of process ``pid``, claimed from this machine."""
    return {
        "worker": "queue-worker",
        "host": compute_host(),
        **this_process().fields(),
        "pid": pid,
        "process_start_ticks": process_start_ticks(pid),
    }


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


# ---------------------------------------------------------------------------
# The process check
# ---------------------------------------------------------------------------


def test_this_process_runs() -> None:
    assert claimer_state(_started(os.getpid())) is Claimer.RUNS


def test_a_live_child_recorded_as_the_claimer_runs(sleeper: subprocess.Popen[bytes]) -> None:
    assert claimer_state(_started(sleeper.pid)) is Claimer.RUNS


def test_a_killed_child_not_yet_reaped_is_gone(sleeper: subprocess.Popen[bytes]) -> None:
    started = _started(sleeper.pid)
    sleeper.kill()
    deadline = time.monotonic() + 10
    while worker_process._status(sleeper.pid)[0] != "Z":  # type: ignore[index]
        assert time.monotonic() < deadline, "the killed child never became a zombie"
        time.sleep(0.01)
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


@pytest.mark.parametrize(
    "change",
    [
        {"host": "another-machine"},
        {"boot_id": "another-boot"},
        {"pid_namespace": "pid:[1]"},
        {"pid": None},
        {"process_start_ticks": None},
        {"pid": True},
    ],
    ids=["another host", "another boot", "another pid namespace", "no pid", "no start", "a bool"],
)
def test_nothing_is_known_from_elsewhere(change: dict[str, object]) -> None:
    assert claimer_state({**_killed_child(), **change}) is Claimer.UNKNOWN


def test_an_event_written_before_the_fields_tells_nothing() -> None:
    assert claimer_state({"worker": "queue-worker", "host": compute_host()}) is Claimer.UNKNOWN


def test_a_proc_that_hides_processes_tells_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_process, "_proc_hides_processes", lambda: True)
    assert claimer_state(_killed_child()) is Claimer.UNKNOWN


def test_a_process_in_another_time_namespace_is_not_compared(
    sleeper: subprocess.Popen[bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    started = _started(sleeper.pid)
    earlier = {**started, "process_start_ticks": started["process_start_ticks"] - 1}
    readlink = worker_process._readlink

    def another_clock(path: str) -> str | None:
        if path == f"/proc/{sleeper.pid}/ns/time":
            return "time:[1]"
        return readlink(path)

    monkeypatch.setattr(worker_process, "_readlink", another_clock)
    assert claimer_state(earlier) is Claimer.UNKNOWN  # its start ticks read here are shifted


def test_a_proc_of_another_pid_namespace_records_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    readlink = worker_process._readlink
    monkeypatch.setattr(
        worker_process,
        "_readlink",
        lambda path: "1" if path == "/proc/self" else readlink(path),
    )
    assert this_process().fields() == dict.fromkeys(worker_process.PROCESS_FIELDS)
    assert claimer_state(_killed_child()) is Claimer.UNKNOWN


def test_without_its_own_stat_file_this_process_judges_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mine = _started(os.getpid())
    status = worker_process._status
    monkeypatch.setattr(
        worker_process, "_status", lambda pid: None if pid == os.getpid() else status(pid)
    )
    assert this_process().process_start_ticks is None
    # a claimer with this process's pid and another start would otherwise be judged gone
    assert claimer_state({**mine, "process_start_ticks": 1}) is Claimer.UNKNOWN


# ---------------------------------------------------------------------------
# The kernel's record of a memory-limit kill
# ---------------------------------------------------------------------------


def _journal(monkeypatch: pytest.MonkeyPatch, lines: list[str]) -> list[list[str]]:
    calls: list[list[str]] = []

    def run(argv: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, stdout="\n".join(lines) + "\n", stderr="")

    monkeypatch.setattr(worker_died.subprocess, "run", run)
    return calls


def test_a_kill_at_a_memory_cgroups_limit_is_read_from_the_kernel_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    line = _KERNEL_LINE.format(unit="worker.service", pid=4242)
    calls = _journal(
        monkeypatch,
        [
            "python invoked oom-killer: gfp_mask=0xcc0(GFP_KERNEL), order=0",
            _KERNEL_LINE.format(unit="worker.service", pid=42421),
            line.replace("CONSTRAINT_MEMCG", "CONSTRAINT_NONE").replace("4242", "4243"),
            line,
        ],
    )
    since = utcnow()
    assert memory_limit_kill(4242, since) == line
    assert memory_limit_kill(4243, since) is None  # killed for the machine, not at a limit
    assert memory_limit_kill(4244, since) is None
    assert calls[0][:2] == ["journalctl", "--dmesg"]
    assert calls[0][-1] == f"--since=@{int(since.timestamp()) - 1}"


def test_a_kernel_log_that_cannot_be_read_identifies_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def missing(*_: object, **__: object) -> None:
        raise FileNotFoundError("journalctl")

    monkeypatch.setattr(worker_died.subprocess, "run", missing)
    assert memory_limit_kill(4242, utcnow()) is None


# ---------------------------------------------------------------------------
# On Postgres
# ---------------------------------------------------------------------------


@pytest.fixture()
def factory(postgres_url: str) -> Iterator[sessionmaker[Session]]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine, future=True, expire_on_commit=False)
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture(autouse=True)
def _no_job_looked_at_yet() -> Iterator[None]:
    worker_died._looked_at_once.clear()
    yield
    worker_died._looked_at_once.clear()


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
    started: dict[str, Any],
    *,
    leased: bool = True,
    parent: uuid.UUID | None = None,
    prior: tuple[str, ...] = (),
) -> uuid.UUID:
    """A RUNNING job claimed by the process ``started`` names, after the events ``prior``."""
    now = utcnow()
    job = Job(
        operation="ping",
        queue_name=queues.PING,
        status=JobStatus.RUNNING,
        payload={},
        started_at=now,
        leased_until=now + timedelta(seconds=120) if leased else None,
        parent_job_id=parent,
    )
    with factory() as session:
        session.add(job)
        session.flush()
        for event in prior:
            session.add(JobEvent(job_id=job.id, event=event, level="warning"))
        session.add(JobEvent(job_id=job.id, event="job.started", fields=started, level="info"))
        session.commit()
        return job.id


def _read(factory: sessionmaker[Session], job_id: uuid.UUID) -> tuple[Job, list[JobEvent]]:
    with factory() as session:
        job = session.get(Job, job_id)
        events = (
            session.query(JobEvent).filter(JobEvent.job_id == job_id).order_by(JobEvent.id).all()
        )
        return job, events


#: Every name the event's fields may use: the names ``job.started`` and the reaper use.
_KNOWN_FIELDS = {"worker", "host", *worker_process.PROCESS_FIELDS} | {
    "prior_requeues",
    "max_requeues",
    "error_code",
}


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
def test_a_worker_killed_mid_operation_leaves_a_job_the_next_claim_requeues_and_runs(
    factory: sessionmaker[Session], postgres_url: str, tmp_path: Path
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
    left, _ = _read(factory, job_id)
    assert left.status == JobStatus.RUNNING

    # the restarted worker receives the redelivered message: a SIGKILL is no memory-limit kill
    worker, operation = _worker(factory)
    worker.handle_job(job_id)

    done, events = _read(factory, job_id)
    assert operation.runs == 1
    assert done.status == JobStatus.SUCCEEDED
    names = [e.event for e in events]
    assert names[0] == "job.started" and names.count(WORKER_DIED_EVENT) == 1
    at = names.index(WORKER_DIED_EVENT)
    requeued, claimed = events[at], events[at + 1]
    assert requeued.level == "warning"
    assert f"pid {killed.pid}" in requeued.message and "attempt 1 of 3" in requeued.message
    assert "memory" not in requeued.message
    assert requeued.fields["pid"] == killed.pid and requeued.fields["prior_requeues"] == 0
    assert set(requeued.fields) <= _KNOWN_FIELDS
    assert claimed.event == "job.started" and claimed.fields["pid"] == os.getpid()


@pytest.mark.integration
def test_a_worker_killed_at_its_memory_limit_fails_its_job_at_once(
    factory: sessionmaker[Session], monkeypatch: pytest.MonkeyPatch
) -> None:
    started = _killed_child()
    job_id = _running(factory, started)
    line = _KERNEL_LINE.format(unit="protea-dev-worker@protea.training.service", pid=started["pid"])
    asked: list[int] = []
    monkeypatch.setattr(
        worker_died, "memory_limit_kill", lambda pid, since: asked.append(pid) or line
    )
    worker, operation = _worker(factory)
    worker.handle_job(job_id)
    job, events = _read(factory, job_id)
    assert asked == [started["pid"]]
    assert operation.runs == 0
    assert job.status == JobStatus.FAILED and job.error_code == WORKER_DIED
    assert "killed at its memory limit" in job.error_message
    assert "protea-dev-worker@protea.training.service" in job.error_message
    assert f"pid {started['pid']}" in job.error_message
    assert [e.event for e in events] == ["job.started", WORKER_DIED_EVENT]
    assert events[-1].level == "error" and events[-1].fields["error_code"] == WORKER_DIED
    assert set(events[-1].fields) <= _KNOWN_FIELDS


@pytest.mark.integration
def test_requeues_stop_at_the_reapers_budget_which_counts_both_kinds(
    factory: sessionmaker[Session],
) -> None:
    prior = (LEASE_REQUEUE_EVENT, WORKER_DIED_EVENT, LEASE_REQUEUE_EVENT)
    job_id = _running(factory, _killed_child(), prior=prior)
    with factory() as session:
        assert lease_requeue_attempts(session, job_id) == 3
    worker, operation = _worker(factory)
    worker.handle_job(job_id)
    job, events = _read(factory, job_id)
    assert operation.runs == 0
    assert job.status == JobStatus.FAILED and job.error_code == WORKER_DIED
    assert "re-queued 3 time(s), the most allowed" in job.error_message
    assert "memory" not in job.error_message
    assert events[-1].fields["prior_requeues"] == 3 and events[-1].fields["max_requeues"] == 3


@pytest.mark.integration
def test_a_job_its_live_claimer_runs_is_handed_back_once_and_stays_running(
    factory: sessionmaker[Session], sleeper: subprocess.Popen[bytes]
) -> None:
    job_id = _running(factory, _started(sleeper.pid))
    worker, operation = _worker(factory)
    with pytest.raises(RetryLaterError) as looked:
        worker.handle_job(job_id)
    assert looked.value.delay_seconds == LOOK_AGAIN_SECONDS
    worker.handle_job(job_id)  # the next delivery: still running, acknowledged as before
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING
    assert [e.event for e in events] == ["job.started"]
    assert operation.runs == 0


@pytest.mark.integration
@pytest.mark.parametrize(("grace", "wait"), [(30, LOOK_AGAIN_SECONDS), (3, 2), (1, 0)])
def test_the_wait_ends_before_the_shutdown_grace(
    factory: sessionmaker[Session],
    sleeper: subprocess.Popen[bytes],
    monkeypatch: pytest.MonkeyPatch,
    grace: int,
    wait: int,
) -> None:
    # a shutdown watchdog armed during the wait acts on the job the consumer tracks
    tuning = SimpleNamespace(
        worker=SimpleNamespace(worker_shutdown_grace_seconds=grace, max_lease_requeues=3)
    )
    monkeypatch.setattr(worker_died, "get_tuning", lambda: tuning)
    job_id = _running(factory, _started(sleeper.pid))
    worker, _ = _worker(factory)
    with pytest.raises(RetryLaterError) as looked:
        worker.handle_job(job_id)
    assert looked.value.delay_seconds == wait


@pytest.mark.integration
def test_a_claimer_that_ended_between_two_looks_is_settled_at_the_second(
    factory: sessionmaker[Session], sleeper: subprocess.Popen[bytes]
) -> None:
    job_id = _running(factory, _started(sleeper.pid))
    worker, operation = _worker(factory)
    with pytest.raises(RetryLaterError):
        worker.handle_job(job_id)
    sleeper.kill()
    sleeper.wait()
    worker.handle_job(job_id)
    job, _ = _read(factory, job_id)
    assert job.status == JobStatus.SUCCEEDED and operation.runs == 1


@pytest.mark.integration
@pytest.mark.parametrize(
    "case", ["a start recorded before the fields", "a claimer on another host"]
)
def test_what_cannot_be_known_is_left_running(factory: sessionmaker[Session], case: str) -> None:
    if case == "a claimer on another host":
        started = {**_killed_child(), "host": "another-machine"}
    else:
        started = {"worker": "queue-worker", "host": "somewhere"}
    job_id = _running(factory, started)
    worker, operation = _worker(factory)
    worker.handle_job(job_id)
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING and operation.runs == 0
    assert [e.event for e in events] == ["job.started"]


@pytest.mark.integration
def test_a_deferred_coordinator_waits_whoever_claimed_it(factory: sessionmaker[Session]) -> None:
    job_id = _running(factory, _killed_child(), leased=False)
    worker, operation = _worker(factory)
    worker.handle_job(job_id)
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING and operation.runs == 0
    assert [e.event for e in events] == ["job.started"]


@pytest.mark.integration
def test_a_parent_whose_only_child_was_killed_at_its_limit_fails(
    factory: sessionmaker[Session], monkeypatch: pytest.MonkeyPatch
) -> None:
    parent_id = _running(factory, _started(os.getpid()))
    started = _killed_child()
    child_id = _running(factory, started, parent=parent_id)
    line = _KERNEL_LINE.format(unit="worker.service", pid=started["pid"])
    monkeypatch.setattr(worker_died, "memory_limit_kill", lambda pid, since: line)
    worker, _ = _worker(factory)
    worker.handle_job(child_id)
    child, _ = _read(factory, child_id)
    parent, _ = _read(factory, parent_id)
    assert child.status == JobStatus.FAILED and child.error_code == WORKER_DIED
    assert parent.status == JobStatus.FAILED and parent.error_code == "AllChildrenFailed"
