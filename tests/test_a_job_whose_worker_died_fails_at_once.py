"""A job whose worker is killed while it runs fails at once, saying so, and never runs again.

MEASURED, which is why this file exists: stage S6's first ``fit_regime_calibration``
(job ``eefe35ba``) grew past the training worker's memory limit and the kernel killed
the worker. The broker redelivered the unacknowledged message to the restarted worker,
whose claim found the job RUNNING, returned, and acknowledged the message without a
word: the row stayed RUNNING, and left alone it would have waited for the reaper's
45-minute event grace and then been requeued to run again, into the same limit.

``job.started`` now records the claiming process (pid, start time, kernel boot, pid
namespace), and a claim that finds the job RUNNING fails it when that process is
known to be gone (``error_code = worker_died``, event ``job.worker_died``).

The first tests pin the process check itself; the rest run against Postgres, the
first of them with a real worker process killed by ``SIGKILL`` mid-operation.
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
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from protea.core import queues
from protea.core.contracts.registry import OperationRegistry
from protea.core.operation_spec import OperationSpec
from protea.core.utils import utcnow
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.workers import worker_process
from protea.workers.base_worker import BaseWorker, WorkerConfig
from protea.workers.worker_died import WORKER_DIED, WORKER_DIED_EVENT
from protea.workers.worker_process import claiming_process_gone, process_start_ticks, this_process

ROOT = Path(__file__).resolve().parents[1]
_PING_SPEC = OperationSpec("infrastructure", "job", queues.PING, "database", "cpu")


def _killed_child() -> dict[str, object]:
    """The fields ``job.started`` would record of a child process, once it is killed."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        fields = {**this_process().fields(), "pid": child.pid}
        fields["process_start_ticks"] = process_start_ticks(child.pid)
    finally:
        child.kill()
        child.wait()
    return fields


# ---------------------------------------------------------------------------
# The process check
# ---------------------------------------------------------------------------


def test_this_process_is_not_gone() -> None:
    assert claiming_process_gone(this_process().fields()) is False


def test_a_killed_process_is_gone() -> None:
    assert claiming_process_gone(_killed_child()) is True


def test_a_pid_handed_out_again_is_another_process() -> None:
    mine = this_process().fields()
    earlier = {**mine, "process_start_ticks": int(mine["process_start_ticks"]) - 1}
    assert claiming_process_gone(earlier) is True


@pytest.mark.parametrize(
    "change",
    [
        {"boot_id": "another-boot"},
        {"pid_namespace": "pid:[1]"},
        {"pid": None},
        {"process_start_ticks": None},
    ],
    ids=["another boot or machine", "another pid namespace", "no pid", "no start time"],
)
def test_nothing_is_concluded_from_elsewhere(change: dict[str, object]) -> None:
    assert claiming_process_gone({**_killed_child(), **change}) is False


def test_an_event_written_before_the_fields_concludes_nothing() -> None:
    assert claiming_process_gone({"worker": "queue-worker", "host": "somewhere"}) is False


def test_a_proc_that_hides_processes_concludes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_process, "_proc_hides_processes", lambda: True)
    assert claiming_process_gone(_killed_child()) is False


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


def _registry() -> tuple[OperationRegistry, MagicMock]:
    operation = MagicMock()
    operation.name = "ping"
    registry = OperationRegistry()
    registry.register(operation, _PING_SPEC)
    return registry, operation


def _running(
    factory: sessionmaker[Session],
    started: dict[str, object],
    *,
    leased: bool = True,
    parent: uuid.UUID | None = None,
) -> uuid.UUID:
    """A RUNNING job claimed by the process ``started`` names."""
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
        session.add(JobEvent(job_id=job.id, event="job.started", fields=started, level="info"))
        session.commit()
        return job.id


def _read(factory: sessionmaker[Session], job_id: uuid.UUID) -> tuple[Job, list[str]]:
    with factory() as session:
        job = session.get(Job, job_id)
        events = [
            e.event
            for e in session.query(JobEvent)
            .filter(JobEvent.job_id == job_id)
            .order_by(JobEvent.id)
            .all()
        ]
        return job, events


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
def test_a_worker_killed_mid_operation_leaves_a_job_the_next_claim_fails(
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
    worker = subprocess.Popen(
        [sys.executable, "-c", _WORKER, str(job_id), str(marker)],
        env=env,
        cwd=ROOT,
    )
    try:
        deadline = time.monotonic() + 60
        while not marker.exists():
            assert worker.poll() is None, "the worker exited before its operation ran"
            assert time.monotonic() < deadline, "the worker never started its operation"
            time.sleep(0.1)
        os.kill(worker.pid, signal.SIGKILL)
    finally:
        worker.wait(timeout=30)
    killed, _ = _read(factory, job_id)
    assert killed.status == JobStatus.RUNNING

    # the restarted worker receives the redelivered message
    registry, operation = _registry()
    BaseWorker(factory, registry, WorkerConfig("queue-worker")).handle_job(job_id)

    failed, events = _read(factory, job_id)
    operation.execute.assert_not_called()
    assert failed.status == JobStatus.FAILED
    assert failed.error_code == WORKER_DIED
    assert "died while running it" in failed.error_message
    assert "memory limit" in failed.error_message
    assert f"pid {worker.pid}" in failed.error_message
    assert failed.finished_at is not None
    assert events[-1] == WORKER_DIED_EVENT
    assert events.count("job.started") == 1


@pytest.mark.integration
def test_a_job_its_live_worker_runs_is_left_running(factory: sessionmaker[Session]) -> None:
    job_id = _running(factory, {"worker": "queue-worker", **this_process().fields()})
    registry, operation = _registry()
    BaseWorker(factory, registry, WorkerConfig("queue-worker")).handle_job(job_id)
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING
    assert events == ["job.started"]
    operation.execute.assert_not_called()


@pytest.mark.integration
def test_a_deferred_coordinator_waits_whoever_claimed_it(factory: sessionmaker[Session]) -> None:
    job_id = _running(factory, {"worker": "queue-worker", **_killed_child()}, leased=False)
    registry, _ = _registry()
    BaseWorker(factory, registry, WorkerConfig("queue-worker")).handle_job(job_id)
    job, events = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING
    assert events == ["job.started"]


@pytest.mark.integration
def test_a_start_recorded_before_the_fields_is_left_running(
    factory: sessionmaker[Session],
) -> None:
    job_id = _running(factory, {"worker": "queue-worker", "host": "somewhere"})
    registry, _ = _registry()
    BaseWorker(factory, registry, WorkerConfig("queue-worker")).handle_job(job_id)
    job, _ = _read(factory, job_id)
    assert job.status == JobStatus.RUNNING


@pytest.mark.integration
def test_a_parent_whose_only_child_died_fails(factory: sessionmaker[Session]) -> None:
    parent_id = _running(factory, {"worker": "queue-worker", **this_process().fields()})
    child_id = _running(factory, {"worker": "queue-worker", **_killed_child()}, parent=parent_id)
    registry, _ = _registry()
    BaseWorker(factory, registry, WorkerConfig("queue-worker")).handle_job(child_id)
    child, _ = _read(factory, child_id)
    parent, _ = _read(factory, parent_id)
    assert child.status == JobStatus.FAILED and child.error_code == WORKER_DIED
    assert parent.status == JobStatus.FAILED and parent.error_code == "AllChildrenFailed"
