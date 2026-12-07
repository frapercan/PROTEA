"""Which process claimed a job, and whether that process still runs, is gone, or cannot be known.

A worker killed while it runs a job (the kernel's out-of-memory killer at the unit's
``MemoryMax``, a ``SIGKILL``, a crash of the interpreter) records nothing: its job stays
RUNNING with a lease nobody renews. ``job.started`` records the claiming process
(:func:`this_process`): its pid, its start time in clock ticks since boot
(``/proc/<pid>/stat``, field 22: a pid the kernel hands out again later starts at another
time), the kernel's boot id and the pid namespace. The stale job reaper reads it back
every pass and judges the claimer (:func:`claimer_state`).

The claimer is judged only on the reaper's own host, kernel boot and pid namespace, and
only when its pid, start ticks and boot id were recorded. Whether a process holds the pid
is asked of the kernel (``kill(pid, 0)``: ``ESRCH`` says none does, ``EPERM`` says one does
and belongs to another user), never inferred from ``/proc``, where a ``hidepid`` mount
hides another user's processes. ``/proc`` is read only for a process that exists: its
state, its threads and its start time. What cannot be read there is not known, and a start
time read there is compared with the recorded one only within one time namespace, since
``/proc`` shifts start times by the reader's.

Nothing here shells out or raises: a file that cannot be read is an answer of ``None``.
"""

from __future__ import annotations

import enum
import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, TypeGuard

from protea.core.host import compute_host

#: The fields ``job.started`` records of the claiming process, besides the host.
PROCESS_FIELDS: tuple[str, ...] = ("pid", "process_start_ticks", "boot_id", "pid_namespace")

#: A process whose stat file shows one of these states has exited (a zombie, or dead).
_EXITED_STATES = frozenset({"Z", "X"})


class Claimer(enum.Enum):
    """What became of the process that claimed a job, as far as this process can tell.

    Held in memory only, never stored: a verdict, not a recorded value.
    """

    RUNS = enum.auto()
    GONE = enum.auto()
    UNKNOWN = enum.auto()


def _read(path: str) -> str | None:
    try:
        with open(path, encoding="ascii", errors="replace") as handle:
            return handle.read()
    except OSError:
        return None


def _readlink(path: str) -> str | None:
    try:
        return os.readlink(path)
    except OSError:
        return None


def _status(pid: int) -> tuple[str, int] | None:
    """Process ``pid``'s state letter and start ticks, from one read of its stat file."""
    text = _read(f"/proc/{pid}/stat")
    if text is None:
        return None
    # the command name is in parentheses and may hold spaces and parentheses itself
    fields = text[text.rfind(")") + 1 :].split()
    if len(fields) < 20:
        return None
    try:
        return fields[0], int(fields[19])
    except ValueError:
        return None


def process_start_ticks(pid: int) -> int | None:
    """When process ``pid`` started, in clock ticks since boot; None when it cannot be read."""
    status = _status(pid)
    return None if status is None else status[1]


def _boot_id() -> str | None:
    text = _read("/proc/sys/kernel/random/boot_id")
    return (text.strip() or None) if text is not None else None


def _holds_a_process(pid: int) -> bool | None:
    """Whether a process holds ``pid`` in this pid namespace, as ``kill(pid, 0)`` answers.

    ``ESRCH``: none does. ``EPERM``: one does, and this process may not signal it. None when
    the kernel answers anything else.
    """
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None
    return True


def _tasks(pid: int) -> set[str] | None:
    """The thread ids under ``/proc/<pid>/task``; None when they cannot be listed."""
    try:
        return set(os.listdir(f"/proc/{pid}/task"))
    except OSError:
        return None


def _same_time_namespace(pid: int) -> bool:
    """Whether process ``pid`` is in this process's time namespace.

    ``/proc`` gives a process's start time shifted by the reader's time namespace, so a
    start time read here is that process's own only when both share one. A kernel without
    time namespaces has one clock for everybody; a link that cannot be read is no answer.
    """
    mine = _readlink("/proc/self/ns/time")
    if mine is None:
        return not os.path.exists("/proc/self/ns/time")
    return _readlink(f"/proc/{pid}/ns/time") == mine


@dataclass(frozen=True)
class WorkerProcess:
    """A process as ``job.started`` records it: pid, start time, kernel boot, pid namespace."""

    pid: int | None
    process_start_ticks: int | None
    boot_id: str | None
    pid_namespace: str | None

    def fields(self) -> dict[str, Any]:
        """The fields ``job.started`` records (:data:`PROCESS_FIELDS`)."""
        return {
            "pid": self.pid,
            "process_start_ticks": self.process_start_ticks,
            "boot_id": self.boot_id,
            "pid_namespace": self.pid_namespace,
        }


def this_process() -> WorkerProcess:
    """This process, read now (after a fork the child is another process).

    Every field is None unless ``/proc/self`` names this process's own pid: a ``/proc``
    mounted from another pid namespace (a container that shares its host's) describes
    the process under another number, so nothing it says could be checked later.
    """
    pid = os.getpid()
    if _readlink("/proc/self") != str(pid):
        return WorkerProcess(None, None, None, None)
    return WorkerProcess(pid, process_start_ticks(pid), _boot_id(), _readlink("/proc/self/ns/pid"))


def _is_count(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _judged_here(started: Mapping[str, Any], here: WorkerProcess) -> bool:
    """Whether the claimer ``started`` records can be judged from process ``here``.

    Only when the claimer recorded its pid, start ticks and boot id, and ran on the host,
    kernel boot and pid namespace of ``here``, which must be able to read them for itself.
    """
    pid, ticks = started.get("pid"), started.get("process_start_ticks")
    if not _is_count(pid) or pid <= 0 or not _is_count(ticks) or started.get("boot_id") is None:
        return False
    if here.boot_id is None or here.pid_namespace is None:
        return False
    return (
        started.get("host") == compute_host()
        and started.get("boot_id") == here.boot_id
        and started.get("pid_namespace") == here.pid_namespace
    )


def claimer_state(started: Mapping[str, Any]) -> Claimer:
    """What became of the process a ``job.started`` event recorded, as far as this one can tell.

    :attr:`Claimer.UNKNOWN` unless the claimer can be judged here (:func:`_judged_here`).
    Then it is gone when the kernel says no process holds its pid (``ESRCH``), when the
    process holding it has exited (a zombie) and ``/proc/<pid>/task`` holds no task but its
    leader, or when that process, in this time namespace, started at another time (the pid
    was handed out again). It runs when the process holding its pid started when it did.
    Anything else is :attr:`Claimer.UNKNOWN`: a kernel answer other than ``ESRCH`` or
    ``EPERM``, a stat file or a task list this process cannot read for a pid that exists,
    a process in another time namespace whose start time differs.
    """
    if not _judged_here(started, this_process()):
        return Claimer.UNKNOWN
    pid, ticks = int(started["pid"]), started["process_start_ticks"]
    holds = _holds_a_process(pid)
    if holds is None:
        return Claimer.UNKNOWN
    if not holds:
        return Claimer.GONE
    status = _status(pid)
    if status is None:
        return Claimer.UNKNOWN
    state, start = status
    if state in _EXITED_STATES:
        # a leader thread that exited while other threads run shows as a zombie, and runs
        tasks = _tasks(pid)
        if tasks is None:
            return Claimer.UNKNOWN
        if tasks <= {str(pid)}:
            return Claimer.GONE
    if start == ticks:
        return Claimer.RUNS
    return Claimer.GONE if _same_time_namespace(pid) else Claimer.UNKNOWN


__all__ = [
    "PROCESS_FIELDS",
    "Claimer",
    "WorkerProcess",
    "claimer_state",
    "process_start_ticks",
    "this_process",
]
