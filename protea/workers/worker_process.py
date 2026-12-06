"""Which process claimed a job, and whether that process still runs, is gone, or cannot be known.

A worker killed while it runs a job (the kernel's out-of-memory killer at the unit's
``MemoryMax``, a ``SIGKILL``, a crash of the interpreter) records nothing: its job stays
RUNNING, and the broker redelivers the unacknowledged message, most often to the same
unit's restarted worker, whose claim finds the job RUNNING. ``job.started`` records the
claiming process so that worker can tell what became of it (:func:`this_process`): its
pid, its start time in clock ticks since boot (``/proc/<pid>/stat``, field 22: a pid the
kernel hands out again later starts at another time), the kernel's boot id and the pid
namespace.

What can be known from here (:func:`claimer_state`) is known only for a claimer on the
same host, the same kernel boot and the same pid namespace, through a ``/proc`` that
belongs to that pid namespace; and a start time read here is compared with the recorded
one only for a process in this process's time namespace, since ``/proc`` shifts start
times by the reader's. Anything else (another machine or container, a reboot, a start
recorded before these fields, ``/proc`` mounted with ``hidepid``) is not known.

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


def _proc_hides_processes() -> bool:
    """Whether ``/proc`` is mounted with ``hidepid``, so another user's process may not show."""
    text = _read("/proc/self/mountinfo")
    if text is None:
        return True
    for line in text.splitlines():
        mount, _, source = line.partition(" - ")
        if mount.split()[4:5] != ["/proc"] or not source.startswith("proc "):
            continue
        options = source.split()[-1].split(",")
        hidden = [o.split("=", 1)[1] for o in options if o.startswith("hidepid=")]
        return any(value not in ("0", "off") for value in hidden)
    return True


def _only_its_leader_left(pid: int) -> bool:
    """Whether process ``pid`` has no task but its leader thread (or none at all).

    A process whose leader thread exited while other threads run shows the leader as a
    zombie in its stat file, yet it runs: it is gone only when no other task is left.
    """
    try:
        tasks = os.listdir(f"/proc/{pid}/task")
    except OSError:
        return True
    return set(tasks) <= {str(pid)}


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


def claimer_state(started: Mapping[str, Any]) -> Claimer:
    """What became of the process a ``job.started`` event recorded, as far as this one can tell.

    Known only when this process can read itself in ``/proc`` (:func:`this_process`) and
    the claimer ran on the same host, kernel boot and pid namespace. Then the claimer is
    gone when no process holds its pid (and ``/proc`` hides nobody), when the process
    holding it has exited with no task left, or when that process, in this time
    namespace, started at another time (the pid was handed out again); it runs when the
    process holding its pid started when it did. Anything else is
    :attr:`Claimer.UNKNOWN`: an event written before these fields, another host, boot or
    namespace, a process in another time namespace, ``/proc`` mounted with ``hidepid``.
    """
    here = this_process()
    pid, ticks = started.get("pid"), started.get("process_start_ticks")
    if here.process_start_ticks is None or here.boot_id is None or here.pid_namespace is None:
        return Claimer.UNKNOWN
    if not _is_count(pid) or not _is_count(ticks):
        return Claimer.UNKNOWN
    if (
        started.get("host") != compute_host()
        or started.get("boot_id") != here.boot_id
        or started.get("pid_namespace") != here.pid_namespace
    ):
        return Claimer.UNKNOWN
    if pid == here.pid:
        return Claimer.RUNS if ticks == here.process_start_ticks else Claimer.GONE
    status = _status(pid)
    if status is None:
        if os.path.exists(f"/proc/{pid}") or _proc_hides_processes():
            return Claimer.UNKNOWN
        return Claimer.GONE
    state, now = status
    if state in _EXITED_STATES and _only_its_leader_left(pid):
        return Claimer.GONE
    if now == ticks:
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
