"""Which process claimed a job, and whether that process is known to be gone.

A worker killed while it runs a job (the kernel's out-of-memory killer at the unit's
``MemoryMax``, a ``SIGKILL``) records nothing: its job stays RUNNING, and the broker
redelivers the unacknowledged message to the restarted worker. Until this module, that
worker's claim found the job RUNNING, returned, and the message was acknowledged without
anything said: the row stayed RUNNING until the reaper's event grace (45 minutes) and was
then requeued to run again, at the same memory limit.

``job.started`` now records the claiming process: its pid, its start time in clock ticks
since boot (``/proc/<pid>/stat``, field 22; a pid the kernel hands out again later starts
at another time), the kernel's boot id and the pid namespace. A worker that finds a job
RUNNING can then tell, when it runs on the same kernel boot and in the same pid
namespace, that the process which claimed the job no longer exists
(:func:`claiming_process_gone`). Anywhere else (another machine, a reboot, another
container) nothing can be known from here, and the answer is that the process may still
run.

Nothing here shells out or raises: a file that cannot be read is an answer of ``None``.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

#: The fields ``job.started`` records of the claiming process, besides the host.
PROCESS_FIELDS: tuple[str, ...] = ("pid", "process_start_ticks", "boot_id", "pid_namespace")

#: A process in one of these states has exited, and only its entry is left.
_EXITED_STATES = frozenset({"Z", "X"})


def _read(path: str) -> str | None:
    try:
        with open(path, encoding="ascii", errors="replace") as handle:
            return handle.read()
    except OSError:
        return None


def _stat_fields(pid: int) -> list[str] | None:
    """The fields of ``/proc/<pid>/stat`` after the command name (field 3 onward)."""
    text = _read(f"/proc/{pid}/stat")
    if text is None:
        return None
    # the command name is in parentheses and may hold spaces and parentheses itself
    end = text.rfind(")")
    if end < 0:
        return None
    return text[end + 1 :].split()


def process_start_ticks(pid: int) -> int | None:
    """When process ``pid`` started, in clock ticks since boot; None when it cannot be read."""
    fields = _stat_fields(pid)
    if fields is None or len(fields) < 20:
        return None
    try:
        return int(fields[19])
    except ValueError:
        return None


def _state(pid: int) -> str | None:
    fields = _stat_fields(pid)
    return fields[0] if fields else None


def _boot_id() -> str | None:
    text = _read("/proc/sys/kernel/random/boot_id")
    if text is None:
        return None
    return text.strip() or None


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


def _pid_namespace() -> str | None:
    try:
        return os.readlink("/proc/self/ns/pid")
    except OSError:
        return None


@dataclass(frozen=True)
class WorkerProcess:
    """A process as ``job.started`` records it: pid, start time, kernel boot, pid namespace."""

    pid: int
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
    """This process, read now (after a fork the child is another process)."""
    pid = os.getpid()
    return WorkerProcess(pid, process_start_ticks(pid), _boot_id(), _pid_namespace())


def claiming_process_gone(started: Mapping[str, Any]) -> bool:
    """Whether the process a ``job.started`` event recorded is known to be gone.

    Known only from the same kernel boot and the same pid namespace as this process:
    then the process is gone when no process holds its pid, when the process holding it
    started at another time (the pid was handed out again), or when it has exited and
    only its entry is left. An event without these fields (written before they were
    recorded), one from another boot, machine or namespace, or a pid this process may
    not see (``/proc`` mounted with ``hidepid``) answers False: the process may still
    run, and nothing is concluded.
    """
    here = this_process()
    pid = started.get("pid")
    ticks = started.get("process_start_ticks")
    if not isinstance(pid, int) or isinstance(pid, bool) or not isinstance(ticks, int):
        return False
    if here.boot_id is None or started.get("boot_id") != here.boot_id:
        return False
    if here.pid_namespace is None or started.get("pid_namespace") != here.pid_namespace:
        return False
    if pid == here.pid:
        return ticks != here.process_start_ticks
    now = process_start_ticks(pid)
    if now is None:
        # no entry: gone, unless /proc hides other users' processes from this one
        return not os.path.exists(f"/proc/{pid}") and not _proc_hides_processes()
    return now != ticks or _state(pid) in _EXITED_STATES


__all__ = [
    "PROCESS_FIELDS",
    "WorkerProcess",
    "claiming_process_gone",
    "process_start_ticks",
    "this_process",
]
