"""How many processes a reading of a knowledge presence store can run side by side.

A reading that splits its work into independent slices runs them in processes of their
own. How many is not a fixed number: it is the cores this process may use (its CPU
affinity and the CPU quota of every cgroup above it) and the memory it may still take (the
tightest memory limit of a cgroup above it, less what that cgroup holds, and the host's
available memory), divided by what one slice measured in a process of its own.

A process's peak is its own resident high-water mark (``VmHWM``), which starts afresh at
exec: ``ru_maxrss`` does not, so a child started by a worker that once held 10 GB would
report 10 GB.

Linux reports all of this through ``/proc`` and ``/sys/fs/cgroup``. Only cgroup v2 mounted
at ``/sys/fs/cgroup`` is read: under cgroup v1 or a hybrid layout no cgroup limit is seen
and the host's available memory alone bounds the processes. Where a file is missing or
unreadable the bound it gives is not applied, and with no memory figure at all a reading
runs in one process. Standard library only.
"""

from __future__ import annotations

import math
import os
import resource
from pathlib import Path
from typing import Final

#: The share of the memory headroom the processes may take together: a process's peak is
#: measured on the heaviest slices, and it still grows a little over the many it counts.
HEADROOM_SHARE: Final[float] = 0.75

_CGROUP_ROOT: Final[Path] = Path("/sys/fs/cgroup")
_MEMINFO: Final[Path] = Path("/proc/meminfo")
_SELF_CGROUP: Final[Path] = Path("/proc/self/cgroup")
_SELF_STATUS: Final[Path] = Path("/proc/self/status")


def _own_cgroups(root: Path = _CGROUP_ROOT, self_cgroup: Path = _SELF_CGROUP) -> list[Path]:
    """This process's cgroup v2 folder and every folder above it, innermost first."""
    try:
        lines = self_cgroup.read_text(encoding="ascii").splitlines()
    except OSError:
        return []
    unified = [line.split(":", 2)[2] for line in lines if line.startswith("0::")]
    if not unified:
        return []
    folder = root / unified[0].lstrip("/")
    return [folder, *[p for p in folder.parents if p.is_relative_to(root)]]


def _read(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii").strip()
    except OSError:
        return None


def _whole(text: str | None) -> int | None:
    try:
        return int(text) if text is not None else None
    except ValueError:
        return None


def own_peak_bytes(status: Path = _SELF_STATUS) -> int:
    """This process's own resident peak in bytes (``VmHWM``); ``ru_maxrss`` where the
    status file does not say it."""
    for line in (_read(status) or "").splitlines():
        words = line.split()
        if words[:1] == ["VmHWM:"] and len(words) > 1 and (kib := _whole(words[1])) is not None:
            return kib * 1024
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def memory_headroom(
    root: Path = _CGROUP_ROOT, self_cgroup: Path = _SELF_CGROUP, meminfo: Path = _MEMINFO
) -> int | None:
    """The bytes this process and its children may still take, or None when unknown."""
    bounds: list[int] = []
    for folder in _own_cgroups(root, self_cgroup):
        limit, held = _whole(_read(folder / "memory.max")), _whole(_read(folder / "memory.current"))
        if limit is not None and held is not None:
            bounds.append(max(0, limit - held))
    for line in (_read(meminfo) or "").splitlines():
        words = line.split()
        if words[:1] == ["MemAvailable:"] and len(words) > 1 and _whole(words[1]) is not None:
            bounds.append(int(words[1]) * 1024)
    return min(bounds) if bounds else None


def usable_cores(root: Path = _CGROUP_ROOT, self_cgroup: Path = _SELF_CGROUP) -> int:
    """The cores this process may run on: its affinity, bounded by every cgroup CPU quota."""
    cores = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    bounds = [cores or 1]
    for folder in _own_cgroups(root, self_cgroup):
        quota = (_read(folder / "cpu.max") or "max").split()
        if len(quota) == 2:
            share, period = _whole(quota[0]), _whole(quota[1])
            if share is not None and period:
                bounds.append(max(1, math.ceil(share / period)))
    return min(bounds)


def sized_processes(peak_bytes: int, slices: int, headroom: int | None, cores: int) -> int:
    """The processes for ``slices`` slices of ``peak_bytes`` each: at least one, never more
    than the slices, the cores or the memory headroom's share allows."""
    if slices <= 1 or headroom is None or peak_bytes <= 0:
        return 1
    by_memory = int(headroom * HEADROOM_SHARE) // peak_bytes
    return max(1, min(slices, cores, by_memory))


__all__ = [
    "HEADROOM_SHARE",
    "memory_headroom",
    "own_peak_bytes",
    "sized_processes",
    "usable_cores",
]
