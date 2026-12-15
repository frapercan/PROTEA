"""How many processes a reading of a knowledge presence store runs side by side.

The cores are the affinity bounded by every cgroup CPU quota above the process; the memory
headroom is the tightest cgroup limit above it less what that cgroup holds, and the host's
available memory; the processes are the headroom's share over one slice's measured peak,
never more than the slices or the cores, and one when the memory is unknown.
"""

from __future__ import annotations

import multiprocessing
import os
import resource
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pytest

from protea.core.knowledge_presence import _process_budget as budget

GIB = 1024**3


def _cgroups(tmp_path: Path, levels: dict[str, dict[str, str]]) -> tuple[Path, Path]:
    """A fake cgroup v2 tree, ``levels`` mapping a folder under the root to its files, and
    the ``/proc/self/cgroup`` naming the deepest one."""
    root = tmp_path / "cgroup"
    for folder, files in levels.items():
        (root / folder).mkdir(parents=True, exist_ok=True)
        for name, text in files.items():
            (root / folder / name).write_text(text + "\n", encoding="ascii")
    deepest = max(levels, key=lambda folder: folder.count("/"))
    own = tmp_path / "self-cgroup"
    own.write_text(f"0::/{deepest}\n", encoding="ascii")
    return root, own


def _meminfo(tmp_path: Path, available_kib: int) -> Path:
    path = tmp_path / "meminfo"
    path.write_text(
        f"MemTotal:       65000000 kB\nMemAvailable:   {available_kib} kB\n", encoding="ascii"
    )
    return path


def test_the_tightest_cgroup_bounds_the_memory_headroom(tmp_path: Path) -> None:
    root, own = _cgroups(
        tmp_path,
        {
            "user.slice": {"memory.max": "max", "memory.current": str(3 * GIB)},
            "user.slice/worker.service": {
                "memory.max": str(16 * GIB),
                "memory.current": str(2 * GIB),
            },
        },
    )
    meminfo = _meminfo(tmp_path, 40 * 1024 * 1024)
    assert budget.memory_headroom(root, own, meminfo) == 14 * GIB


def test_the_host_bounds_the_headroom_when_it_has_less(tmp_path: Path) -> None:
    root, own = _cgroups(
        tmp_path, {"worker.service": {"memory.max": str(16 * GIB), "memory.current": "0"}}
    )
    meminfo = _meminfo(tmp_path, 5 * 1024 * 1024)
    assert budget.memory_headroom(root, own, meminfo) == 5 * GIB


def test_a_cgroup_past_its_limit_leaves_no_headroom(tmp_path: Path) -> None:
    root, own = _cgroups(
        tmp_path,
        {"worker.service": {"memory.max": str(GIB), "memory.current": str(2 * GIB)}},
    )
    assert budget.memory_headroom(root, own, tmp_path / "missing") == 0


def test_no_memory_figure_leaves_the_headroom_unknown(tmp_path: Path) -> None:
    root, own = _cgroups(tmp_path, {"worker.service": {"memory.max": "max"}})
    assert budget.memory_headroom(root, own, tmp_path / "missing") is None
    assert budget.memory_headroom(root, tmp_path / "no-self-cgroup", tmp_path / "x") is None


def test_a_cgroup_quota_bounds_the_cores(tmp_path: Path) -> None:
    root, own = _cgroups(
        tmp_path,
        {
            "user.slice": {"cpu.max": "max 100000"},
            "user.slice/worker.service": {"cpu.max": "250000 100000"},
        },
    )
    affinity = len(os.sched_getaffinity(0))
    assert budget.usable_cores(root, own) == min(affinity, 3)


def test_without_a_quota_the_cores_are_the_affinity(tmp_path: Path) -> None:
    root, own = _cgroups(tmp_path, {"worker.service": {}})
    assert budget.usable_cores(root, own) == len(os.sched_getaffinity(0))


@pytest.mark.parametrize(
    ("peak", "slices", "headroom", "cores", "expected"),
    [
        (GIB, 365, 16 * GIB, 12, 12),  # the cores bound
        (2 * GIB, 365, 16 * GIB, 12, 6),  # three quarters of 16 GiB over 2 GiB
        (GIB, 3, 16 * GIB, 12, 3),  # never more than the slices
        (20 * GIB, 365, 16 * GIB, 12, 1),  # at least one
        (GIB, 365, None, 12, 1),  # the memory unknown
        (GIB, 1, 16 * GIB, 12, 1),  # one slice left
        (0, 365, 16 * GIB, 12, 1),  # no peak measured
    ],
)
def test_the_processes_are_the_headroom_over_a_slice_within_the_cores(
    peak: int, slices: int, headroom: int | None, cores: int, expected: int
) -> None:
    assert budget.sized_processes(peak, slices, headroom, cores) == expected


def _status(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "status"
    path.write_text(text, encoding="ascii")
    return path


def test_the_own_peak_is_the_status_high_water_mark(tmp_path: Path) -> None:
    status = _status(tmp_path, "Name:\tpython\nVmPeak:\t 900000 kB\nVmHWM:\t  123456 kB\n")
    assert budget.own_peak_bytes(status) == 123456 * 1024


@pytest.mark.parametrize("text", ["", "VmHWM:\n", "VmHWM:\tmany kB\n"])
def test_without_a_high_water_mark_the_peak_is_the_rusage_one(tmp_path: Path, text: str) -> None:
    assert budget.own_peak_bytes(_status(tmp_path, text)) > 0


def test_a_child_reports_its_own_peak_not_the_parents(tmp_path: Path) -> None:
    """``ru_maxrss`` survives exec, so a child of a process that once held a lot reported
    that; the high-water mark of the child's own memory does not."""
    held = 400 * 1024 * 1024
    blob = b"x" * held
    del blob
    parent = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    assert parent >= held
    with ProcessPoolExecutor(1, multiprocessing.get_context("spawn")) as child:
        own = child.submit(budget.own_peak_bytes).result()
        inherited = child.submit(_rusage_peak).result()
    assert own < held // 2 < inherited


def _rusage_peak() -> int:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def test_a_memory_limit_without_its_usage_is_not_a_bound(tmp_path: Path) -> None:
    root, own = _cgroups(tmp_path, {"worker.service": {"memory.max": str(GIB)}})
    meminfo = _meminfo(tmp_path, 5 * 1024 * 1024)
    assert budget.memory_headroom(root, own, meminfo) == 5 * GIB


@pytest.mark.parametrize("quota", ["max", "abc 100000", "250000", "250000 0", "1 2 3"])
def test_a_malformed_cpu_quota_is_not_a_bound(tmp_path: Path, quota: str) -> None:
    root, own = _cgroups(tmp_path, {"worker.service": {"cpu.max": quota}})
    assert budget.usable_cores(root, own) == len(os.sched_getaffinity(0))


def test_the_root_cgroup_line_reads_the_root(tmp_path: Path) -> None:
    root = tmp_path / "cgroup"
    root.mkdir()
    (root / "memory.max").write_text(str(2 * GIB), encoding="ascii")
    (root / "memory.current").write_text(str(GIB), encoding="ascii")
    own = tmp_path / "self-cgroup"
    own.write_text("0::/\n", encoding="ascii")
    assert budget.memory_headroom(root, own, tmp_path / "missing") == GIB
