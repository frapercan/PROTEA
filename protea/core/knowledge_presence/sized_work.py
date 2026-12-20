"""Independent pieces of a reading, run in processes sized from a probe of the heaviest.

A reading of a knowledge presence store that splits its work into independent pieces whose
results add up exactly (slices of proteins, steps of an instance) runs them in processes of
their own. How many is measured, not fixed: one process runs the :data:`PROBE_PIECES`
heaviest pieces alone, and its own memory peak over them, the memory headroom and the
usable cores give how many run the rest side by side
(:mod:`protea.core.knowledge_presence._process_budget`). A fixed number may be asked
instead, and one process runs every piece in the caller's own process.

Each process runs its initializer once (the store, its graph, its links), with its Arrow
pool set to its share of the cores. The initializer keeps an error of its own and the piece
function raises it with each piece, so the cause reaches the caller instead of a bare
broken pool (:func:`start_process` and :func:`run_piece` do both for a setup function and a
work function). A :class:`Report` is told the sizing once, then the progress after each
piece.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import multiprocessing
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow as pa

from protea.core.knowledge_presence._process_budget import (
    memory_headroom,
    own_peak_bytes,
    sized_processes,
    usable_cores,
)

#: The heaviest pieces the first process runs alone before the others start: its peak over
#: them sizes how many run side by side.
PROBE_PIECES: Final[int] = 2


@dataclass(frozen=True)
class Sizing:
    """How many processes ran the pieces, and what sized them when it was measured."""

    processes: int
    probe_slices: tuple[int, ...] = ()
    probe_peak_bytes: int | None = None
    headroom_bytes: int | None = None
    cores: int | None = None


#: Told after each piece: the pieces run, the pieces, and the largest peak a process has
#: reported so far (None in one process).
SliceProgress = Callable[[int, int, int | None], None]


@dataclass(frozen=True)
class Report:
    """Who is told how the reading goes: the sizing once, then each piece."""

    on_sized: Callable[[Sizing], None] | None = None
    on_slice: SliceProgress | None = None


#: What a process holds between its pieces: the setup's state, or the error that kept it
#: from building it.
_PROCESS: dict[str, Any] = {}


def start_process(setup: Callable[..., Any], args: tuple[Any, ...], threads: int) -> None:
    """A process's initializer: its Arrow pool sized, then ``setup(*args)`` kept as its state."""
    # An error here would only reach the parent as a broken pool, its cause lost on the
    # child's standard error; it is kept and raised with each piece instead.
    try:
        pa.set_cpu_count(threads)
        _PROCESS["state"] = setup(*args)
    except Exception as error:  # noqa: BLE001 - raised again by every piece
        _PROCESS["failed"] = error


def run_piece[T](work: Callable[[Any, Any], T], piece: Any) -> tuple[T, int]:
    """One piece run in a process on its state, with the process's own memory peak."""
    if "failed" in _PROCESS:
        raise _PROCESS["failed"]
    return work(_PROCESS["state"], piece), own_peak_bytes()


@dataclass
class SizedWork[T]:
    """One reading's pieces, how a process runs them, and who adds them up and is told.

    ``initializer`` starts a process with ``initargs(threads)``; ``process`` runs one piece
    in it and returns the piece's result with the process's peak; ``local`` runs the pieces
    of the given indices in this process, one result at a time; ``add`` adds a result.
    """

    pieces: Sequence[Any]
    initializer: Callable[..., None]
    initargs: Callable[[int], tuple[Any, ...]]
    process: Callable[[Any], tuple[T, int]]
    local: Callable[[Sequence[int]], Iterable[T]]
    add: Callable[[T], None]
    report: Report = field(default_factory=Report)
    done: int = 0
    largest: int | None = None

    def sized(self, sizing: Sizing) -> Sizing:
        if self.report.on_sized is not None:
            self.report.on_sized(sizing)
        return sizing

    def counted(self, part: T, peak: int | None) -> None:
        self.add(part)
        self.done += 1
        if peak is not None:
            self.largest = peak if self.largest is None else max(self.largest, peak)
        if self.report.on_slice is not None:
            self.report.on_slice(self.done, len(self.pieces), self.largest)

    def in_this_process(self, indices: Sequence[int]) -> None:
        if indices:
            for part in self.local(indices):
                self.counted(part, None)

    def pool(self, workers: int, cores: int) -> ProcessPoolExecutor:
        # Spawned, not forked: the job's worker holds threads and connections a fork copies.
        return ProcessPoolExecutor(
            workers,
            multiprocessing.get_context("spawn"),
            self.initializer,
            self.initargs(max(1, cores // workers)),
        )

    def probe(self, weights: Sequence[int], cores: int) -> Sizing:
        """The heaviest pieces run in one process alone, and the processes its peak over them
        sizes for the rest."""
        heaviest = sorted(range(len(self.pieces)), key=lambda i: (-weights[i], i))
        heaviest = heaviest[:PROBE_PIECES]
        peak = 0
        with self.pool(1, cores) as alone:
            # One process, so the heaviest pieces run one after the other in it.
            for index in heaviest:
                part, peak = alone.submit(self.process, self.pieces[index]).result()
                self.counted(part, peak)
        headroom, rest = memory_headroom(), len(self.pieces) - len(heaviest)
        used = sized_processes(peak, rest, headroom, cores)
        return Sizing(used, tuple(heaviest), peak, headroom, cores)

    def run(self, processes: int | None, weights: Callable[[], Sequence[int]]) -> Sizing:
        """Every piece run: in this process (``processes`` 1, or a single piece), in that many
        processes, or (None) in as many as a probe of the heaviest by ``weights`` sizes."""
        if processes is not None and processes < 1:
            raise ValueError(f"processes={processes}: one or more, or None to size them")
        if processes == 1 or len(self.pieces) <= 1:
            sizing = self.sized(Sizing(processes=1))
            self.in_this_process(range(len(self.pieces)))
            return sizing
        cores = usable_cores()
        if processes is None:
            sizing = self.sized(self.probe(weights(), cores))
        else:
            sizing = self.sized(Sizing(processes=processes))
        probed = set(sizing.probe_slices)
        rest = [i for i in range(len(self.pieces)) if i not in probed]
        if sizing.processes == 1 or not rest:
            self.in_this_process(rest)
            return sizing
        with self.pool(sizing.processes, cores) as pool:
            for part, peak in pool.map(self.process, [self.pieces[i] for i in rest]):
                self.counted(part, peak)
        return sizing


__all__ = [
    "PROBE_PIECES",
    "Report",
    "SizedWork",
    "SliceProgress",
    "Sizing",
    "run_piece",
    "start_process",
]
