"""The transition counts tell how their processes were sized and how far they are.

``measure_knowledge_transitions`` emits one event with the sizing, and one after the first
slice, every twentieth of them and the last, carrying the job's progress columns and the
largest peak a counting process has reported.
"""

from __future__ import annotations

from typing import Any

from protea.core.knowledge_presence import counts
from protea.core.operations import measure_knowledge_transitions as operation


def _recorder() -> tuple[list[tuple[str, dict[str, Any]]], Any]:
    seen: list[tuple[str, dict[str, Any]]] = []

    def emit(event: str, _message: str | None, fields: dict[str, Any], level: str) -> None:
        assert level == "info"
        seen.append((event, fields))

    return seen, emit


def test_the_slices_are_told_after_the_first_every_twentieth_and_the_last() -> None:
    seen, emit = _recorder()
    told = operation.slice_events(emit)
    for done in range(1, 367):
        told(done, 366, None if done < 3 else 2_000_000_000)
    counted = [fields["slices_counted"] for _event, fields in seen]
    assert counted[0] == 1 and counted[-1] == 366
    assert len(counted) == len(set(counted)) == 21
    assert all(event == "measure_knowledge_transitions.slices" for event, _ in seen)
    last = seen[-1][1]
    assert last["_progress_current"] == last["_progress_total"] == 366
    assert last["largest_process_peak_bytes"] == 2_000_000_000
    assert seen[0][1]["largest_process_peak_bytes"] is None


def test_a_few_slices_are_each_told() -> None:
    seen, emit = _recorder()
    told = operation.slice_events(emit)
    for done in range(1, 4):
        told(done, 3, None)
    assert [fields["slices_counted"] for _event, fields in seen] == [1, 2, 3]


def test_the_sizing_is_told_with_what_measured_it() -> None:
    seen, emit = _recorder()
    operation.sizing_event(emit)(counts.Sizing(7, (273, 12), 1_500_000_000, 13 * 2**30, 12))
    assert seen == [
        (
            "measure_knowledge_transitions.sized",
            {
                "processes": 7,
                "probe_slices": [273, 12],
                "probe_peak_bytes": 1_500_000_000,
                "headroom_bytes": 13 * 2**30,
                "cores": 12,
            },
        )
    ]
