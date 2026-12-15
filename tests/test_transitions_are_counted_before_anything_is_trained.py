"""Invariant 20: the counts table per atomic step and stratum, and the campaign blocks.

On the scenario's store at mark 194, every atomic step is counted over the proteins at risk
at its earlier end alone, on both populations; one reader view per slice serves every step
and gives the reader's own events; each step's block shares sum to one; and the
description-length rule names a block only where a rate of its own saves more bits than its
parameter costs, never a block that keeps its share.
"""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import counts, export_form, read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import scenario_store


@pytest.fixture()
def counted(tmp_path: Path) -> tuple[read.Store, object, counts.Tally]:
    folder, _manifest = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    return store, axis, counts.count_steps(store, axis, slice_size=3)


def test_each_step_is_counted_over_the_proteins_at_risk_at_its_start(counted) -> None:
    store, _axis, tally = counted
    expected = {
        (int(start.release), int(end.release)): len(export_form.members_at(store, start.release))
        for start, end in zip(store.snapshots, store.snapshots[1:], strict=False)
    }
    assert dict(tally.at_risk) == expected == {(160, 172): 6, (172, 183): 5, (183, 194): 4}


def test_the_shared_view_gives_the_readers_own_events(counted) -> None:
    store, axis, tally = counted
    rows = counts.counts_rows(tally)
    assert {r["population"] for r in rows} == set(counts.POPULATIONS)
    for earlier, later in tally.at_risk:
        at_risk = export_form.members_at(store, earlier)
        events = read.transition(store, earlier, later, at_risk, axis, 194).events
        for population in counts.POPULATIONS:
            mine = sum(
                r["pairs"]
                for r in rows
                if r["population"] == population and (r["earlier"], r["later"]) == (earlier, later)
            )
            assert mine == sum(1 for e in events if e[population]), (earlier, later, population)


def test_each_cell_counts_its_proteins_once(counted) -> None:
    _store, _axis, tally = counted
    for row in counts.counts_rows(tally):
        assert 1 <= row["proteins"] <= row["pairs"]


def test_each_steps_block_shares_sum_to_one(counted) -> None:
    _store, _axis, tally = counted
    blocks = counts.block_rows(tally)
    gains: Counter[tuple[int, int]] = Counter()
    losses: Counter[tuple[int, int]] = Counter()
    for row in blocks:
        step = (row["earlier"], row["later"])
        gains[step] += row["source_block_gain_share"] or 0.0
        losses[step] += row["source_block_loss_share"] or 0.0
        assert row["gains"] <= row["step_gains"] and row["keys_gone"] <= row["keys_at_t0"]
    for step, total in (*gains.items(), *losses.items()):
        assert total == pytest.approx(1.0) or total == 0.0, step


def _rows(per_step: list[tuple[int, int]]) -> list[dict[str, object]]:
    """Two blocks, A and B, over steps whose gains are (A's, the step's)."""
    rows = []
    for step, (a, total) in enumerate(per_step):
        for block, n in (("A", a), ("B", total - a)):
            rows.append(
                {
                    "earlier": step,
                    "later": step + 1,
                    "assigner": block,
                    "code": "IDA",
                    "gains": n,
                    "step_gains": total,
                    "source_block_gain_share": n / total,
                }
            )
    return rows


def test_a_block_that_keeps_its_share_is_never_named() -> None:
    assert counts.bits_saved(5, 10, 0.5) == 0.0
    assert counts.named_blocks(_rows([(5, 10), (10, 20), (15, 30)])) == []


def test_a_burst_is_named_with_its_bits_and_direction() -> None:
    named = counts.named_blocks(_rows([(0, 10), (0, 10), (0, 10), (10, 10)]))
    burst = next(n for n in named if n["assigner"] == "A" and n["earlier"] == 3)
    assert burst["bits_saved"] == pytest.approx(10 * math.log2(1 / 0.25))
    assert burst["parameter_cost_bits"] == pytest.approx(0.5 * math.log2(10))
    assert burst["direction"] == "above"
    assert named[0]["bits_saved"] == max(n["bits_saved"] for n in named)
    silent = next(n for n in named if n["assigner"] == "A" and n["earlier"] == 0)
    assert silent["direction"] == "below"


_FIELDS = ("pairs", "proteins", "gains", "keys_at_t0", "keys_gone", "at_risk")


@pytest.mark.parametrize("processes", [2, None], ids=["fixed", "sized"])
def test_slices_counted_in_processes_give_the_one_process_table(
    counted, processes: int | None
) -> None:
    store, axis, one = counted
    told: list[tuple[int, int, int | None]] = []
    sized: list[counts.Sizing] = []
    many = counts.count_steps(
        store,
        axis,
        slice_size=2,
        processes=processes,
        report=counts.Report(on_sized=sized.append, on_slice=lambda *seen: told.append(seen)),
    )
    for name in _FIELDS:
        assert getattr(many, name) == getattr(one, name), name
    assert counts.counts_rows(many) == counts.counts_rows(one)
    assert counts.block_rows(many) == counts.block_rows(one)
    slices = math.ceil(len(counts.ever_at_risk(store, len(store.snapshots) - 1)) / 2)
    assert [(done, total) for done, total, _peak in told] == [
        (n, slices) for n in range(1, slices + 1)
    ]
    assert all(peak is not None and peak > 0 for *_, peak in told[: counts.PROBE_SLICES])
    (sizing,) = sized
    if processes is None:
        weights = counts.slice_weights(store, counts.ever_at_risk(store, 3), 2)
        assert len(sizing.probe_slices) == counts.PROBE_SLICES
        assert [weights[i] for i in sizing.probe_slices] == sorted(weights, reverse=True)[:2]
        assert sizing.probe_peak_bytes and sizing.cores and sizing.processes >= 1
    else:
        assert sizing == counts.Sizing(processes=2)


def test_the_one_process_count_tells_each_slice(counted) -> None:
    store, axis, one = counted
    told: list[tuple[int, int, int | None]] = []
    sized: list[counts.Sizing] = []
    report = counts.Report(on_sized=sized.append, on_slice=lambda *seen: told.append(seen))
    again = counts.count_steps(store, axis, slice_size=3, report=report)
    assert again.pairs == one.pairs
    assert told and told[-1][0] == told[-1][1] == len(told)
    assert {peak for *_, peak in told} == {None}
    assert sized == [counts.Sizing(processes=1)]


def test_the_slice_weights_are_the_keys_each_slice_reads(counted) -> None:
    store, _axis, _one = counted
    candidates = counts.ever_at_risk(store, len(store.snapshots) - 1)
    keys = pq.read_table(store.folder / "keys.parquet", columns=["accession"])
    per_accession = Counter(keys.column("accession").to_pylist())
    for size in (1, 2, 3, len(candidates)):
        expected = [
            sum(per_accession[a] for a in candidates[s : s + size])
            for s in range(0, len(candidates), size)
        ]
        assert counts.slice_weights(store, candidates, size) == expected


def test_a_process_that_cannot_read_the_store_raises_its_cause_with_each_slice(
    counted, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, axis, _one = counted
    gone = replace(store, folder=tmp_path / "missing")
    monkeypatch.setattr(counts, "_PROCESS", {})
    counts._start_process(gone, axis, 3, 1)
    with pytest.raises(FileNotFoundError, match="members.parquet"):
        counts._process_slice(["P11111"])


def test_a_process_count_below_one_is_refused(counted) -> None:
    store, axis, _one = counted
    with pytest.raises(ValueError, match="processes=0"):
        counts.count_steps(store, axis, processes=0)


def test_adding_a_tally_adds_every_count() -> None:
    left, right = counts.Tally(), counts.Tally()
    left.pairs[("at_risk", "a")] = 2
    right.pairs[("at_risk", "a")] = 3
    right.at_risk[(160, 172)] = 4
    left.add_tally(right)
    assert left.pairs == Counter({("at_risk", "a"): 5})
    assert left.at_risk == Counter({(160, 172): 4})


@pytest.mark.parametrize(("raw", "expected"), [("", None), ("  ", None), ("3", 3)])
def test_the_environment_fixes_the_processes_or_leaves_them_sized(
    monkeypatch: pytest.MonkeyPatch, raw: str, expected: int | None
) -> None:
    monkeypatch.setenv(counts.PROCESSES_ENV, raw)
    assert counts.processes_from_env() == expected


@pytest.mark.parametrize("raw", ["0", "-2", "two", "1.5"])
def test_a_process_count_that_is_not_a_positive_number_is_refused(
    monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    monkeypatch.setenv(counts.PROCESSES_ENV, raw)
    with pytest.raises(ValueError, match=counts.PROCESSES_ENV):
        counts.processes_from_env()
