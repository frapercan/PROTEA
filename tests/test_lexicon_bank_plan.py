"""The plan of a lexicon bank's cut: where the pilot measures, the projection, the replan.

Pure functions over shard lists and records, so the population here is synthetic:
shards of equal tokens whose mean lengths climb slowly up to about a thousand residues
and steeply after, as the UniRef50 sample's do, and a decoder rate with the trough
the cut measured there (about 100,000 residues per second at a few hundred residues,
about 10,000 between 2,000 and 3,000, 40,000 above 8,000).
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np
import pytest

from protea.core.lexicon_bank import plan

#: (mean length, residues per second): the shape of lexico-93k's cut on a B200.
TROUGH = [
    (24, 57_000),
    (150, 102_000),
    (240, 100_000),
    (330, 97_000),
    (440, 91_000),
    (600, 71_000),
    (880, 44_000),
    (1_200, 26_000),
    (1_700, 14_000),
    (2_400, 9_800),
    (3_400, 12_500),
    (6_000, 21_000),
    (15_000, 40_000),
]


def _population(count: int = 400) -> list[dict[str, Any]]:
    """Shards of 8,000,000 tokens (a sequence counts at most 1,024), in length order."""
    where = [0, 0.14, 0.43, 0.71, 0.86, 0.94, 0.985, 0.995, 1.0]
    lengths = np.log([24, 154, 331, 596, 880, 1_500, 2_500, 5_000, 15_000])
    shards = []
    for k in range(count):
        length = math.exp(float(np.interp(k / (count - 1), where, lengths)))
        rows = round(8_000_000 / min(length, 1_024))
        shards.append({"shard": k, "rows": rows, "residues": round(rows * length)})
    return shards


def _measurer(shards: list[dict[str, Any]], calls: list[int] | None = None) -> Any:
    rate = plan.rate_curve(TROUGH)

    def measure(shard: int) -> dict[str, Any]:
        if calls is not None:
            calls.append(shard)
        length = plan.mean_length(shards[shard])
        return {
            "shard": shard,
            "mean_length": round(length, 1),
            "residues_per_second": round(rate(length)),
            "seconds": round(2_000_000 / rate(length), 2),
        }

    return measure


def _true_seconds(shards: list[dict[str, Any]]) -> list[float]:
    rate = plan.rate_curve(TROUGH)
    return [s["residues"] / rate(plan.mean_length(s)) for s in shards]


def _in_band(lengths: list[float]) -> int:
    return sum(1 for length in lengths if 800 <= length <= 5_000)


def test_the_curve_is_piecewise_linear_in_log_length_and_log_rate() -> None:
    rate = plan.rate_curve([(100, 1_000), (1_600, 250), (400, 500)])
    # length^-0.5 between 100 and 400, and between 400 and 1,600: 707.1 at 200.
    assert rate(200) == pytest.approx(1_000 / math.sqrt(2))
    assert rate(400) == pytest.approx(500)
    assert rate(800) == pytest.approx(500 / math.sqrt(2))
    # Held at the end points outside them.
    assert rate(10) == pytest.approx(1_000) and rate(10_000) == pytest.approx(250)


def test_the_projection_reads_each_shard_at_the_rate_of_its_length() -> None:
    shards = [
        {"shard": 0, "rows": 100, "residues": 10_000},  # length 100: measured
        {"shard": 1, "rows": 10, "residues": 4_000},  # length 400: between, in log-log
        {"shard": 2, "rows": 10, "residues": 16_000},  # length 1,600: measured
        {"shard": 3, "rows": 1, "residues": 6_400},  # length 6,400: held at the last slice
    ]
    measured = [
        {"mean_length": 100.0, "residues_per_second": 1_000},
        {"mean_length": 1_600.0, "residues_per_second": 250},
    ]
    projection = plan.project(shards, measured, job_minutes=1.0)
    # rate ~ length^-0.5 between the slices: 500 residues per second at length 400.
    assert projection["shard_seconds"] == [10.0, 8.0, 64.0, 25.6]
    assert projection["hours"] == round(107.6 / 3600, 2)
    # 10 + 8 s fit a one-minute job; 64 s is a job of its own; 25.6 s starts the next.
    assert [(r["first"], r["last"]) for r in projection["ranges"]] == [(0, 1), (2, 2), (3, 3)]
    assert plan.ranges_text(projection["ranges"]) == "0 1 0.3\n2 2 1.1\n3 3 0.4\n"


def test_the_grid_spans_the_lengths_evenly_in_log_from_the_first_shard_to_the_last() -> None:
    shards = _population()
    grid = plan.grid_slices(shards, 8)
    assert [g["rule"] for g in grid] == ["first shard"] + ["log-length grid"] * 6 + ["last shard"]
    assert grid[0]["shard"] == 0 and grid[-1]["shard"] == len(shards) - 1
    steps = np.diff(np.log([24.0] + [g["target_length"] for g in grid[1:-1]] + [15_000.0]))
    assert np.allclose(steps, steps[0], rtol=1e-2)
    lengths = [plan.mean_length(shards[g["shard"]]) for g in grid[1:-1]]
    for g in grid[1:-1]:
        # each grid length takes the shard nearest to it in log length
        nearest = min(
            range(1, len(shards) - 1),
            key=lambda j: abs(math.log(plan.mean_length(shards[j]) / g["target_length"])),
        )
        assert g["shard"] == nearest
    # Shard numbers, not lengths, would put one of eight above 800 residues.
    by_number = [round(i * (len(shards) - 1) / 7) for i in range(8)]
    assert _in_band([plan.mean_length(shards[k]) for k in by_number]) == 1
    assert _in_band(lengths) >= 2


def test_the_slices_gather_where_the_rate_falls_and_the_projection_holds() -> None:
    shards = _population()
    calls: list[int] = []
    measured = list(plan.place_slices(shards, 16, _measurer(shards, calls)))
    assert calls == [m["shard"] for m in measured] and len(set(calls)) == 16
    rules = [m["placement"]["rule"] for m in measured]
    assert rules[:8] == ["first shard"] + ["log-length grid"] * 6 + ["last shard"]
    assert rules[8:] == ["largest projected stretch"] * 8
    assert _in_band([m["mean_length"] for m in measured]) >= 6
    truth = _true_seconds(shards)
    projected = plan.project(shards, measured, 50.0)["shard_seconds"]
    assert sum(projected) == pytest.approx(sum(truth), rel=0.02)
    band = [k for k, s in enumerate(shards) if 1_024 <= plan.mean_length(s) < 4_096]
    assert sum(projected[k] for k in band) == pytest.approx(sum(truth[k] for k in band), rel=0.05)
    # Eight slices spaced by shard number, the pilot this one replaces, miss the trough.
    by_number = [_measurer(shards)(round(i * (len(shards) - 1) / 7)) for i in range(8)]
    old = plan.project(shards, by_number, 50.0)["shard_seconds"]
    assert sum(old) < 0.8 * sum(truth)


def test_each_refinement_splits_the_stretch_holding_the_most_projected_seconds() -> None:
    shards = _population()
    measure = _measurer(shards)
    measured = [measure(g["shard"]) for g in plan.grid_slices(shards, 8)]
    choice = plan.refinement_slice(shards, measured)
    assert choice is not None
    rate = plan.rate_curve([(m["mean_length"], m["residues_per_second"]) for m in measured])
    taken = sorted(m["shard"] for m in measured)
    stretches = {
        (a, b): sum(s["residues"] / rate(plan.mean_length(s)) for s in shards[a + 1 : b])
        for a, b in zip(taken, taken[1:], strict=False)
    }
    largest = max(stretches, key=lambda pair: stretches[pair])
    assert tuple(choice["stretch"]) == largest
    assert choice["stretch_projected_seconds"] == round(stretches[largest], 1)
    a, b = largest
    middle = math.sqrt(plan.mean_length(shards[a]) * plan.mean_length(shards[b]))
    assert choice["target_length"] == pytest.approx(middle, abs=0.06)
    assert a < choice["shard"] < b
    length = plan.mean_length(shards[choice["shard"]])
    assert choice["interpolated_residues_per_second"] == round(rate(length))


def test_a_small_population_is_measured_whole_and_the_stop_is_kept() -> None:
    shards = _population(5)
    measured = list(plan.place_slices(shards, 8, _measurer(shards)))
    assert [m["shard"] for m in measured] == [0, 1, 2, 3, 4]
    assert {m["placement"]["rule"] for m in measured} == {"every shard"}
    shards = _population()
    stopped = list(plan.place_slices(shards, 16, _measurer(shards), lambda done: len(done) < 10))
    # The grid is always measured; refinements start only while allowed.
    assert len(stopped) == 10


# Replan --------------------------------------------------------------------------------


def _small() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Six shards of lengths 100 to 3,200 and a pilot that measured a flat 1,000 per second."""
    rows = [100, 50, 25, 10, 5, 2]
    residues = [10_000, 10_000, 10_000, 8_000, 8_000, 6_400]
    shards = [{"shard": k, "rows": rows[k], "residues": residues[k]} for k in range(6)]
    slices = [
        {"shard": 0, "mean_length": 100.0, "residues_per_second": 1_000},
        {"shard": 5, "mean_length": 3_200.0, "residues_per_second": 1_000},
    ]
    pilot = {"pass": "pilot", "measured": slices, "projection": plan.project(shards, slices, 0.5)}
    return shards, pilot


def test_the_small_pilot_plans_two_ranges_of_half_a_minute() -> None:
    _, pilot = _small()
    assert pilot["projection"]["shard_seconds"] == [10.0, 10.0, 10.0, 8.0, 8.0, 6.4]
    assert [(r["first"], r["last"], r["minutes"]) for r in pilot["projection"]["ranges"]] == [
        (0, 2, 0.5),
        (3, 5, 0.4),
    ]


def test_the_replan_projects_the_shards_left_through_the_shards_written() -> None:
    shards, pilot = _small()
    # Shard 0 took what the pilot said; shard 3 (length 800) took four times as long.
    written = {0: {"seconds": 10.0, "run": "a"}, 3: {"seconds": 32.0, "run": "b"}}
    replan = plan.replan(shards, pilot, written, job_minutes=0.5)
    assert replan["shards_written"] == [0, 3] and replan["shards_left"] == [1, 2, 4, 5]
    assert replan["rate_points"] == {"slices": 1, "shards": 2}
    # The curve: 1,000 at 100 (slice and shard), 250 at 800, 1,000 at 3,200 (slice).
    # 200 and 400 are a third and two thirds of the way from 100 to 800 in log length.
    expected = [None, 10_000 / (1_000 / 4 ** (1 / 3)), 10_000 / (1_000 / 4 ** (2 / 3))]
    expected += [None, 8_000 / 500, 6_400 / 1_000]
    got = replan["projection"]["shard_seconds"]
    assert [g is None for g in got] == [e is None for e in expected]
    assert [g for g in got if g is not None] == [round(e, 1) for e in expected if e is not None]
    assert replan["projection"]["hours"] == round((15.874 + 25.198 + 16 + 6.4) / 3600, 2)
    # 15.9 s, then 25.2 s would pass 30 s: three ranges, the last one 16 + 6.4 s.
    ranges = replan["projection"]["ranges"]
    assert [(r["first"], r["last"]) for r in ranges] == [(1, 1), (2, 2), (4, 5)]
    assert [r["minutes"] for r in ranges] == [0.3, 0.4, 0.4]


def test_the_replan_compares_each_range_of_the_plan_with_its_written_shards() -> None:
    shards, pilot = _small()
    written = {0: {"seconds": 10.0, "run": "a"}, 3: {"seconds": 32.0, "run": "b"}}
    replan = plan.replan(shards, pilot, written, job_minutes=0.5)
    first, second = replan["plan_ranges"]
    assert first == {
        "first": 0,
        "last": 2,
        "minutes": 0.5,
        "shards": 3,
        "written": 1,
        "actual_seconds": 10.0,
        "projected_seconds": 10.0,
        "actual_over_projected": 1.0,
        "runs": ["a"],
    }
    assert (second["written"], second["actual_over_projected"], second["runs"]) == (1, 4.0, ["b"])
    assert replan["plan_actual_over_projected"] == round(42 / 18, 3)
    assert replan["written_hours"] == round(42 / 3600, 2)


def test_a_replan_with_nothing_written_is_the_pilot_and_a_replan_replaces_a_replan() -> None:
    shards, pilot = _small()
    assert plan.replan(shards, pilot, {}, 0.5)["projection"] == pilot["projection"]
    written = {0: {"seconds": 10.0, "run": "a"}, 3: {"seconds": 32.0, "run": "b"}}
    first = {
        "pass": "replan",
        "measured": pilot["measured"],
        **plan.replan(shards, pilot, written, 0.5),
    }
    # Shard 1 is written next, at 16 s; the second replan compares only what the first planned.
    second = plan.replan(shards, first, {**written, 1: {"seconds": 16.0, "run": "c"}}, 0.5)
    assert [(r["first"], r["shards"], r["written"]) for r in second["plan_ranges"]] == [
        (1, 1, 1),
        (2, 1, 0),
        (4, 2, 0),
    ]
    assert second["plan_ranges"][0]["actual_over_projected"] == round(16.0 / 15.9, 2)
    assert second["shards_left"] == [2, 4, 5]
