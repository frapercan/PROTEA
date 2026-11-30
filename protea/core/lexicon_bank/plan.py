"""The plan of a lexicon bank's cut: where its pilot measures, what each shard is projected to cost.

The decoder's rate is not a smooth function of the length. On a B200 the cut holds
about 100,000 residues per second up to a few hundred residues, falls to about 10,000
between 2,000 and 3,000 (the forward pass reaches its per-protein state cap) and
recovers to about 40,000 above 8,000 (``docs/source/complexity/lexicon_decoder.rst``).
Shards hold equal tokens, so slices spaced by shard number fall mostly below 1,000
residues and a projection through them runs straight across the fall. Here the slices
are placed by mean length:

``place_slices``: the first shard, the last and a grid evenly spaced in log mean length
between them (half of the slices); then each further slice splits the stretch between
two measured slices that holds the most projected seconds, at its midpoint in log
length, so the measurements gather where the projection puts the time.

``project``: each shard's seconds at the rate of its mean length, piecewise linear in
(log length, log rate) through the measured points and held at the end points outside
them, and the shards grouped into ranges of at most a job's minutes.

``replan``: the same projection for the shards the cut has not written yet, with every
written shard's measured rate among the points, and each range of the plan it replaces
compared with what its written shards took.

A shard is numbered by its place in the population's ``shards.json`` (shard k is row
group k of ``sequences.parquet``, as the passes read it), so a projection's
``shard_seconds`` is indexed by shard. Nothing here reads or writes a file;
:mod:`protea.core.lexicon_bank.build` does.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

import numpy as np

#: A slice is not started unless the time spent plus this many times the slowest slice
#: so far fits the time the pilot has, the margin the passes keep before a shard.
SLOWEST_MARGIN = 1.25


def mean_length(shard: Mapping[str, Any]) -> float:
    """A shard's residues per sequence."""
    return float(shard["residues"]) / max(int(shard["rows"]), 1)


def _log_length(shard: Mapping[str, Any]) -> float:
    return math.log(max(mean_length(shard), 1.0))


def rate_curve(points: Sequence[tuple[float, float]]) -> Callable[[float], float]:
    """Residues per second at a mean length, through ``points`` (mean length, rate).

    Piecewise linear in (log length, log rate) between the points, held at the nearest
    end point outside them; points at one length count as their mean in log rate.
    """
    at: dict[float, list[float]] = {}
    for length, residues_per_second in points:
        at.setdefault(math.log(max(length, 1.0)), []).append(math.log(residues_per_second))
    xs = np.array(sorted(at), dtype=float)
    ys = np.array([sum(at[x]) / len(at[x]) for x in xs], dtype=float)

    def rate(length: float) -> float:
        return math.exp(float(np.interp(math.log(max(length, 1.0)), xs, ys)))

    return rate


def _slice_points(measured: Sequence[Mapping[str, Any]]) -> list[tuple[float, float]]:
    return [(float(m["mean_length"]), float(m["residues_per_second"])) for m in measured]


def group_ranges(costs: Sequence[tuple[int, float]], job_minutes: float) -> list[dict[str, Any]]:
    """Shards (number, seconds), in order, grouped while their minutes fit ``job_minutes``.

    A shard that alone needs more is a range of its own. A range runs from its first
    shard to its last; a shard between them that is not in ``costs`` (written already)
    costs the job nothing, as a pass skips it.
    """
    ranges: list[dict[str, Any]] = []
    for shard, cost in costs:
        if ranges and ranges[-1]["minutes"] + cost / 60 <= job_minutes:
            ranges[-1]["last"] = shard
            ranges[-1]["minutes"] += cost / 60
        else:
            ranges.append({"first": shard, "last": shard, "minutes": cost / 60})
    return [{**r, "minutes": round(r["minutes"], 1)} for r in ranges]


def project(
    shards: Sequence[Mapping[str, Any]], measured: Sequence[Mapping[str, Any]], job_minutes: float
) -> dict[str, Any]:
    """Every shard's projected seconds and the shards grouped into jobs of ``job_minutes``.

    A shard's rate is the residue rate at its mean length on the curve through the
    measured slices (:func:`rate_curve`).
    """
    rate = rate_curve(_slice_points(measured))
    seconds = [float(s["residues"]) / rate(mean_length(s)) for s in shards]
    costs = [(int(s["shard"]), cost) for s, cost in zip(shards, seconds, strict=True)]
    return {
        "hours": round(sum(seconds) / 3600, 2),
        "job_minutes": job_minutes,
        "shard_seconds": [round(s, 1) for s in seconds],
        "ranges": group_ranges(costs, job_minutes),
    }


# Where the pilot measures ------------------------------------------------------------


def grid_slices(shards: Sequence[Mapping[str, Any]], count: int) -> list[dict[str, Any]]:
    """The first shard, the last and ``count - 2`` shards nearest a grid even in log mean length.

    Shards are in length order, so the first and the last bound every shard's mean
    length and the curve never holds a rate past a measured slice. A grid length whose
    nearest shard is taken already takes the nearest one still free.
    """
    last = len(shards) - 1
    if last == 0:
        return [{"shard": int(shards[0]["shard"]), "rule": "every shard"}]
    count = min(count, len(shards))
    chosen: dict[int, dict[str, Any]] = {0: {"rule": "first shard"}, last: {"rule": "last shard"}}
    low, high = _log_length(shards[0]), _log_length(shards[last])
    for i in range(1, count - 1):
        target = low + i * (high - low) / (count - 1)
        free = [k for k in range(len(shards)) if k not in chosen]
        k = min(free, key=lambda j: (abs(_log_length(shards[j]) - target), j))
        chosen[k] = {"rule": "log-length grid", "target_length": round(math.exp(target), 1)}
    return [{"shard": int(shards[k]["shard"]), **chosen[k]} for k in sorted(chosen)]


def refinement_slice(
    shards: Sequence[Mapping[str, Any]], measured: Sequence[Mapping[str, Any]]
) -> dict[str, Any] | None:
    """The next slice: the middle, in log length, of the stretch with the most projected seconds.

    A stretch is the shards strictly between two measured slices, in shard order; its
    seconds are projected through the slices measured so far. The record keeps the
    stretch, its seconds and the rate the curve gave the chosen shard before it was
    measured, so the pilot's own interpolation error can be read from it. ``None`` when
    every stretch is empty.
    """
    rate = rate_curve(_slice_points(measured))
    position = {int(s["shard"]): k for k, s in enumerate(shards)}
    taken = sorted(position[int(m["shard"])] for m in measured)
    best: tuple[float, int, int] | None = None
    for a, b in zip(taken, taken[1:], strict=False):
        if b - a < 2:
            continue
        stretch = sum(float(s["residues"]) / rate(mean_length(s)) for s in shards[a + 1 : b])
        if best is None or stretch > best[0]:
            best = (stretch, a, b)
    if best is None:
        return None
    stretch, a, b = best
    middle = (_log_length(shards[a]) + _log_length(shards[b])) / 2
    k = min(range(a + 1, b), key=lambda j: (abs(_log_length(shards[j]) - middle), j))
    return {
        "shard": int(shards[k]["shard"]),
        "rule": "largest projected stretch",
        "stretch": [int(shards[a]["shard"]), int(shards[b]["shard"])],
        "stretch_projected_seconds": round(stretch, 1),
        "target_length": round(math.exp(middle), 1),
        "interpolated_residues_per_second": round(rate(mean_length(shards[k]))),
    }


def place_slices(
    shards: Sequence[Mapping[str, Any]],
    count: int,
    measure: Callable[[int], dict[str, Any]],
    may_start: Callable[[Sequence[Mapping[str, Any]]], bool] = lambda measured: True,
) -> Iterator[dict[str, Any]]:
    """Choose and measure ``count`` slices, yielding each measurement as it is taken.

    The grid comes first (half of the slices, the first and the last shard among them),
    then one refinement at a time while ``may_start`` (given the slices measured so far)
    allows it. ``measure`` cuts the slice of a shard and returns its record, with its
    ``mean_length`` and ``residues_per_second``; each record keeps its choice as
    ``placement``. ``count`` at or above the shards measures every shard.
    """

    def measured_as(choice: dict[str, Any]) -> dict[str, Any]:
        placement = {k: v for k, v in choice.items() if k != "shard"}
        return {**measure(int(choice["shard"])), "placement": placement}

    if count >= len(shards):
        for s in shards:
            yield measured_as({"shard": int(s["shard"]), "rule": "every shard"})
        return
    measured: list[dict[str, Any]] = []
    for choice in grid_slices(shards, max(2, math.ceil(count / 2))):
        measured.append(measured_as(choice))
        yield measured[-1]
    while len(measured) < count and may_start(measured):
        refinement = refinement_slice(shards, measured)
        if refinement is None:
            return
        measured.append(measured_as(refinement))
        yield measured[-1]


# Replanning from the shards written ------------------------------------------------------


def compare_ranges(
    plan: Mapping[str, Any], written: Mapping[int, Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Each range of ``plan``: what its shards written so far took against what it projected.

    The shards a range plans are those it projects (a replan projects only the shards
    left when it was made); ``written`` holds the shard records of the cut by shard.
    """
    projected = plan["projection"]["shard_seconds"]
    compared = []
    for r in plan["projection"]["ranges"]:
        planned = [k for k in range(r["first"], r["last"] + 1) if projected[k] is not None]
        done = [k for k in planned if k in written]
        actual = sum(float(written[k]["seconds"]) for k in done)
        expected = sum(float(projected[k]) for k in done)
        compared.append(
            {
                "first": r["first"],
                "last": r["last"],
                "minutes": r["minutes"],
                "shards": len(planned),
                "written": len(done),
                "actual_seconds": round(actual, 1),
                "projected_seconds": round(expected, 1),
                "actual_over_projected": round(actual / expected, 2) if expected else None,
                "runs": sorted({str(written[k]["run"]) for k in done}),
            }
        )
    return compared


def replan(
    shards: Sequence[Mapping[str, Any]],
    plan: Mapping[str, Any],
    written: Mapping[int, Mapping[str, Any]],
    job_minutes: float,
) -> dict[str, Any]:
    """The shards not written yet, projected and grouped again; the plan's ranges compared.

    The curve runs through every written shard's measured rate (its residues over its
    record's seconds) and the plan's slices of shards not written yet (a shard's own
    record replaces its slice), so a shard left is projected from the shards measured
    around its length where there are some, and from the slices elsewhere.
    """
    by_number = {int(s["shard"]): s for s in shards}
    slices = [m for m in plan["measured"] if int(m["shard"]) not in written]
    points = _slice_points(slices)
    points += [
        (mean_length(by_number[k]), float(by_number[k]["residues"]) / float(r["seconds"]))
        for k, r in written.items()
        if float(r["seconds"]) > 0
    ]
    rate = rate_curve(points)
    left = {
        k: float(s["residues"]) / rate(mean_length(s))
        for k, s in by_number.items()
        if k not in written
    }
    compared = compare_ranges(plan, written)
    actual = sum(r["actual_seconds"] for r in compared)
    expected = sum(r["projected_seconds"] for r in compared)
    return {
        "shards_written": sorted(written),
        "shards_left": sorted(left),
        "written_hours": round(sum(float(r["seconds"]) for r in written.values()) / 3600, 2),
        "plan_ranges": compared,
        "plan_actual_over_projected": round(actual / expected, 3) if expected else None,
        "rate_points": {"slices": len(slices), "shards": len(points) - len(slices)},
        "projection": {
            "hours": round(sum(left.values()) / 3600, 2),
            "job_minutes": job_minutes,
            "shard_seconds": [
                round(left[int(s["shard"])], 1) if int(s["shard"]) in left else None for s in shards
            ],
            "ranges": group_ranges(sorted(left.items()), job_minutes),
        },
    }


def ranges_text(ranges: Sequence[Mapping[str, Any]]) -> str:
    """The ranges as lines ``FIRST LAST MINUTES``: range i on line i + 1, as submission scripts read them."""
    return "".join(f"{r['first']} {r['last']} {r['minutes']}\n" for r in ranges)
