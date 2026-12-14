"""The kernel fraction's bandwidth: goPredSim's 0.5, or one fitted on the fitting windows.

``neighbor_kernel_fraction`` weighs a donor at distance d by h / (h + d)
(:func:`protea.core.operations._donor_recount.kernel_fraction`). Its bandwidth h is
goPredSim's 0.5 (:data:`~protea.core.operations._donor_recount.KERNEL_BANDWIDTH`) unless
the scoring configuration names another in its ``params``::

    {"kernel_fraction": {"bandwidth": 0.37, "fitted_on": ["160-194", "177-205", "194-211"],
                         "max_k_position": 5}}

The block is there only for a fitted bandwidth. It names the windows whose labels the
value was fitted on (``<start cut>-<end cut>``), each ending at or before cut 211
(:data:`LAST_FITTING_CUT`), so no label after 211 enters a fit. It also names the depth
the value was fitted at, ``max_k_position`` or ``max_sequence_rank`` as a scoring names
its depth, and a scoring at any other depth is refused: the likelihood a bandwidth is
fitted by reads the donors within the depth, so a bandwidth fitted at one depth is not
another depth's. A configuration without the block scores as before, bit for bit, and
the scored set records the block with the rest of its configuration's arithmetic.

**What the platform checks, and what the laboratory attests.** The platform checks the
block's form, that each window closes at or before cut 211, and that a scoring reads the
bandwidth at the depth it was fitted at. It does not read the rows a bandwidth was
fitted on: no operation runs the fit, so ``fitted_on`` is the statement of whoever
fitted it. The laboratory fits the bandwidth with :func:`fit_kernel_bandwidth` on the
fitting windows' candidate rows and their labels, and attests the windows it read. A fit
record kept by the store, read from the rows by their ids, would make that statement
checkable; it is not built.

**The fit** (:func:`fit_kernel_bandwidth`) is the likelihood criterion for a kernel's
bandwidth. A candidate row is a term some neighbour within the depth donated to a
target. Its kernel fraction s_h, in (0, 1), is read as the probability that the window
gains the term for the target, and the fit maximises over h

    L(h) = sum over the rows of  y log s_h + (1 - y) log(1 - s_h),

where y says whether the window's truth holds the term for the target. A target's
neighbourhood never holds the target itself (the search's self exclusion), so each
target is scored from the other proteins alone. L is therefore the
leave-one-protein-out likelihood, the criterion that fits a kernel density's bandwidth
by leaving each point out of its own estimate. A row whose kernel fraction does not
move with h adds a constant to L and is left out: a row with no donor within the
depth, or with every donor within it at distance 0. The rows are every cell's together,
a pooled fit: a configuration holds one bandwidth, and the scorer does not know a
target's cell.

The search runs over log h, between a thousandth of the smallest positive distance and
a thousand times the largest. Below that range every weight is h / d to within 0.1 %,
so L only falls as h falls once any row is gained. Above it every weight is 1 to
within 0.1 %, which is the unweighted vote fraction. The search scans the range, then
refines around the scan's best point by golden section. A maximum at either end is
refused, since there is then no bandwidth inside the range to name: at the top every
weight is 1, so the labels prefer the unweighted vote to every bandwidth, and at the
bottom every weight is h / d, so every score vanishes with h.

**Fits on different windows are different methods.** The block is part of the
configuration's arithmetic, which a scored set records as its ``scoring``, one of the
keys of method identity (:mod:`protea.core.method_seal`): two fits on different windows,
or at different depths, give two scored sets, never one. A fitted-bandwidth candidate read on a
fitting window is therefore fitted on the other fitting windows, so that window's
labels never enter its own image.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from protea.core.operations._donor_recount import (
    KERNEL_BANDWIDTH,
    DepthCut,
    distances_within,
)

__all__ = (
    "DEPTH_KEYS",
    "LAST_FITTING_CUT",
    "PARAMS_BLOCK",
    "KernelBandwidthFit",
    "check_kernel_fraction_params",
    "fit_kernel_bandwidth",
    "fitting_window",
    "kernel_bandwidth_of",
)

#: The block of ``ScoringConfig.params`` that names a fitted bandwidth.
PARAMS_BLOCK = "kernel_fraction"

#: The keys a block names the depth it was fitted at by, a scoring's own: exactly one.
DEPTH_KEYS = ("max_k_position", "max_sequence_rank")

#: The last cut whose labels a fit may read: the fitting windows are 160-194, 177-205
#: and 194-211, and nothing learned after 211 enters a fit.
LAST_FITTING_CUT = 211

#: A window by its two cuts, in ASCII digits without a leading zero.
_WINDOW = re.compile(r"([1-9][0-9]*)-([1-9][0-9]*)")
#: How far past the distances the search runs: a weight is then within 0.1 % of a limit.
_PAST_THE_DISTANCES = 1_000.0
#: Scan points per decade of h before the refinement, and the refinement's stop.
_SCAN_PER_DECADE = 8
_LOG_TOLERANCE = 1e-9
#: How close to an end of the range, in log h, a maximum counts as at the bound.
_AT_THE_BOUND = 1e-6


def fitting_window(window: str) -> tuple[int, int]:
    """A window a bandwidth may be fitted on, ``<start cut>-<end cut>``, as its two cuts.

    Each cut is spelt in ASCII digits without a leading zero, so one window has one
    spelling.

    Raises:
        ValueError: When it is not spelt so, when it does not open before it closes, or
            when it closes after :data:`LAST_FITTING_CUT`, whose labels no fit reads.
    """
    match = _WINDOW.fullmatch(window) if isinstance(window, str) else None
    if match is None:
        raise ValueError(
            f"a fitting window is spelt <start cut>-<end cut> in ASCII digits without a "
            f"leading zero, like 194-211, not {window!r}"
        )
    start, end = int(match.group(1)), int(match.group(2))
    if start >= end:
        raise ValueError(f"window {window!r} does not open before it closes")
    if end > LAST_FITTING_CUT:
        raise ValueError(
            f"window {window!r} closes after cut {LAST_FITTING_CUT}: a bandwidth is fitted on "
            "the fitting windows' labels only, never on a label after cut "
            f"{LAST_FITTING_CUT}"
        )
    return start, end


def check_kernel_fraction_params(block: Any) -> tuple[float, tuple[str, ...], DepthCut]:
    """A configuration's ``kernel_fraction`` block, checked: its bandwidth, windows and depth.

    Raises:
        ValueError: When the block is not an object of exactly ``bandwidth`` (a positive
            finite number), ``fitted_on`` (one or more distinct fitting windows) and one
            of :data:`DEPTH_KEYS` (a positive integer), the depth it was fitted at.
    """
    if not isinstance(block, Mapping):
        raise ValueError(f"params.{PARAMS_BLOCK} must be an object")
    keys = set(block)
    depth_keys = sorted(keys & set(DEPTH_KEYS))
    if keys - set(DEPTH_KEYS) != {"bandwidth", "fitted_on"} or len(depth_keys) != 1:
        raise ValueError(
            f"params.{PARAMS_BLOCK} names a fitted bandwidth, the windows it was fitted on and "
            f"the depth it was fitted at: exactly the keys ['bandwidth', 'fitted_on'] and one "
            f"of {list(DEPTH_KEYS)}, not {sorted(keys)}"
        )
    bandwidth = _positive_finite(block["bandwidth"])
    windows = block["fitted_on"]
    if not isinstance(windows, list):
        raise ValueError(f"params.{PARAMS_BLOCK}.fitted_on must be a list of fitting windows")
    unit = depth_keys[0]
    return float(bandwidth), _fitting_windows(windows), _depth(unit, block[unit])


def _depth(unit: str, depth: Any) -> DepthCut:
    """The depth a bandwidth was fitted at, in its unit: a positive integer, never a boolean."""
    if isinstance(depth, bool) or not isinstance(depth, int) or depth < 1:
        raise ValueError(f"params.{PARAMS_BLOCK}.{unit} must be a positive integer, not {depth!r}")
    if unit == "max_k_position":
        return DepthCut(max_k_position=depth)
    return DepthCut(max_sequence_rank=depth)


def _depth_entry(cut: DepthCut) -> tuple[str, int]:
    """A depth as a block names it: its key and its value."""
    if cut.max_k_position is not None:
        return "max_k_position", cut.max_k_position
    assert cut.max_sequence_rank is not None
    return "max_sequence_rank", cut.max_sequence_rank


def _positive_finite(bandwidth: Any) -> float:
    """A bandwidth as a float: a positive finite number, never a boolean."""
    refused = ValueError(
        f"params.{PARAMS_BLOCK}.bandwidth must be a positive finite number, not {bandwidth!r}"
    )
    if isinstance(bandwidth, bool) or not isinstance(bandwidth, int | float):
        raise refused
    try:
        value = float(bandwidth)
    except OverflowError:
        raise refused from None
    if not math.isfinite(value) or value <= 0:
        raise refused
    return value


def _fitting_windows(windows: Sequence[str]) -> tuple[str, ...]:
    """One or more distinct fitting windows, each checked (:func:`fitting_window`)."""
    if not windows:
        raise ValueError(
            f"params.{PARAMS_BLOCK}.fitted_on lists the fitting windows the bandwidth was "
            "fitted on, at least one"
        )
    pairs = [fitting_window(window) for window in windows]
    if len(set(pairs)) != len(pairs):
        raise ValueError(f"params.{PARAMS_BLOCK}.fitted_on names a window twice: {list(windows)}")
    return tuple(windows)


def kernel_bandwidth_of(params: Mapping[str, Any] | None, cut: DepthCut | None) -> float:
    """The bandwidth a configuration's kernel fraction weighs with, read at ``cut``.

    goPredSim's 0.5 when the configuration names none; its fitted one otherwise, checked
    (:func:`check_kernel_fraction_params`). A scoring that names no depth reads no
    neighbourhood signal (:func:`protea.core.operations._donor_recount.neighbourhood_request`
    refuses one weighted without a depth), so only a depth that is named is held to the
    block's.

    Raises:
        ValueError: When the configuration's bandwidth was fitted at a depth other than
            ``cut``, the depth the scoring reads.
    """
    if not params or PARAMS_BLOCK not in params:
        return KERNEL_BANDWIDTH
    bandwidth, _, fitted_at = check_kernel_fraction_params(params[PARAMS_BLOCK])
    if cut is not None and cut != fitted_at:
        unit, depth = _depth_entry(fitted_at)
        read_unit, read_depth = _depth_entry(cut)
        raise ValueError(
            f"the configuration's bandwidth was fitted at {unit} {depth} and this scoring "
            f"reads {read_unit} {read_depth}: a bandwidth fitted at one depth is not another "
            "depth's. Score at the depth it was fitted at, or name a bandwidth fitted at this one"
        )
    return bandwidth


@dataclass(frozen=True)
class KernelBandwidthFit:
    """A fitted bandwidth, with the windows its labels came from, its depth and its rows.

    ``rows`` counts the rows whose kernel fraction moves with h and ``gained`` those of
    them the windows gained.
    """

    bandwidth: float
    fitted_on: tuple[str, ...]
    cut: DepthCut
    rows: int
    gained: int
    log_likelihood: float

    def params(self) -> dict[str, Any]:
        """The ``params`` block a scoring configuration names this bandwidth with."""
        unit, depth = _depth_entry(self.cut)
        block = {"bandwidth": self.bandwidth, "fitted_on": list(self.fitted_on), unit: depth}
        return {PARAMS_BLOCK: block}


def fit_kernel_bandwidth(
    rows: Iterable[tuple[Mapping[str, Any], bool]],
    cut: DepthCut,
    fitted_on: Sequence[str],
) -> KernelBandwidthFit:
    """The bandwidth of largest leave-one-protein-out likelihood over every cell's rows.

    Args:
        rows: Each candidate row's donor ledger, with whether the window gained its
            term for its target: every cell's rows together, a pooled fit. The rows
            come from sets searched with the target left out of its own neighbourhood,
            over ``fitted_on``'s windows only, which the caller attests.
        cut: The depth the kernel fraction is read at, as the scoring will read it. The
            fit's block names it, and a scoring at another depth is refused.
        fitted_on: The windows the rows and their labels come from.

    Raises:
        ValueError: When a window is not a fitting window (:func:`fitting_window`);
            when the rows whose kernel fraction moves with h are all gained or all
            not gained; or when the likelihood is largest at an end of the searched
            range. In each case there is no bandwidth inside the range to name.
    """
    windows = _fitting_windows(tuple(fitted_on))
    depth = cut.max_k_position or cut.max_sequence_rank or 0
    at, d, y = _rows_that_move(rows, cut)

    def log_likelihood(log_h: float) -> float:
        h = math.exp(log_h)
        s = np.bincount(at, weights=h / (h + d), minlength=len(y)) / depth
        return float(np.log(s[y]).sum() + np.log1p(-s[~y]).sum())

    low = math.log(float(d[d > 0].min()) / _PAST_THE_DISTANCES)
    high = math.log(float(d.max()) * _PAST_THE_DISTANCES)
    value, log_h = _largest(log_likelihood, low, high)
    if min(log_h - low, high - log_h) <= _AT_THE_BOUND:
        raise ValueError(
            f"the likelihood of the {len(y)} rows is largest at an end of the searched "
            f"range, h = {math.exp(log_h):.6g} in [{math.exp(low):.6g}, {math.exp(high):.6g}]: "
            "there is no bandwidth inside the range to name"
        )
    return KernelBandwidthFit(
        bandwidth=math.exp(log_h),
        fitted_on=windows,
        cut=cut,
        rows=len(y),
        gained=int(y.sum()),
        log_likelihood=value,
    )


def _rows_that_move(
    rows: Iterable[tuple[Mapping[str, Any], bool]], cut: DepthCut
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The rows whose kernel fraction moves with h: donors' rows and distances, rows' labels.

    Raises:
        ValueError: When those rows are all gained or all not gained.
    """
    donor_row: list[int] = []
    distances: list[float] = []
    gained: list[bool] = []
    for row, was_gained in rows:
        within = distances_within(row, cut)
        if not within or not any(d > 0 for d in within):
            continue
        donor_row.extend([len(gained)] * len(within))
        distances.extend(within)
        gained.append(bool(was_gained))
    if all(gained) or not any(gained):
        raise ValueError(
            f"the {len(gained)} rows whose kernel fraction moves with the bandwidth are "
            "all gained or all not gained: the likelihood has no maximum to fit"
        )
    return (
        np.asarray(donor_row, dtype=np.int64),
        np.asarray(distances, dtype=np.float64),
        np.asarray(gained, dtype=bool),
    )


def _largest(function: Callable[[float], float], low: float, high: float) -> tuple[float, float]:
    """The largest value of ``function`` over [low, high], and where it is.

    A scan of :data:`_SCAN_PER_DECADE` points per decade, then a golden-section search
    between the scan's best point's neighbours, to :data:`_LOG_TOLERANCE`.
    """
    points = max(2, math.ceil((high - low) / math.log(10) * _SCAN_PER_DECADE) + 1)
    grid = [float(g) for g in np.linspace(low, high, points)]
    scanned = [function(g) for g in grid]
    best = int(np.argmax(scanned))
    a, b = grid[max(best - 1, 0)], grid[min(best + 1, points - 1)]
    golden = (math.sqrt(5) - 1) / 2
    c, e = b - golden * (b - a), a + golden * (b - a)
    fc, fe = function(c), function(e)
    while b - a > _LOG_TOLERANCE:
        if fc >= fe:
            b, e, fe = e, c, fc
            c = b - golden * (b - a)
            fc = function(c)
        else:
            a, c, fc = c, e, fe
            e = a + golden * (b - a)
            fe = function(e)
    return max((scanned[best], grid[best]), (fc, c), (fe, e))
