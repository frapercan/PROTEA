"""The masks' calibration from the cut's own past: shares, size rates, the hide table, the gaps.

The laboratory calibrated its masks on the real gains of the transitions before the cut
(``calibrate_v1`` and its pieces, ``fit/sampler.py``, sf-jepa ``e2ea695``). The platform
rebuilds the cut's past from annotation dates instead (one span S in days at every cut): the
earlier state is the closed state of the cut's experimental rows dated at or before
publication(c) - S, and the **pseudo-gains** are the closed state at the cut minus that
earlier state, per (protein, aspect). They feed the laboratory's pieces unchanged:

- :func:`gain_categories`: each gainer's mask type read from the earlier state (no
  knowledge: nothing earlier; limited: the aspect was empty earlier and another was not;
  partial: the aspect held terms earlier), the proteins per type (:func:`mask_shares`) and the
  partial-knowledge gain sizes per aspect;
- :func:`fit_lambda`: the size rate of each aspect, the lambda of the grid whose simulated
  partial-knowledge target sizes are closest to the real ones in the Kolmogorov-Smirnov
  distance (:func:`ks_statistic`), ties to the smaller lambda;
- :func:`hide_table_counts` and :func:`hide_table_probabilities`: the empirical P(n_hide |
  leaves) an aspect falls back to when no lambda reaches a distance below
  :data:`LAMBDA_KS_MAX`;
- :func:`deepening_gaps` and :func:`anchor_gap_table`: the gaps of the real deepenings the
  anchors are drawn at (the laboratory's decision 19);
- :func:`compensated_shares`: the kind draw that gives the target shares after the
  partial-to-limited relabel.

numpy only (the leaves on the condensation through the graph's torch operators on the processor).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import numpy as np
import torch

from protea.core.world_model.examples.graph import GraphArrays, GraphTensors
from protea.core.world_model.examples.state_tables import dense_pairs

#: The lambdas the size rate is fitted over: 0 to 6 in steps of 0.25.
LAMBDA_GRID: tuple[float, ...] = tuple(i * 0.25 for i in range(25))
#: The Kolmogorov-Smirnov distance an aspect's best lambda must stay below, else the table.
LAMBDA_KS_MAX = 0.05
#: Anchor gaps per aspect: P(gap = 0..64), the last bin holding every gap >= 64.
GAP_MAX = 64
#: The share of partial-knowledge draws taken from the gain pool (the laboratory's decision 23).
GAIN_MIX = 0.75
#: The largest leaf count of the empirical hide table.
HIDE_TABLE_LEAVES = 64


def ks_statistic(a: np.ndarray, b: np.ndarray) -> float:
    """The two-sample Kolmogorov-Smirnov statistic (exact on discrete data)."""
    a, b = np.sort(np.asarray(a, dtype=np.float64)), np.sort(np.asarray(b, dtype=np.float64))
    if not len(a) or not len(b):
        return 1.0
    x = np.concatenate([a, b])
    fa = np.searchsorted(a, x, side="right") / len(a)
    fb = np.searchsorted(b, x, side="right") / len(b)
    return float(np.abs(fa - fb).max())


def mask_shares(counts: Sequence[tuple[int, int, int]]) -> tuple[float, float, float]:
    """The no, limited and partial knowledge shares of the gainers."""
    total = np.asarray(counts, dtype=np.float64).reshape(-1, 3).sum(0)
    if total.sum() <= 0:
        raise ValueError("mask_shares: no gainer")
    p = total / total.sum()
    return float(p[0]), float(p[1]), float(p[2])


def fit_lambda(
    simulate: Callable[[float], np.ndarray],
    real_sizes: np.ndarray,
    grid: Sequence[float] = LAMBDA_GRID,
    curve: dict[float, float] | None = None,
) -> tuple[float, float]:
    """(lambda, distance) minimising the distance between simulated and real sizes over the grid."""
    best = (float("nan"), float("inf"))
    for lam in grid:
        ks = ks_statistic(simulate(float(lam)), real_sizes)
        if curve is not None:
            curve[float(lam)] = ks
        if ks < best[1]:
            best = (float(lam), ks)
    return best


def hide_table_probabilities(counts: np.ndarray) -> tuple[tuple[float, ...], ...]:
    """Row-normalised P(n_hide | leaves), n_hide clipped to [1, max(1, leaves)]; an empty row
    puts its mass on n_hide = 1."""
    counts = np.asarray(counts, dtype=np.float64)
    n_rows, n_cols = counts.shape
    out = np.zeros_like(counts)
    for n in range(n_rows):
        hi = min(max(1, n), n_cols - 1)
        row = np.zeros(n_cols)
        for h in range(n_cols):
            row[min(max(h, 1), hi)] += counts[n, h]
        if row.sum() <= 0:
            row[min(1, n_cols - 1)] = 1.0
        out[n] = row / row.sum()
    return tuple(tuple(float(v) for v in r) for r in out)


def compensated_shares(
    shares: tuple[float, float, float], relabel_rate: float
) -> tuple[float, float, float]:
    """The kind draw whose shares after the partial-to-limited relabel are ``shares``."""
    s_no, s_limited, s_partial = shares
    q_partial = s_partial / max(1e-12, 1.0 - relabel_rate)
    q_limited = max(0.0, s_limited - relabel_rate * q_partial)
    total = s_no + q_limited + q_partial
    return s_no / total, q_limited / total, q_partial / total


@dataclass(frozen=True)
class PseudoGains:
    """The pseudo-gains of m protein rows: the earlier closed state and what the cut adds.

    ``category`` (m, 3) int8: per aspect -1 (no gain), 0 no, 1 limited or 2 partial knowledge;
    ``known`` and ``gain``: (row, term) pairs of the partial-knowledge gainers' earlier closed
    state and of their gained terms, in the aspects where they are partial-knowledge gainers.
    """

    category: np.ndarray
    known: tuple[np.ndarray, np.ndarray]
    gain: tuple[np.ndarray, np.ndarray]

    def counts(self) -> tuple[int, int, int]:
        """The gainers per type, a protein counted once in each type it shows."""
        no, limited, partial = (int((self.category == k).any(1).sum()) for k in range(3))
        return no, limited, partial

    def partial_sizes(self, aspect: int, term_aspect: np.ndarray) -> np.ndarray:
        """The gained terms per partial-knowledge gainer of one aspect."""
        rows, terms = self.gain
        sel = np.asarray(term_aspect)[terms] == aspect
        gainers = np.flatnonzero(self.category[:, aspect] == 2)
        return np.bincount(rows[sel], minlength=len(self.category))[gainers]

    def pool(self) -> np.ndarray:
        """The rows with a partial-knowledge gain, ascending (the gain pool)."""
        return np.flatnonzero((self.category == 2).any(1))


def gain_categories(
    current: tuple[np.ndarray, np.ndarray],
    earlier: tuple[np.ndarray, np.ndarray],
    graph: GraphArrays,
    m: int,
) -> PseudoGains:
    """The pseudo-gains of closed states given as (row, term) pairs over m rows.

    The earlier state may hold pairs the current one lost (a real past, not intersected
    with the cut's state): the kind of a gain reads the earlier state as it was, as the
    platform's truth classifies a window's start, while ``known`` keeps the earlier pairs
    still held now, the part of the current state the gain was added to.
    """
    n = graph.n
    aspect = np.asarray(graph.aspect, dtype=np.int64)
    roots = np.asarray(graph.roots, dtype=np.int64)
    nonroot = np.ones(n, dtype=bool)
    nonroot[roots[roots >= 0]] = False
    now = np.unique(np.asarray(current[0], np.int64) * n + np.asarray(current[1], np.int64))
    before = np.unique(np.asarray(earlier[0], np.int64) * n + np.asarray(earlier[1], np.int64))
    gained = np.setdiff1d(now, before, assume_unique=True)
    gained = gained[nonroot[gained % n]]
    held = np.zeros((m, 3), dtype=bool)
    b_row, b_term = before // n, before % n
    keep = nonroot[b_term]
    held[b_row[keep], aspect[b_term[keep]]] = True
    g_row, g_term = gained // n, gained % n
    has_gain = np.zeros((m, 3), dtype=bool)
    has_gain[g_row, aspect[g_term]] = True
    category = np.full((m, 3), -1, dtype=np.int8)
    anything = held.any(1, keepdims=True)
    category[has_gain] = np.where(held, 2, np.where(anything, 1, 0))[has_gain]
    partial = category == 2
    in_partial = partial[g_row, aspect[g_term]]
    still = np.intersect1d(before, now, assume_unique=True)
    s_row, s_term = still // n, still % n
    k_partial = partial.any(1)[s_row]
    return PseudoGains(
        category=category,
        known=(s_row[k_partial], s_term[k_partial]),
        gain=(g_row[in_partial], g_term[in_partial]),
    )


def removal_counts(
    current: tuple[np.ndarray, np.ndarray],
    earlier: tuple[np.ndarray, np.ndarray],
    graph: GraphArrays,
) -> dict[str, int]:
    """The earlier pairs the current state no longer holds (roots aside), and their rows."""
    n = graph.n
    roots = np.asarray(graph.roots, dtype=np.int64)
    nonroot = np.ones(n, dtype=bool)
    nonroot[roots[roots >= 0]] = False
    now = np.unique(np.asarray(current[0], np.int64) * n + np.asarray(current[1], np.int64))
    before = np.unique(np.asarray(earlier[0], np.int64) * n + np.asarray(earlier[1], np.int64))
    removed = np.setdiff1d(before, now, assume_unique=True)
    removed = removed[nonroot[removed % n]]
    return {"pairs": len(removed), "proteins": len(np.unique(removed // n))}


def _gained_leaves(
    gains: PseudoGains, graph: GraphArrays, m: int
) -> tuple[GraphTensors, torch.Tensor, torch.Tensor]:
    tensors = GraphTensors.of(graph, "cpu")
    device = torch.device("cpu")
    (known_rows, known_terms), (gain_rows, gain_terms) = gains.known, gains.gain
    known = dense_pairs(
        torch.as_tensor(known_rows), torch.as_tensor(known_terms), (m, graph.n), device
    )
    gain = dense_pairs(
        torch.as_tensor(gain_rows), torch.as_tensor(gain_terms), (m, graph.n), device
    )
    return tensors, known, gain


def hide_table_counts(
    gains: PseudoGains, graph: GraphArrays, aspect: int, max_leaves: int = HIDE_TABLE_LEAVES
) -> np.ndarray:
    """Counts of (leaves of the closure after the gain, gained leaves) over one aspect's
    partial-knowledge gainers, each clipped to ``max_leaves``."""
    m = len(gains.category)
    tensors, known, gain = _gained_leaves(gains, graph, m)
    in_aspect = torch.as_tensor(np.asarray(graph.aspect) == aspect)
    rows = torch.as_tensor(np.flatnonzero(gains.category[:, aspect] == 2))
    full = (known[rows] | gain[rows]) & in_aspect
    leaves = tensors.leaves(full)
    n_leaf = leaves.sum(1).numpy()
    n_new = (leaves & gain[rows]).sum(1).numpy()
    table = np.zeros((max_leaves + 1, max_leaves + 1), dtype=np.int64)
    ok = n_leaf > 0
    np.add.at(table, (np.minimum(n_leaf[ok], max_leaves), np.minimum(n_new[ok], max_leaves)), 1)
    return table


def deepening_gaps(
    gains: PseudoGains, graph: GraphArrays
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(aspect, gap, weight) of every (deepening, anchor) pair of the pseudo-gains.

    A gained leaf h (a leaf of the known and gained terms that the gain holds) deepens when a
    known non-root leaf is a strict ancestor of it in another component: each such anchor gives
    the gap ``depth(h) - depth(anchor)``, weighted 1 / (anchors of h).
    """
    m = len(gains.category)
    tensors, known, gain = _gained_leaves(gains, graph, m)
    h_row, h_term = (tensors.leaves(known | gain) & gain).nonzero(as_tuple=True)
    nonroot = ~tensors.is_root
    known_leaf = tensors.leaves(known) & nonroot
    position, ancestor = tensors.anchor_candidates(h_row, h_term, known_leaf)
    # anchor_candidates keeps the non-root ancestors inside the given set and outside h's
    # component: with the known leaves as the set, they are the anchors
    depth = tensors.depth
    count = torch.bincount(position, minlength=len(h_term)).double()
    aspect = tensors.aspect[h_term[position]]
    gap = depth[h_term[position]] - depth[ancestor]
    weight = 1.0 / count[position]
    return aspect.numpy(), gap.numpy(), weight.numpy()


def anchor_gap_table(
    gaps: tuple[np.ndarray, np.ndarray, np.ndarray], max_gap: int = GAP_MAX
) -> tuple[tuple[float, ...], ...] | None:
    """Per aspect, P(gap = 0..max_gap) over the weighted deepenings; a row of zeros for an
    aspect without one; None when there is none at all."""
    aspect, gap, weight = gaps
    rows = []
    for a in range(3):
        sel = np.asarray(aspect) == a
        c = np.bincount(
            np.minimum(np.asarray(gap)[sel], max_gap),
            weights=np.asarray(weight)[sel],
            minlength=max_gap + 1,
        )
        rows.append(tuple(float(x) for x in (c / c.sum() if c.sum() > 0 else c)))
    return tuple(rows) if any(sum(r) > 0 for r in rows) else None


__all__ = [
    "GAIN_MIX",
    "GAP_MAX",
    "HIDE_TABLE_LEAVES",
    "LAMBDA_GRID",
    "LAMBDA_KS_MAX",
    "PseudoGains",
    "anchor_gap_table",
    "compensated_shares",
    "deepening_gaps",
    "fit_lambda",
    "gain_categories",
    "hide_table_counts",
    "hide_table_probabilities",
    "ks_statistic",
    "mask_shares",
    "removal_counts",
]
