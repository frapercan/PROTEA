"""The members' states at a cut, as CSR tables resident on a device, and the ragged-array helpers.

Ported from the laboratory's ``StateTable`` and ``leaf_classes`` (``fit/sampler.py``, sf-jepa
``e2ea695``). A state table holds, per protein row and over the cut's term indices:

- ``closed``: the closed experimental state (the cut's t0 rules: the direct experimental rows,
  the binding rule, the closure through the cut's graph, minus everything under a NOT term);
- ``negated``: everything under the protein's NOT terms (never a negative of the decoder);
- ``leaves``: the leaves of the closed set on the condensation, each with its evidence class
  (:func:`leaf_classes`);
- ``denials``: the direct NOT terms, ordered by information accretion descending then term
  (the order of the denied-terms front);
- ``binding_only_function``: the binding rule dropped the function side;
- the per-aspect counts of closed non-root terms and of leaves.

The platform computes the states with its own t0 rules and passes them as arrays
(:class:`StateArrays`); the examples read them from the device (:class:`StateTable`). torch,
numpy and the standard library only.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import torch

from protea.core.world_model.examples.graph import GraphArrays, GraphTensors


def gather_rows(crow: torch.Tensor, rows: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
    """(position in ``rows``, flat index into the CSR's columns) of every entry of the rows."""
    rows = rows.long()
    device = crow.device
    if rows.numel() == 0:
        empty = torch.zeros(0, dtype=torch.int64, device=device)
        return empty, empty
    start = crow[rows]
    count = crow[rows + 1] - start
    total = int(count.sum())
    if total == 0:
        empty = torch.zeros(0, dtype=torch.int64, device=device)
        return empty, empty
    pos = torch.repeat_interleave(torch.arange(len(rows), device=device), count, output_size=total)
    first = torch.cumsum(count, 0) - count
    return pos, torch.arange(total, device=device) - first[pos] + start[pos]


def lexsort(*keys: torch.Tensor) -> torch.Tensor:
    """The permutation sorting by the keys, the last key primary (``numpy.lexsort``)."""
    n = keys[0].numel()
    order = torch.arange(n, device=keys[0].device)
    for k in keys:
        order = order[torch.sort(k[order], stable=True).indices]
    return order


def rank_in_segment(segment: torch.Tensor, order: torch.Tensor) -> torch.Tensor:
    """The rank of each element in its segment, given ``order`` sorting by segment first."""
    n = segment.numel()
    if n == 0:
        return torch.zeros(0, dtype=torch.int64, device=segment.device)
    s = segment[order]
    idx = torch.arange(n, device=segment.device)
    first = torch.cat([torch.ones(1, dtype=torch.bool, device=segment.device), s[1:] != s[:-1]])
    start = torch.cummax(torch.where(first, idx, 0), 0).values
    rank = torch.empty(n, dtype=torch.int64, device=segment.device)
    rank[order] = idx - start
    return rank


def count_before_in_segment(
    segment: torch.Tensor, flag: torch.Tensor, n_segments: int
) -> torch.Tensor:
    """For elements grouped by a non-decreasing ``segment``: the True flags strictly before each."""
    f = flag.long()
    exclusive = torch.cumsum(f, 0) - f
    per = torch.zeros(n_segments, dtype=torch.int64, device=segment.device).index_add_(
        0, segment, f
    )
    base = torch.cumsum(per, 0) - per
    return exclusive - base[segment]


def dense_pairs(
    rows: torch.Tensor, cols: torch.Tensor, shape: tuple[int, int], device: torch.device
) -> torch.Tensor:
    out = torch.zeros(*shape, dtype=torch.bool, device=device)
    if rows.numel():
        out[rows, cols] = True
    return out


def _indptr(rows: np.ndarray, m: int) -> np.ndarray:
    return np.concatenate([[0], np.cumsum(np.bincount(rows, minlength=m))]).astype(np.int64)


def _min_by_key(keys: np.ndarray, values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    order = np.lexsort((values, keys))
    k, v = keys[order], values[order]
    first = np.concatenate([[True], k[1:] != k[:-1]]) if len(k) else np.zeros(0, dtype=bool)
    return k[first], v[first]


def _lookup(keys: np.ndarray, values: np.ndarray, q: np.ndarray, default: int) -> np.ndarray:
    if not len(keys):
        return np.full(len(q), default, dtype=np.int64)
    j = np.minimum(np.searchsorted(keys, q), len(keys) - 1)
    return np.where(keys[j] == q, values[j], default).astype(np.int64)


def leaf_classes(
    leaves: tuple[np.ndarray, np.ndarray],
    facts: tuple[np.ndarray, np.ndarray, np.ndarray],
    graph: GraphArrays,
) -> np.ndarray:
    """The evidence class of every leaf (row, term): the strongest (smallest) class among the
    row's direct facts on a term of the leaf's component; failing that, among the facts whose
    closure holds the leaf (a leaf a NOT exposed); else 0. ``facts`` is (row, term, class),
    term -1 or class -1 when the fact does not count."""
    leaf_row, leaf_term = (np.asarray(a, dtype=np.int64) for a in leaves)
    if not len(leaf_term):
        return np.zeros(0, dtype=np.int64)
    f_row, f_term, f_class = (np.asarray(a, dtype=np.int64) for a in facts)
    ok = (f_term >= 0) & (f_class >= 0)
    r, g, c = f_row[ok], f_term[ok], f_class[ok]
    component = np.asarray(graph.component, dtype=np.int64)
    keys, values = _min_by_key((r << 32) | component[g], c)
    out = _lookup(keys, values, (leaf_row << 32) | component[leaf_term], -1)
    missing = out < 0
    if missing.any():
        sel = np.isin(r, np.unique(leaf_row[missing]))
        indptr = np.asarray(graph.ancestor_indptr, dtype=np.int64)
        start, count = indptr[g[sel]], np.diff(indptr)[g[sel]]
        position = np.repeat(np.arange(len(start)), count)
        offset = np.arange(int(count.sum())) - np.repeat(np.cumsum(count) - count, count)
        ancestors = np.asarray(graph.ancestor_indices, dtype=np.int64)[start[position] + offset]
        k2, v2 = _min_by_key((r[sel][position] << 32) | ancestors, c[sel][position])
        out[missing] = _lookup(k2, v2, (leaf_row[missing] << 32) | leaf_term[missing], 0)
    return out


@dataclass(frozen=True)
class StateArrays:
    """The states of m protein rows as host CSR arrays over the cut's term indices.

    ``leaf_classes`` aligns with ``leaf_indices``; ``denial_indices`` is ordered within each
    row by information accretion descending then term.
    """

    closed_indptr: np.ndarray
    closed_indices: np.ndarray
    negated_indptr: np.ndarray
    negated_indices: np.ndarray
    leaf_indptr: np.ndarray
    leaf_indices: np.ndarray
    leaf_classes: np.ndarray
    denial_indptr: np.ndarray
    denial_indices: np.ndarray
    binding_only_function: np.ndarray

    @property
    def m(self) -> int:
        return int(len(self.binding_only_function))


def ordered_denials(
    rows: np.ndarray, terms: np.ndarray, information: np.ndarray, m: int
) -> tuple[np.ndarray, np.ndarray]:
    """(indptr, terms) of the unique denied terms per row, information descending then term."""
    pairs = np.unique((np.asarray(rows, np.int64) << 32) | np.asarray(terms, np.int64))
    r, t = pairs >> 32, pairs & 0xFFFFFFFF
    order = np.lexsort((t, -np.asarray(information, np.float64)[t], r))
    return _indptr(r[order], m), t[order]


def counts_per_aspect(
    indptr: np.ndarray, indices: np.ndarray, graph: GraphArrays, skip_roots: bool
) -> np.ndarray:
    """(m, 3) int64: the CSR's entries per row and aspect (roots left out when asked)."""
    m = len(indptr) - 1
    rows = np.repeat(np.arange(m, dtype=np.int64), np.diff(indptr))
    cols = np.asarray(indices, dtype=np.int64)
    keep = np.ones(len(cols), dtype=bool)
    if skip_roots:
        roots = np.asarray(graph.roots, dtype=np.int64)
        keep = ~np.isin(cols, roots[roots >= 0])
    aspect = np.asarray(graph.aspect, dtype=np.int64)
    return np.bincount((rows * 3 + aspect[cols])[keep], minlength=3 * m).reshape(m, 3)


@dataclass
class StateTable:
    """The states of m protein rows on a device; a batch gathers its rows."""

    closed_crow: torch.Tensor
    closed_col: torch.Tensor
    negated_crow: torch.Tensor
    negated_col: torch.Tensor
    leaf_crow: torch.Tensor
    leaf_col: torch.Tensor
    leaf_class: torch.Tensor
    denial_crow: torch.Tensor
    denial_col: torch.Tensor
    binding_only_function: torch.Tensor  # (m,) bool
    nonroot_counts: torch.Tensor  # (m, 3) int64
    leaf_counts: torch.Tensor  # (m, 3) int64

    @classmethod
    def of(cls, arrays: StateArrays, graph: GraphArrays, device: torch.device | str) -> StateTable:
        device = torch.device(device)

        def t(a: np.ndarray, dtype: torch.dtype = torch.int64) -> torch.Tensor:
            return torch.as_tensor(np.ascontiguousarray(a)).to(device=device, dtype=dtype)

        return cls(
            closed_crow=t(arrays.closed_indptr),
            closed_col=t(arrays.closed_indices),
            negated_crow=t(arrays.negated_indptr),
            negated_col=t(arrays.negated_indices),
            leaf_crow=t(arrays.leaf_indptr),
            leaf_col=t(arrays.leaf_indices),
            leaf_class=t(arrays.leaf_classes),
            denial_crow=t(arrays.denial_indptr),
            denial_col=t(arrays.denial_indices),
            binding_only_function=t(arrays.binding_only_function, torch.bool),
            nonroot_counts=t(
                counts_per_aspect(arrays.closed_indptr, arrays.closed_indices, graph, True)
            ),
            leaf_counts=t(counts_per_aspect(arrays.leaf_indptr, arrays.leaf_indices, graph, False)),
        )

    @property
    def m(self) -> int:
        return int(self.binding_only_function.numel())

    def pairs(
        self, name: str, rows: torch.Tensor, valid: torch.Tensor | None = None
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """(position in ``rows``, term) of the entries of one table (``closed``, ``negated``...)."""
        crow, col = getattr(self, f"{name}_crow"), getattr(self, f"{name}_col")
        pos, flat = gather_rows(crow, rows)
        if valid is not None:
            ok = valid[pos]
            pos, flat = pos[ok], flat[ok]
        return pos, col[flat]


def closed_leaves(
    closed: tuple[np.ndarray, np.ndarray], graph: GraphArrays, m: int
) -> tuple[np.ndarray, np.ndarray]:
    """(row, term) of the leaves of closed sets on the condensation, in row then term order."""
    tensors = GraphTensors.of(graph, "cpu")
    row = torch.as_tensor(np.asarray(closed[0], np.int64))
    term = torch.as_tensor(np.asarray(closed[1], np.int64))
    dense = dense_pairs(row, term, (m, graph.n), torch.device("cpu"))
    leaf_row, leaf_term = tensors.leaves(dense).nonzero(as_tuple=True)
    return leaf_row.numpy(), leaf_term.numpy()


__all__ = [
    "StateArrays",
    "StateTable",
    "closed_leaves",
    "count_before_in_segment",
    "counts_per_aspect",
    "dense_pairs",
    "gather_rows",
    "leaf_classes",
    "lexsort",
    "ordered_denials",
    "rank_in_segment",
]
