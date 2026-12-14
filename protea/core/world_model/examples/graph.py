"""A cut's GO graph on a device: the closure operators the example builder masks with.

Ported from the laboratory's ``world/closure.py`` (``GpuFrame``, sf-jepa ``e2ea695``). The
masks need four operations on the cut's graph, exact and identical on the processor and the
card:

- :meth:`GraphTensors.propagate_pairs`: the reflexive ancestor closure of ragged (row, term)
  pairs into a dense (rows, n_terms) map, by expanding the rows of the ancestor table;
- :meth:`GraphTensors.leaves`: the members of a closed set with no member below them in
  another strongly connected component (the leaves on the condensation; on an acyclic graph,
  the plain leaves);
- :meth:`GraphTensors.anchor_candidates` and :meth:`GraphTensors.anchors`: for each hidden
  leaf of a deepening mask, its non-root ancestors inside its row's closed set and outside its
  own component, and the one with the largest random key (ties to the smallest term).

Nothing multiplies matrices: every operator expands CSR rows of the pairs present and
scatters into a dense map. The graph comes as plain arrays (:class:`GraphArrays`), the
reflexive ancestor table of every live term with its component, aspect, the roots and the
binding terms, so the platform's export and a test build it alike. torch and numpy only.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import torch


@dataclass(frozen=True)
class GraphArrays:
    """A cut's graph as arrays over its term indices (0 .. n - 1).

    ``ancestor_indptr`` and ``ancestor_indices``: the reflexive ancestor closure of every term
    as a CSR table (a term that is not live has an empty row); ``component``: the strongly
    connected component of each term; ``roots``: the three roots (P, F, C), -1 where absent;
    ``aspect``: 0, 1 or 2 (-1 when not live); ``binding``: the binding rule's terms, protein
    binding and its ancestors (the platform truth's set).
    """

    ancestor_indptr: np.ndarray
    ancestor_indices: np.ndarray
    component: np.ndarray
    roots: np.ndarray
    aspect: np.ndarray
    binding: np.ndarray

    @property
    def n(self) -> int:
        return int(len(self.aspect))


def below_arrays(arrays: GraphArrays) -> tuple[np.ndarray, np.ndarray]:
    """CSR of the strict ancestors of each term outside its own component."""
    indptr, indices = np.asarray(arrays.ancestor_indptr), np.asarray(arrays.ancestor_indices)
    component = np.asarray(arrays.component)
    rows = np.repeat(np.arange(arrays.n, dtype=np.int64), np.diff(indptr))
    keep = component[indices] != component[rows]
    below = np.concatenate([[0], np.cumsum(np.bincount(rows[keep], minlength=arrays.n))])
    return below.astype(np.int64), indices[keep].astype(np.int32)


def _tensor(a: np.ndarray, device: torch.device, dtype: torch.dtype = torch.int64) -> torch.Tensor:
    return torch.as_tensor(np.ascontiguousarray(a)).to(device=device, dtype=dtype)


def expand_rows(
    crow: torch.Tensor, col: torch.Tensor, keys: torch.Tensor
) -> tuple[torch.Tensor, torch.Tensor]:
    """Expand the CSR rows ``keys``: (position in ``keys``, column) of every entry."""
    keys = keys.long()
    device = col.device
    if keys.numel() == 0:
        empty = torch.zeros(0, dtype=torch.int64, device=device)
        return empty, empty
    start = crow[keys]
    count = crow[keys + 1] - start
    total = int(count.sum().item())
    if total == 0:
        empty = torch.zeros(0, dtype=torch.int64, device=device)
        return empty, empty
    position = torch.repeat_interleave(
        torch.arange(len(keys), device=device), count, output_size=total
    )
    first = torch.cumsum(count, 0) - count
    index = torch.arange(total, device=device) - first[position] + start[position]
    return position, col[index]


@dataclass
class GraphTensors:
    """The graph's tables and masks resident on a device, built once per model."""

    device: torch.device
    n: int
    ancestor_crow: torch.Tensor
    ancestor_col: torch.Tensor
    component: torch.Tensor
    roots: torch.Tensor
    aspect: torch.Tensor
    binding: torch.Tensor
    below_crow: torch.Tensor
    below_col: torch.Tensor
    is_root: torch.Tensor

    @classmethod
    def of(cls, arrays: GraphArrays, device: torch.device | str) -> GraphTensors:
        device = torch.device(device)
        below_indptr, below_indices = below_arrays(arrays)
        roots = np.asarray(arrays.roots, dtype=np.int64)
        is_root = np.zeros(arrays.n, dtype=bool)
        is_root[roots[roots >= 0]] = True
        return cls(
            device=device,
            n=arrays.n,
            ancestor_crow=_tensor(arrays.ancestor_indptr, device),
            ancestor_col=_tensor(arrays.ancestor_indices, device),
            component=_tensor(arrays.component, device),
            roots=_tensor(roots, device),
            aspect=_tensor(arrays.aspect, device),
            binding=_tensor(arrays.binding, device, torch.bool),
            below_crow=_tensor(below_indptr, device),
            below_col=_tensor(below_indices, device),
            is_root=_tensor(is_root, device, torch.bool),
        )

    @property
    def depth(self) -> torch.Tensor:
        """(n,) the number of strict ancestors of every term (-1 when not live)."""
        return self.ancestor_crow[1:] - self.ancestor_crow[:-1] - 1

    def _scatter(
        self,
        crow: torch.Tensor,
        col: torch.Tensor,
        rows_and_terms: tuple[torch.Tensor, torch.Tensor],
        n_rows: int,
    ) -> torch.Tensor:
        row, term = rows_and_terms
        out = torch.zeros(n_rows, self.n, dtype=torch.bool, device=self.device)
        position, cols = expand_rows(crow, col, term.to(self.device))
        if len(position):
            out[row.to(self.device).long()[position], cols] = True
        return out

    def propagate(self, x: torch.Tensor) -> torch.Tensor:
        """(B, n) bool -> (B, n) bool reflexive ancestor closure."""
        row, term = x.nonzero(as_tuple=True)
        return self.propagate_pairs(row, term, x.shape[0])

    def propagate_pairs(self, row: torch.Tensor, term: torch.Tensor, n_rows: int) -> torch.Tensor:
        """The closure of ragged (row, term) pairs into a dense (n_rows, n) bool map."""
        return self._scatter(self.ancestor_crow, self.ancestor_col, (row, term), n_rows)

    def leaves(self, closed: torch.Tensor) -> torch.Tensor:
        """(B, n) bool closed sets -> (B, n) bool leaves on the condensation."""
        row, term = closed.nonzero(as_tuple=True)
        has_below = self._scatter(self.below_crow, self.below_col, (row, term), closed.shape[0])
        return closed & ~has_below

    def anchor_candidates(
        self, leaf_row: torch.Tensor, leaf_term: torch.Tensor, closed: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """(leaf position, candidate) pairs in CSR order: the non-root ancestors of each hidden
        leaf inside its row's closed set and outside its component. Keys are drawn in this order."""
        leaf_row = leaf_row.to(self.device).long()
        leaf_term = leaf_term.to(self.device).long()
        position, candidate = expand_rows(self.ancestor_crow, self.ancestor_col, leaf_term)
        if len(position) == 0:
            return position, candidate
        keep = (
            closed[leaf_row[position], candidate]
            & ~self.is_root[candidate]
            & (self.component[candidate] != self.component[leaf_term[position]])
        )
        return position[keep], candidate[keep]

    def anchors(
        self,
        leaf_row: torch.Tensor,
        leaf_term: torch.Tensor,
        closed: torch.Tensor,
        generator: torch.Generator,
    ) -> torch.Tensor:
        """One anchor per hidden leaf: the candidate with the largest key, ties to the smallest
        term; -1 when the leaf has none. One ``torch.rand`` per candidate from ``generator``."""
        n_leaf = len(leaf_term)
        position, candidate = self.anchor_candidates(leaf_row, leaf_term, closed)
        out = torch.full((n_leaf,), self.n, dtype=torch.int64, device=self.device)
        if len(position):
            keys = torch.rand(len(position), generator=generator, device=generator.device)
            keys = keys.to(self.device)
            best = torch.full((n_leaf,), -1.0, dtype=keys.dtype, device=self.device)
            best.scatter_reduce_(0, position, keys, reduce="amax", include_self=True)
            hit = keys == best[position]
            out.scatter_reduce_(0, position[hit], candidate[hit], reduce="amin", include_self=True)
        out[out == self.n] = -1
        return out

    def gap_anchors(
        self,
        leaves: tuple[torch.Tensor, torch.Tensor],
        closed: torch.Tensor,
        generator: torch.Generator,
        gap: torch.Tensor,
    ) -> torch.Tensor:
        """:meth:`anchors` with a target gap per hidden leaf (the laboratory's decision 19).

        Among the candidates, only those whose gap ``depth(leaf) - depth(candidate)`` is closest
        to the leaf's ``gap`` compete for the largest key, then the smallest term; a leaf with
        ``gap < 0`` keeps them all. The keys are drawn as :meth:`anchors` draws them, so with
        every gap below 0 the anchors and the stream are those of :meth:`anchors`.
        """
        leaf_row, leaf_term = leaves
        n_leaf = len(leaf_term)
        position, candidate = self.anchor_candidates(leaf_row, leaf_term, closed)
        out = torch.full((n_leaf,), self.n, dtype=torch.int64, device=self.device)
        if len(position):
            keys = torch.rand(len(position), generator=generator, device=generator.device)
            keys = keys.to(self.device)
            depth = self.depth
            g = gap.to(self.device).long()[position]
            leaf_depth = depth[leaf_term.to(self.device).long()[position]]
            distance = (leaf_depth - depth[candidate] - g).abs()
            on = g >= 0
            closest = torch.full(
                (n_leaf,), torch.iinfo(torch.int64).max, dtype=torch.int64, device=self.device
            )
            closest.scatter_reduce_(0, position[on], distance[on], reduce="amin", include_self=True)
            keep = ~on | (distance == closest[position])
            position, candidate, keys = position[keep], candidate[keep], keys[keep]
            best = torch.full((n_leaf,), -1.0, dtype=keys.dtype, device=self.device)
            best.scatter_reduce_(0, position, keys, reduce="amax", include_self=True)
            hit = keys == best[position]
            out.scatter_reduce_(0, position[hit], candidate[hit], reduce="amin", include_self=True)
        out[out == self.n] = -1
        return out


__all__ = ["GraphArrays", "GraphTensors", "below_arrays", "expand_rows"]
