"""The world model's term side: the term frame, the codec of GO terms and the codec of term sets.

Ported from the laboratory's ``model/world.py`` (sf-jepa ``e2ea695``), components C7 to C9:

- :class:`TermFrame`: what the term codec reads, on the cut's GO-id axis: the GO term codes,
  each term's information accretion, its direct parents, its aspect, whether it is live and
  the three roots. :func:`term_frame` builds it from a matrix of term codes (the shape of
  ``protea.core.term_codes.TermCodeMatrix``, :class:`TermCodeMatrix` here) and the cut's
  ontology arrays; a GO id the codes do not cover has a zero row and ``covered`` False.
- :class:`TermCodec` (C7): a term's latent u_t from its code, the mean code of its direct
  parents and log(1 + its information accretion); it reconstructs its parents (a bilinear
  binary cross-entropy against random terms) and its code (cosine), so u_t carries both and a
  term without a code still gets a latent from its parents.
- :class:`SetCodec` (C8, C9): a set of one aspect's terms (latents, highest information
  first, at most ``max_set``) becomes K slots through two self-attention layers and pooling by
  K learned seeds; the decoder scores any term of the frame against the slots,
  ``logit(t | slots) = tau * logsumexp_k(<slot_k, q(u_t)> / (sqrt(d) tau)) + b``.

The modules are built in the laboratory's order, so one seed gives the same parameters.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

import numpy as np
import torch
import torch.nn.functional as F
from torch import nn

from protea.core.world_model.definitions import WorldConfig

#: The aspects of every per-aspect tensor (P, F, C).
N_ASPECTS = 3


class TermCodeMatrix(Protocol):
    """A cut's term codes on a GO-id axis (``protea.core.term_codes.TermCodeMatrix``, a frozen
    dataclass: read, never set, so the members are read-only)."""

    @property
    def go_ids(self) -> tuple[str, ...]: ...

    @property
    def codes(self) -> np.ndarray:  # (len(go_ids), dimension) float32, zero where not covered
        ...

    @property
    def covered(self) -> np.ndarray:  # (len(go_ids),) bool
        ...

    @property
    def dimension(self) -> int: ...


@dataclass(frozen=True)
class TermFrame:
    """The term side of a cut on its GO-id axis (the laboratory's ``TermFrame``).

    ``codes`` (n, d_e) float32 whitened term codes, zero where none (the laboratory's ``E``);
    ``information`` (n,) float32 information accretion (``ia``); ``parent_indptr`` (n + 1,) and
    ``parent_indices``: each term's direct parents in the same aspect; ``aspect`` (n,) int8, -1
    when not listed; ``live`` (n,) bool; ``roots`` (3,) the indices of the P, F and C roots;
    ``covered`` (n,) bool, the terms with a code (the laboratory reads ``E != 0``).
    """

    codes: np.ndarray
    information: np.ndarray
    parent_indptr: np.ndarray
    parent_indices: np.ndarray
    aspect: np.ndarray
    live: np.ndarray
    roots: np.ndarray
    covered: np.ndarray | None = None

    def vocabulary(self, aspect: int) -> np.ndarray:
        """The live non-root terms of one aspect (the negatives and the candidates)."""
        m = np.asarray(self.live, dtype=bool) & (np.asarray(self.aspect) == aspect)
        m[np.asarray(self.roots, dtype=np.int64)] = False
        return np.flatnonzero(m)

    def covered_mask(self) -> np.ndarray:
        if self.covered is not None:
            return np.asarray(self.covered, dtype=bool)
        return (np.asarray(self.codes) != 0).any(1)


def term_frame(
    matrix: TermCodeMatrix,
    go_ids: Sequence[str],
    ontology: TermFrame,
) -> TermFrame:
    """The frame of ``ontology`` (its ``codes`` ignored) with the codes of ``matrix``.

    ``go_ids`` is the frame's axis (the export's ``terms.parquet``); the matrix must be on it,
    the same ids in the same order, as the term-code reader returns it for that axis.
    """
    if tuple(matrix.go_ids) != tuple(go_ids):
        raise ValueError("the term codes are not on the frame's GO-id axis")
    codes = np.asarray(matrix.codes, dtype=np.float32)
    if codes.shape != (len(go_ids), int(matrix.dimension)):
        raise ValueError(f"term codes of shape {codes.shape} for {len(go_ids)} terms")
    return TermFrame(
        codes=codes,
        information=np.asarray(ontology.information, dtype=np.float32),
        parent_indptr=np.asarray(ontology.parent_indptr, dtype=np.int64),
        parent_indices=np.asarray(ontology.parent_indices, dtype=np.int64),
        aspect=np.asarray(ontology.aspect, dtype=np.int8),
        live=np.asarray(ontology.live, dtype=bool),
        roots=np.asarray(ontology.roots, dtype=np.int64),
        covered=np.asarray(matrix.covered, dtype=bool),
    )


def _csr_by(keys: torch.Tensor, values: torch.Tensor, n: int) -> tuple[torch.Tensor, torch.Tensor]:
    """(indptr (n + 1,), values grouped by key)."""
    order = torch.argsort(keys, stable=True)
    indptr = torch.zeros(n + 1, dtype=torch.long, device=keys.device)
    indptr[1:] = torch.cumsum(torch.bincount(keys, minlength=n), 0)
    return indptr, values[order]


def _pick(
    indptr: torch.Tensor,
    members: torch.Tensor,
    rows: torch.Tensor,
    generator: torch.Generator | None,
) -> tuple[torch.Tensor, torch.Tensor]:
    """One random member of each row's CSR segment: (member, has any)."""
    lo, hi = indptr[rows], indptr[rows + 1]
    degree = hi - lo
    ok = degree > 0
    r = torch.rand(len(rows), device=rows.device, generator=generator)
    pos = lo + (r * degree.clamp_min(1)).long().clamp_max((degree - 1).clamp_min(0))
    picked = (
        members[pos.clamp_max(max(len(members) - 1, 0))] if len(members) else torch.zeros_like(rows)
    )
    return torch.where(ok, picked, torch.full_like(rows, -1)), ok


class TermCodec(nn.Module):
    """C7: u_t = perceptron(code, mean parent code, log1p information); reads back parents and code."""

    #: Buffers that :meth:`set_frame` registers, typed for the static checker.
    codes: torch.Tensor
    information: torch.Tensor
    inputs: torch.Tensor
    covered: torch.Tensor
    aspect: torch.Tensor
    edge_child: torch.Tensor
    parent_indptr: torch.Tensor
    edge_parent: torch.Tensor
    child_indptr: torch.Tensor
    child_terms: torch.Tensor

    def __init__(self, frame: TermFrame, d: int = 256) -> None:
        super().__init__()
        d_e = int(frame.codes.shape[1])
        self.d, self.d_e = d, d_e
        self.mlp = nn.Sequential(
            nn.Linear(2 * d_e + 1, 2 * d), nn.GELU(), nn.Linear(2 * d, d), nn.LayerNorm(d)
        )
        self.parent_key = nn.Linear(d_e, d)
        self.code_back = nn.Linear(d, d_e)
        self.set_frame(frame)

    def _buffer(self, name: str, value: torch.Tensor) -> None:
        if name in self._buffers:
            self._buffers[name] = value
        else:
            self.register_buffer(name, value, persistent=False)

    def set_frame(self, frame: TermFrame) -> None:
        device = self.parent_key.weight.device
        codes = torch.as_tensor(frame.codes, dtype=torch.float32, device=device)
        information = torch.as_tensor(frame.information, dtype=torch.float32, device=device)
        n = codes.shape[0]
        if codes.shape[1] != self.d_e:
            raise ValueError(f"term frame width {codes.shape[1]} != {self.d_e}")
        indptr = torch.as_tensor(np.asarray(frame.parent_indptr, np.int64), device=device)
        parents = torch.as_tensor(np.asarray(frame.parent_indices, np.int64), device=device)
        child = torch.repeat_interleave(torch.arange(n, device=device), indptr[1:] - indptr[:-1])
        parent_sum = torch.zeros_like(codes).index_add_(0, child, codes[parents])
        count = torch.zeros(n, device=device).index_add_(
            0, child, torch.ones(len(child), device=device)
        )
        inputs = torch.cat(
            [
                codes,
                parent_sum / count.clamp_min(1)[:, None],
                torch.log1p(information.clamp_min(0))[:, None],
            ],
            1,
        )
        child_indptr, child_terms = _csr_by(parents, child, n)
        covered = torch.as_tensor(frame.covered_mask(), dtype=torch.bool, device=device)
        buffers = {
            "codes": codes,
            "information": information,
            "inputs": inputs,
            "covered": covered,
            "aspect": torch.as_tensor(np.asarray(frame.aspect, np.int64), device=device),
            "edge_child": child,
            "edge_parent": parents,
            "parent_indptr": indptr,
            "child_indptr": child_indptr,
            "child_terms": child_terms,
        }
        for a in range(N_ASPECTS):
            buffers[f"vocabulary_{a}"] = torch.as_tensor(
                frame.vocabulary(a), dtype=torch.long, device=device
            )
        for name, value in buffers.items():
            self._buffer(name, value)

    @property
    def n(self) -> int:
        return int(self.codes.shape[0])

    def vocabulary(self, aspect: int) -> torch.Tensor:
        return getattr(self, f"vocabulary_{aspect}")

    def latents(self) -> torch.Tensor:
        """(n, d) the latent of every term of the frame."""
        return self.mlp(self.inputs)

    def negatives(
        self,
        group: torch.Tensor,
        term: torch.Tensor,
        ratio: int,
        sibling_share: float,
        generator: torch.Generator | None = None,
    ) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        """``ratio`` negatives per positive (group, term): (group, term, is sibling).

        A sibling is a random child of a random parent of the term; when the term has none (or
        the draw is the term) the negative is uniform over the term's aspect vocabulary.
        """
        device = term.device
        group, term = group.repeat_interleave(ratio), term.repeat_interleave(ratio)
        out = torch.full_like(term, -1)
        sibling = torch.zeros(len(term), dtype=torch.bool, device=device)
        if len(term) and sibling_share > 0:
            want = torch.rand(len(term), device=device, generator=generator) < sibling_share
            rows = term[want]
            parent, has_parent = _pick(self.parent_indptr, self.edge_parent, rows, generator)
            child, has_child = _pick(
                self.child_indptr, self.child_terms, parent.clamp_min(0), generator
            )
            good = has_parent & has_child & (child != rows)
            idx = want.nonzero(as_tuple=True)[0][good]
            out[idx] = child[good]
            sibling[idx] = True
        aspect = self.aspect[term].clamp_min(0)
        for a in range(N_ASPECTS):
            sel = (out < 0) & (aspect == a)
            k = int(sel.sum())
            pool = self.vocabulary(a)
            if k and len(pool):
                out[sel] = pool[
                    torch.randint(0, len(pool), (k,), device=device, generator=generator)
                ]
        keep = out >= 0
        return group[keep], out[keep], sibling[keep]

    def loss(
        self, u: torch.Tensor, n_edges: int = 8192, generator: torch.Generator | None = None
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        """L5: parents (binary cross-entropy, one random term per edge as the negative) + code."""
        device = u.device
        m = self.edge_child.numel()
        stats: dict[str, torch.Tensor] = {}
        if m == 0:
            return u.sum() * 0, stats
        pick = torch.randint(0, m, (min(n_edges, m),), device=device, generator=generator)
        c, p = self.edge_child[pick], self.edge_parent[pick]
        negative = torch.randint(0, self.n, (len(pick),), device=device, generator=generator)
        uc = u[c].float()
        positive_logit = (uc * self.parent_key(self.codes[p]).float()).sum(-1) / self.d**0.5
        negative_logit = (uc * self.parent_key(self.codes[negative]).float()).sum(-1) / self.d**0.5
        bce = F.binary_cross_entropy_with_logits(
            torch.cat([positive_logit, negative_logit]),
            torch.cat([torch.ones_like(positive_logit), torch.zeros_like(negative_logit)]),
        )
        terms = torch.unique(c)
        terms = terms[self.covered[terms]]
        if len(terms):
            back = self.code_back(u[terms]).float()
            code = (1 - F.cosine_similarity(back, self.codes[terms], dim=-1)).mean()
        else:
            code = bce * 0
        with torch.no_grad():
            stats["term_parent_auc"] = (positive_logit > negative_logit).float().mean() + 0.5 * (
                positive_logit == negative_logit
            ).float().mean()
            stats["term_parent_bce"] = bce.detach()
            stats["term_code"] = code.detach()
        return bce + code, stats


class SetCodec(nn.Module):
    """C8: a set of one aspect's terms to K slots; C9: the decoder of any term against them."""

    def __init__(self, cfg: WorldConfig) -> None:
        super().__init__()
        d = cfg.d
        self.cfg = cfg
        layer = nn.TransformerEncoderLayer(
            d, cfg.heads, 4 * d, dropout=cfg.set_dropout, batch_first=True, norm_first=True
        )
        self.encoder = nn.TransformerEncoder(layer, cfg.set_layers, enable_nested_tensor=False)
        self.seeds = nn.Parameter(torch.randn(cfg.k, d) * 0.02)
        self.pooling = nn.MultiheadAttention(d, cfg.heads, batch_first=True)
        self.norm = nn.LayerNorm(d)
        self.query = nn.Sequential(nn.Linear(d, d), nn.GELU(), nn.Linear(d, d))
        self.bias = nn.Parameter(torch.zeros(1))

    def encode(self, terms: torch.Tensor, padding: torch.Tensor) -> torch.Tensor:
        """terms (G, L, d), padding (G, L) True on padding (each row has a member) -> (G, K, d)."""
        h = self.encoder(terms, src_key_padding_mask=padding)
        seeds = self.seeds.unsqueeze(0).expand(len(h), -1, -1).to(h.dtype)
        slots, _ = self.pooling(seeds, h, h, key_padding_mask=padding, need_weights=False)
        return self.norm(slots)

    def logits(self, slots: torch.Tensor, group: torch.Tensor, q: torch.Tensor) -> torch.Tensor:
        """Logits of (group, query vector) pairs: slots (G, K, d), group (P,), q (P, d) -> (P,).

        The pairs are laid out per group and scored with one batched product per size bucket,
        a bucket holding the groups whose pair count rounds up to the same power of two, so the
        padding stays under twice the pairs and the slots are never gathered per pair.
        """
        n_pairs = len(group)
        if n_pairs == 0:
            return q.sum(-1) * 0 + self.bias
        tau, d = self.cfg.tau, self.cfg.d
        device = group.device
        groups, inverse, count = torch.unique(group, return_inverse=True, return_counts=True)
        order = torch.argsort(inverse, stable=True)
        sorted_groups = inverse[order]
        pos = torch.arange(n_pairs, device=device) - torch.searchsorted(
            sorted_groups, sorted_groups
        )
        width = torch.pow(2, torch.ceil(torch.log2(count.double()))).long()
        width = torch.where(width < count, width * 2, width)
        sorted_q = q[order]
        positions: list[torch.Tensor] = []
        values: list[torch.Tensor] = []
        for w in torch.unique(width).tolist():
            members = (width == w).nonzero(as_tuple=True)[0]
            local = torch.full((len(groups),), -1, dtype=torch.long, device=device)
            local[members] = torch.arange(len(members), device=device)
            sel = (width[sorted_groups] == w).nonzero(as_tuple=True)[0]
            lg, lp = local[sorted_groups[sel]], pos[sel]
            padded = q.new_zeros(len(members), int(w), q.shape[-1]).index_put(
                (lg, lp), sorted_q[sel]
            )
            sim = torch.bmm(padded, slots[groups[members]].to(padded.dtype).transpose(1, 2))
            sim = sim.float() / d**0.5
            lse = tau * torch.logsumexp(sim / tau, dim=-1) + self.bias
            positions.append(order[sel])
            values.append(lse[lg, lp])
        idx, flat = torch.cat(positions), torch.cat(values)
        return flat[torch.argsort(idx)]

    @torch.no_grad()
    def logits_gather(
        self, slots: torch.Tensor, group: torch.Tensor, q: torch.Tensor, chunk: int = 50_000
    ) -> torch.Tensor:
        """:meth:`logits` for inference: each pair gathers its group's K slots, ``chunk`` at a time."""
        tau, d = self.cfg.tau, self.cfg.d
        out = torch.empty(len(group), dtype=torch.float32, device=q.device)
        for lo in range(0, len(group), chunk):
            sl = slice(lo, lo + chunk)
            sim = torch.einsum("pkd,pd->pk", slots[group[sl]].float(), q[sl].float()) / d**0.5
            out[sl] = tau * torch.logsumexp(sim / tau, dim=-1) + self.bias
        return out

    def block(self, slots: torch.Tensor, q: torch.Tensor) -> torch.Tensor:
        """Every candidate for every group: slots (G, K, d), q (C, d) -> (G, C) logits."""
        tau = self.cfg.tau
        s = slots.float() / (self.cfg.d**0.5 * tau)
        qf = q.float()
        acc = s[:, 0] @ qf.T
        for k in range(1, s.shape[1]):
            acc = torch.logaddexp(acc, s[:, k] @ qf.T)
        return tau * acc + self.bias


def flat_pairs(
    rows: list[torch.Tensor], cols: list[torch.Tensor], device: torch.device | None = None
) -> tuple[torch.Tensor, torch.Tensor]:
    """(group, term) of every set member, group = example * 3 + aspect."""
    gs, cs = [], []
    for a, (r, c) in enumerate(zip(rows, cols, strict=True)):
        if r.numel():
            gs.append(r.long() * N_ASPECTS + a)
            cs.append(c.long())
    if not gs:
        z = torch.zeros(0, dtype=torch.long, device=device)
        return z, z
    return torch.cat(gs), torch.cat(cs)


def padded_sets(
    group: torch.Tensor, term: torch.Tensor, n_groups: int, information: torch.Tensor, max_len: int
) -> tuple[torch.Tensor, torch.Tensor]:
    """Per group its terms, highest information first (term ascending on ties), padded with -1."""
    device = term.device
    out = torch.full((n_groups, max_len), -1, dtype=torch.long, device=device)
    if term.numel():
        o = torch.argsort(term, stable=True)
        g, c = group[o], term[o]
        o = torch.argsort(-information[c], stable=True)
        g, c = g[o], c[o]
        o = torch.argsort(g, stable=True)
        g, c = g[o], c[o]
        start = torch.searchsorted(g, g)
        pos = torch.arange(len(g), device=device) - start
        keep = pos < max_len
        out[g[keep], pos[keep]] = c[keep]
    return out, out[:, 0] >= 0


def cap_per_group(
    group: torch.Tensor, term: torch.Tensor, cap: int, generator: torch.Generator | None = None
) -> tuple[torch.Tensor, torch.Tensor]:
    """A random subset of at most ``cap`` members per group (all when the group is smaller)."""
    if term.numel() == 0:
        return group, term
    r = torch.rand(len(term), device=term.device, generator=generator)
    o = torch.argsort(r)
    g, c = group[o], term[o]
    o = torch.argsort(g, stable=True)
    g, c = g[o], c[o]
    pos = torch.arange(len(g), device=g.device) - torch.searchsorted(g, g)
    keep = pos < cap
    return g[keep], c[keep]


__all__ = [
    "N_ASPECTS",
    "SetCodec",
    "TermCodeMatrix",
    "TermCodec",
    "TermFrame",
    "cap_per_group",
    "flat_pairs",
    "padded_sets",
    "term_frame",
]
