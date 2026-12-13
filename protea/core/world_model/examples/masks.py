"""The holes arm's masks: what a training example hides of a member's state at the cut.

Ported from the laboratory's v1 masks (``GpuSampler._mask``, ``_n_hide``, ``_anchor_gap``,
``_kind_rows``, ``fit/sampler.py``, sf-jepa ``e2ea695``), with the same draws in the same
order. An example's kind is drawn first (the calibrated shares of no, limited and partial
knowledge), then a member eligible for it:

- **no knowledge**: the whole state is hidden; the targets are every non-root closed term of
  the annotated aspects;
- **limited knowledge**: one annotated aspect, drawn uniformly among them, is hidden whole and
  the other aspects stay visible;
- **partial knowledge**: one admissible aspect (two leaves or two non-root terms) is drawn;
  ``n_hide`` of its leaves are hidden, 1 + Poisson(lambda of the aspect) or the empirical table
  P(n_hide | leaves) for the aspects whose best lambda missed the Kolmogorov-Smirnov bar, at
  most the leaves; with probability ``p_deepen`` (always when the aspect has one leaf) the mask
  deepens: each hidden leaf is replaced by an ancestor inside the state (the anchor, at the gap
  drawn from the real deepenings when the calibration has them), else at least one leaf stays.
  The visible part is the closure of the kept leaves and the anchors; the binding rule applies
  to it (a function side left with binding terms alone, protein binding and its ancestors as
  the platform's truth reads them, is dropped and flagged); the targets are the non-root terms
  of the aspect outside the visible part. A partial-knowledge example whose visible part keeps
  no non-root term becomes a limited-knowledge example.

Denied terms are never hidden by a partial-knowledge mask. torch only.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import torch

from protea.core.world_model.examples.graph import GraphTensors
from protea.core.world_model.examples.state_tables import (
    StateTable,
    dense_pairs,
    gather_rows,
    lexsort,
    rank_in_segment,
)

if TYPE_CHECKING:  # pragma: no cover - typing only; batches imports this module
    from protea.core.world_model.examples.batches import ExampleConfig
from protea.core.world_model.fusion import (
    FUNCTION_ASPECT,
    LIMITED_KNOWLEDGE,
    NO_KNOWLEDGE,
    PARTIAL_KNOWLEDGE,
)

#: The kinds in the order of the shares.
KINDS: tuple[int, int, int] = (NO_KNOWLEDGE, LIMITED_KNOWLEDGE, PARTIAL_KNOWLEDGE)


@dataclass(frozen=True)
class MaskSettings:
    """The calibrated mask settings, as tensors on the examples' device.

    ``hide_cdf`` (3, L + 1, H) the cumulative empirical table P(n_hide | leaves) per aspect, used
    for the aspects of ``hide_aspects``; ``gap_cdf`` (3, G) the cumulative anchor-gap table,
    used for the aspects of ``gap_on``; None keeps Poisson draws and uniform anchors.
    """

    p_deepen: float
    lam: torch.Tensor  # (3,) float32
    hide_aspects: torch.Tensor  # (3,) bool
    hide_cdf: torch.Tensor | None = None
    gap_cdf: torch.Tensor | None = None
    gap_on: torch.Tensor | None = None

    @classmethod
    def of(cls, config: ExampleConfig, device: torch.device) -> MaskSettings:
        """From an :class:`~protea.core.world_model.examples.batches.ExampleConfig`."""
        hide_cdf = gap_cdf = gap_on = None
        if config.hide_table is not None:
            table = torch.tensor(config.hide_table, dtype=torch.float64, device=device)
            if table.ndim != 3 or table.shape[0] != 3:
                raise ValueError("hide_table: one (L, H) probability table per aspect")
            hide_cdf = torch.cumsum(table, 2)
        if config.anchor_gaps is not None:
            gaps = torch.tensor(config.anchor_gaps, dtype=torch.float64, device=device)
            if gaps.ndim != 2 or gaps.shape[0] != 3 or bool((gaps < 0).any()):
                raise ValueError("anchor_gaps: one row of P(gap = 0, 1, ...) per aspect")
            cdf = torch.cumsum(gaps, 1)
            gap_on = cdf[:, -1] > 0
            gap_cdf = torch.where(
                gap_on[:, None], cdf / cdf[:, -1:].clamp_min(1e-300), torch.zeros_like(cdf)
            )
        return cls(
            p_deepen=float(config.p_deepen),
            lam=torch.tensor(config.lam, dtype=torch.float32, device=device),
            hide_aspects=torch.tensor(config.hide_table_aspects, dtype=torch.bool, device=device),
            hide_cdf=hide_cdf,
            gap_cdf=gap_cdf,
            gap_on=gap_on,
        )


@dataclass(frozen=True)
class MaskOptions:
    """A forced aspect and a forced lambda (the calibration's simulations), and the leaves."""

    force_aspect: int | None = None
    lam: float | None = None
    want_leaves: bool = True
    use_table: bool = True


@dataclass
class Masked:
    """One masking pass, before tokens: (row, term) pairs per role and per-example fields."""

    kind: torch.Tensor  # (B,) after the partial-to-limited relabel
    aspect: torch.Tensor  # (B,) the hidden (limited) or masked (partial) aspect, -1 for none
    context: tuple[torch.Tensor, torch.Tensor]
    targets: tuple[torch.Tensor, torch.Tensor]
    leaves: tuple[torch.Tensor, torch.Tensor, torch.Tensor] | None
    binding_only_function: torch.Tensor  # (B,) bool
    n_hide: torch.Tensor  # (B,) hidden leaves of partial-knowledge examples


@dataclass
class _Rows:
    """The closed pairs and the per-aspect flags of the masked rows."""

    rows: torch.Tensor
    pair_row: torch.Tensor
    pair_term: torch.Tensor
    annotated: torch.Tensor  # (B, 3)
    admissible: torch.Tensor  # (B, 3) partial knowledge possible
    leaf_counts: torch.Tensor  # (B, 3)


@dataclass
class _Hidden:
    """The masked aspect's leaves, which are hidden, and the anchors of the hidden ones."""

    row: torch.Tensor
    term: torch.Tensor
    evidence: torch.Tensor
    hidden: torch.Tensor
    anchor: torch.Tensor
    n_hide: torch.Tensor


class Masker:
    """Draws the masks of a state table's rows on the cut's graph."""

    def __init__(self, graph: GraphTensors, table: StateTable, settings: MaskSettings) -> None:
        self.graph, self.table, self.settings = graph, table, settings
        self.device = graph.device

    def _rows(self, rows: torch.Tensor) -> _Rows:
        pair_row, flat = gather_rows(self.table.closed_crow, rows)
        nonroot = self.table.nonroot_counts[rows]
        leaf_counts = self.table.leaf_counts[rows]
        annotated = nonroot > 0
        admissible = annotated & ((leaf_counts >= 2) | (nonroot >= 2))
        term = self.table.closed_col[flat]
        return _Rows(rows, pair_row, term, annotated, admissible, leaf_counts)

    def _aspects(
        self, kind: torch.Tensor, state: _Rows, u: torch.Tensor, force_aspect: int | None
    ) -> torch.Tensor:
        """The hidden (limited) or masked (partial) aspect of each example, -1 for none."""
        candidates = torch.where(
            (kind == LIMITED_KNOWLEDGE)[:, None], state.annotated, state.admissible
        )
        if force_aspect is not None:
            only = torch.zeros_like(candidates)
            only[:, int(force_aspect)] = True
            candidates = torch.where(
                (kind == PARTIAL_KNOWLEDGE)[:, None], candidates & only, candidates
            )
        n_candidates = candidates.sum(1)
        masked = (kind == LIMITED_KNOWLEDGE) | (kind == PARTIAL_KNOWLEDGE)
        if bool((masked & (n_candidates == 0)).any()):
            raise ValueError(
                "a row was given a kind it is not eligible for (limited knowledge needs two "
                "annotated aspects, partial knowledge an admissible aspect)"
            )
        j = (u * n_candidates).long().minimum((n_candidates - 1).clamp(min=0))
        pick = (torch.cumsum(candidates.long(), 1) <= j[:, None]).sum(1)
        return torch.where(masked, pick, torch.full_like(pick, -1))

    def hide_counts(
        self,
        aspect: torch.Tensor,
        n_leaf: torch.Tensor,
        generator: torch.Generator,
        options: MaskOptions,
    ) -> torch.Tensor:
        """``min(leaves, 1 + Poisson(lambda))``, or the empirical table for its aspects.

        Both draws are always made, so the stream does not depend on which aspects use the table.
        """
        s, device = self.settings, self.device
        a = aspect.clamp(min=0)
        if options.lam is None:
            rate = s.lam[a]
        else:
            rate = torch.full(aspect.shape, float(options.lam), device=device)
        h = 1 + torch.poisson(rate, generator=generator).long()
        if s.hide_cdf is not None and options.use_table and options.lam is None:
            top = s.hide_cdf.shape[1] - 1
            row = s.hide_cdf[a, n_leaf.clamp(max=top)]
            u = torch.rand(
                n_leaf.numel(), 1, generator=generator, device=device, dtype=torch.float64
            )
            h = torch.where(s.hide_aspects[a], (u > row).sum(1), h)
        return h.clamp(min=1).minimum(n_leaf.clamp(min=1))

    def anchor_gaps(self, aspect: torch.Tensor, generator: torch.Generator) -> torch.Tensor:
        """The target gap of each hidden leaf of a deepening mask, -1 for uniform anchors."""
        s = self.settings
        if s.gap_cdf is None or s.gap_on is None:
            raise ValueError("anchor gaps are drawn only from the configured anchor_gaps")
        u = torch.rand(
            aspect.numel(), 1, generator=generator, device=self.device, dtype=torch.float64
        )
        g = (u > s.gap_cdf[aspect]).sum(1).clamp(max=s.gap_cdf.shape[1] - 1)
        return torch.where(s.gap_on[aspect], g, torch.full_like(g, -1))

    def _hide(
        self,
        state: _Rows,
        drawn: tuple[torch.Tensor, torch.Tensor, torch.Tensor],
        generator: torch.Generator,
        options: MaskOptions,
    ) -> _Hidden:
        kind, aspect, u_deepen = drawn
        b = int(state.rows.numel())
        is_partial = kind == PARTIAL_KNOWLEDGE
        pl, fl = gather_rows(self.table.leaf_crow, state.rows)
        gl, cl = self.table.leaf_col[fl], self.table.leaf_class[fl]
        sel = is_partial[pl] & (self.graph.aspect[gl] == aspect[pl])
        row, term, evidence = pl[sel], gl[sel], cl[sel]
        n_leaf = state.leaf_counts.gather(1, aspect.clamp(min=0)[:, None])[:, 0] * is_partial
        deepen = (u_deepen < self.settings.p_deepen) | (n_leaf == 1)
        n_hide = self.hide_counts(aspect, n_leaf, generator, options)
        n_hide = torch.where(deepen, n_hide, n_hide.minimum(n_leaf - 1)) * is_partial
        key = torch.rand(row.numel(), generator=generator, device=self.device)
        hidden = rank_in_segment(row, lexsort(key, row)) < n_hide[row]
        closed = dense_pairs(state.pair_row, state.pair_term, (b, self.graph.n), self.device)
        h_row, h_term = row[hidden], term[hidden]
        anchor = torch.full_like(h_term, -1)
        deepened = deepen[h_row]
        if bool(deepened.any()):
            leaves = (h_row[deepened], h_term[deepened])
            if self.settings.gap_cdf is None:
                anchor[deepened] = self.graph.anchors(*leaves, closed, generator)
            else:
                gap = self.anchor_gaps(aspect[h_row[deepened]], generator)
                anchor[deepened] = self.graph.gap_anchors(leaves, closed, generator, gap)
        return _Hidden(row, term, evidence, hidden, anchor, n_hide)

    def mask(
        self,
        rows: torch.Tensor,
        kinds: torch.Tensor,
        generator: torch.Generator,
        options: MaskOptions | None = None,
    ) -> Masked:
        """The mask of every row given its kind."""
        options = options or MaskOptions()
        b = int(rows.numel())
        state = self._rows(rows)
        u = torch.rand(b, 3, generator=generator, device=self.device)
        kind = kinds.to(self.device).long().clone()
        aspect = self._aspects(kind, state, u[:, 1], options.force_aspect)
        hidden = self._hide(state, (kind, aspect, u[:, 2]), generator, options)
        kept, has_anchor = ~hidden.hidden, hidden.anchor >= 0
        h_row = hidden.row[hidden.hidden]
        seeds = (
            torch.cat([hidden.row[kept], h_row[has_anchor]]),
            torch.cat([hidden.term[kept], hidden.anchor[has_anchor]]),
            torch.cat([hidden.evidence[kept], hidden.evidence[hidden.hidden][has_anchor]]),
        )
        return self._roles(state, (kind, aspect), seeds, hidden.n_hide, options.want_leaves)

    def _roles(
        self,
        state: _Rows,
        drawn: tuple[torch.Tensor, torch.Tensor],
        seeds: tuple[torch.Tensor, torch.Tensor, torch.Tensor],
        n_hide: torch.Tensor,
        want_leaves: bool,
    ) -> Masked:
        kind, aspect = drawn
        g, device = self.graph, self.device
        b = int(state.rows.numel())
        pc, gc = state.pair_row, state.pair_term
        closed = dense_pairs(pc, gc, (b, g.n), device)
        is_partial = kind == PARTIAL_KNOWLEDGE
        visible = g.propagate_pairs(seeds[0], seeds[1], b) & closed
        in_aspect = g.aspect[gc] == aspect[pc]
        root = g.is_root[gc]
        visible_pair = visible[pc, gc] & in_aspect
        binding_only = self.table.binding_only_function[state.rows].clone()
        function_rows = is_partial & (aspect == FUNCTION_ASPECT)
        ones = torch.ones_like(seeds[0])
        n_seed = torch.zeros(b, dtype=torch.int64, device=device).index_add_(0, seeds[0], ones)
        n_bind = torch.zeros(b, dtype=torch.int64, device=device).index_add_(
            0, seeds[0], g.binding[seeds[1]].long()
        )
        dropped = function_rows & (n_seed > 0) & (n_seed == n_bind)
        visible_pair &= ~dropped[pc]
        binding_only |= dropped
        kind_pair = kind[pc]
        targets = torch.where(
            kind_pair == NO_KNOWLEDGE,
            ~root & state.annotated[pc, g.aspect[gc]],
            torch.where(
                kind_pair == LIMITED_KNOWLEDGE, in_aspect & ~root, in_aspect & ~root & ~visible_pair
            ),
        )
        context = torch.where(
            kind_pair == NO_KNOWLEDGE,
            torch.zeros_like(root),
            torch.where(kind_pair == LIMITED_KNOWLEDGE, ~in_aspect, ~in_aspect | visible_pair),
        )
        visible_nonroot = torch.zeros(b, dtype=torch.int64, device=device).index_add_(
            0, pc, (visible_pair & ~root).long()
        )
        kind = torch.where(
            is_partial & (visible_nonroot == 0), torch.full_like(kind, LIMITED_KNOWLEDGE), kind
        )
        leaves = None
        if want_leaves:
            visible_rows = visible & (is_partial & ~dropped)[:, None]
            leaves = self._visible_leaves(state.rows, (kind, aspect), visible_rows, seeds)
        return Masked(
            kind=kind,
            aspect=aspect,
            context=(pc[context], gc[context]),
            targets=(pc[targets], gc[targets]),
            leaves=leaves,
            binding_only_function=binding_only,
            n_hide=n_hide,
        )

    def _visible_leaves(
        self,
        rows: torch.Tensor,
        drawn: tuple[torch.Tensor, torch.Tensor],
        visible: torch.Tensor,
        seeds: tuple[torch.Tensor, torch.Tensor, torch.Tensor],
    ) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        """The leaves of the visible aspects with their class, then those of the visible part.

        A leaf of the visible part is a kept leaf (its class) or an anchor (the class of the
        hidden leaf it replaces, the strongest when it serves several).
        """
        kind, aspect = drawn
        n, device = self.graph.n, self.device
        pl, fl = gather_rows(self.table.leaf_crow, rows)
        gl, cl = self.table.leaf_col[fl], self.table.leaf_class[fl]
        whole = (kind != NO_KNOWLEDGE)[pl] & (self.graph.aspect[gl] != aspect[pl])
        lr, lg, lc = pl[whole], gl[whole], cl[whole]
        vl_row, vl_term = self.graph.leaves(visible).nonzero(as_tuple=True)
        if vl_row.numel():
            seed_row, seed_term, seed_class = seeds
            seed_key = seed_row * n + seed_term
            o = lexsort(seed_class, seed_key)
            sk, sc = seed_key[o], seed_class[o]
            first = torch.cat([torch.ones(1, dtype=torch.bool, device=device), sk[1:] != sk[:-1]])
            sk, sc = sk[first], sc[first]
            q = vl_row * n + vl_term
            j = torch.searchsorted(sk, q).clamp(max=sk.numel() - 1)
            vl_class = torch.where(sk[j] == q, sc[j], torch.zeros_like(q))
            lr, lg, lc = (
                torch.cat([lr, vl_row]),
                torch.cat([lg, vl_term]),
                torch.cat([lc, vl_class]),
            )
        return lr, lg, lc


__all__ = ["KINDS", "MaskOptions", "MaskSettings", "Masked", "Masker"]
