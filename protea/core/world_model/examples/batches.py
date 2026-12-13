"""The training, validation and application examples of a cut, as token batches.

Ported from the laboratory's v1 sampler, its holes arm (``GpuSampler``, ``fit/sampler.py``,
sf-jepa ``e2ea695``), with the same draws in the same order. A batch is a pure function of the
seed, the cut and the step (``numpy.random.SeedSequence((seed, cut, step))``), so a resumed fit
reads the batches it would have read:

1. the kinds, drawn from the shares compensated for the partial-to-limited relabel;
2. one member per draw, uniform among those eligible for its kind in the partition (a
   partial-knowledge draw takes it from the gain pool with probability ``gain_mix``);
3. the masks (:class:`~protea.core.world_model.examples.masks.Masker`);
4. the tokens: the visible closure per aspect as context, the leaves (at most 32, 12 and 12
   per aspect, highest information first), the denied terms (at most 8, the denials of a hidden
   aspect hidden with it), the negated terms (never negatives), the neighbours from the
   export's lists (:mod:`~protea.core.world_model.examples.twins`, token dropout 0.1 in
   training), the aspect queries' states, and the front dropout (the neighbours missing in 15
   per cent of training examples).

A member is eligible for no knowledge with an annotated aspect, for limited knowledge with two,
for partial knowledge with an admissible aspect. The validation set is ``validation_examples``
examples with the masks of seed + 1, fixed. An application example carries the target's whole
state as context, hides nothing and keeps every neighbour, twins whole and flagged.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field

import numpy as np
import torch

from protea.core.world_model.definitions import (
    DEFAULT_FRONTS,
    DENIAL_CAP,
    FRONTS,
    LEAF_CAPS,
    NEIGHBOURS_PER_ASPECT,
)
from protea.core.world_model.examples.graph import GraphTensors
from protea.core.world_model.examples.masks import KINDS, Masked, Masker, MaskOptions, MaskSettings
from protea.core.world_model.examples.state_tables import (
    StateTable,
    count_before_in_segment,
    gather_rows,
    lexsort,
    rank_in_segment,
)
from protea.core.world_model.examples.twins import (
    SIMILARITY_FLOOR,
    TWIN_POLICIES,
    DonorSide,
    NeighbourLists,
    neighbour_slots,
    neighbour_summaries,
)
from protea.core.world_model.fusion import (
    CHANNEL_SLOTS,
    FRONT_CHANNEL,
    PARTIAL_KNOWLEDGE,
    STATUS_MISSING,
    UNBUILT_CHANNELS,
    TokenBatch,
)

#: The laboratory's no, limited and partial knowledge shares at 211, the default before calibration.
LABORATORY_SHARES = (0.12942865667188783, 0.07531513388528381, 0.7952562094428284)
#: The SeedSequence words of the relabel probe and of the size-rate simulations.
RELABEL_SALT = 0x2E1A
LAMBDA_SALT = 0x1A3B


@dataclass(frozen=True)
class ExampleConfig:
    """How the examples are drawn (the laboratory's ``SamplerConfig``, holes arm)."""

    batch: int = 512
    shares: tuple[float, float, float] = LABORATORY_SHARES
    p_deepen: float = 0.5
    lam: tuple[float, float, float] = (1.0, 1.0, 1.0)
    fronts: tuple[str, ...] = DEFAULT_FRONTS
    leaf_caps: tuple[int, int, int] = LEAF_CAPS
    denial_cap: int = DENIAL_CAP
    neighbour_depth: int = NEIGHBOURS_PER_ASPECT
    front_dropout: tuple[tuple[str, float], ...] = (("neighbours", 0.15),)
    token_dropout: float = 0.1
    twin_tokens_in_training: str = "hidden_terms_removed"
    validation_examples: int = 20_000
    seed: int = 0
    hide_table: tuple[tuple[tuple[float, ...], ...], ...] | None = None
    hide_table_aspects: tuple[bool, bool, bool] = (True, True, True)
    compensate_relabel: bool = True
    relabel_probe: int = 32_768
    anchor_gaps: tuple[tuple[float, ...], ...] | None = None
    gain_mix: float = 0.0

    def __post_init__(self) -> None:
        unknown = sorted(set(self.fronts) - set(FRONTS))
        if unknown:
            raise ValueError(f"the fronts {unknown} are none of {list(FRONTS)}")
        if self.twin_tokens_in_training not in TWIN_POLICIES:
            raise ValueError(
                f"the twin rule {self.twin_tokens_in_training!r} is none of {list(TWIN_POLICIES)}"
            )


def seed_for(*words: int) -> int:
    """``numpy.random.SeedSequence(words).generate_state(1)[0]``: one step's seed."""
    return int(np.random.SeedSequence(tuple(int(w) for w in words)).generate_state(1)[0])


def make_generator(device: torch.device | str, seed: int) -> torch.Generator:
    g = torch.Generator(device=torch.device(device))
    g.manual_seed(int(seed))
    return g


@dataclass(frozen=True)
class ExampleInputs:
    """What the examples are drawn from, on one device.

    ``partitions``: the members' table rows of each partition (``fit`` and ``validation``),
    already restricted to the members with a sequence vector; ``gain_pool``: the rows with a
    partial-knowledge pseudo-gain; ``neighbours`` and ``donors``: the export's lists and the
    donors' side (both None without the neighbours front).
    """

    graph: GraphTensors
    table: StateTable
    vectors: torch.Tensor  # (m, d_in), one per table row
    information: torch.Tensor  # (n,) float32
    partitions: dict[str, np.ndarray]
    gain_pool: np.ndarray = field(default_factory=lambda: np.zeros(0, dtype=np.int64))
    neighbours: NeighbourLists | None = None
    donors: DonorSide | None = None


@dataclass
class _Parts:
    """One batch's pieces before the token layout."""

    rows: torch.Tensor
    context: tuple[torch.Tensor, torch.Tensor]
    targets: tuple[torch.Tensor, torch.Tensor] | None
    negated: tuple[torch.Tensor, torch.Tensor]
    leaves: tuple[torch.Tensor, torch.Tensor, torch.Tensor] | None
    denials: tuple[torch.Tensor, torch.Tensor] | None
    binding_only_function: torch.Tensor
    kind: torch.Tensor


class ValidationSet:
    """A fixed list of batches, each rebuilt from its seed when read."""

    def __init__(self, make: Callable[[int], TokenBatch], sizes: list[int]) -> None:
        self.make, self.sizes = make, sizes

    def __len__(self) -> int:
        return len(self.sizes)

    def __getitem__(self, i: int) -> TokenBatch:
        if not 0 <= i < len(self):
            raise IndexError(i)
        return self.make(i)

    def __iter__(self) -> Iterator[TokenBatch]:
        return (self.make(i) for i in range(len(self)))


class ExampleBuilder:
    """The examples of one cut and partition."""

    def __init__(
        self, inputs: ExampleInputs, config: ExampleConfig, cut: int, partition: str = "fit"
    ) -> None:
        if partition not in inputs.partitions:
            raise ValueError(f"partition {partition!r} is not one of {sorted(inputs.partitions)}")
        if "neighbours" in config.fronts and (inputs.neighbours is None or inputs.donors is None):
            raise ValueError("the neighbours front needs the export's lists and the donors")
        self.inputs, self.config, self.cut, self.partition = inputs, config, int(cut), partition
        self.device = inputs.graph.device
        self.masker = Masker(inputs.graph, inputs.table, MaskSettings.of(config, self.device))
        self.caps = torch.tensor(config.leaf_caps, dtype=torch.int64, device=self.device)
        self.cap_offsets = torch.cumsum(self.caps, 0) - self.caps
        self.shares = torch.tensor(config.shares, dtype=torch.float64, device=self.device)
        self.draw_shares = self.shares
        self._eligibility()
        self.relabel_rate = 0.0
        if (
            config.compensate_relabel
            and config.shares[2] > 0
            and self.eligible[partition][2].numel()
        ):
            self.relabel_rate = self.probe_relabel(config.relabel_probe)
            s_no, s_limited, s_partial = config.shares
            q_partial = s_partial / max(1e-12, 1.0 - self.relabel_rate)
            q_limited = max(0.0, s_limited - self.relabel_rate * q_partial)
            draw = torch.tensor(
                [s_no, q_limited, q_partial], dtype=torch.float64, device=self.device
            )
            self.draw_shares = draw / draw.sum()

    def _eligibility(self) -> None:
        table = self.inputs.table
        nonroot, leaves = table.nonroot_counts.cpu().numpy(), table.leaf_counts.cpu().numpy()
        annotated = nonroot > 0
        admissible = annotated & ((leaves >= 2) | (nonroot >= 2))
        kinds = (annotated.any(1), annotated.sum(1) >= 2, admissible.any(1))
        pool = np.unique(np.asarray(self.inputs.gain_pool, dtype=np.int64))
        in_pool = np.isin(np.arange(table.m), pool)
        self.eligible, self.eligible_partial_aspect = {}, {}
        self.gain_rows, self.gain_rows_aspect, self.gain_mix = {}, {}, {}
        for part, rows in self.inputs.partitions.items():
            ok = np.zeros(table.m, dtype=bool)
            ok[np.asarray(rows, dtype=np.int64)] = True
            ok &= annotated.any(1)
            self.eligible[part] = [self._t(np.flatnonzero(ok & k)) for k in kinds]
            self.eligible_partial_aspect[part] = [
                self._t(np.flatnonzero(ok & admissible[:, a])) for a in range(3)
            ]
            partial = ok & admissible.any(1)
            self.gain_rows[part] = self._t(np.flatnonzero(partial & in_pool))
            self.gain_rows_aspect[part] = [
                self._t(np.flatnonzero(ok & admissible[:, a] & in_pool)) for a in range(3)
            ]
            on = self.config.gain_mix > 0 and self.gain_rows[part].numel() > 0
            self.gain_mix[part] = float(self.config.gain_mix) if on else 0.0
        sizes = [int(x.numel()) for x in self.eligible[self.partition]]
        if any(n == 0 and s > 0 for n, s in zip(sizes, self.config.shares, strict=True)):
            raise ValueError(f"a kind with a share has no eligible member at {self.cut}: {sizes}")

    def _t(self, a: np.ndarray) -> torch.Tensor:
        return torch.as_tensor(np.ascontiguousarray(a)).to(device=self.device, dtype=torch.int64)

    # -- rows

    def _uniform(self, rows: torch.Tensor, n: int, generator: torch.Generator) -> torch.Tensor:
        u = torch.rand(n, generator=generator, device=self.device)
        return rows[(u * rows.numel()).long().clamp(max=rows.numel() - 1)]

    def _pick(
        self, lists: list[torch.Tensor], which: torch.Tensor, u: torch.Tensor
    ) -> torch.Tensor:
        """One row per draw: ``lists[which[i]][floor(u[i] * len)]``."""
        sizes = torch.tensor([int(x.numel()) for x in lists], device=self.device)
        flat = torch.cat(lists)
        offset = torch.cumsum(sizes, 0) - sizes
        j = (u * sizes[which]).long().clamp(min=0).minimum((sizes[which] - 1).clamp(min=0))
        return flat[offset[which] + j]

    def _kind_rows(
        self, kinds: torch.Tensor, part: str, generator: torch.Generator
    ) -> torch.Tensor:
        lists = self.eligible[part]
        empty = [k for k, x in zip(KINDS, lists, strict=True) if x.numel() == 0]
        if empty and bool(torch.isin(kinds, torch.tensor(empty, device=kinds.device)).any()):
            raise ValueError(f"partition {part!r} has no eligible member of kinds {empty}")
        u = torch.rand(kinds.numel(), generator=generator, device=self.device)
        mix = self.gain_mix.get(part, 0.0)
        if mix <= 0:
            return self._pick(lists, kinds, u)
        coin = torch.rand(kinds.numel(), generator=generator, device=self.device) < mix
        which = torch.where(
            (kinds == PARTIAL_KNOWLEDGE) & coin, torch.full_like(kinds, len(lists)), kinds
        )
        return self._pick([*lists, self.gain_rows[part]], which, u)

    def _mix_rows(
        self,
        rows: tuple[torch.Tensor, torch.Tensor],
        n: int,
        generator: torch.Generator,
        mix: float,
    ) -> torch.Tensor:
        every, pool = rows
        if mix <= 0 or pool.numel() == 0:
            return self._uniform(every, n, generator)
        u = torch.rand(n, generator=generator, device=self.device)
        coin = torch.rand(n, generator=generator, device=self.device) < mix
        return self._pick([every, pool], coin.long(), u)

    # -- batches

    def generator(self, step: int) -> torch.Generator:
        return make_generator(self.device, seed_for(self.config.seed, self.cut, step))

    def batch(self, step: int) -> TokenBatch:
        """One training batch."""
        return self.examples(self.config.batch, self.generator(step))

    def examples(
        self, n: int, generator: torch.Generator, train: bool = True, partition: str | None = None
    ) -> TokenBatch:
        part = partition or self.partition
        kinds = torch.multinomial(
            self.draw_shares.float(), n, replacement=True, generator=generator
        )
        rows = self._kind_rows(kinds, part, generator)
        return self._holes_batch(rows, kinds, generator, train)

    def _holes_batch(
        self, rows: torch.Tensor, kinds: torch.Tensor, generator: torch.Generator, train: bool
    ) -> TokenBatch:
        fronts, table = self.config.fronts, self.inputs.table
        masked = self.masker.mask(
            rows, kinds, generator, MaskOptions(want_leaves="experimental_leaves" in fronts)
        )
        denials = None
        if "denied_terms" in fronts:
            pn, gn = table.pairs("denial", rows)
            an = self.inputs.graph.aspect[gn]
            kind = masked.kind[pn]
            hide = (kind == KINDS[0]) | ((kind == KINDS[1]) & (an == masked.aspect[pn]))
            denials = (pn[~hide], gn[~hide])
        parts = _Parts(
            rows=rows,
            context=masked.context,
            targets=masked.targets,
            negated=table.pairs("negated", rows),
            leaves=masked.leaves,
            denials=denials,
            binding_only_function=masked.binding_only_function,
            kind=masked.kind,
        )
        return self._make_batch(parts, generator if train else None, masked)

    def _whole_batch(self, rows: torch.Tensor) -> TokenBatch:
        """An application batch: the whole state as context, nothing hidden."""
        table, fronts = self.inputs.table, self.config.fronts
        leaves = None
        if "experimental_leaves" in fronts:
            pl, fl = gather_rows(table.leaf_crow, rows)
            leaves = (pl, table.leaf_col[fl], table.leaf_class[fl])
        context = table.pairs("closed", rows)
        state = self.query_states(context, int(rows.numel()))
        kind = torch.where(
            state.eq(2).any(1), KINDS[2], torch.where(state.eq(1).any(1), KINDS[1], KINDS[0])
        )
        parts = _Parts(
            rows=rows,
            context=context,
            targets=None,
            negated=table.pairs("negated", rows),
            leaves=leaves,
            denials=table.pairs("denial", rows) if "denied_terms" in fronts else None,
            binding_only_function=table.binding_only_function[rows],
            kind=kind,
        )
        return self._make_batch(parts, None, None)

    def query_states(self, context: tuple[torch.Tensor, torch.Tensor], b: int) -> torch.Tensor:
        """(B, 3) no (0), limited (1) or partial (2) knowledge per aspect from the context."""
        row, term = context
        has = torch.zeros(b * 3, dtype=torch.bool, device=self.device)
        if row.numel():
            has[row * 3 + self.inputs.graph.aspect[term]] = True
        has = has.view(b, 3)
        limited = torch.full((b, 3), 1, dtype=torch.int64, device=self.device)
        return torch.where(has, 2, torch.where(has.any(1, keepdim=True), limited, 0))

    def _split(self, pairs: tuple[torch.Tensor, torch.Tensor]) -> tuple[list, list]:
        row, term = pairs
        a = self.inputs.graph.aspect[term]
        return [row[a == k] for k in range(3)], [term[a == k] for k in range(3)]

    def _leaf_slots(
        self, leaves: tuple[torch.Tensor, torch.Tensor, torch.Tensor] | None, b: int
    ) -> tuple[torch.Tensor, torch.Tensor]:
        width = sum(self.config.leaf_caps) if "experimental_leaves" in self.config.fronts else 0
        terms = torch.full((b, width), -1, dtype=torch.int64, device=self.device)
        classes = torch.zeros((b, width), dtype=torch.int64, device=self.device)
        if leaves is not None and leaves[0].numel():
            lr, lg, lc = leaves
            la = self.inputs.graph.aspect[lg]
            segment = lr * 3 + la
            rank = rank_in_segment(segment, lexsort(lg, -self.inputs.information[lg], segment))
            keep = rank < self.caps[la]
            slot = self.cap_offsets[la] + rank
            terms[lr[keep], slot[keep]] = lg[keep]
            classes[lr[keep], slot[keep]] = lc[keep]
        return terms, classes

    def _denial_slots(
        self, denials: tuple[torch.Tensor, torch.Tensor] | None, b: int
    ) -> torch.Tensor:
        width = self.config.denial_cap if "denied_terms" in self.config.fronts else 0
        terms = torch.full((b, width), -1, dtype=torch.int64, device=self.device)
        if denials is not None and denials[0].numel():
            nr, ng = denials
            rank = count_before_in_segment(nr, torch.ones_like(nr, dtype=torch.bool), b)
            keep = rank < width
            terms[nr[keep], rank[keep]] = ng[keep]
        return terms

    def _neighbour_tokens(
        self, parts: _Parts, generator: torch.Generator | None, masked: Masked | None
    ) -> dict[str, torch.Tensor]:
        b, depth = int(parts.rows.numel()), self.config.neighbour_depth
        inputs, policy = self.inputs, self.config.twin_tokens_in_training
        if "neighbours" not in self.config.fronts:
            return _empty_neighbours(b, inputs.vectors)
        lists, donors = inputs.neighbours, inputs.donors
        if lists is None or donors is None:
            raise ValueError("the neighbours front reads the inputs' neighbour lists and donors")
        holes = masked is not None
        slots = neighbour_slots(lists, parts.rows, depth, holes and policy == "excluded")
        if generator is not None and self.config.token_dropout > 0:
            filled = slots.donor >= 0
            draw = torch.rand(b, 3 * depth, generator=generator, device=self.device)
            slots.donor = slots.donor.masked_fill(filled & (draw < self.config.token_dropout), -1)
        hidden = masked.targets if masked is not None and policy == "hidden_terms_removed" else None
        summaries, valid = neighbour_summaries(donors, slots, depth, hidden)
        present = slots.donor >= 0
        e_i, s_i = present.nonzero(as_tuple=True)
        vectors = torch.zeros(b, 3 * depth, donors.vectors.shape[1], device=self.device)
        vectors = vectors.to(donors.vectors.dtype)
        vectors[e_i, s_i] = donors.vectors[slots.donor[e_i, s_i]]
        similarity = torch.zeros(b, 3 * depth, dtype=torch.float32, device=self.device)
        gap = (1.0 - slots.cosine[e_i, s_i] + SIMILARITY_FLOOR).clamp_min(SIMILARITY_FLOOR)
        similarity[e_i, s_i] = -torch.log(gap)
        return {
            "neighbour_summaries": summaries,
            "neighbour_summary_valid": valid,
            "neighbour_vectors": vectors,
            "neighbour_similarity": similarity,
            "neighbour_ranks": slots.rank * present,
            "neighbour_near_identical": slots.twin & present,
            "neighbour_present": present,
            "neighbour_proteins": slots.donor,
        }

    def _make_batch(
        self, parts: _Parts, generator: torch.Generator | None, masked: Masked | None
    ) -> TokenBatch:
        b = int(parts.rows.numel())
        context_rows, context_terms = self._split(parts.context)
        target_rows, target_terms = (
            self._split(parts.targets) if parts.targets is not None else ([], [])
        )
        negated_rows, negated_terms = self._split(parts.negated)
        leaf_terms, leaf_classes = self._leaf_slots(parts.leaves, b)
        status = torch.zeros(b, CHANNEL_SLOTS, dtype=torch.int64, device=self.device)
        for c in UNBUILT_CHANNELS:
            status[:, c] = STATUS_MISSING
        neighbours = self._neighbour_tokens(parts, generator, masked)
        if "neighbours" in self.config.fronts and generator is not None:
            p = dict(self.config.front_dropout).get("neighbours", 0.0)
            if p > 0:
                missing = torch.rand(b, generator=generator, device=self.device) < p
                status[missing, int(FRONT_CHANNEL["neighbours"])] = STATUS_MISSING
        return TokenBatch(
            sequence_vectors=self.inputs.vectors[parts.rows],
            context_rows=context_rows,
            context_terms=context_terms,
            binding_only_function=parts.binding_only_function.bool(),
            leaf_terms=leaf_terms,
            leaf_classes=leaf_classes,
            denial_terms=self._denial_slots(parts.denials, b),
            query_states=self.query_states(parts.context, b),
            front_status=status,
            target_rows=target_rows,
            target_terms=target_terms,
            negated_rows=negated_rows,
            negated_terms=negated_terms,
            kind=parts.kind,
            proteins=parts.rows,
            **neighbours,
        )

    # -- the fixed sets

    def validation(self, partition: str = "validation") -> ValidationSet:
        """``validation_examples`` examples of the partition with the masks of seed + 1."""
        size, seed = self.config.batch, self.config.seed + 1
        lists = zip(self.eligible[partition], self.config.shares, strict=True)
        drawable = all(x.numel() > 0 or share == 0 for x, share in lists)
        n = self.config.validation_examples if drawable else 0
        n_batches = math.ceil(n / size)

        def make(i: int) -> TokenBatch:
            generator = make_generator(self.device, seed_for(seed, self.cut, i))
            return self.examples(
                min(size, n - i * size), generator, train=False, partition=partition
            )

        return ValidationSet(make, [min(size, n - i * size) for i in range(n_batches)])

    def application_batches(self, rows: np.ndarray, size: int = 1024) -> Iterator[TokenBatch]:
        """The application examples of the given table rows, in their order."""
        rows_all = self._t(np.asarray(rows, dtype=np.int64))
        for i in range(0, int(rows_all.numel()), max(1, int(size))):
            yield self._whole_batch(rows_all[i : i + size])

    # -- the calibration's simulations

    def probe_relabel(self, n: int, seed: int | None = None) -> float:
        """The share of partial-knowledge draws (fixed seed) that end as limited knowledge."""
        part = self.partition
        seed = self.config.seed if seed is None else seed
        relabelled, total, size = 0, 0, max(self.config.batch, 4096)
        rows = (self.eligible[part][2], self.gain_rows[part])
        for i, lo in enumerate(range(0, int(n), size)):
            generator = make_generator(self.device, seed_for(seed, self.cut, i, RELABEL_SALT))
            drawn = self._mix_rows(rows, min(size, int(n) - lo), generator, self.gain_mix[part])
            kinds = torch.full_like(drawn, PARTIAL_KNOWLEDGE)
            masked = self.masker.mask(drawn, kinds, generator, MaskOptions(want_leaves=False))
            relabelled += int((masked.kind == KINDS[1]).sum())
            total += int(drawn.numel())
        return relabelled / max(1, total)

    def simulate_partial_sizes(
        self,
        aspect: int,
        lam: float | None,
        n: int = 100_000,
        seed: int = 0,
        use_table: bool = False,
    ) -> np.ndarray:
        """The target sizes of ``n`` simulated partial-knowledge masks of one aspect: Poisson
        at ``lam``, or, with ``lam`` None and ``use_table``, the configuration's hide table
        where it covers the aspect (the calibration's re-measure of its fallback)."""
        part = self.partition
        every = self.eligible_partial_aspect[part][aspect]
        if not every.numel():
            return np.zeros(0, dtype=np.int64)
        rows = (every, self.gain_rows_aspect[part][aspect])
        out, size = [], self.config.batch
        for i, lo in enumerate(range(0, int(n), size)):
            generator = make_generator(self.device, seed_for(seed, self.cut, i, LAMBDA_SALT))
            k = min(size, int(n) - lo)
            drawn = self._mix_rows(rows, k, generator, self.gain_mix[part])
            kinds = torch.full((k,), PARTIAL_KNOWLEDGE, dtype=torch.int64, device=self.device)
            options = MaskOptions(
                force_aspect=aspect, lam=lam, want_leaves=False, use_table=use_table
            )
            masked = self.masker.mask(drawn, kinds, generator, options)
            tr, tg = masked.targets
            hits = (self.inputs.graph.aspect[tg] == aspect).long()
            counts = torch.zeros(k, dtype=torch.int64, device=self.device).index_add_(0, tr, hits)
            out.append(counts[masked.kind == PARTIAL_KNOWLEDGE].cpu().numpy())
        return np.concatenate(out)


def _empty_neighbours(b: int, vectors: torch.Tensor) -> dict[str, torch.Tensor]:
    device = vectors.device
    return {
        "neighbour_summaries": torch.zeros(b, 0, 0, dtype=torch.float16, device=device),
        "neighbour_summary_valid": torch.zeros(b, 0, dtype=torch.bool, device=device),
        "neighbour_vectors": torch.zeros(
            b, 0, vectors.shape[1], dtype=vectors.dtype, device=device
        ),
        "neighbour_similarity": torch.zeros(b, 0, device=device),
        "neighbour_ranks": torch.zeros(b, 0, dtype=torch.int64, device=device),
        "neighbour_near_identical": torch.zeros(b, 0, dtype=torch.bool, device=device),
        "neighbour_present": torch.zeros(b, 0, dtype=torch.bool, device=device),
    }


__all__ = [
    "LABORATORY_SHARES",
    "ExampleBuilder",
    "ExampleConfig",
    "ExampleInputs",
    "ValidationSet",
    "make_generator",
    "seed_for",
]
