"""The world model's trunk: a protein's fronts become tokens, a set transformer mixes them.

Ported from the laboratory's ``model/fusion.py`` (sf-jepa ``e2ea695``), its set-transformer
mode with the latent head, the only one the world model reads (the laboratory's
multilayer-perceptron mode and its label and top-k heads were never read standalone and are
not ported)::

    x (the sequence vector) --dense head--> z (512)
    tokens (width 256, each with its channel's embedding) --3 pre-norm self-attention blocks
        (8 heads, feed-forward 1,024 with the exact GELU, dropout 0.1, no positions)-->
        the three aspect queries --layer norm--> linear 256 -> 512 --> y_hat per aspect

A token is the sum of its content, its channel's embedding (16 slots, :class:`Channel`), its
aspect when it has one and its features; with no positions the output does not depend on
the order of the tokens. The fronts (:data:`~protea.core.world_model.definitions.FRONTS`):

- ``sequence`` (one token): a linear map of z, never dropped;
- ``experimental_leaves`` (at most 32, 12 and 12 per aspect in the laboratory's layout): the
  leaves of the visible experimental closure, each its term code's map plus its evidence
  class (three), its aspect and Fourier features of log(1 + information accretion);
- ``experimental_summary`` (three): the information-weighted pooling of the visible closure
  per aspect, an aspect's empty token when that pooling is empty, and the binding-only token
  for a function aspect that held binding alone;
- ``denied_terms`` (at most 8): the term code's map plus the front's channel embedding;
- ``neighbours`` (16 slots per aspect): the neighbour's pooled closure in the slot's aspect
  (the aspect's empty token when it is empty), its sequence vector's map, Fourier features of
  its similarity u = -ln(1 - cos + 1e-4), its rank and its near-identical flag;
- the three aspect queries come first, each with the embedding of its aspect's state (no,
  limited or partial knowledge).

Each front has two learned special tokens: its missing token replaces the whole front when
the batch marks it missing (the front dropout), and its empty token stands for an active
front without tokens. Examples are padded to the smallest bucket edge that holds them and
fused one bucket group at a time; padding keys are masked, so the result depends on neither
the padding, the bucket nor the order of the tokens (up to rounding). The last block
updates only the three query rows, the only ones read. The modules are built in the
laboratory's order, so one seed gives the same parameters on both sides; the term codes and
their information are buffers outside the state dict.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field, fields
from enum import IntEnum
from typing import Any

import torch
import torch.nn.functional as F
from torch import nn

from protea.core.world_model.definitions import FRONTS, LEAF_CAPS, FusionConfig
from protea.core.world_model.losses import information_pool
from protea.core.world_model.sequence_head import DenseHead

#: The aspects in the order of every per-aspect tensor.
ASPECTS: tuple[str, ...] = ("P", "F", "C")
#: The index of the molecular function aspect.
FUNCTION_ASPECT = 1


class Channel(IntEnum):
    """The channel slot of each front, the laboratory's numbering.

    Slots 5 to 10 and 12 to 15 belong to fronts this port does not build (the laboratory's
    instant, non-experimental, entity and taxon fronts, and spares): they keep their rows of
    the channel and special embeddings, so the slots above them do not move.
    """

    SEQUENCE = 0
    EXPERIMENTAL_LEAVES = 1
    EXPERIMENTAL_SUMMARY = 2
    DENIED_TERMS = 3
    NEIGHBOURS = 4
    ASPECT_QUERIES = 11


#: The channel slots of the embedding tables.
CHANNEL_SLOTS = 16
#: Each front's channel.
FRONT_CHANNEL: dict[str, Channel] = {front: Channel[front.upper()] for front in FRONTS}
#: The slots of the fronts no batch builds, marked missing in every batch as the laboratory did.
UNBUILT_CHANNELS: tuple[int, ...] = (6, 7, 8, 9, 10)
STATUS_PRESENT, STATUS_EMPTY, STATUS_MISSING = 0, 1, 2
#: The kind of an example: the knowledge its masked state leaves (the t0 categories).
NO_KNOWLEDGE, LIMITED_KNOWLEDGE, PARTIAL_KNOWLEDGE = 0, 1, 2
#: The aspect queries, at positions 0, 1, 2 of every example.
QUERIES = 3
#: The states of an aspect query: no, limited and partial knowledge.
QUERY_STATES = 3
#: The evidence classes of an experimental leaf.
EVIDENCE_CLASSES = 3
SPECIAL_EMPTY, SPECIAL_MISSING = 0, 1
#: The Fourier scale of log(1 + information accretion).
INFORMATION_SCALE = 16.0
#: The Fourier scale of u = -ln(1 - cos + 1e-4), which spans 0 to 9.2.
SIMILARITY_SCALE = 10.0


@dataclass
class TokenBatch:
    """A batch of examples, the example builder's output and the trunk's input, on one device.

    Ragged term sets are flattened per aspect as (row, term) pairs; fixed-size slots are
    padded with -1 (terms, proteins) or False (masks). ``leaf_terms`` follows the laboratory's
    layout ([0, 32) P, [32, 44) F, [44, 56) C) unless ``leaf_aspects`` names each slot's aspect;
    the neighbour tensors are aspect a in slots a * depth to a * depth + depth - 1.
    """

    sequence_vectors: torch.Tensor  # (B, d_in) float16 or float32
    context_rows: list[torch.Tensor]  # per aspect: the example of each visible closure term
    context_terms: list[torch.Tensor]  # per aspect: the term
    binding_only_function: torch.Tensor  # (B,) bool: the function side held binding alone
    leaf_terms: torch.Tensor  # (B, L) int64, -1 pad
    leaf_classes: torch.Tensor  # (B, L) int64 evidence class
    denial_terms: torch.Tensor  # (B, N) int64 denied terms, -1 pad
    neighbour_summaries: torch.Tensor  # (B, S, d_e) the neighbour's pooled closure
    neighbour_summary_valid: torch.Tensor  # (B, S) bool
    neighbour_vectors: torch.Tensor  # (B, S, d_in)
    neighbour_similarity: torch.Tensor  # (B, S) float32 u = -ln(1 - cos + 1e-4)
    neighbour_ranks: torch.Tensor  # (B, S) int64
    neighbour_near_identical: torch.Tensor  # (B, S) bool
    neighbour_present: torch.Tensor  # (B, S) bool
    query_states: torch.Tensor  # (B, 3) int64 no, limited or partial knowledge per aspect
    front_status: torch.Tensor  # (B, CHANNEL_SLOTS) int64 (only missing is read)
    target_rows: list[torch.Tensor] = field(default_factory=list)
    target_terms: list[torch.Tensor] = field(default_factory=list)
    negated_rows: list[torch.Tensor] = field(default_factory=list)
    negated_terms: list[torch.Tensor] = field(default_factory=list)
    kind: torch.Tensor | None = None  # (B,) int64 the example's kind
    proteins: torch.Tensor | None = None  # (B,) int64 the example's protein
    leaf_aspects: torch.Tensor | None = None  # (B, L) int64 aspect of each leaf slot
    neighbour_proteins: torch.Tensor | None = None  # (B, S) int64, -1 pad

    @property
    def size(self) -> int:
        return int(self.sequence_vectors.shape[0])

    def to(self, device: torch.device | str) -> TokenBatch:
        def move(value: Any) -> Any:
            if isinstance(value, torch.Tensor):
                return value.to(device, non_blocking=True)
            if isinstance(value, list):
                return [t.to(device, non_blocking=True) for t in value]
            return value

        return TokenBatch(**{f.name: move(getattr(self, f.name)) for f in fields(self)})

    def n_tokens(self, fronts: tuple[str, ...]) -> torch.Tensor:
        """(B,) tokens each example holds before padding, for the given active fronts."""
        n = torch.full((self.size,), QUERIES, dtype=torch.long, device=self.sequence_vectors.device)
        for _, real, special in front_slots(self, fronts):
            n += real.sum(1) + (special >= 0)
        return n


@dataclass
class FusionOutput:
    z: torch.Tensor  # (B, d_z)
    y_hat: torch.Tensor | None = None  # (B, 3, d_e)
    attention: torch.Tensor | None = None  # (B, 3, T) the queries' attention in the last block
    token_channel: torch.Tensor | None = None  # (B, T) int64 channel of each position, -1 pad


def fourier(x: torch.Tensor, scale: float, k: int = 8) -> torch.Tensor:
    """[sin(2^j pi x / s), cos(2^j pi x / s)] for j = 0..k-1: the k sines, then the k cosines."""
    frequency = (2.0 ** torch.arange(k, device=x.device, dtype=torch.float32)) * (math.pi / scale)
    angle = x.float()[..., None] * frequency
    return torch.cat([angle.sin(), angle.cos()], dim=-1)


def bucket_length(n: int, buckets: tuple[int, ...]) -> int:
    """The smallest bucket edge >= n (the last edge when n exceeds it)."""
    for edge in buckets:
        if n <= edge:
            return edge
    return buckets[-1]


def leaf_layout(width: int, device: torch.device) -> torch.Tensor:
    """The aspect of each leaf slot in the laboratory's layout."""
    if width != sum(LEAF_CAPS):
        raise ValueError(
            f"leaf_terms has {width} slots: the default layout needs {sum(LEAF_CAPS)}, "
            "else pass leaf_aspects"
        )
    return torch.repeat_interleave(
        torch.arange(len(LEAF_CAPS), device=device), torch.tensor(LEAF_CAPS, device=device)
    )


def _real_slots(batch: TokenBatch, front: str) -> torch.Tensor:
    """(B, S) bool: the slots of one front that hold a token before the front's dropout."""
    size, device = batch.size, batch.sequence_vectors.device
    if front == "experimental_leaves":
        return batch.leaf_terms >= 0
    if front == "experimental_summary":
        return torch.ones(size, QUERIES, dtype=torch.bool, device=device)
    if front == "denied_terms":
        return batch.denial_terms >= 0
    if front == "neighbours":
        return batch.neighbour_present.bool()
    return torch.ones(size, 1, dtype=torch.bool, device=device)


def front_slots(
    batch: TokenBatch, fronts: tuple[str, ...]
) -> list[tuple[str, torch.Tensor, torch.Tensor]]:
    """Per active front, in :data:`FRONTS` order: (name, real (B, S) bool, special (B,) int64).

    ``real`` marks the slots that become tokens; ``special`` is -1 (none), the empty token's
    index (an active front without tokens) or the missing token's (the front dropped). The
    sequence front is never dropped; the summary always has its three tokens unless missing.
    """
    unknown = set(fronts) - set(FRONTS)
    if unknown:
        raise NotImplementedError(f"fronts this port does not build: {sorted(unknown)}")
    out = []
    for name in FRONTS:
        if name not in fronts:
            continue
        missing = batch.front_status[:, FRONT_CHANNEL[name]] == STATUS_MISSING
        real = _real_slots(batch, name)
        if name == "sequence":
            missing = torch.zeros_like(missing)
        real = real & ~missing[:, None]
        none = torch.full_like(missing, -1, dtype=torch.long)
        special = torch.where(
            missing, SPECIAL_MISSING, torch.where(real.any(1), none, SPECIAL_EMPTY)
        )
        out.append((name, real, special))
    return out


def _small(t: torch.Tensor) -> torch.Tensor:
    return nn.init.normal_(t, std=0.02)


class _Attention(nn.Module):
    """The parameters of ``nn.MultiheadAttention`` under its names, initialised as it does."""

    def __init__(self, d: int) -> None:
        super().__init__()
        self.in_proj_weight = nn.Parameter(torch.empty(3 * d, d))
        self.in_proj_bias = nn.Parameter(torch.zeros(3 * d))
        self.out_proj = nn.Linear(d, d)
        nn.init.xavier_uniform_(self.in_proj_weight)
        nn.init.zeros_(self.out_proj.bias)


class SetAttentionBlock(nn.Module):
    """A pre-norm self-attention block with no positions (``nn.TransformerEncoderLayer``'s names).

    ``forward(h, padding, need_weights, n_query)``: padding keys are masked; with ``n_query``
    only the first rows are updated and returned (they attend to every token). The weights,
    averaged over heads, come back only with ``need_weights``.
    """

    def __init__(self, d: int = 256, n_heads: int = 8, d_ff: int = 1024, dropout: float = 0.1):
        super().__init__()
        if d % n_heads:
            raise ValueError(f"d = {d} is not a multiple of n_heads = {n_heads}")
        self.d, self.n_heads, self.p = d, n_heads, dropout
        self.self_attn = _Attention(d)
        self.linear1 = nn.Linear(d, d_ff)
        self.dropout = nn.Dropout(dropout)
        self.linear2 = nn.Linear(d_ff, d)
        self.norm1 = nn.LayerNorm(d)
        self.norm2 = nn.LayerNorm(d)
        self.dropout1 = nn.Dropout(dropout)
        self.dropout2 = nn.Dropout(dropout)

    def forward(
        self,
        h: torch.Tensor,
        padding: torch.Tensor,
        need_weights: bool = False,
        n_query: int | None = None,
    ) -> tuple[torch.Tensor, torch.Tensor | None]:
        b, _, d = h.shape
        heads = self.n_heads

        def split(t: torch.Tensor) -> torch.Tensor:
            return t.reshape(b, t.shape[1], heads, d // heads).transpose(1, 2)

        weight, bias = self.self_attn.in_proj_weight, self.self_attn.in_proj_bias
        x = self.norm1(h)
        if n_query is None:
            q, k, v = F.linear(x, weight, bias).chunk(3, dim=-1)
        else:
            h = h[:, :n_query]
            q = F.linear(x[:, :n_query], weight[:d], bias[:d])
            k, v = F.linear(x, weight[d:], bias[d:]).chunk(2, dim=-1)
        q, k, v = split(q), split(k), split(v)
        keep = ~padding[:, None, None, :]
        p = self.p if self.training else 0.0
        attention = None
        if need_weights:
            s = (q @ k.transpose(-2, -1)) * (d // heads) ** -0.5
            w = s.masked_fill(~keep, float("-inf")).softmax(-1)
            o = F.dropout(w, p, self.training) @ v
            attention = w.mean(1)
        else:
            o = F.scaled_dot_product_attention(q, k, v, attn_mask=keep, dropout_p=p)
        o = o.transpose(1, 2).reshape(b, q.shape[2], d)
        h = h + self.dropout1(self.self_attn.out_proj(o))
        h = h + self.dropout2(self.linear2(self.dropout(F.gelu(self.linear1(self.norm2(h))))))
        return h, attention


@dataclass(frozen=True)
class FrontInputs:
    """What a front's tokens are built from: the batch, z and the frame's codes."""

    batch: TokenBatch
    z: torch.Tensor
    codes: torch.Tensor
    information: torch.Tensor


class TokenEncoder(nn.Module):
    """Builds the (B, T, d) tokens and their padding from a batch, z and the term codes."""

    def __init__(self, cfg: FusionConfig) -> None:
        super().__init__()
        self.cfg = cfg
        fronts, d, n_f = set(cfg.fronts), cfg.d, 2 * cfg.fourier_k
        self.channel_type = nn.Embedding(CHANNEL_SLOTS, d)
        self.special_tokens = nn.Embedding(2 * CHANNEL_SLOTS, d)  # 2c empty, 2c + 1 missing
        self.aspect = nn.Embedding(len(ASPECTS), d)
        self.aspect_query = nn.Embedding(QUERIES, d)
        self.query_state = nn.Embedding(QUERIES * QUERY_STATES, d)
        self.sequence = nn.Linear(cfg.d_z, d)
        if fronts & {"experimental_leaves", "denied_terms"}:
            self.term_code = nn.Linear(cfg.d_e, d)
        if fronts & {"experimental_summary", "neighbours"}:
            self.summary_code = nn.Linear(cfg.d_e, d)
            self.empty_summary = nn.Embedding(len(ASPECTS), d)
        if "experimental_leaves" in fronts:
            self.evidence_class = nn.Embedding(EVIDENCE_CLASSES, d)
            self.information_features = nn.Linear(n_f, d)
        if "experimental_summary" in fronts:
            self.binding_only_function = nn.Parameter(torch.empty(d))
        if "neighbours" in fronts:
            self.neighbour_vector = nn.Linear(cfg.d_in, d)
            self.similarity_features = nn.Linear(n_f, d)
            self.neighbour_rank = nn.Embedding(cfg.neighbours_per_aspect, d)
            self.near_identical = nn.Parameter(torch.empty(d))
        for module in self.modules():
            if isinstance(module, nn.Embedding):
                _small(module.weight)
        for name in ("binding_only_function", "near_identical"):
            if hasattr(self, name):
                _small(getattr(self, name).data)

    def _type(self, channel: Channel) -> torch.Tensor:
        return self.channel_type.weight[int(channel)]

    def _queries(self, batch: TokenBatch) -> torch.Tensor:
        a = torch.arange(QUERIES, device=batch.query_states.device)
        return (
            self.aspect_query.weight
            + self.query_state(a * QUERY_STATES + batch.query_states)
            + self._type(Channel.ASPECT_QUERIES)
        )

    def front_tokens(
        self, front: str, inputs: FrontInputs, r: torch.Tensor, s: torch.Tensor
    ) -> torch.Tensor:
        """The (len(r), d) tokens of one front's real slots (rows ``r``, slots ``s``)."""
        build = {
            "sequence": self._sequence,
            "experimental_leaves": self._experimental_leaves,
            "experimental_summary": self._experimental_summary,
            "denied_terms": self._denied_terms,
            "neighbours": self._neighbours,
        }[front]
        return build(inputs, r, s)

    def _sequence(self, inputs: FrontInputs, r: torch.Tensor, s: torch.Tensor) -> torch.Tensor:
        return self.sequence(inputs.z[r]) + self._type(Channel.SEQUENCE)

    def _experimental_leaves(
        self, inputs: FrontInputs, r: torch.Tensor, s: torch.Tensor
    ) -> torch.Tensor:
        batch = inputs.batch
        term = batch.leaf_terms[r, s]
        if batch.leaf_aspects is not None:
            aspect = batch.leaf_aspects[r, s]
        else:
            aspect = leaf_layout(batch.leaf_terms.shape[1], s.device)[s]
        f = fourier(
            torch.log1p(inputs.information[term].float()), INFORMATION_SCALE, self.cfg.fourier_k
        )
        return (
            self.term_code(inputs.codes[term])
            + self.evidence_class(batch.leaf_classes[r, s])
            + self.aspect(aspect)
            + self.information_features(f)
            + self._type(Channel.EXPERIMENTAL_LEAVES)
        )

    def _experimental_summary(
        self, inputs: FrontInputs, r: torch.Tensor, s: torch.Tensor
    ) -> torch.Tensor:
        batch, dtype = inputs.batch, self.channel_type.weight.dtype
        pooled_per_aspect, valid_per_aspect = zip(
            *(
                information_pool(
                    inputs.codes,
                    inputs.information,
                    batch.context_rows[a],
                    batch.context_terms[a],
                    batch.size,
                )
                for a in range(len(ASPECTS))
            ),
            strict=True,
        )
        pooled = torch.stack(pooled_per_aspect, 1)[r, s]
        valid = torch.stack(valid_per_aspect, 1)[r, s]
        binding_only = (s == FUNCTION_ASPECT) & batch.binding_only_function.bool()[r]
        empty = torch.where(
            binding_only[:, None], self.binding_only_function, self.empty_summary(s)
        )
        content = torch.where(valid[:, None], self.summary_code(pooled).to(dtype), empty.to(dtype))
        return content + self.aspect(s) + self._type(Channel.EXPERIMENTAL_SUMMARY)

    def _denied_terms(self, inputs: FrontInputs, r: torch.Tensor, s: torch.Tensor) -> torch.Tensor:
        term = inputs.batch.denial_terms[r, s]
        return self.term_code(inputs.codes[term]) + self._type(Channel.DENIED_TERMS)

    def _neighbours(self, inputs: FrontInputs, r: torch.Tensor, s: torch.Tensor) -> torch.Tensor:
        batch, dtype = inputs.batch, self.channel_type.weight.dtype
        width = batch.neighbour_present.shape[1]
        depth = self.cfg.neighbours_per_aspect
        if width % len(ASPECTS) or width // len(ASPECTS) > depth:
            raise ValueError(f"the neighbours have {width} slots: expected 3 x <= {depth}")
        a = s // (width // len(ASPECTS))
        ok = batch.neighbour_summary_valid[r, s].bool()
        summary = self.summary_code(batch.neighbour_summaries[r, s].to(dtype)).to(dtype)
        content = torch.where(ok[:, None], summary, self.empty_summary(a))
        f = fourier(batch.neighbour_similarity[r, s], SIMILARITY_SCALE, self.cfg.fourier_k)
        near = batch.neighbour_near_identical[r, s].to(dtype)[:, None] * self.near_identical
        return (
            content
            + self.neighbour_vector(batch.neighbour_vectors[r, s].to(dtype))
            + self.similarity_features(f)
            + self.neighbour_rank(batch.neighbour_ranks[r, s])
            + near
            + self.aspect(a)
            + self._type(Channel.NEIGHBOURS)
        )

    def _pieces(self, inputs: FrontInputs) -> list[tuple]:
        """(slots mask, rows, slots, tokens, channel) per piece, the queries first."""
        batch, d, device = inputs.batch, self.cfg.d, inputs.z.device
        dtype = self.channel_type.weight.dtype
        every = torch.ones(batch.size, QUERIES, dtype=torch.bool, device=device)
        r, s = every.nonzero(as_tuple=True)
        queries = self._queries(batch).reshape(-1, d)
        pieces = [(every, r, s, queries, Channel.ASPECT_QUERIES)]
        for name, real, special in front_slots(batch, self.cfg.fronts):
            channel = FRONT_CHANNEL[name]
            r, s = real.nonzero(as_tuple=True)
            if len(r):
                tokens = self.front_tokens(name, inputs, r, s)
            else:
                tokens = torch.zeros(0, d, dtype=dtype, device=device)
            pieces.append((real, r, s, tokens, channel))
            has = special >= 0
            r = has.nonzero(as_tuple=True)[0]
            tokens = self.special_tokens(2 * int(channel) + special[r]) + self._type(channel)
            pieces.append((has[:, None], r, torch.zeros_like(r), tokens, channel))
        return pieces

    def assemble(
        self, batch: TokenBatch, z: torch.Tensor, codes: torch.Tensor, information: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor, torch.Tensor]:
        """(tokens (B, T, d), padding (B, T), query positions (B, 3), channels (B, T))."""
        size, d, device = batch.size, self.cfg.d, z.device
        dtype = self.channel_type.weight.dtype
        pieces = self._pieces(FrontInputs(batch, z, codes, information))
        # pack: the k-th token of an example goes to position k
        slots = torch.cat([m for m, *_ in pieces], dim=1)
        n = slots.sum(1)
        position = slots.long().cumsum(1) - 1
        n_max = int(n.max()) if size else 0
        t = max(bucket_length(n_max, self.cfg.buckets), n_max)
        row_parts: list[torch.Tensor] = []
        col_parts: list[torch.Tensor] = []
        channels: list[torch.Tensor] = []
        offset = 0
        for m, r, s, _, channel in pieces:
            row_parts.append(r)
            col_parts.append(position[r, offset + s])
            channels.append(torch.full_like(r, int(channel)))
            offset += m.shape[1]
        rows, cols = torch.cat(row_parts), torch.cat(col_parts)
        flat = torch.cat([tokens.to(dtype) for *_, tokens, _ in pieces])
        tokens = torch.zeros(size, t, d, dtype=dtype, device=device).index_put((rows, cols), flat)
        channel = torch.full((size, t), -1, dtype=torch.long, device=device)
        channel = channel.index_put((rows, cols), torch.cat(channels))
        padding = torch.arange(t, device=device)[None, :] >= n[:, None]
        query_positions = torch.arange(QUERIES, device=device).expand(size, QUERIES)
        return tokens, padding, query_positions, channel


class FusionModel(nn.Module):
    """The trunk: the dense sequence head, the token encoder, the blocks and the latent head."""

    #: Buffers the constructor registers, typed for the static checker.
    term_codes: torch.Tensor
    term_information: torch.Tensor

    def __init__(self, cfg: FusionConfig, codes: torch.Tensor, information: torch.Tensor) -> None:
        """``codes`` (n_terms, d_e) float32, zero where a term has none; ``information`` (n_terms,)."""
        super().__init__()
        if codes.ndim != 2 or codes.shape[1] != cfg.d_e or information.shape != codes.shape[:1]:
            raise ValueError(
                f"term codes {tuple(codes.shape)} and information {tuple(information.shape)} "
                f"do not fit d_e = {cfg.d_e}"
            )
        if "sequence" not in cfg.fronts:
            raise ValueError("the sequence front is never dropped")
        unknown = set(cfg.fronts) - set(FRONTS)
        if unknown:
            raise NotImplementedError(f"fronts this port does not build: {sorted(unknown)}")
        self.cfg = cfg
        self.sequence_head = DenseHead(cfg.d_in, cfg.d_z, cfg.d_head_hidden, layers=2)
        self.register_buffer("term_codes", codes, persistent=False)
        self.register_buffer("term_information", information, persistent=False)
        self.tokens = TokenEncoder(cfg)
        self.blocks = nn.ModuleList(
            SetAttentionBlock(cfg.d, cfg.n_heads, cfg.d_ff, cfg.dropout)
            for _ in range(cfg.n_blocks)
        )
        self.output_norm = nn.LayerNorm(cfg.d)
        self.output = nn.Linear(cfg.d, cfg.d_e)

    def forward(self, batch: TokenBatch, need_weights: bool = False) -> FusionOutput:
        z = self.sequence_head(batch.sequence_vectors.float())
        tokens, padding, _, channel = self.tokens.assemble(
            batch, z, self.term_codes, self.term_information
        )
        hq, attention = self._fuse(tokens, padding, need_weights)
        h = self.output_norm(hq)
        out = FusionOutput(
            z=z, attention=attention, token_channel=channel if need_weights else None
        )
        out.y_hat = self.output(h)
        return out

    def _blocks(
        self, h: torch.Tensor, padding: torch.Tensor, need_weights: bool
    ) -> tuple[torch.Tensor, torch.Tensor | None]:
        w, last = None, len(self.blocks) - 1
        for i, block in enumerate(self.blocks):
            h, w = block(
                h,
                padding,
                need_weights=need_weights and i == last,
                n_query=QUERIES if i == last else None,
            )
        return h[:, :QUERIES], w

    def _fuse(
        self, tokens: torch.Tensor, padding: torch.Tensor, need_weights: bool
    ) -> tuple[torch.Tensor, torch.Tensor | None]:
        """(B, 3, d) query outputs, one pass per bucket group at its own edge, in batch order."""
        if not self.cfg.bucketed or not len(tokens):
            return self._blocks(tokens, padding, need_weights)
        t = tokens.shape[1]
        n = (~padding).sum(1)
        edges = torch.tensor(self.cfg.buckets, device=n.device)
        group = torch.bucketize(n, edges)
        order, outputs, weights = [], [], []
        for g in group.unique().tolist():
            idx = (group == g).nonzero(as_tuple=True)[0]
            e = t if g >= len(edges) else min(int(edges[g]), t)
            h, w = self._blocks(tokens[idx, :e], padding[idx, :e], need_weights)
            order.append(idx)
            outputs.append(h)
            if need_weights:
                if w is None:
                    raise RuntimeError("the last block returned no attention weights")
                weights.append(F.pad(w, (0, t - e)))
        inverse = torch.argsort(torch.cat(order))
        return torch.cat(outputs)[inverse], (torch.cat(weights)[inverse] if need_weights else None)

    def targets(self, batch: TokenBatch) -> tuple[torch.Tensor, torch.Tensor]:
        """(y (B, 3, d_e), valid (B, 3)): the information pooling of the targets' codes."""
        if not batch.target_rows:
            raise ValueError("the batch has no targets (an inference batch)")
        ys, vs = zip(
            *(
                information_pool(
                    self.term_codes,
                    self.term_information,
                    batch.target_rows[a],
                    batch.target_terms[a],
                    batch.size,
                )
                for a in range(len(ASPECTS))
            ),
            strict=True,
        )
        return torch.stack(ys, 1), torch.stack(vs, 1)

    def n_params(self) -> int:
        return sum(p.numel() for p in self.parameters())


__all__ = [
    "ASPECTS",
    "CHANNEL_SLOTS",
    "EVIDENCE_CLASSES",
    "FRONT_CHANNEL",
    "FUNCTION_ASPECT",
    "LIMITED_KNOWLEDGE",
    "NO_KNOWLEDGE",
    "PARTIAL_KNOWLEDGE",
    "QUERIES",
    "STATUS_MISSING",
    "UNBUILT_CHANNELS",
    "Channel",
    "FrontInputs",
    "FusionModel",
    "FusionOutput",
    "SetAttentionBlock",
    "TokenBatch",
    "TokenEncoder",
    "bucket_length",
    "fourier",
    "front_slots",
    "leaf_layout",
]
