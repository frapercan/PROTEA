"""The residues inside each segment: their summary, their hidden spans, their loss and reading.

The variants of ``protea.core.own_encoder.variants`` with ``residues`` add to each
segment's token (theme, length, order) a summary of that segment's own residues, and
hide residue spans so that every protein trains. This module holds what they add:

- **The codes.** A residue letter's code: 1 to 20 for the standard residues
  (``RESIDUE_ALPHABET``, either case), 21 for any other letter, 0 for no residue.
- **The items.** A protein's tokens as the laboratory's arm draws them (a random run of
  64 segments, about 30 % of the tokens hidden when it has two or more), with each
  token's residues and which of them the context side sees: none of a hidden segment's,
  and, in a segment with a hidden span, all but one contiguous span. A one-segment
  protein's segment always gets a span, so it trains.
- **The layout.** A micro-batch's residues lie end to end, each segment's followed by
  ``RESIDUE_GAP`` empty positions, in the order of the padded tokens (row by row): one long
  row the convolutions read once, where no segment reaches another's residues, and each
  token slot owns a contiguous run of it (none for a padding slot), which the pooling
  reduces run by run.
- **The summary.** A residue embedding, three dilated convolutions (kernel 5,
  dilations 1, 2 and 4, each added to its input, computed as one product per tap over
  the residues read as rows), every position the side does not see zeroed before and
  after each one, then the mean and the maximum over the segment's seen residues,
  layer-normed and projected to the width.
- **The loss.** The squared error between the predicted and the layer-normed target
  representation of every hidden segment and every segment with a hidden span (the
  target side reads every residue of every segment); with the spread terms, a variance
  hinge and a covariance penalty on the context side's protein vectors (each protein's
  mean over its visible segments) over the whole step, so the update takes one
  backward pass per step.
- **The reading.** A protein's vector is the target encoder's mean over all of its
  segments, read in consecutive runs of at most 64.
- **The vectors' statistics**, label-free: their spread, their participation ratio
  (the effective number of dimensions they use), their mean unit vector's norm (1 for
  vectors that all point one way) and the share of them that repeat another.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F

from protea.core.own_encoder.model import (
    HIDDEN_SHARE,
    MAX_SEGMENTS,
    WIDTH,
    Batch,
    Item,
    Model,
    SegmentEncoder,
    SegmentPredictor,
    Segments,
    collate_arrays,
    length_bucket,
    micro_batches,
)
from protea.core.own_encoder.variants import (
    RESIDUE_ALPHABET,
    RESIDUE_DILATIONS,
    RESIDUE_GAP,
    RESIDUE_KERNEL,
    RESIDUE_KINDS,
    RESIDUE_WIDTH,
    Variant,
)

__all__ = [
    "RESIDUE_CODES",
    "TOKEN_KEYS",
    "DilatedConvolution",
    "ResidueSegmentEncoder",
    "ResidueSummary",
    "build_variant",
    "collate_residue_arrays",
    "draw_with_residues",
    "encode_with_residues",
    "encoder_for",
    "residue_codes",
    "residue_item",
    "residue_loss",
    "runs_of",
    "spread_terms",
    "update_with_residues",
    "vector_statistics",
]

#: Every byte's residue code: 1 to 20 for the standard residues, 21 for any other.
RESIDUE_CODES = np.full(256, RESIDUE_KINDS - 1, dtype=np.uint8)
for _code, _letter in enumerate(RESIDUE_ALPHABET, start=1):
    RESIDUE_CODES[ord(_letter)] = RESIDUE_CODES[ord(_letter.lower())] = _code
#: The keys of an item that hold one value per token; the others hold one per residue.
TOKEN_KEYS = ("theme", "length", "order", "hidden", "spanned")
#: A reading batch's residues at most (or one protein's run, when longer).
READING_RESIDUES = 1 << 21


def residue_codes(sequence: str | bytes) -> np.ndarray:
    """A sequence's residue codes, one byte per residue."""
    raw = sequence.encode("ascii") if isinstance(sequence, str) else sequence
    return RESIDUE_CODES[np.frombuffer(raw, dtype=np.uint8)]


def _ranges(starts: np.ndarray, lengths: np.ndarray) -> np.ndarray:
    """``starts[i] .. starts[i] + lengths[i]`` for every i, concatenated."""
    if not len(lengths):
        return np.zeros(0, dtype=np.int64)
    first = np.zeros(len(lengths), dtype=np.int64)
    np.cumsum(lengths[:-1], out=first[1:])
    return np.repeat(starts - first, lengths) + np.arange(int(lengths.sum()), dtype=np.int64)


# Items, draws and layout --------------------------------------------------------


def residue_item(
    segments: Segments,
    residues: np.ndarray,
    rng: np.random.Generator,
    variant: Variant,
    hide: bool = True,
) -> Item:
    """One protein's tokens, their residues and, when ``hide``, what the context side sees.

    The run of 64 and the hidden tokens are drawn as the laboratory's arm draws them;
    then each visible segment's span, in token order: a share drawn uniformly in the
    variant's ``span_share``, at least one residue, at a uniform offset. Unhidden, the
    protein's first 64 segments with every residue seen.
    """
    start, end, theme = segments
    n = len(theme)
    if n > MAX_SEGMENTS:
        first = int(rng.integers(0, n - MAX_SEGMENTS + 1)) if hide else 0
        start, end = start[first : first + MAX_SEGMENTS], end[first : first + MAX_SEGMENTS]
        theme, n = theme[first : first + MAX_SEGMENTS], MAX_SEGMENTS
    lengths = np.asarray(end, dtype=np.int64) - np.asarray(start, dtype=np.int64)
    codes = residues[_ranges(np.asarray(start, dtype=np.int64), lengths)]
    hidden = np.zeros(n, dtype=bool)
    spanned = np.zeros(n, dtype=bool)
    seen = np.ones(len(codes), dtype=bool)
    if hide:
        if n >= 2:
            count = max(1, int(round(HIDDEN_SHARE * n)))
            hidden[rng.choice(n, size=count, replace=False)] = True
        offsets = np.zeros(n + 1, dtype=np.int64)
        np.cumsum(lengths, out=offsets[1:])
        low, high = variant.span_share
        for token in range(n):
            here, size = int(offsets[token]), int(lengths[token])
            if hidden[token]:
                seen[here : here + size] = False
            elif size and (n == 1 or rng.random() < variant.span_probability):
                span = min(size, max(1, int(round(rng.uniform(low, high) * size))))
                at = here + int(rng.integers(0, size - span + 1))
                seen[at : at + span] = False
                spanned[token] = True
    return {
        "theme": np.asarray(theme, dtype=np.int64),
        "length": length_bucket(lengths),
        "order": np.arange(n),
        "hidden": hidden,
        "spanned": spanned,
        "residues": codes,
        "residue_lengths": lengths,
        "residue_seen": seen,
    }


def draw_with_residues(
    corpus: Any,
    pool: np.ndarray,
    rng: np.random.Generator,
    budget: int,
    variant: Variant,
) -> list[list[Item]]:
    """A batch: proteins drawn uniformly from ``pool`` until ``budget`` tokens, as micro-batches."""
    items: list[Item] = []
    tokens = 0
    while tokens < budget:
        protein = int(pool[rng.integers(0, len(pool))])
        item = residue_item(corpus.segments(protein), corpus.residues_of(protein), rng, variant)
        items.append(item)
        tokens += len(item["order"])
    return micro_batches(items, budget)


def collate_residue_arrays(items: Sequence[Item]) -> dict[str, np.ndarray]:
    """Items as host arrays: the tokens padded as the laboratory's arm pads them, the residues laid end to end.

    ``residues`` holds every token's residue codes followed by ``RESIDUE_GAP`` empty
    positions (code 0), row by row and token by token; ``residue_runs`` how many positions
    each token slot of the padded tokens owns (its residues and the gap after them, 0 for
    a padding slot) and ``residue_seen`` whether the context side sees a position.
    """
    out = collate_arrays([{key: item[key] for key in TOKEN_KEYS} for item in items])
    width = out["padding"].shape[1]
    lengths = np.concatenate([item["residue_lengths"] for item in items]).astype(np.int64)
    slots = np.concatenate(
        [row * width + np.arange(len(item["order"])) for row, item in enumerate(items)]
    ).astype(np.int64)
    first = np.zeros(len(lengths), dtype=np.int64)
    np.cumsum(lengths[:-1] + RESIDUE_GAP, out=first[1:])
    total = int(lengths.sum()) + RESIDUE_GAP * len(lengths)
    at = _ranges(first, lengths)
    residues = np.zeros(total, dtype=np.uint8)
    residues[at] = np.concatenate([item["residues"] for item in items])
    seen = np.zeros(total, dtype=bool)
    seen[at] = np.concatenate([item["residue_seen"] for item in items])
    runs = np.zeros(out["padding"].size, dtype=np.int64)
    runs[slots] = lengths + RESIDUE_GAP
    out.update(residues=residues, residue_runs=runs, residue_seen=seen)
    return out


def collate_residues(items: Sequence[Item], device: str | torch.device) -> Batch:
    arrays = collate_residue_arrays(items)
    return {key: torch.as_tensor(array, device=device) for key, array in arrays.items()}


# The model ----------------------------------------------------------------------


class DilatedConvolution(nn.Module):
    """A dilated convolution along the residues, read as rows (residues by channels).

    Each of the kernel's taps is a product with the rows ``dilation`` apart, summed, so
    the residues stay one row each in the autocast precision (no layout or precision
    copies around a 1-D convolution's kernel); the reach is ``dilation * (kernel - 1) / 2``
    rows on each side, with zero rows past the ends. Initialised as ``nn.Conv1d`` is.
    """

    def __init__(self, width: int, kernel: int, dilation: int) -> None:
        super().__init__()
        self.kernel, self.dilation = kernel, dilation
        bound = 1 / math.sqrt(width * kernel)
        self.weight = nn.Parameter(torch.empty(kernel, width, width).uniform_(-bound, bound))
        self.bias = nn.Parameter(torch.empty(width).uniform_(-bound, bound))

    def forward(self, rows: torch.Tensor) -> torch.Tensor:
        reach = self.dilation * (self.kernel - 1) // 2
        padded = F.pad(rows, (0, 0, reach, reach))
        out = F.linear(padded[: rows.shape[0]], self.weight[0], self.bias)
        for tap in range(1, self.kernel):
            at = tap * self.dilation
            out = out + F.linear(padded[at : at + rows.shape[0]], self.weight[tap])
        return out


class ResidueSummary(nn.Module):
    """A segment's residues to one vector of the width, never reading another segment's."""

    def __init__(self) -> None:
        super().__init__()
        self.embedding = nn.Embedding(RESIDUE_KINDS, RESIDUE_WIDTH)
        self.convolutions = nn.ModuleList(
            DilatedConvolution(RESIDUE_WIDTH, RESIDUE_KERNEL, dilation)
            for dilation in RESIDUE_DILATIONS
        )
        self.norm = nn.LayerNorm(2 * RESIDUE_WIDTH)
        self.out = nn.Linear(2 * RESIDUE_WIDTH, WIDTH)

    def forward(self, codes: torch.Tensor, runs: torch.Tensor, seen: torch.Tensor) -> torch.Tensor:
        """One summary per token slot (``runs``: the positions each owns, in order).

        The residues run in the autocast precision on a card (full precision elsewhere);
        the pooling reduces each slot's run in full precision (``torch.segment_reduce``:
        no atomic operations, so the same sums every time), and a slot with no residue
        seen pools zeros.
        """
        kind = codes.device.type
        dtype = torch.get_autocast_dtype(kind) if torch.is_autocast_enabled(kind) else None
        keep = seen.unsqueeze(1).to(dtype or torch.float32)
        rows = self.embedding(codes.long()).to(keep.dtype) * keep
        for convolution in self.convolutions:
            rows = (rows + F.gelu(convolution(rows))) * keep
        values = rows.float()
        total = torch.segment_reduce(values, "sum", lengths=runs, unsafe=True)
        count = torch.segment_reduce(seen.to(values.dtype), "sum", lengths=runs, unsafe=True)
        mean = total / count.clamp(min=1).unsqueeze(1)
        hidden_out = values.masked_fill(~seen.unsqueeze(1), float("-inf"))
        peak = torch.segment_reduce(hidden_out, "max", lengths=runs, unsafe=True)
        peak = torch.where(count.unsqueeze(1) > 0, peak, torch.zeros_like(peak))
        return self.out(self.norm(torch.cat([mean, peak], dim=1)))


class ResidueSegmentEncoder(SegmentEncoder):
    """The laboratory's encoder with each segment's residue summary added to its token."""

    def __init__(self) -> None:
        super().__init__()
        self.residues = ResidueSummary()

    def forward(  # type: ignore[override]
        self, batch: Batch, hidden: torch.Tensor | None = None, seen: torch.Tensor | None = None
    ) -> torch.Tensor:
        """The tokens' representations; ``seen`` the residues read (all of them when None)."""
        keys_out = batch["padding"] if hidden is None else (batch["padding"] | hidden)
        tokens = self.theme(batch["theme"]) + self.length(batch["length"])
        tokens = tokens + self.order(batch["order"])
        if seen is None:
            seen = batch["residues"] > 0
        rows, width = batch["padding"].shape
        summary = self.residues(batch["residues"], batch["residue_runs"], seen)
        tokens = tokens + summary.view(rows, width, WIDTH)
        return self.norm(self.body(tokens, src_key_padding_mask=keys_out))


def encoder_for(variant: Variant) -> SegmentEncoder:
    """A fresh encoder of the variant's shape."""
    if variant.summary is not None:
        from protea.core.own_encoder.summary import SummarizingSegmentEncoder

        return SummarizingSegmentEncoder(variant.summary.queries)
    return ResidueSegmentEncoder() if variant.residues else SegmentEncoder()


def build_variant(seed: int, variant: Variant) -> Model:
    """The three modules of a residue variant from one seed; the target a frozen copy."""
    if variant.summary is not None:
        from protea.core.own_encoder.summary import build_summary_variant

        return build_summary_variant(seed, variant)
    torch.manual_seed(seed)
    encoder, predictor = ResidueSegmentEncoder(), SegmentPredictor()
    target = ResidueSegmentEncoder()
    target.load_state_dict(encoder.state_dict())
    for parameter in target.parameters():
        parameter.requires_grad_(False)
    return Model(encoder, predictor, target)


# The loss and the update ----------------------------------------------------------


def residue_loss(
    model: Model, batch: Batch, spread: list[float] | None = None
) -> tuple[torch.Tensor, torch.Tensor]:
    """The prediction loss over the predicted tokens, and the context side's protein vectors.

    The predicted tokens are the hidden segments (the predictor reads the mask vector
    there) and the segments with a hidden span (it reads the context's output, built
    from the visible residues); both are scored against the target encoder's
    representation of the whole segment, which reads every residue. A protein's vector
    is the context side's mean over its visible segments. Half precision on a card.
    """
    padding = batch["padding"]
    hidden = batch["hidden"] & ~padding
    predicted = (batch["hidden"] | batch["spanned"]) & ~padding
    device = padding.device.type
    with torch.autocast(device, dtype=torch.bfloat16, enabled=device == "cuda"):
        context = model.encoder(batch, hidden, batch["residue_seen"])
        with torch.no_grad():
            target = F.layer_norm(model.target(batch).float(), (WIDTH,))
        guess = model.predictor(context, hidden, batch["order"], padding).float()
    if spread is not None:
        spread.append(float(target[predicted].std(0).mean()))
    error = ((guess - target) ** 2).mean(-1)
    visible = (~padding & ~hidden).unsqueeze(-1).float()
    vectors = (context.float() * visible).sum(1) / visible.sum(1).clamp(min=1)
    return error[predicted].mean(), vectors


def spread_terms(vectors: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
    """The variance hinge and the covariance penalty of a step's protein vectors.

    The hinge is the mean over dimensions of how far each one's standard deviation
    falls below 1; the penalty the sum of the squared covariances between two different
    dimensions over the width.
    """
    count = vectors.shape[0]
    centred = vectors - vectors.mean(0)
    deviation = torch.sqrt(centred.var(0, unbiased=count > 1) + 1e-4)
    variance = F.relu(1 - deviation).mean()
    covariance = centred.T @ centred / max(count - 1, 1)
    off = covariance - torch.diag(torch.diagonal(covariance))
    return variance, (off**2).sum() / vectors.shape[1]


def update_with_residues(
    model: Model,
    optimizer: torch.optim.Optimizer,
    drawn: Any,
    rate_and_momentum: tuple[float, float],
    device: str,
    variant: Variant,
) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Train on one drawn step and move the target; the step's loss and spread terms, on the device.

    Each micro-batch's prediction loss is weighted by its share of the step's predicted
    tokens; the spread terms are taken over every protein of the step and, when the
    variant weighs them, added to the objective, so the step has one backward pass. The
    gradient is clipped, AdamW steps, and the target encoder moves by its momentum.
    """
    from protea.core.own_encoder.steps import CLIP, on_card

    rate, momentum = rate_and_momentum
    for group in optimizer.param_groups:
        group["lr"] = rate
    optimizer.zero_grad(set_to_none=True)
    total = max(sum(drawn.hidden), 1)
    objective = torch.zeros((), dtype=torch.float32, device=device)
    loss = torch.zeros((), dtype=torch.float64, device=device)
    vectors = []
    for arrays, count in zip(drawn.batches, drawn.hidden, strict=True):
        value, protein_vectors = residue_loss(model, on_card(arrays, device))
        vectors.append(protein_vectors)
        if count:
            objective = objective + value * (count / total)
            loss += (value * (count / total)).detach().double()
    stacked = torch.cat(vectors)
    if variant.spread_terms:
        variance, covariance = spread_terms(stacked)
        objective = objective + variant.variance_weight * variance
        objective = objective + variant.covariance_weight * covariance
    else:
        with torch.no_grad():
            variance, covariance = spread_terms(stacked.detach())
    objective.backward()
    torch.nn.utils.clip_grad_norm_(model.trained_parameters(), CLIP)
    optimizer.step()
    target: list[torch.Tensor] = list(model.target.parameters())
    context: list[torch.Tensor] = list(model.encoder.parameters())
    with torch.no_grad():
        torch._foreach_mul_(target, momentum)
        torch._foreach_add_(target, context, alpha=1 - momentum)
    return loss, {"variance_term": variance.detach(), "covariance_term": covariance.detach()}


# Reading ------------------------------------------------------------------------


def runs_of(count: int) -> list[slice]:
    """A protein's segments in consecutive runs of at most ``MAX_SEGMENTS``."""
    return [slice(k, min(k + MAX_SEGMENTS, count)) for k in range(0, count, MAX_SEGMENTS)]


def _reading_batches(pieces: list[tuple[int, Item]], budget: int) -> list[list[tuple[int, Item]]]:
    """Consecutive pieces within ``budget`` tokens (rows times the widest) and ``READING_RESIDUES``."""
    batches: list[list[tuple[int, Item]]] = []
    current: list[tuple[int, Item]] = []
    widest = residues = 0
    for piece in pieces:
        size, length = len(piece[1]["order"]), int(piece[1]["residues"].shape[0])
        wider = max(widest, size)
        if current and (
            (len(current) + 1) * wider > budget or residues + length > READING_RESIDUES
        ):
            batches.append(current)
            current, wider, residues = [], size, 0
        current.append(piece)
        widest, residues = wider, residues + length
    if current:
        batches.append(current)
    return batches


def encode_with_residues(
    encoder: SegmentEncoder,
    corpus: Any,
    device: str,
    budget: int,
    variant: Variant,
    proteins: np.ndarray | None = None,
) -> np.ndarray:
    """The proteins' vectors (every protein when None), float32, in their order.

    A vector is the target encoder's mean output over the protein's segments: all of
    them in runs of 64 when the variant reads every segment, else its first 64. A
    protein without a segment has nothing to average: its row is not a number. The
    encoder's mode is restored afterwards.
    """
    rows = np.arange(len(corpus)) if proteins is None else np.asarray(proteins)
    counts = corpus.counts()
    vectors = np.full((len(rows), WIDTH), np.nan, dtype=np.float32)
    rng = np.random.default_rng(0)  # never read: nothing is hidden
    pieces: list[tuple[int, Item]] = []
    for place, protein in enumerate(rows):
        start, end, theme = corpus.segments(int(protein))
        runs = runs_of(len(theme)) if variant.all_segments else [slice(0, MAX_SEGMENTS)]
        residues = corpus.residues_of(int(protein))
        for run in runs if len(theme) else []:
            segments = (start[run], end[run], theme[run])
            pieces.append((place, residue_item(segments, residues, rng, variant, hide=False)))
    sums = np.zeros((len(rows), WIDTH), dtype=np.float64)
    seen = np.zeros(len(rows), dtype=np.int64)
    training = encoder.training
    encoder = encoder.to(device).eval()
    with torch.no_grad():
        for group in _reading_batches(pieces, budget):
            batch = collate_residues([item for _, item in group], device)
            with torch.autocast(device, dtype=torch.bfloat16, enabled=device == "cuda"):
                out = encoder(batch).float()
            keep = (~batch["padding"]).unsqueeze(-1).float()
            totals = (out * keep).sum(1).cpu().numpy()
            places = np.array([place for place, _ in group])
            np.add.at(sums, places, totals)
            np.add.at(seen, places, (~batch["padding"]).sum(1).cpu().numpy())
    encoder.train(training)
    present = (seen > 0) & (counts[rows] > 0)
    vectors[present] = (sums[present] / seen[present, None]).astype(np.float32)
    return vectors


def vector_statistics(vectors: np.ndarray) -> dict[str, Any]:
    """Label-free statistics of a set of protein vectors (rows that are not numbers left out).

    ``vector_spread``: the mean over dimensions of the vectors' standard deviation;
    ``participation_ratio``: the squared sum of their covariance's eigenvalues over the
    sum of their squares (the effective number of dimensions, 1 to the width);
    ``mean_unit_vector_norm``: the norm of the mean of the vectors scaled to unit length
    (0 for directions spread evenly, 1 when all point one way); ``duplicate_share``:
    the share of vectors equal, in half precision (the bank's dtype), to another one, and
    ``largest_duplicate_group`` the most vectors sharing one value.
    """
    finite = vectors[np.isfinite(vectors).all(axis=1)].astype(np.float64)
    if len(finite) < 2:
        return {"vectors": int(len(finite))}
    centred = finite - finite.mean(0)
    eigen = np.clip(np.linalg.eigvalsh(centred.T @ centred / (len(finite) - 1)), 0, None)
    norms = np.linalg.norm(finite, axis=1, keepdims=True)
    unit = finite / np.where(norms > 0, norms, 1)
    half = np.ascontiguousarray(finite.astype(np.float16))
    keys = half.view(np.dtype((np.void, half.dtype.itemsize * half.shape[1]))).ravel()
    _, inverse, counts = np.unique(keys, return_inverse=True, return_counts=True)
    return {
        "vectors": int(len(finite)),
        "vector_spread": float(finite.std(0).mean()),
        "participation_ratio": float(eigen.sum() ** 2 / max((eigen**2).sum(), 1e-30)),
        "mean_unit_vector_norm": float(np.linalg.norm(unit.mean(0))),
        "duplicate_share": float((counts[inverse] > 1).mean()),
        "largest_duplicate_group": int(counts.max()),
    }
