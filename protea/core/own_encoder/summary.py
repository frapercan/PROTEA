"""The learned summary of a protein's segments and its losses: the summary variants.

A variant with ``summary`` (``protea.core.own_encoder.variants``) reads a protein through a
learned summary instead of the mean of its segment outputs:

- **The summary.** ``queries`` learned queries attend over the segment outputs (8 heads,
  keys and values projected), each query's output joined to the others and projected to
  the width. The queries start small (normal, scale 0.02), the value projection as the
  identity and the output projection as the mean of the queries, so the summary starts as
  the mean of the segment outputs. It is a part of the encoder: the target encoder's is the
  moving average of the context side's, and the weights file holds it.
- **The protein-level loss.** The context side's summary of the masked view (its visible
  segments, each built from its visible residues) goes through a two-layer perceptron and
  predicts the target encoder's summary of the whole protein, layer-normed; the squared
  error is averaged over the step's proteins. The segment-level loss stays, weighted by
  ``segment_weight``, and the variance hinge and the covariance penalty act on the context
  side's summaries over the whole step.
- **The pairs** (a variant with ``pairs``): each step draws ``per_step`` homologous pairs
  evenly over the identity bands (``protea.core.own_encoder.homologous_pairs``), both sides
  masked as the training's proteins are; the context side's summaries, scaled to unit
  length, give InfoNCE with the step's other pairs as negatives, both ways.
- **The hard negatives** (a variant with ``hard_negatives``): after its pairs, the step draws
  the mined negatives of each pair of the eligible bands
  (``protea.core.own_encoder.hard_negatives``), masked alike; every one joins the denominator
  of every row, both ways, beside the other pairs (as dense passage retrieval and supervised
  SimCSE add theirs), so the softmax itself weighs each negative by how close it sits. Each
  was mined against both sides of the pair it is drawn for; to the step's other pairs it is
  one more negative of the batch, unchecked, as the other pairs are. The step also logs how
  many it drew and the mean gap, in cosine, between a pair and its own negatives.
- **The reading.** A bank vector is the target encoder's summary over all of a protein's
  segments, read in runs of at most 64 whose outputs are joined before the summary.
- **The start.** A summary variant starts from a trained encoder of a variant it declares
  (``starts_from``): its encoder, predictor and target are loaded, and the summary, the
  summary predictor and the target's summary start fresh. A start from a summary variant
  of the same shape loads those as well, so nothing starts fresh.
"""

from __future__ import annotations

import math
from collections import Counter
from typing import Any, cast

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F

from protea.core.own_encoder import residues
from protea.core.own_encoder.corpus import CorpusRefused
from protea.core.own_encoder.model import (
    HEADS,
    WIDTH,
    Batch,
    Item,
    Model,
    SegmentPredictor,
    micro_batches,
)
from protea.core.own_encoder.variants import HomologousPairs, Variant

__all__ = [
    "AttentionPooling",
    "SummarizingSegmentEncoder",
    "SummaryPredictor",
    "build_summary_variant",
    "contrast_with_hard_negatives",
    "draw_pairs",
    "encode_summaries",
    "held_out_summary_loss",
    "load_started_from",
    "pair_loss",
    "summary_losses",
    "update_with_summary",
]

#: The scale of the learned queries at the start: the attention starts nearly even.
QUERY_SCALE = 0.02
#: What each module of a summary variant has that the variant it starts from does not.
NEW_PARTS = {"encoder": "pooling.", "predictor": "summary.", "target": "pooling."}


class AttentionPooling(nn.Module):
    """Learned queries attending over a protein's segment outputs, joined and projected."""

    def __init__(self, queries: int) -> None:
        super().__init__()
        self.queries = nn.Parameter(torch.randn(queries, WIDTH) * QUERY_SCALE)
        self.key = nn.Linear(WIDTH, WIDTH)
        self.value = nn.Linear(WIDTH, WIDTH)
        self.out = nn.Linear(queries * WIDTH, WIDTH)
        with torch.no_grad():
            self.value.weight.copy_(torch.eye(WIDTH))
            self.value.bias.zero_()
            self.out.weight.copy_(torch.eye(WIDTH).repeat(1, queries) / queries)
            self.out.bias.zero_()

    def forward(self, outputs: torch.Tensor, keep: torch.Tensor) -> torch.Tensor:
        """One summary per row of ``outputs`` (rows, segments, width), over the ``keep`` segments."""
        rows, length, _ = outputs.shape
        count, depth = self.queries.shape[0], WIDTH // HEADS
        keys = self.key(outputs).view(rows, length, HEADS, depth)
        values = self.value(outputs).view(rows, length, HEADS, depth)
        queries = self.queries.view(count, HEADS, depth).to(keys.dtype)
        logits = torch.einsum("qhd,blhd->bhql", queries, keys).float() / math.sqrt(depth)
        logits = logits.masked_fill(~keep[:, None, None, :], float("-inf"))
        weights = torch.softmax(logits, dim=-1).nan_to_num(0.0)
        pooled = torch.einsum("bhql,blhd->bqhd", weights.to(values.dtype), values)
        return self.out(pooled.reshape(rows, count * WIDTH))


class SummarizingSegmentEncoder(residues.ResidueSegmentEncoder):
    """The residue variants' encoder with a learned summary of its segment outputs."""

    def __init__(self, queries: int) -> None:
        super().__init__()
        self.pooling = AttentionPooling(queries)

    def summarize(self, outputs: torch.Tensor, keep: torch.Tensor) -> torch.Tensor:
        return self.pooling(outputs, keep)


class SummaryPredictor(SegmentPredictor):
    """The segment predictor with a perceptron from a masked view's summary to the whole's."""

    def __init__(self, hidden: int) -> None:
        super().__init__()
        self.summary = nn.Sequential(
            nn.LayerNorm(WIDTH), nn.Linear(WIDTH, hidden), nn.GELU(), nn.Linear(hidden, WIDTH)
        )


def _parts(
    model: Model,
) -> tuple[SummarizingSegmentEncoder, SummaryPredictor, SummarizingSegmentEncoder]:
    """A summary variant's context encoder, predictor and target encoder, as their own types."""
    return (
        cast(SummarizingSegmentEncoder, model.encoder),
        cast(SummaryPredictor, model.predictor),
        cast(SummarizingSegmentEncoder, model.target),
    )


def build_summary_variant(seed: int, variant: Variant) -> Model:
    """The three modules of a summary variant from one seed; the target a frozen copy."""
    assert variant.summary is not None
    torch.manual_seed(seed)
    queries = variant.summary.queries
    encoder = SummarizingSegmentEncoder(queries)
    predictor = SummaryPredictor(variant.summary.predictor_width)
    target = SummarizingSegmentEncoder(queries)
    target.load_state_dict(encoder.state_dict())
    for parameter in target.parameters():
        parameter.requires_grad_(False)
    return Model(encoder, predictor, target)


def load_started_from(
    model: Model, state: dict[str, Any], started_as: Variant, seed: int
) -> nn.Module:
    """A trained state of ``started_as`` loaded into a summary variant's ``model``.

    Every weight of the state goes to the module of the same name, and only the summary
    variant's new parts (``NEW_PARTS``) keep their start. The state's own target encoder,
    rebuilt in its variant's shape, is returned for the check of its weights file.
    """
    with torch.random.fork_rng():
        trained = residues.build_variant(seed, started_as)
    for name, new in NEW_PARTS.items():
        getattr(trained, name).load_state_dict(state[name])
        missing, unexpected = getattr(model, name).load_state_dict(state[name], strict=False)
        if unexpected or any(not key.startswith(new) for key in missing):
            raise CorpusRefused(f"the {name} of a {started_as.name} state is not this variant's")
    return trained.target


# The losses -----------------------------------------------------------------------


def summary_losses(model: Model, batch: Batch) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
    """The segment-level loss, each protein's protein-level error and the context summaries.

    The segment-level loss is the residue variants' (hidden segments and segments with a
    hidden span, against the target's whole segment); the protein-level error is the
    squared error of the predicted summary against the target's layer-normed summary of
    the whole protein. Half precision on a card, as the other variants.
    """
    padding = batch["padding"]
    hidden = batch["hidden"] & ~padding
    predicted = (batch["hidden"] | batch["spanned"]) & ~padding
    device = padding.device.type
    encoder, predictor, target_encoder = _parts(model)
    with torch.autocast(device, dtype=torch.bfloat16, enabled=device == "cuda"):
        context = encoder(batch, hidden, batch["residue_seen"])
        with torch.no_grad():
            whole = target_encoder(batch)
            target = F.layer_norm(whole.float(), (WIDTH,))
            summary = F.layer_norm(target_encoder.summarize(whole, ~padding).float(), (WIDTH,))
        guess = predictor(context, hidden, batch["order"], padding).float()
        summaries = encoder.summarize(context, ~padding & ~hidden)
        prediction = predictor.summary(summaries).float()
    error = ((guess - target) ** 2).mean(-1)
    return error[predicted].mean(), ((prediction - summary) ** 2).mean(-1), summaries.float()


def contrast_with_hard_negatives(
    summaries: torch.Tensor, owners: torch.Tensor, temperature: float
) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """InfoNCE of a step's pairs with its hard negatives in every row's denominator, both ways.

    ``summaries`` are in slot order: the P first sides, the P second sides, then the hard
    negatives, whose ``owners`` (one per row, -1 for a pair's side) name the pair each was
    drawn for. A first side's row holds its cosine to every second side and to every hard
    negative, over the temperature; a second side's row likewise toward the first sides. The
    terms: the top-1 accuracy among the pairs alone (as the variant with pairs logs it, so the
    two read alike), the hard negatives drawn, and the mean gap in cosine between a pair and
    each of its own negatives (the pair's cosine less the negative's mean cosine to its two
    sides).
    """
    count = int((owners < 0).sum()) // 2
    unit = F.normalize(summaries, dim=-1)
    first, second, negatives = unit[:count], unit[count : 2 * count], unit[2 * count :]
    forward = torch.cat([first @ second.T, first @ negatives.T], dim=1) / temperature
    backward = torch.cat([second @ first.T, second @ negatives.T], dim=1) / temperature
    labels = torch.arange(count, device=unit.device)
    loss = (F.cross_entropy(forward, labels) + F.cross_entropy(backward, labels)) / 2
    own = owners[2 * count :]
    with torch.no_grad():
        pair = (first[own] * second[own]).sum(-1)
        apart = ((first[own] + second[own]) * negatives).sum(-1) / 2
        gap = (pair - apart).mean() if len(own) else torch.zeros((), device=unit.device)
    terms = {
        "pair_top1": (forward[:, :count].argmax(1) == labels).float().mean().detach(),
        "hard_negatives": torch.tensor(float(len(own)), device=unit.device),
        "hard_negative_gap": gap.detach(),
    }
    return loss, terms


def pair_loss(
    model: Model, batches: tuple[dict[str, np.ndarray], ...], device: str, pairs: HomologousPairs
) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """InfoNCE between the two sides of a step's pairs, both ways, and the terms it logs.

    Each micro-batch's rows carry their ``pair_slot``: the first sides are slots 0 to P-1,
    the second sides P to 2P-1. A side's summary is the context side's over its masked view.
    Rows that also carry ``negative_of`` (a variant with hard negatives) add the step's hard
    negatives, slots 2P on, to every row's denominator
    (:func:`contrast_with_hard_negatives`); without them the loss and its top-1 accuracy are
    the pairs' alone, as before.
    """
    from protea.core.own_encoder.steps import on_card

    slots, summaries, owners = [], [], []
    for arrays in batches:
        batch = on_card(arrays, device)
        padding = batch["padding"]
        hidden = batch["hidden"] & ~padding
        encoder = _parts(model)[0]
        with torch.autocast(device, dtype=torch.bfloat16, enabled=device == "cuda"):
            context = encoder(batch, hidden, batch["residue_seen"])
            summaries.append(encoder.summarize(context, ~padding & ~hidden).float())
        slots.append(batch["pair_slot"])
        if "negative_of" in batch:
            owners.append(batch["negative_of"])
    order = torch.argsort(torch.cat(slots))
    ordered = torch.cat(summaries)[order]
    if owners:
        return contrast_with_hard_negatives(ordered, torch.cat(owners)[order], pairs.temperature)
    count = ordered.shape[0] // 2
    unit = F.normalize(ordered, dim=-1)
    logits = unit[:count] @ unit[count:].T / pairs.temperature
    labels = torch.arange(count, device=logits.device)
    loss = (F.cross_entropy(logits, labels) + F.cross_entropy(logits.T, labels)) / 2
    return loss, {"pair_top1": (logits.argmax(1) == labels).float().mean().detach()}


def _follow(model: Model, momentum: float) -> None:
    """The target encoder moves toward the context encoder by its momentum."""
    target: list[torch.Tensor] = list(model.target.parameters())
    context: list[torch.Tensor] = list(model.encoder.parameters())
    with torch.no_grad():
        torch._foreach_mul_(target, momentum)
        torch._foreach_add_(target, context, alpha=1 - momentum)


def update_with_summary(
    model: Model,
    optimizer: torch.optim.Optimizer,
    drawn: Any,
    rate_and_momentum: tuple[float, float],
    device: str,
    variant: Variant,
) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Train on one drawn step and move the target; the segment loss and the other terms.

    Each micro-batch's segment loss is weighted by its share of the step's predicted
    tokens and its proteins' protein-level errors by their share of the step's proteins;
    the spread terms act on every context summary of the step and the pairs' InfoNCE is
    added when the variant has pairs, so the step has one backward pass.
    """
    from protea.core.own_encoder.steps import CLIP, on_card

    settings = variant.summary
    assert settings is not None
    rate, momentum = rate_and_momentum
    for group in optimizer.param_groups:
        group["lr"] = rate
    optimizer.zero_grad(set_to_none=True)
    total = max(sum(drawn.hidden), 1)
    proteins = sum(arrays["padding"].shape[0] for arrays in drawn.batches)
    objective = torch.zeros((), dtype=torch.float32, device=device)
    loss = torch.zeros((), dtype=torch.float64, device=device)
    protein_loss = torch.zeros((), dtype=torch.float64, device=device)
    summaries = []
    for arrays, count in zip(drawn.batches, drawn.hidden, strict=True):
        segment, errors, context = summary_losses(model, on_card(arrays, device))
        summaries.append(context)
        share = errors.sum() / proteins
        objective = objective + settings.weight * share
        protein_loss += share.detach().double()
        if count:
            objective = objective + settings.segment_weight * segment * (count / total)
            loss += (segment * (count / total)).detach().double()
    variance, covariance = residues.spread_terms(torch.cat(summaries))
    objective = objective + settings.variance_weight * variance
    objective = objective + settings.covariance_weight * covariance
    terms = {
        "summary_loss": protein_loss,
        "variance_term": variance.detach(),
        "covariance_term": covariance.detach(),
    }
    if variant.pairs is not None and drawn.pairs:
        contrast, pair_terms = pair_loss(model, drawn.pairs, device, variant.pairs)
        objective = objective + variant.pairs.weight * contrast
        terms.update(pair_loss=contrast.detach(), **pair_terms)
    objective.backward()
    torch.nn.utils.clip_grad_norm_(model.trained_parameters(), CLIP)
    optimizer.step()
    _follow(model, momentum)
    return loss, terms


def held_out_summary_loss(model: Model, items: list[Item], budget: int, device: str) -> float:
    """The protein-level loss over the held-out items (drawn as the training draws), no grad."""
    total, count = 0.0, 0
    for group in micro_batches(items, budget):
        _, errors, _ = summary_losses(model, residues.collate_residues(group, device))
        total += float(errors.sum())
        count += int(errors.shape[0])
    return total / max(count, 1)


# Pairs ----------------------------------------------------------------------------


def draw_pairs(
    pair_set: Any, rng: np.random.Generator, variant: Variant, budget: int
) -> tuple[dict[str, np.ndarray], ...]:
    """A step's pairs as micro-batches of host arrays, each row with its ``pair_slot``.

    The pairs are drawn evenly over the identity bands (``pair_set.draw``); every first
    side, then every second side, is drawn as a training protein is (its run of 64, its
    hidden segments and spans). A variant with hard negatives then draws the eligible pairs'
    negatives (``pair_set.negatives``), alike, after the sides, so the sides are those of the
    same step without them; their rows carry ``negative_of``, the owning pair's place (-1 for
    a side). The rows are grouped by length within ``budget`` tokens.
    """
    assert variant.pairs is not None
    chosen = pair_set.draw(rng, variant.pairs.per_step)
    items: list[Item] = []
    for side in (pair_set.first, pair_set.second):
        for corpus_id, protein in side[chosen]:
            corpus = pair_set.corpora[int(corpus_id)]
            segments, codes = corpus.segments(int(protein)), corpus.residues_of(int(protein))
            items.append(residues.residue_item(segments, codes, rng, variant))
    owners: np.ndarray | None = None
    if variant.hard_negatives is not None and pair_set.negatives is not None:
        rows, drawn_for = pair_set.negatives.draw(rng, chosen, variant.hard_negatives.per_pair)
        for corpus_id, protein in rows:
            corpus = pair_set.corpora[int(corpus_id)]
            segments, codes = corpus.segments(int(protein)), corpus.residues_of(int(protein))
            items.append(residues.residue_item(segments, codes, rng, variant))
        owners = np.concatenate([np.full(2 * len(chosen), -1, dtype=np.int64), drawn_for])
    groups: list[list[int]] = []
    current: list[int] = []
    for slot in np.argsort([len(item["order"]) for item in items], kind="stable"):
        if current and (len(current) + 1) * len(items[slot]["order"]) > budget:
            groups.append(current)
            current = []
        current.append(int(slot))
    groups.append(current)
    out = []
    for group in groups:
        arrays = residues.collate_residue_arrays([items[slot] for slot in group])
        arrays["pair_slot"] = np.asarray(group, dtype=np.int64)
        if owners is not None:
            arrays["negative_of"] = owners[group]
        out.append(arrays)
    return tuple(out)


# Reading ------------------------------------------------------------------------


def encode_summaries(
    encoder: SummarizingSegmentEncoder,
    corpus: Any,
    device: str,
    budget: int,
    variant: Variant,
    proteins: np.ndarray | None = None,
) -> np.ndarray:
    """The proteins' vectors (every protein when None): the target's summary, float32.

    A protein's segments are read in runs of at most 64; a protein of one run is summarised
    in its batch, and the outputs of a longer one's runs are joined, in order, before its
    summary. A protein without a segment has nothing to summarise: its row is not a number.
    The encoder's mode is restored afterwards.
    """
    rows = np.arange(len(corpus)) if proteins is None else np.asarray(proteins)
    vectors = np.full((len(rows), WIDTH), np.nan, dtype=np.float32)
    rng = np.random.default_rng(0)  # never read: nothing is hidden
    pieces: list[tuple[int, Item]] = []
    for place, protein in enumerate(rows):
        start, end, theme = corpus.segments(int(protein))
        codes = corpus.residues_of(int(protein))
        for run in residues.runs_of(len(theme)):
            segments = (start[run], end[run], theme[run])
            pieces.append((place, residues.residue_item(segments, codes, rng, variant, hide=False)))
    runs = Counter(place for place, _ in pieces)
    parts: dict[int, list[torch.Tensor]] = {}
    training = encoder.training
    encoder = encoder.to(device).eval()
    card = device == "cuda"
    with torch.no_grad():
        for group in residues._reading_batches(pieces, budget):
            batch = residues.collate_residues([item for _, item in group], device)
            keep = ~batch["padding"]
            with torch.autocast(device, dtype=torch.bfloat16, enabled=card):
                out = encoder(batch)
                whole = [row for row, (place, _) in enumerate(group) if runs[place] == 1]
                if whole:
                    summary = encoder.summarize(out[whole], keep[whole]).float().cpu().numpy()
                    vectors[[group[row][0] for row in whole]] = summary
            for row, (place, _) in enumerate(group):
                if runs[place] > 1:
                    parts.setdefault(place, []).append(out[row][keep[row]])
        for place, chunks in parts.items():
            joined = torch.cat(chunks)[None]
            every = torch.ones(joined.shape[:2], dtype=torch.bool, device=joined.device)
            with torch.autocast(device, dtype=torch.bfloat16, enabled=card):
                vectors[place] = encoder.summarize(joined, every).float().cpu().numpy()[0]
    encoder.train(training)
    return vectors
