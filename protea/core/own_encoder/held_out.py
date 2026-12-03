"""The held-out proteins of a segment encoder's training, their loss and their probe.

The held-out proteins are the laboratory's draw (2,000, or a tenth of a member list's
corpus when smaller, drawn with seed 7) or a UniRef50 sample's declared held-out sample;
a protein with fewer segments than its variant needs to train leaves both the pool and
the held-out proteins. Their loss is measured with hidden tokens (and, for a residue
variant, hidden spans) drawn from a fixed seed every time, so the curve's points are
comparable. The probe is the held-out proteins with a segment or more, read by the
target encoder as a bank reads them; its vectors' label-free statistics join each point.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import torch

from protea.core.own_encoder import residues, summary
from protea.core.own_encoder.corpus import Corpus, CorpusRefused
from protea.core.own_encoder.model import (
    Model,
    collate,
    masked_segment_loss,
    micro_batches,
    segment_item,
)
from protea.core.own_encoder.variants import Variant
from protea.core.own_encoder.vectors import encode

__all__ = [
    "HELD_OUT",
    "HELD_OUT_DRAW_SEED",
    "HELD_OUT_SEED",
    "Reading",
    "held_out_loss",
    "select",
    "split",
    "split_declared",
]

#: The held-out proteins: at most this many, drawn with this seed.
HELD_OUT, HELD_OUT_SEED, HELD_OUT_DRAW_SEED = 2_000, 7, 12_345
#: How a run reads its held-out proteins: its variant, its tokens per step and its device.
Reading = tuple[Variant, int, str]


def split(corpus: Corpus, least: int = 2) -> tuple[np.ndarray, np.ndarray]:
    """The training pool and the held-out proteins, as the laboratory drew them.

    The held-out draw is over the whole corpus; proteins with fewer than ``least``
    segments then leave both (with one segment, the laboratory's arm has nothing to
    predict; a variant that hides residue spans trains on every protein with a segment).
    """
    proteins = len(corpus)
    rng = np.random.default_rng(HELD_OUT_SEED)
    held = np.sort(rng.choice(proteins, size=min(HELD_OUT, proteins // 10), replace=False))
    usable = np.ones(proteins, dtype=bool)
    usable[held] = False
    enough = corpus.counts() >= least
    usable &= enough
    return np.flatnonzero(usable), held[enough[held]]


def split_declared(
    corpus: Corpus, held_md5s: set[str], least: int = 2
) -> tuple[np.ndarray, np.ndarray]:
    """The training pool and the held-out proteins of a declared held-out sample.

    Every declared md5 must be in the corpus; proteins with fewer than ``least``
    segments leave both.
    """
    held = np.fromiter((m in held_md5s for m in corpus.md5), bool, len(corpus))
    if int(held.sum()) != len(held_md5s):
        raise CorpusRefused(
            f"{len(held_md5s) - int(held.sum())} declared held-out sequences have no cut"
        )
    enough = corpus.counts() >= least
    return np.flatnonzero(~held & enough), np.flatnonzero(held & enough)


def _held_out_residues(
    model: Model, corpus: Corpus, held: np.ndarray, reading: Reading, spread: list[float]
) -> tuple[float, int]:
    """A residue variant's held-out loss summed over its predicted tokens, and their count."""
    variant, budget, device = reading
    rng = np.random.default_rng(HELD_OUT_DRAW_SEED)
    total, tokens = 0.0, 0
    items = [
        residues.residue_item(corpus.segments(int(p)), corpus.residues_of(int(p)), rng, variant)
        for p in held
    ]
    for group in micro_batches(items, budget):
        batch = residues.collate_residues(group, device)
        count = int(((batch["hidden"] | batch["spanned"]) & ~batch["padding"]).sum())
        if count:
            total += float(residues.residue_loss(model, batch, spread)[0]) * count
            tokens += count
    return total, tokens


def _held_out_summary(model: Model, corpus: Corpus, held: np.ndarray, reading: Reading) -> float:
    """A summary variant's protein-level held-out loss, its items drawn as the segment loss's."""
    variant, budget, device = reading
    rng = np.random.default_rng(HELD_OUT_DRAW_SEED)
    items = [
        residues.residue_item(corpus.segments(int(p)), corpus.residues_of(int(p)), rng, variant)
        for p in held
    ]
    return summary.held_out_summary_loss(model, items, budget, device)


def held_out_loss(
    model: Model,
    corpus: Corpus,
    held: np.ndarray,
    reading: Reading,
    probe: np.ndarray | None = None,
) -> dict[str, Any]:
    """The loss on the held-out proteins, hidden tokens drawn with a fixed seed every time.

    ``reading`` is the run's variant, its tokens per step and its device. With
    ``probe``, the probe proteins' vectors too, read by the target encoder as a bank
    reads them, and their label-free statistics (``residues.vector_statistics``).
    """
    variant, budget, device = reading
    model.encoder.eval()
    model.predictor.eval()
    rng = np.random.default_rng(HELD_OUT_DRAW_SEED)
    total, tokens = 0.0, 0
    spread: list[float] = []
    summary_loss: float | None = None
    with torch.no_grad():
        if variant.residues:
            total, tokens = _held_out_residues(model, corpus, held, reading, spread)
        else:
            items = [segment_item(corpus.segments(int(p)), rng) for p in held]
            for group in micro_batches(items, budget):
                batch = collate(group, device)
                count = int((batch["hidden"] & ~batch["padding"]).sum())
                if count:
                    total += float(masked_segment_loss(model, batch, spread)) * count
                    tokens += count
        if variant.summary is not None:
            summary_loss = _held_out_summary(model, corpus, held, reading)
    model.encoder.train()
    model.predictor.train()
    point: dict[str, Any] = {
        "loss": total / max(tokens, 1),
        "target_spread": float(np.mean(spread)) if spread else None,
    }
    if summary_loss is not None:
        point["summary_loss"] = summary_loss
    if probe is not None and len(probe):
        vectors = encode(model.target, corpus, device, variant=variant, proteins=probe)
        point["probe"] = residues.vector_statistics(vectors)
    return point


def select(corpus: Corpus, held_md5s: set[str] | None, least: int) -> tuple[np.ndarray, np.ndarray]:
    """The pool and the held-out proteins with ``least`` segments or more, by the corpus's rule.

    The laboratory's draw for a member list (``held_md5s`` None), the declared held-out
    sample for a UniRef50 sample.
    """
    return split(corpus, least) if held_md5s is None else split_declared(corpus, held_md5s, least)
