"""The world model's losses and the pooling its targets and contexts share.

Ported from the laboratory's ``model/sigreg.py``, ``model/targets.py`` and the loss helpers
of ``model/world.py``, ``model/level2.py`` and ``fit/loop.py`` (sf-jepa ``e2ea695``), with the
same arithmetic in the same order, so a port check finds every difference at 0.0:

- :func:`sliced_gaussianity`: the sliced Epps-Pulley statistic that pushes the sequence code
  towards an isotropic standard Gaussian (LeJEPA's SIGReg, arXiv:2511.08544): directions
  ``randn(D, M)`` with unit columns, redrawn on every call from a generator seeded with the
  step; no centring; the statistic ``N * integral |ecf(t) - exp(-t^2/2)|^2 w(t) dt`` with
  ``w(t) = exp(-t^2/2)``, by the trapezoid on [0, ``t_max``] (weights 2 dt inside, dt at the
  ends); the mean over slices. It grows with the rows, so its weight depends on the batch.
- :func:`information_pool`: the mean of the term codes of a set weighted by each term's
  information accretion; a set whose weight is below ``min_mass`` is invalid and reads zero.
- :func:`chamfer_distance`, :func:`mann_whitney_auc`, :func:`cosine_loss`,
  :func:`centroid_loss`: the latent prediction's distance between slot sets, the decoder's
  area under the curve with ties counted one half, the read-back's cosine, and the centroid
  arm's cosine distance.
- :func:`effective_rank` and :func:`mean_pairwise_cosine`: the validation's collapse alarms.

torch and numpy only.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import torch
import torch.nn.functional as F

#: Rows per call of :func:`sliced_gaussianity` in :func:`chunked_gaussianity`.
GAUSSIANITY_CHUNK = 512


def sliced_gaussianity(
    z: torch.Tensor, step: int, num_slices: int = 1024, t_max: float = 3.0, n_points: int = 17
) -> torch.Tensor:
    """Mean sliced Epps-Pulley statistic of ``z`` (N, D) against N(0, I)."""
    n, d = z.shape
    with torch.no_grad():
        generator = torch.Generator(device=z.device)
        generator.manual_seed(int(step))
        directions = torch.randn(d, num_slices, generator=generator, device=z.device, dtype=z.dtype)
        directions = directions / directions.norm(dim=0, keepdim=True)
        t = torch.linspace(0, t_max, n_points, device=z.device, dtype=z.dtype)
        dt = t_max / (n_points - 1)
        weights = torch.full((n_points,), 2 * dt, device=z.device, dtype=z.dtype)
        weights[0] = weights[-1] = dt
        phi = torch.exp(-(t**2) / 2)
        weights = weights * phi
    projected = (z @ directions).unsqueeze(-1) * t  # (N, M, T)
    cosine, sine = projected.cos().mean(0), projected.sin().mean(0)  # (M, T)
    error = (cosine - phi) ** 2 + sine**2
    return ((error @ weights) * n).mean()


def chunked_gaussianity(z: torch.Tensor, step: int, chunk: int = GAUSSIANITY_CHUNK) -> torch.Tensor:
    """The mean of :func:`sliced_gaussianity` over consecutive chunks of ``chunk`` rows.

    Every chunk uses the directions of ``step``; a short last chunk counts with its own N.
    """
    if z.shape[0] == 0:
        return z.sum() * 0.0
    parts = [sliced_gaussianity(c, step) for c in torch.split(z, int(chunk))]
    return torch.stack(parts).mean()


def flatten_sets(sets: Sequence[np.ndarray]) -> tuple[torch.Tensor, torch.Tensor]:
    """Ragged term sets as (row, term) long tensors."""
    rows = [np.full(len(s), i, dtype=np.int64) for i, s in enumerate(sets)]
    row = torch.from_numpy(np.concatenate(rows)) if rows else torch.zeros(0, dtype=torch.long)
    col = (
        torch.from_numpy(np.concatenate(sets).astype(np.int64))
        if sets
        else torch.zeros(0, dtype=torch.long)
    )
    return row, col


def information_pool(
    codes: torch.Tensor,
    information: torch.Tensor,
    row: torch.Tensor,
    col: torch.Tensor,
    n_rows: int,
    min_mass: float = 1e-6,
) -> tuple[torch.Tensor, torch.Tensor]:
    """The information-weighted mean of ``codes[col]`` grouped by ``row``: (pooled, valid)."""
    d = codes.shape[1]
    w = information[col].to(codes.dtype)
    out = torch.zeros(n_rows, d, dtype=codes.dtype, device=codes.device)
    out.index_add_(0, row, w[:, None] * codes[col])
    mass = torch.zeros(n_rows, dtype=codes.dtype, device=codes.device)
    mass.index_add_(0, row, w)
    valid = mass > min_mass
    out = torch.where(
        valid[:, None], out / mass.clamp_min(min_mass)[:, None], torch.zeros_like(out)
    )
    return out, valid


def chamfer_distance(pred: torch.Tensor, target: torch.Tensor) -> torch.Tensor:
    """Symmetric Chamfer cosine distance between slot sets (G, K, d) -> (G,)."""
    p, t = F.normalize(pred.float(), dim=-1), F.normalize(target.float(), dim=-1)
    sim = torch.einsum("gkd,gjd->gkj", p, t)
    return 1 - 0.5 * (sim.max(2).values.mean(1) + sim.max(1).values.mean(1))


def mann_whitney_auc(positive: torch.Tensor, negative: torch.Tensor) -> torch.Tensor:
    """Area under the curve of two score vectors, ties one half; nan when one is empty."""
    if positive.numel() == 0 or negative.numel() == 0:
        return torch.tensor(float("nan"), device=positive.device)
    s = torch.cat([positive, negative]).float()
    order = torch.argsort(s)
    ranks = torch.empty_like(s)
    ranks[order] = torch.arange(1, len(s) + 1, device=s.device, dtype=s.dtype)
    values, inverse, counts = torch.unique(s, return_inverse=True, return_counts=True)
    sums = torch.zeros(len(values), device=s.device, dtype=s.dtype).index_add_(0, inverse, ranks)
    ranks = (sums / counts)[inverse]
    n_p, n_n = positive.numel(), negative.numel()
    return (ranks[:n_p].sum() - n_p * (n_p + 1) / 2) / (n_p * n_n)


def cosine_loss(pred: torch.Tensor, target: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
    """(mean 1 - cos, mean cos detached) over the rows whose target is not zero."""
    ok = target.float().norm(dim=-1) > 0
    if not bool(ok.any()):
        z = pred.sum() * 0
        return z, z.detach() + float("nan")
    c = F.cosine_similarity(pred[ok].float(), target[ok].float(), dim=-1)
    return (1 - c).mean(), c.mean().detach()


def centroid_loss(y_hat: torch.Tensor, y: torch.Tensor, valid: torch.Tensor) -> torch.Tensor:
    """Mean cosine distance over the valid (protein, aspect) pairs (the centroid arm)."""
    if not valid.any():
        return y_hat.sum() * 0.0
    return (1 - F.cosine_similarity(y_hat[valid], y[valid], dim=-1)).mean()


def effective_rank(x: torch.Tensor, eps: float = 1e-7) -> float:
    """The exponential of the entropy of the normalised singular values (RankMe)."""
    if x.numel() == 0 or min(x.shape) == 0:
        return 0.0
    s = torch.linalg.svdvals(x.double())
    p = s / (s.sum() + eps) + eps
    return float(torch.exp(-(p * torch.log(p)).sum()))


def mean_pairwise_cosine(y: torch.Tensor) -> float:
    """Mean cosine between distinct rows: (|sum of unit rows|^2 - n) / (n (n - 1))."""
    n = y.shape[0]
    if n < 2:
        return float("nan")
    u = F.normalize(y.double(), dim=-1)
    s = u.sum(0)
    return float((s @ s - n) / (n * (n - 1)))


__all__ = [
    "GAUSSIANITY_CHUNK",
    "centroid_loss",
    "chamfer_distance",
    "chunked_gaussianity",
    "cosine_loss",
    "effective_rank",
    "flatten_sets",
    "information_pool",
    "mann_whitney_auc",
    "mean_pairwise_cosine",
    "sliced_gaussianity",
]
