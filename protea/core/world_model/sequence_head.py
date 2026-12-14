"""The world model's sequence head: a protein's sequence vector to its sequence code z.

Ported from the laboratory's ``model/heads.py`` (sf-jepa ``e2ea695``): the dense head, the
one the world model's recipe keeps (the laboratory's sparse top-k head and its RDMReg arm
are research options and are not ported). ``z`` depends on the sequence alone: the
annotation context enters the trunk, never z, so a protein with no annotation and one with
many get their codes from the same function. The modules are built in the laboratory's
order, so one seed gives the same parameters on both sides.
"""

from __future__ import annotations

import torch
from torch import nn


def multilayer_perceptron(
    d_in: int, d_hidden: int, d_out: int, layers: int, dropout: float = 0.0
) -> nn.Sequential:
    """``layers - 1`` blocks of linear, layer norm, exact GELU and dropout, then a linear."""
    modules: list[nn.Module] = []
    d = d_in
    for _ in range(layers - 1):
        modules += [
            nn.Linear(d, d_hidden),
            nn.LayerNorm(d_hidden),
            nn.GELU(),
            nn.Dropout(dropout),
        ]
        d = d_hidden
    modules.append(nn.Linear(d, d_out))
    return nn.Sequential(*modules)


class DenseHead(nn.Module):
    """The dense sequence head: a perceptron to ``d_z`` values, shaped by the regulariser."""

    def __init__(
        self,
        d_in: int,
        d_z: int = 512,
        d_hidden: int = 1024,
        layers: int = 2,
        dropout: float = 0.1,
    ) -> None:
        super().__init__()
        self.net = multilayer_perceptron(d_in, d_hidden, d_z, layers, dropout)
        self.d_z = d_z

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)


__all__ = ["DenseHead", "multilayer_perceptron"]
