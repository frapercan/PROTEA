"""The two heads as torch modules, their parameters as arrays, and their scores.

A head's six models (:func:`protea.core.heads.definitions.model_names`) are stored as
plain arrays, one per parameter (:data:`PARAMETERS`), in float32: the weights file holds
no pickled object, and every reader rebuilds the module from the arrays
(:func:`from_arrays`). The cluster stage that trains a head, the platform's apply and the
method runtime image's predict path all score through :func:`scores`, the one forward of
this module, in float64 on the processor or the card: so the three read the same function,
and what they may differ in is only the device and the inputs.

- ``per_term_logistic`` (10a): ``linear``, one row of weights and one bias per term;
- ``multilayer_perceptron`` (10b): ``norm`` (layer normalisation), ``hidden`` (to
  :data:`~protea.core.heads.definitions.HIDDEN_WIDTH`), the exact GELU, dropout, and
  ``output`` (to the terms).

A score is the sigmoid of the logit.
"""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import torch
from torch import nn

from protea.core.heads import definitions

#: Each head's parameters, by their names in the module and in the weights file.
PARAMETERS: dict[str, tuple[str, ...]] = {
    "per_term_logistic": ("linear.weight", "linear.bias"),
    "multilayer_perceptron": (
        "norm.weight",
        "norm.bias",
        "hidden.weight",
        "hidden.bias",
        "output.weight",
        "output.bias",
    ),
}


class PerTermLogistic(nn.Module):
    """10a: a linear layer, one logit per term."""

    def __init__(self, dimension: int, terms: int) -> None:
        super().__init__()
        self.linear = nn.Linear(dimension, terms)

    def forward(self, vectors: torch.Tensor) -> torch.Tensor:
        logits: torch.Tensor = self.linear(vectors)
        return logits


class MultilayerPerceptron(nn.Module):
    """10b: layer normalisation, a hidden layer, the exact GELU, dropout and a linear layer."""

    def __init__(self, dimension: int, terms: int) -> None:
        super().__init__()
        self.norm = nn.LayerNorm(dimension, eps=definitions.LAYER_NORM_EPSILON)
        self.hidden = nn.Linear(dimension, definitions.HIDDEN_WIDTH)
        self.activation = nn.GELU()
        self.dropout = nn.Dropout(definitions.DROPOUT)
        self.output = nn.Linear(definitions.HIDDEN_WIDTH, terms)

    def forward(self, vectors: torch.Tensor) -> torch.Tensor:
        hidden = self.dropout(self.activation(self.hidden(self.norm(vectors))))
        logits: torch.Tensor = self.output(hidden)
        return logits


def build(kind: str, dimension: int, terms: int) -> nn.Module:
    """A new module of the head ``kind`` from ``dimension`` inputs to ``terms`` logits."""
    if kind == "per_term_logistic":
        return PerTermLogistic(dimension, terms)
    if kind == "multilayer_perceptron":
        return MultilayerPerceptron(dimension, terms)
    raise ValueError(f"unknown head {kind!r}; the heads are {definitions.HEAD_KINDS}")


def arrays_of(kind: str, module: nn.Module) -> dict[str, np.ndarray]:
    """The module's parameters as float32 arrays, by their names: what the weights file holds."""
    state = module.state_dict()
    return {
        name: state[name].detach().to("cpu", torch.float32).numpy().copy()
        for name in PARAMETERS[kind]
    }


def from_arrays(
    kind: str,
    arrays: Mapping[str, np.ndarray],
    *,
    device: str | torch.device = "cpu",
    dtype: torch.dtype = torch.float64,
) -> nn.Module:
    """The module rebuilt from its arrays, in evaluation mode, on ``device`` in ``dtype``.

    Refused unless the arrays are exactly the head's parameters with consistent shapes.
    """
    names = PARAMETERS[kind]
    if set(arrays) != set(names):
        raise ValueError(f"a {kind} head holds {sorted(names)}, not {sorted(arrays)}")
    if kind == "per_term_logistic":
        terms, dimension = arrays["linear.weight"].shape
    else:
        dimension = int(arrays["norm.weight"].shape[0])
        terms = int(arrays["output.weight"].shape[0])
    module = build(kind, int(dimension), int(terms))
    state = {name: torch.from_numpy(np.asarray(arrays[name], dtype=np.float32)) for name in names}
    module.load_state_dict(state, strict=True)
    return module.to(device=device, dtype=dtype).eval()


def scores(
    module: nn.Module,
    vectors: np.ndarray,
    *,
    device: str | torch.device = "cpu",
    dtype: torch.dtype = torch.float64,
    rows: int = definitions.EVALUATION_ROWS,
) -> np.ndarray:
    """The sigmoid of every logit, ``rows`` proteins at a time: one row per vector, float64.

    ``module`` must already be on ``device`` in ``dtype`` and in evaluation mode
    (:func:`from_arrays` gives it so); the vectors are widened to ``dtype`` first.
    """
    matrix = np.asarray(vectors)
    if matrix.ndim != 2:
        raise ValueError(f"vectors are rows of one dimension, not an array of {matrix.shape}")
    out: list[np.ndarray] = []
    with torch.no_grad():
        for start in range(0, matrix.shape[0], rows):
            chunk = torch.from_numpy(np.asarray(matrix[start : start + rows], dtype=np.float32))
            logits = module(chunk.to(device=device, dtype=dtype))
            out.append(torch.sigmoid(logits).to("cpu", torch.float64).numpy())
    if not out:
        return np.zeros((0, output_width(module)), dtype=np.float64)
    return np.concatenate(out, axis=0)


def output_width(module: nn.Module) -> int:
    """How many terms the module scores."""
    if isinstance(module, PerTermLogistic):
        return int(module.linear.out_features)
    if isinstance(module, MultilayerPerceptron):
        return int(module.output.out_features)
    raise TypeError(f"{type(module).__name__} is no head")


__all__ = [
    "PARAMETERS",
    "MultilayerPerceptron",
    "PerTermLogistic",
    "arrays_of",
    "build",
    "from_arrays",
    "output_width",
    "scores",
]
