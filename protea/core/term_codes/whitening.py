"""One source's GO term codes reduced to their signal subspace and whitened, without labels.

The rule of the GO term-code signal subspace (the semantic model's card
``term_code_signal_subspace``; ADR-D69, decision 3), per ontology snapshot and source:

1. ``X``: the source's vectors over the snapshot's live terms that have a nonzero vector,
   each term weighted 1 (a weight by information accretion would read labels);
2. the space statistics of those rows
   (:func:`~protea.core.embedding_space.statistics.parameters_of_rows`): the mean, the
   covariance ``S``, Ledoit and Wolf's intensity ``delta*``, ``m = tr(S) / d`` and the
   eigenpairs ``(lambda_i, u_i)`` in decreasing order;
3. the kept dimension ``K``: the eigenvalues above ``delta* m``
   (:func:`~protea.core.embedding_space.statistics.signal_subspace_dimension`), every
   direction whose variance stands above the shrinkage target, the dominant few among them.
   It is not the scree elbow ``D*``, which counts only the dominant few;
4. a term's code: ``diag(((1 - delta*) lambda_i + delta* m)^(-1/2))``, ``i <= K``, applied to
   ``U_K^T (x - mean)``, then scaled to unit length. Every kept direction ends near unit
   variance, so none dominates a cosine. A dropped direction is one the shrunk whitening
   would leave below about half of unit variance: at ``lambda = delta* m`` the whitened
   variance is ``1 / (2 - delta*)``;
5. the record (:attr:`TermCodeWhitening.record`): ``n``, ``d``, ``delta*``, ``m``, ``K``, the
   raw variance share of the kept directions, the whitened variance share of the dropped
   ones, and ``D*`` and the participation ratio as cross-checks that decide nothing.

A zero vector, a term the source gives no vector, never enters the fit and is never
whitened: the readers keep its row at zero (:mod:`protea.core.term_codes.codes`).

The laboratory's whitener (shrinkage 0.1 towards the isotropic covariance, 512 directions
kept, no scaling to unit length; ``terms/whiten.py`` at ``e2ea695``) survives only as the
parity configuration, :func:`fit_parity_whitening`, which reproduces it with its float32
arithmetic, so that the port of the world model can be checked against the laboratory on the
same raw vectors. Its codes are never registered.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np

from protea.core.embedding_space.statistics import (
    parameters_of_rows,
    participation_ratio,
    signal_subspace_dimension,
    spectrum_share,
)

__all__ = [
    "PARITY",
    "PARITY_EIGENVALUE_OFFSET",
    "PARITY_KEPT_DIMENSION",
    "PARITY_SHRINKAGE",
    "SIGNAL_SUBSPACE",
    "TermCodeWhitening",
    "apply_term_code_whitening",
    "covered_rows",
    "fit_parity_whitening",
    "fit_term_code_whitening",
]

#: The rule of the platform's codes (the signal subspace), and the laboratory's whitener,
#: kept for the parity checks only.
SIGNAL_SUBSPACE = "signal_subspace"
PARITY = "parity"
#: The laboratory's whitener: its shrinkage, the directions it keeps and the offset it adds
#: to each eigenvalue before the inverse square root.
PARITY_SHRINKAGE = 0.1
PARITY_KEPT_DIMENSION = 512
PARITY_EIGENVALUE_OFFSET = 1e-6


@dataclass(frozen=True, eq=False)
class TermCodeWhitening:
    """A fitted whitening: the mean, the map onto the kept directions, the spectrum, the record.

    ``mean`` is ``(d,)`` and ``projection`` ``(d, K)``, both float64; ``eigenvalues`` is the
    spectrum the fit read, in decreasing order (``d`` values). ``record`` names the rule and
    what was measured (the module docstring); its ``kept_dimension`` and ``input_dimension``
    are the projection's shape.
    """

    mean: np.ndarray
    projection: np.ndarray
    eigenvalues: np.ndarray
    record: dict[str, Any]

    def __post_init__(self) -> None:
        d = self.mean.shape[0] if self.mean.ndim == 1 else -1
        if d < 1 or self.projection.ndim != 2 or self.projection.shape[0] != d:
            raise ValueError("a whitening needs a mean of d values and a projection of d rows")
        if self.eigenvalues.shape != (d,):
            raise ValueError(f"a whitening's spectrum holds {d} eigenvalues")
        if self.record.get("rule") not in (SIGNAL_SUBSPACE, PARITY):
            raise ValueError(f"unknown whitening rule {self.record.get('rule')!r}")
        recorded = (self.record.get("input_dimension"), self.record.get("kept_dimension"))
        if recorded != (d, self.projection.shape[1]):
            raise ValueError(
                f"the record says {recorded} dimensions, the arrays {(d, self.projection.shape[1])}"
            )

    @property
    def dimension(self) -> int:
        """``K``, the codes' width."""
        return int(self.projection.shape[1])

    @property
    def input_dimension(self) -> int:
        """``d``, the raw vectors' width."""
        return int(self.mean.shape[0])

    @property
    def normalised(self) -> bool:
        """Whether a code is scaled to unit length (the signal subspace) or not (parity)."""
        return bool(self.record["normalised"])


def covered_rows(vectors: np.ndarray) -> np.ndarray:
    """The rows a source gives a vector: those holding any nonzero value."""
    covered: np.ndarray = np.any(np.asarray(vectors) != 0, axis=1)
    return covered


def fit_term_code_whitening(vectors: np.ndarray) -> TermCodeWhitening:
    """The signal-subspace whitening of a source's vectors, fitted on the covered rows only.

    ``vectors`` holds one row per live term of the snapshot, zero where the source gives
    none. Refused (``ValueError``) when fewer than two rows are covered or no eigenvalue
    stands above the shrinkage target.
    """
    rows = np.asarray(vectors, dtype=np.float64)
    rows = rows[covered_rows(rows)]
    parameters = parameters_of_rows(rows)
    kept = signal_subspace_dimension(parameters)
    if kept == 0:
        raise ValueError("no direction of the term codes stands above the shrinkage target")
    eigenvalues = parameters.eigenvalues
    delta, mean_eigenvalue = parameters.shrinkage, parameters.mean_eigenvalue
    shrunk = (1.0 - delta) * eigenvalues + delta * mean_eigenvalue
    whitened = np.divide(
        np.clip(eigenvalues, 0.0, None), shrunk, out=np.zeros_like(shrunk), where=shrunk > 0.0
    )
    record: dict[str, Any] = {
        "rule": SIGNAL_SUBSPACE,
        "fitted_terms": len(rows),
        "input_dimension": parameters.dimension,
        "shrinkage": delta,
        "mean_eigenvalue": mean_eigenvalue,
        "shrinkage_floor": delta * mean_eigenvalue,
        "kept_dimension": kept,
        "kept_variance_share": spectrum_share(eigenvalues, kept),
        "dropped_whitened_variance_share": float(whitened[kept:].sum() / whitened.sum()),
        "removed_directions": parameters.removed_directions,
        "participation_ratio": participation_ratio(eigenvalues),
        "normalised": True,
    }
    projection = parameters.eigenvectors[:, :kept] * shrunk[:kept] ** -0.5
    return TermCodeWhitening(parameters.mean, projection, eigenvalues, record)


def fit_parity_whitening(
    vectors: np.ndarray,
    kept_dimension: int = PARITY_KEPT_DIMENSION,
    shrinkage: float = PARITY_SHRINKAGE,
) -> TermCodeWhitening:
    """The laboratory's whitener over the covered rows, as ``terms/whiten.py`` fits it.

    The covariance of the rows (each weighted ``1 / n``) shrunk towards ``tr(S) / d`` times
    the identity by ``shrinkage``, its eigenvectors in decreasing order of eigenvalue (with
    the signs ``numpy.linalg.eigh`` gives), the first ``min(kept_dimension, d)`` kept and
    divided by ``sqrt(lambda + 1e-6)``. The mean and the map are rounded to float32 as the
    laboratory stores them. For the parity checks only.
    """
    rows = np.asarray(vectors, dtype=np.float32)
    rows = rows[covered_rows(rows)].astype(np.float64)
    weights = np.ones(len(rows))
    weights = weights / weights.sum()
    mean = weights @ rows
    centred = rows - mean
    covariance = (centred * weights[:, None]).T @ centred
    d = covariance.shape[0]
    covariance = (1 - shrinkage) * covariance + shrinkage * (np.trace(covariance) / d) * np.eye(d)
    values, directions = np.linalg.eigh(covariance)
    order = np.argsort(values)[::-1]
    values, directions = values[order], directions[:, order]
    kept = min(kept_dimension, d)
    projection = directions[:, :kept] / np.sqrt(values[:kept] + PARITY_EIGENVALUE_OFFSET)
    record: dict[str, Any] = {
        "rule": PARITY,
        "fitted_terms": len(rows),
        "input_dimension": d,
        "shrinkage": shrinkage,
        "kept_dimension": kept,
        "normalised": False,
    }
    return TermCodeWhitening(
        mean.astype(np.float32).astype(np.float64),
        projection.astype(np.float32).astype(np.float64),
        values,
        record,
    )


def apply_term_code_whitening(whitening: TermCodeWhitening, vectors: np.ndarray) -> np.ndarray:
    """The codes of ``vectors`` (covered rows only), float32, ``(len(vectors), K)``.

    The signal subspace computes in float64 and scales every code to unit length; the parity
    configuration computes in float32 and scales nothing, as the laboratory does. A caller
    passes only the rows a source covers: a zero vector is not a term's code
    (:mod:`protea.core.term_codes.codes` keeps those rows at zero).
    """
    if whitening.record["rule"] == PARITY:
        rows32 = np.asarray(vectors, dtype=np.float32)
        mean32 = whitening.mean.astype(np.float32)
        codes32: np.ndarray = ((rows32 - mean32) @ whitening.projection.astype(np.float32)).astype(
            np.float32
        )
        return codes32
    codes = (np.asarray(vectors, dtype=np.float64) - whitening.mean) @ whitening.projection
    norms = np.linalg.norm(codes, axis=1, keepdims=True)
    unit = np.divide(codes, norms, out=np.zeros_like(codes), where=norms > 0.0)
    return unit.astype(np.float32)
