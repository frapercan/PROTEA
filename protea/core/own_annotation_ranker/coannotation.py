"""The co-annotation bound: how strongly a target's known terms imply a term at t0.

Over t0's experimental corpus (every protein's closed experimental state at t0, as
the window's frame states it), the proportion of the proteins holding a known term
``k`` that also hold a term ``t`` estimates P(t | k). A known term seen on one protein
would make every term of that protein certain, so the estimate is read as the lower
end of its 95 % Wilson interval, which a term seen rarely cannot push up:

    low(t | k) = (p + z^2 / 2n - z * sqrt(p (1 - p) / n + z^2 / 4n^2)) / (1 + z^2 / n)

with ``p`` the proportion, ``n`` the proteins holding ``k`` and ``z = 1.96``. A target's
bound for ``t`` is the best ``low(t | k)`` over its known terms, in every aspect; a
target that knows nothing has bound 0.

**Anchors.** A known term held by more than :data:`ANCHOR_CAP` proteins carries little
more than ``t``'s marginal frequency, so only terms held by 1 to 1,000 proteins anchor
(the cap of the platform's ``build_go_cooccurrence``, which the laboratory read).
Bounds are kept at single precision, as the laboratory kept them.

Ported from the laboratory's ``pk_medidas.association`` (2026-11-19). Pure: numpy and
scipy's sparse matrices.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

import numpy as np
from scipy import sparse

#: A known term anchors a bound only when at most this many proteins hold it.
ANCHOR_CAP = 1000
#: The normal quantile of the bound: the lower end of a two-sided 95 % interval.
Z = 1.96


def wilson_lower_bound(successes: np.ndarray, trials: np.ndarray, z: float = Z) -> np.ndarray:
    """The lower end of the Wilson score interval of ``successes`` out of ``trials``."""
    n = np.asarray(trials, dtype=np.float64)
    p = np.asarray(successes, dtype=np.float64) / n
    z2 = z * z
    return (p + z2 / (2 * n) - z * np.sqrt(p * (1 - p) / n + z2 / (4 * n * n))) / (1 + z2 / n)


@dataclass(frozen=True)
class CoannotationBound:
    """The bound of every term given every anchor, and how many proteins hold each term.

    ``bound`` is a sparse matrix, one row per anchor (``anchor_row`` gives a term's row)
    and one column per term of ``terms``; ``holders`` counts, per term of ``terms``,
    the proteins whose closed experimental state at t0 holds it.
    """

    terms: tuple[str, ...]
    holders: np.ndarray
    anchor_row: Mapping[str, int]
    bound: sparse.csr_matrix

    def column(self) -> dict[str, int]:
        """Each term's column."""
        return {term: j for j, term in enumerate(self.terms)}

    def best(self, known: Iterable[str], columns: Sequence[int]) -> np.ndarray:
        """The best bound over the anchors among ``known``, at each of ``columns``.

        A column no anchor reaches, and every column of a target with no anchor, is 0.
        """
        rows = sorted({self.anchor_row[k] for k in known if k in self.anchor_row})
        if not rows or not columns:
            return np.zeros(len(columns), dtype=np.float64)
        picked = self.bound[rows][:, list(columns)]
        return np.asarray(picked.max(axis=0).todense(), dtype=np.float64).ravel()


def coannotation_bound(
    states: Iterable[Iterable[str]], terms: Sequence[str], cap: int = ANCHOR_CAP
) -> CoannotationBound:
    """The bound over a corpus: ``states`` holds each protein's closed experimental terms.

    A term outside ``terms`` is not counted; a protein with no term counted adds a row
    that anchors nothing.
    """
    column = {term: j for j, term in enumerate(terms)}
    rows: list[int] = []
    cols: list[int] = []
    count = 0
    for i, state in enumerate(states):
        count = i + 1
        for term in state:
            j = column.get(term)
            if j is not None:
                rows.append(i)
                cols.append(j)
    corpus = sparse.csr_matrix(
        (np.ones(len(rows), dtype=np.float32), (np.asarray(rows), np.asarray(cols))),
        shape=(count, len(terms)),
    )
    holders = np.asarray(corpus.sum(axis=0)).ravel()
    anchors = np.flatnonzero((holders > 0) & (holders <= cap))
    together = (corpus.tocsc()[:, anchors].T.tocsr() @ corpus).tocsr()
    trials = np.repeat(holders[anchors].astype(np.float64), np.diff(together.indptr))
    low = wilson_lower_bound(together.data, trials).astype(np.float32)
    bound = sparse.csr_matrix((low, together.indices, together.indptr), shape=together.shape)
    return CoannotationBound(
        terms=tuple(terms),
        holders=holders.astype(np.int64),
        anchor_row={terms[int(a)]: r for r, a in enumerate(anchors)},
        bound=bound,
    )


__all__ = ["ANCHOR_CAP", "Z", "CoannotationBound", "coannotation_bound", "wilson_lower_bound"]
