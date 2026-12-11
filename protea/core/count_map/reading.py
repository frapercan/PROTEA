"""The reading of a count map: every target scored with its witness (ADR-D65, decision 4).

A target's score for term t is the largest ``p(u, t)`` over its units, each unit
read without the target's exclusion group: the donors that share its sequence,
which are the target itself when it is a donor, its merged aliases and its
identical twins. Those donors carry exactly the target's units (units are a
function of the sequence), so for every unit of the target the group takes the
same states and the same count out.

Then, as the laboratory's reading did: the aspect's prior candidates (the
``top`` terms by base rate, scored at pi) are added, every score is floored at
pi(t) (a floored row loses its witness), the terms the target is denied at the
cut (its NOT terms and their descendants) are taken out, and the ``top`` best
terms per target are kept. Each row keeps its witness: the unit, and K and N
after the exclusion. Ported from the laboratory's ``mapa_cuentas.py``.

With ``top`` None there is no hand-fixed depth: the reading keeps every row the
evaluator can count, every term whose score, rendered with four decimals as the
evaluator reads it, is at or above the first threshold of its grid
(``GRID_FLOOR``, stated in :mod:`protea.core.term_frequency` and restated here); the
prior's candidates are then every term whose base rate passes that floor. A lower
score never counts at any threshold, so the floor changes no metric of the raw reading.

ONE TARGET ON REQUEST. :func:`target_slice` cuts one target out of the targets'
matrices, and :func:`one_target` builds the same one-row view from what the
reading-inputs file keeps of it; :func:`read` on either gives that target's rows of
the whole reading, and :func:`witness` each row's explanation. The writer stores no
explanation; :mod:`protea.core.explainers.count_map` recomputes them this way.

THE TARGETS' MATRICES. :func:`target_view` builds what a reading reads of its targets
(their units, what their exclusion takes out, their denied terms) from plain mappings,
and :func:`unit_matrix` and :func:`state_matrix` the binary matrices it is made of. The
platform's operation (``protea.core.operations.run_count_map``) and the method runtime
image (``protea.core.method_runtime.count_map``) both call them and :func:`read`, so the
two read a target the same way. This module needs numpy and scipy and nothing of the
platform's database side, which is why the floor is restated rather than imported: the
image holds this module and not the platform's term frequency, and a test holds the two
equal.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import numpy as np
import scipy.sparse as sp

#: The evaluator grid's first threshold, :data:`protea.core.term_frequency.GRID_FLOOR`,
#: restated so the image need not hold the platform's term frequency (see the module
#: docstring); ``tests/test_method_runtime_count_map.py`` holds the two equal.
GRID_FLOOR = 0.01
#: The best terms kept per target and aspect, and the prior's candidates.
TOP = 100
#: How many support entries one chunk of pairs may expand to.
CHUNK_SUPPORT = 30_000_000


def first_score_rendered_at_or_above(floor: float) -> float:
    """The smallest float whose four-decimal rendering (``'%.4f'``) is at or above ``floor``.

    The rendering rounds the exact binary value to the nearest four-decimal number,
    so it reaches ``floor`` (a four-decimal number) exactly when the value exceeds
    ``floor - 0.00005``; no float sits on that decimal boundary. Comparing scores
    with this cut is the rendering's own rule without rendering millions of them.
    """
    boundary = Decimal(repr(floor)) - Decimal("0.00005")
    cut = float(boundary)
    while Decimal(cut) <= boundary:
        cut = math.nextafter(cut, math.inf)
    while Decimal(math.nextafter(cut, -math.inf)) > boundary:
        cut = math.nextafter(cut, -math.inf)
    return cut


#: Scores at or above this render at or above ``GRID_FLOOR``; lower ones below it.
FLOOR_CUT = first_score_rendered_at_or_above(GRID_FLOOR)


@dataclass(frozen=True)
class CountMap:
    """One aspect's map: K (units x terms), N per unit, pi per term and m."""

    counts: sp.csr_matrix
    carried: np.ndarray
    base_rate: np.ndarray
    strength: float


@dataclass(frozen=True)
class Targets:
    """One aspect's targets: their units, what their exclusion group takes out, their denied terms.

    ``units`` (targets x units) is binary; ``excluded`` (targets x terms) sums the
    states of the aspect's donors that share the target's sequence, ``excluded_n``
    counts them; ``denied`` (targets x terms) marks the NOT terms at the cut and
    their descendants.
    """

    units: sp.csr_matrix
    excluded: sp.csr_matrix
    excluded_n: np.ndarray
    denied: sp.csr_matrix


@dataclass(frozen=True)
class Rows:
    """Scored rows: target and term indices, score, and the witness (unit -1 is the prior)."""

    target: np.ndarray
    term: np.ndarray
    score: np.ndarray
    unit: np.ndarray
    k: np.ndarray
    n: np.ndarray

    def take(self, index: np.ndarray) -> Rows:
        return Rows(*(getattr(self, f)[index] for f in _FIELDS))

    def __len__(self) -> int:
        return len(self.target)


_FIELDS = ("target", "term", "score", "unit", "k", "n")


def concat(parts: list[Rows]) -> Rows:
    if not parts:
        return Rows(*(np.zeros(0, d) for d in (np.int64, np.int64, float, np.int64, float, float)))
    return Rows(*(np.concatenate([getattr(p, f) for p in parts]) for f in _FIELDS))


def _chunks(indptr: np.ndarray, lens: np.ndarray) -> Iterator[tuple[int, int]]:
    """Pair ranges cut at target boundaries, each expanding to about ``CHUNK_SUPPORT`` entries."""
    cum = np.concatenate([[0], np.cumsum(lens)])
    lo = 0
    for i in range(1, len(indptr)):
        end = int(indptr[i])
        if end > lo and cum[end] - cum[lo] > CHUNK_SUPPORT:
            yield lo, end
            lo = end
    if int(indptr[-1]) > lo:
        yield lo, int(indptr[-1])


def _scored(cmap: CountMap, targets: Targets, q_c: np.ndarray, u_c: np.ndarray) -> Rows:
    """The best unit per (target, term) over a chunk of (target, unit) pairs."""
    pi, m, terms = cmap.base_rate, cmap.strength, cmap.counts.shape[1]
    kept = (cmap.counts[u_c] - targets.excluded[q_c]).tocsr()
    kept.eliminate_zeros()  # a term every carrier of which is excluded drops out
    kept.sort_indices()
    if kept.nnz and kept.data.min() < 0:
        raise ValueError("an exclusion took out more than its unit counted")
    r_ = np.repeat(np.arange(len(u_c)), np.diff(kept.indptr))
    t_ = kept.indices.astype(np.int64)
    k_ = kept.data
    n_ = (cmap.carried[u_c] - targets.excluded_n[q_c])[r_]
    v_ = (k_ + m * pi[t_]) / (n_ + m)
    key = q_c[r_] * terms + t_
    o = np.lexsort((-v_, key))
    first = o[np.r_[True, key[o][1:] != key[o][:-1]]] if len(o) else o
    return Rows(q_c[r_][first], t_[first], v_[first], u_c[r_][first], k_[first], n_[first])


def _prior(base_rate: np.ndarray, top: int | None) -> np.ndarray:
    """The prior's candidate terms: the ``top`` by base rate, or every one past the grid floor."""
    if top is None:
        return np.flatnonzero(base_rate >= FLOOR_CUT)
    return np.argsort(-base_rate, kind="stable")[:top]


def _with_prior(part: Rows, qs: np.ndarray, base_rate: np.ndarray, top: int | None) -> Rows:
    """The prior's candidates added and every score floored at pi; ties keep the unit's row."""
    prior = _prior(base_rate, top)
    nan = np.full(len(qs) * len(prior), np.nan)
    candidates = Rows(
        np.repeat(qs, len(prior)),
        np.tile(prior, len(qs)),
        base_rate[np.tile(prior, len(qs))],
        np.full(len(qs) * len(prior), -1, dtype=np.int64),
        nan,
        nan.copy(),
    )
    floor = base_rate[part.term]
    low = part.score < floor
    part = Rows(
        part.target,
        part.term,
        np.where(low, floor, part.score),
        np.where(low, -1, part.unit),
        np.where(low, np.nan, part.k),
        np.where(low, np.nan, part.n),
    )
    both = concat([part, candidates])
    o = np.lexsort((-both.score, both.term, both.target))  # stable: the unit's row first on a tie
    key = both.target[o] * (len(base_rate) + 1) + both.term[o]
    return both.take(o[np.r_[True, key[1:] != key[:-1]]] if len(o) else o)


def _finish(
    part: Rows, qs: np.ndarray, cmap: CountMap, denied: np.ndarray, top: int | None
) -> Rows:
    """Prior and floor, the denied terms out, the ``top`` best per target (or all past the grid floor)."""
    if top is None:  # a unit row below the floor ends floored to a prior candidate, or out
        part = part.take(np.flatnonzero(part.score >= FLOOR_CUT))
    rows = _with_prior(part, qs, cmap.base_rate, top)
    terms = cmap.counts.shape[1]
    if len(denied):
        key = rows.target * terms + rows.term
        hit = np.minimum(np.searchsorted(denied, key), len(denied) - 1)
        rows = rows.take(np.flatnonzero(denied[hit] != key))
    if top is None:
        rows = rows.take(np.flatnonzero(rows.score >= FLOOR_CUT))
        return rows.take(np.lexsort((rows.term, -rows.score, rows.target)))
    o = np.lexsort((rows.term, -rows.score, rows.target))
    target = rows.target[o]
    starts = np.r_[0, np.flatnonzero(target[1:] != target[:-1]) + 1] if len(o) else o
    rank = np.arange(len(o)) - np.repeat(starts, np.diff(np.r_[starts, len(o)]))
    return rows.take(o[rank < top])


def unit_matrix(md5s: list[str], units: Mapping[str, np.ndarray], n_units: int) -> sp.csr_matrix:
    """Rows x units, binary: each row carries the units of its md5 (none when the bank has none)."""
    rows = [np.full(len(units.get(m, ())), i, dtype=np.int64) for i, m in enumerate(md5s)]
    cols = [np.asarray(units.get(m, ()), dtype=np.int64) for m in md5s]
    r = np.concatenate(rows) if rows else np.zeros(0, np.int64)
    c = np.concatenate(cols) if cols else np.zeros(0, np.int64)
    return sp.csr_matrix((np.ones(len(r)), (r, c)), shape=(len(md5s), n_units))


def state_matrix(
    proteins: list[str], sets: Mapping[str, Iterable[str]], index: Mapping[str, int]
) -> sp.csr_matrix:
    """Proteins x columns, binary: each protein's terms that are columns of the aspect."""
    r, c = [], []
    for i, protein in enumerate(proteins):
        cols = sorted({index[t] for t in sets.get(protein, ()) if t in index})
        r.extend([i] * len(cols))
        c.extend(cols)
    return sp.csr_matrix(
        (np.ones(len(r)), (np.asarray(r, np.int64), np.asarray(c, np.int64))),
        shape=(len(proteins), len(index)),
    )


def target_view(
    target_side: tuple[list[str], list[str]],
    donor_side: tuple[list[str], sp.csr_matrix],
    units: tuple[Mapping[str, np.ndarray], int],
    denied_side: tuple[Mapping[str, Iterable[str]], Mapping[str, int]],
    targets: list[str],
) -> Targets:
    """The targets' units, what their own exclusion takes out, and their denied terms.

    ``target_side`` is (each target's md5, the key its exclusion matches) and
    ``donor_side`` (each donor's key, the donors' states): the key is the md5 when
    the exclusion is by sequence and the accession when it is by accession.
    ``units`` is (md5 -> units, the number of units) and ``denied_side`` (each
    protein's denied terms, the aspect's column of each term).
    """
    target_md5, target_key = target_side
    donor_key, states = donor_side
    by_key: dict[str, list[int]] = {}
    for i, k in enumerate(donor_key):
        by_key.setdefault(k, []).append(i)
    pick_r, pick_c = [], []
    for i, k in enumerate(target_key):
        for d in by_key.get(k, ()):
            pick_r.append(i)
            pick_c.append(d)
    pick = sp.csr_matrix(
        (np.ones(len(pick_r)), (np.asarray(pick_r, np.int64), np.asarray(pick_c, np.int64))),
        shape=(len(targets), len(donor_key)),
    )
    excluded = (pick @ states).tocsr()
    excluded_n = np.asarray(pick.sum(1)).ravel()
    negatives, index = denied_side
    denied = state_matrix(targets, negatives, index)
    return Targets(unit_matrix(target_md5, units[0], units[1]), excluded, excluded_n, denied)


def read(cmap: CountMap, targets: Targets, top: int | None = TOP) -> Rows:
    """Every target's ``top`` best terms of the aspect (every one past the grid floor when None)."""
    units = targets.units.tocsr()
    units.sort_indices()
    terms = cmap.counts.shape[1]
    dn = targets.denied.tocoo()
    denied = np.sort(dn.row.astype(np.int64) * terms + dn.col.astype(np.int64))
    q_of = np.repeat(np.arange(units.shape[0], dtype=np.int64), np.diff(units.indptr))
    u_of = units.indices.astype(np.int64)
    lens = np.diff(cmap.counts.indptr)[u_of]
    parts = []
    for lo, hi in _chunks(units.indptr, lens):
        part = _scored(cmap, targets, q_of[lo:hi], u_of[lo:hi])
        parts.append(_finish(part, np.unique(q_of[lo:hi]), cmap, denied, top))
    without = np.setdiff1d(np.arange(units.shape[0]), np.unique(q_of))
    if len(without):
        parts.append(_finish(concat([]), without, cmap, denied, top))
    return concat(parts)


def target_slice(targets: Targets, index: int) -> Targets:
    """Target ``index`` alone, as a one-row :class:`Targets` that :func:`read` reads as it read it.

    A target's rows depend on its own row of each matrix and on nothing of the other
    targets': :func:`read` cuts its chunks at target boundaries, and every step after
    the pairs (the best unit per term, the prior, the floor, the denied terms, the
    depth) is per target. So reading this slice gives the target's rows of the whole
    reading, bit for bit, in the same order and with the same witnesses.
    """
    return Targets(
        targets.units.tocsr()[index : index + 1],
        targets.excluded.tocsr()[index : index + 1],
        np.asarray(targets.excluded_n[index : index + 1], dtype=np.float64),
        targets.denied.tocsr()[index : index + 1],
    )


def one_target(
    shape: tuple[int, int],
    units: np.ndarray,
    excluded: tuple[np.ndarray, np.ndarray, float],
    denied: np.ndarray,
) -> Targets:
    """One target's :class:`Targets` from its stored row; ``shape`` is (units, terms) of the map.

    ``units`` are its unit columns, ``excluded`` the term columns and states its
    exclusion group sums with the group's count, and ``denied`` its denied term
    columns: the row :func:`target_slice` cuts, as the reading-inputs file keeps it.
    """
    n_units, n_terms = shape
    terms, states, count = excluded

    def row(columns: np.ndarray, data: np.ndarray, width: int) -> sp.csr_matrix:
        indptr = np.asarray([0, len(columns)], dtype=np.int64)
        return sp.csr_matrix((data, np.asarray(columns, dtype=np.int64), indptr), shape=(1, width))

    return Targets(
        row(units, np.ones(len(units)), n_units),
        row(terms, np.asarray(states, dtype=np.float64), n_terms),
        np.asarray([count], dtype=np.float64),
        row(denied, np.ones(len(denied)), n_terms),
    )


def witness(cmap: CountMap, rows: Rows, i: int) -> dict[str, Any]:
    """Row ``i``'s explanation: its unit, K and N, the strength and the base rate; or the prior.

    The payload ``run_count_map`` stored per row while it wrote explanations, and the
    one :mod:`protea.core.explainers.count_map` computes now that it writes none.
    """
    pi = float(cmap.base_rate[int(rows.term[i])])
    unit = int(rows.unit[i])
    if unit < 0:
        return {"prior": True, "base_rate": pi}
    return {
        "unit": unit,
        "k": float(rows.k[i]),
        "n": float(rows.n[i]),
        "strength": cmap.strength,
        "base_rate": pi,
    }


def ranks(rows: Rows) -> np.ndarray:
    """Each row's rank within its target, from 1, in the reading's order (score down, then term)."""
    order = np.lexsort((rows.term, -rows.score, rows.target))
    target = rows.target[order]
    starts = np.r_[0, np.flatnonzero(target[1:] != target[:-1]) + 1] if len(order) else order
    rank = np.empty(len(order), dtype=np.int64)
    rank[order] = np.arange(len(order)) - np.repeat(starts, np.diff(np.r_[starts, len(order)])) + 1
    return rank


__all__ = [
    "CHUNK_SUPPORT",
    "FLOOR_CUT",
    "GRID_FLOOR",
    "TOP",
    "CountMap",
    "Rows",
    "Targets",
    "concat",
    "first_score_rendered_at_or_above",
    "one_target",
    "ranks",
    "read",
    "state_matrix",
    "target_slice",
    "target_view",
    "unit_matrix",
    "witness",
]
