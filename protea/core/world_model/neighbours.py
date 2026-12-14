"""The neighbour lists of the world model's neighbours front: the platform's search over a cut's donors.

The neighbours front reads, per query and aspect, the donors a search ranks nearest by the
sequence vectors (block design 3.4). The export computes the lists of the training members
and the window's targets (``neighbours.parquet``); a method image computes them for a query
the export never saw, with this same function over the donor pool its bundle carries, so a
query searched by both gets the same list.

- **The donors.** Per aspect, the members of the cut's level-1 breadth set (the export's
  ``donor_set_id``) that hold a closed experimental state in the aspect, in accession order
  (codepoints): :class:`DonorPool`.
- **The search.** protea-method's exact ``search_knn`` (backend ``numpy``, cosine over unit
  rows, :data:`SEARCH`), one search per aspect over the aspect's whole pool, the one the
  platform's transfer runs: the order of the pool and the query never change a neighbour.
- **The query leaves by accession.** A query that is a donor itself is never its own
  neighbour: the search asks one neighbour more and drops the query's own accession, as the
  transfer's self-exclusion by accession does (``drop_self``, rule ``accession``).
- **Twins stay.** A donor of the query's own sequence (an equal sequence md5) under another
  accession is kept and flagged; what a training example does with it is the example
  builder's rule (:mod:`protea.core.world_model.examples.twins`).
- **The depth** is the declared retrieval depth (``neighbour_depth``, 30 on the toy).

The table's columns are those :func:`protea.core.world_model.files.neighbour_lists` reads:
``accession``, ``aspect``, ``rank`` (from 0), ``donor_accession``, ``cosine_distance``
(1 - cosine) and ``twin``, ordered by accession, aspect (P, F, C) and rank. numpy and
pyarrow; protea-method is imported when a search runs.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pyarrow as pa

from protea.core.world_model.files import ASPECT_CODES

#: The search the lists come from, recorded with them.
SEARCH: dict[str, Any] = {
    "library": "protea-method search_knn",
    "backend": "numpy",
    "metric": "cosine",
    "vectors": "float32 unit rows of the configuration's stored vectors",
    "pool": "per aspect, the donors holding a closed experimental state in it, accession order",
    "self_exclusion": "accession",
    "twins": "kept, flagged by an equal sequence md5",
}
#: The columns of ``neighbours.parquet``.
COLUMNS: tuple[str, ...] = (
    "accession",
    "aspect",
    "rank",
    "donor_accession",
    "cosine_distance",
    "twin",
)


def unit_rows(vectors: np.ndarray) -> np.ndarray:
    """float32 rows scaled to unit length; a zero row stays zero."""
    rows = np.asarray(vectors, dtype=np.float32)
    norms = np.linalg.norm(rows, axis=1, keepdims=True)
    return np.divide(rows, norms, out=np.zeros_like(rows), where=norms > 0)


@dataclass(frozen=True)
class DonorPool:
    """A cut's donors: accession order, their sequences, unit vectors and aspects held.

    ``aspects`` (donors, 3) bool: whether the donor holds a closed experimental state in P,
    F and C.
    """

    accessions: tuple[str, ...]
    md5s: tuple[str, ...]
    vectors: np.ndarray
    aspects: np.ndarray

    def __post_init__(self) -> None:
        if list(self.accessions) != sorted(set(self.accessions)):
            raise ValueError("a donor pool is in strictly ascending accession order")
        n = len(self.accessions)
        if len(self.md5s) != n or len(self.vectors) != n or self.aspects.shape != (n, 3):
            raise ValueError("a donor pool's sequences, vectors and aspects are one per donor")

    @classmethod
    def of(
        cls,
        donors: dict[str, str],
        vectors: dict[str, np.ndarray],
        aspects_held: dict[str, set[int]],
    ) -> DonorPool:
        """The pool of ``donors`` (accession -> md5), their vectors by md5 and the aspects
        (0 P, 1 F, 2 C) each holds a closed state in; a donor without a vector is refused."""
        order = tuple(sorted(donors))
        missing = [a for a in order if donors[a] not in vectors]
        if missing:
            raise ValueError(f"{len(missing)} donors have no vector (first {missing[:3]})")
        matrix = (
            unit_rows(np.stack([vectors[donors[a]] for a in order]))
            if order
            else np.zeros((0, 0), dtype=np.float32)
        )
        held = np.zeros((len(order), 3), dtype=bool)
        for i, accession in enumerate(order):
            for aspect in aspects_held.get(accession, ()):
                held[i, int(aspect)] = True
        return cls(order, tuple(donors[a] for a in order), matrix, held)

    def per_aspect(self) -> list[int]:
        """The donors of each aspect's pool."""
        return [int(n) for n in self.aspects.sum(0)]


def _search(queries: np.ndarray, pool: np.ndarray, names: list[str], k: int) -> list:
    from protea_method.knn_search import search_knn

    return search_knn(
        queries, pool, names, k=k, metric="cosine", backend="numpy", pre_normalized=True
    )


def neighbour_table(
    queries: Sequence[str],
    query_md5s: Sequence[str],
    query_vectors: np.ndarray,
    pool: DonorPool,
    depth: int,
) -> pa.Table:
    """The ranked donors of every query and aspect, as ``neighbours.parquet`` holds them."""
    if depth < 1:
        raise ValueError(f"the neighbour depth is a positive count, not {depth}")
    if not (len(queries) == len(query_md5s) == len(query_vectors)):
        raise ValueError("one sequence and one vector per query")
    units = unit_rows(query_vectors)
    found: list[tuple[str, int, int, str, float, bool]] = []
    for a in range(len(ASPECT_CODES)):
        bank = np.flatnonzero(pool.aspects[:, a])
        if not len(bank) or not len(queries):
            continue
        names = [pool.accessions[i] for i in bank]
        md5_of = {pool.accessions[i]: pool.md5s[i] for i in bank}
        hits = _search(units, pool.vectors[bank], names, min(depth + 1, len(bank)))
        for accession, md5, row in zip(queries, query_md5s, hits, strict=True):
            kept = [(name, float(d)) for name, d in row if name != accession][:depth]
            for rank, (name, distance) in enumerate(kept):
                found.append((accession, a, rank, name, distance, md5_of[name] == md5))
    found.sort(key=lambda r: (r[0], r[1], r[2]))
    return pa.table(
        {
            "accession": pa.array([r[0] for r in found], pa.string()),
            "aspect": pa.array([ASPECT_CODES[r[1]] for r in found], pa.string()),
            "rank": pa.array([r[2] for r in found], pa.int16()),
            "donor_accession": pa.array([r[3] for r in found], pa.string()),
            "cosine_distance": pa.array([r[4] for r in found], pa.float64()),
            "twin": pa.array([r[5] for r in found], pa.bool_()),
        }
    )


def coverage(table: pa.Table, queries: Sequence[str]) -> dict[str, int]:
    """Queries with at least one neighbour per aspect, and the rows."""
    accessions = table.column("accession").to_pylist()
    aspects = table.column("aspect").to_pylist()
    asked = set(queries)
    out = {
        f"queries_with_{code}": len(
            {q for q, s in zip(accessions, aspects, strict=True) if s == code and q in asked}
        )
        for code in ASPECT_CODES
    }
    return {"queries": len(asked), **out, "rows": table.num_rows}


__all__ = [
    "COLUMNS",
    "SEARCH",
    "DonorPool",
    "coverage",
    "neighbour_table",
    "unit_rows",
]
