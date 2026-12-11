"""The codes of the source ``typed_relation_profile``: a GO release's typed relational profile.

A release's full ``go.obo`` keeps every relation between live terms (``is_a``, ``part_of``,
``has_part``, the three ``regulates``, ``occurs_in``, ``happens_during``, ``ends_during``),
and some of its edges cross aspects. The source describes each live term ``t`` by typed
features over the hierarchy ``H`` (``is_a`` and ``part_of`` inside an aspect, closed by
reachability, the term itself included), as the laboratory's ``terms/typed.py`` at
``e2ea695`` does:

- ``(hierarchy, a)`` for every ``a`` in ``H*(t)``: its ancestors, as anc2vec's;
- ``(r, u)`` for every other edge ``t -r-> v`` (the regulates family, ``has_part``,
  ``occurs_in``, the temporal relations, and an ``is_a`` or ``part_of`` edge that crosses
  aspects, named ``<relation>_cross``) and every ``u`` in ``H*(v)``;
- ``(r^-1, u)`` for every edge ``w -r-> t`` and every ``u`` in ``H*(w)``.

The term by feature matrix (0 or 1) gets positive pointwise mutual information with
context smoothing (``alpha`` 0.75), and a truncated singular value decomposition of at most
512 values gives each term ``U S^(1/2)``, each column's largest component positive (the
decomposition leaves the signs open); columns past the rank stay zero, and the rank kept is
recorded. A softmax over a term's typed features, which a typed anc2vec would train,
factorises the same shifted mutual information implicitly (Levy and Goldberg, 2014; Qiu
and others, 2018, for graph embeddings); here it is explicit and deterministic.

numpy and scipy only.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import scipy.sparse as sp
from scipy.sparse.linalg import svds

from protea.core.term_codes.ontology import (
    HIERARCHY_RELATIONS,
    OntologyGraph,
    OntologyRelations,
    ontology_graph,
)

__all__ = [
    "CONTEXT_SMOOTHING",
    "PROFILE_DIMENSION",
    "TypedRelationProfile",
    "typed_relation_codes",
    "typed_relation_profile",
]

#: The most singular values kept, and the smoothing of the features' counts.
PROFILE_DIMENSION = 512
CONTEXT_SMOOTHING = 0.75


@dataclass(frozen=True, eq=False)
class TypedRelationProfile:
    """The hierarchy's graph, the live terms by typed features matrix and its blocks.

    Block ``b`` of the columns is ``[b * n, (b + 1) * n)``: ``hierarchy`` first, then each
    typed relation and its reciprocal (``<relation>^-1``), relations in ascending name.
    """

    graph: OntologyGraph
    matrix: sp.csr_matrix
    blocks: tuple[str, ...]

    def block_entries(self) -> dict[str, int]:
        """Each block's count of features set."""
        columns = self.matrix.tocsc()
        n = self.graph.n
        return {
            name: int(columns[:, i * n : (i + 1) * n].nnz) for i, name in enumerate(self.blocks)
        }


def typed_relation_profile(relations: OntologyRelations) -> TypedRelationProfile:
    """The live terms' typed relational profile over the release's relations."""
    graph = ontology_graph(relations, HIERARCHY_RELATIONS, across_aspects=False)
    n, index = graph.n, graph.index
    typed: dict[str, list[tuple[int, int]]] = {}
    for child, parent, relation in relations.edges:
        c, p = index.get(child), index.get(parent)
        if c is None or p is None or c == p:
            continue
        if relation in HIERARCHY_RELATIONS and graph.aspects[c] == graph.aspects[p]:
            continue  # inside the hierarchy already
        name = relation if relation not in HIERARCHY_RELATIONS else f"{relation}_cross"
        typed.setdefault(name, []).append((c, p))
    hierarchy = graph.ancestors.astype(np.float32).tocsr()
    blocks, names = [hierarchy], ["hierarchy"]
    for name in sorted(typed):
        pairs = np.array(typed[name])
        edges = sp.csr_matrix(
            (np.ones(len(pairs), dtype=np.float32), (pairs[:, 0], pairs[:, 1])), shape=(n, n)
        )
        blocks += [edges @ hierarchy, edges.T.tocsr() @ hierarchy]
        names += [name, f"{name}^-1"]
    matrix = sp.hstack(blocks, format="csr")
    matrix.data[:] = 1.0
    return TypedRelationProfile(graph, matrix, tuple(names))


def typed_relation_codes(
    profile: TypedRelationProfile,
    dimension: int = PROFILE_DIMENSION,
    context_smoothing: float = CONTEXT_SMOOTHING,
    seed: int = 0,
) -> tuple[np.ndarray, int]:
    """``U S^(1/2)`` of the truncated decomposition of the profile's positive mutual
    information, ``(n, dimension)`` float32, and the rank kept (at most ``dimension``)."""
    counts = profile.matrix.tocoo()
    row_totals = np.asarray(counts.sum(1)).ravel()
    column_totals = np.asarray(counts.sum(0)).ravel()
    total = row_totals.sum()
    smoothed = column_totals**context_smoothing
    smoothed = smoothed / smoothed.sum() * total
    information = np.log(counts.data * total / (row_totals[counts.row] * smoothed[counts.col]))
    keep = information > 0
    positive = sp.csr_matrix(
        (information[keep], (counts.row[keep], counts.col[keep])), shape=counts.shape
    )
    used = np.flatnonzero(np.asarray((positive != 0).sum(0)).ravel())
    positive = positive[:, used]
    rank = min(dimension, min(positive.shape) - 1)
    if rank < 1:
        raise ValueError("the typed relational profile is too small to decompose")
    left, values, _ = svds(positive, k=rank, random_state=seed)
    order = np.argsort(-values)
    left = left[:, order]
    # The decomposition leaves each singular vector's sign open, and scipy releases choose
    # differently; each column's largest component is made positive, as the space
    # statistics' eigenvectors are, so the codes do not depend on the solver's choice.
    signs = np.sign(left[np.argmax(np.abs(left), axis=0), np.arange(rank)])
    left = left * np.where(signs == 0.0, 1.0, signs)
    codes = np.zeros((counts.shape[0], dimension), dtype=np.float32)
    codes[:, :rank] = left * np.sqrt(values[order])
    return codes, int(rank)
