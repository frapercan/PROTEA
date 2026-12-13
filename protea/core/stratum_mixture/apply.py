"""Apply the stratum mixture: each row mixed by its stratum's weights, and why.

One apply for the operation and for the method image: the rows are the union of the
members' calibrated rows on the targets (0 where a member wrote none), each with its
leaf path (:func:`~protea.core.stratum_mixture.table.leaf_path`). A row is mixed by
the weights of the deepest node the table holds on its path
(:meth:`~protea.core.stratum_mixture.table.MixtureTable.node_for`), at the fixed
rendering the table stores, and the member whose weighted probability is the largest
is the row's top contributing member. The hierarchy is restored after mixing, by the
caller, under the window's ancestry.

On a window, the path is read from the t0 side and the window's placement. Outside a
photo (the image, a visitor's sequence) :func:`path_outside_photo` reads the same key
from what a bundle carries: the t0 annotations at the cut (an accession they do not
hold is in no-knowledge), the identity of the closest truth member found by the
bundle's homology search, and the sequence's length.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from protea.core.domain.category import categories_of
from protea.core.stratum_mixture.fit import mix
from protea.core.stratum_mixture.table import (
    MixtureTable,
    Path,
    key_text,
    leaf_path,
)

#: An aspect's single-character code to its three-letter code.
_THREE_LETTER_CODE = {"F": "MFO", "P": "BPO", "C": "CCO"}


@dataclass(frozen=True)
class Mixed:
    """Each row's mixed score, the node whose weights mixed it, and its top member.

    ``top_members`` holds a member's column, or -1 when no member's weighted
    probability is above zero.
    """

    scores: np.ndarray
    nodes: np.ndarray
    top_members: np.ndarray


def mixed_scores(
    table: MixtureTable,
    probabilities: np.ndarray,
    paths: Sequence[Path],
    path_of_row: np.ndarray,
) -> Mixed:
    """Every row mixed by its stratum's weights; ``path_of_row`` indexes ``paths``."""
    c = np.asarray(probabilities, dtype=np.float64)
    if c.ndim != 2 or c.shape[1] != len(table.members):
        raise ValueError(f"the rows hold one probability per member {list(table.members)}")
    node_of_path = np.array([table.node_for(p) for p in paths], dtype=np.int64)
    nodes = (
        node_of_path[np.asarray(path_of_row, dtype=np.int64)] if c.shape[0] else node_of_path[:0]
    )
    weights = table.weights_matrix()[nodes]
    contributions = c * weights
    top = np.argmax(contributions, axis=1) if c.shape[0] else np.zeros(0, dtype=np.int64)
    if c.shape[0]:
        top[contributions.max(axis=1) <= 0.0] = -1
    return Mixed(mix(c, weights), nodes, top.astype(np.int64))


def explanation(
    table: MixtureTable, path: Path, node: int, top_member: int | None
) -> dict[str, Any]:
    """What a mixed row's explanation holds: its stratum, the level and weights used, its top member.

    ``stratum`` is the protein's leaf in the aspect, ``level`` the level whose weights
    mixed it (a node the fit did not keep reads its parent's), ``top_member`` None when
    no member's weighted probability is the row's score (a row the restoration raised).
    """
    entry = table.nodes[node]
    return {
        "stratum": key_text(path),
        "level": int(entry.weights_level),
        "weights": {
            member: round(float(w), 9) + 0.0
            for member, w in zip(table.members, entry.weights, strict=True)
        },
        "top_member": None if top_member is None or top_member < 0 else table.members[top_member],
    }


def row_explanation(
    table: MixtureTable,
    path: Path,
    node: int,
    mixed_score: float | None,
    score: float,
    top_member: int | None,
) -> dict[str, Any]:
    """A written row's explanation: :func:`explanation`, naming the top member of its own rows.

    ``mixed_score`` is the row's mixed score (None for a row the restoration added) and
    ``score`` the one written; a row whose written score is not its mixed one (the
    restoration raised or added it) names no top member. The writer explains every row
    through here, and so does :mod:`protea.core.explainers.stratum_mixture` on request.
    """
    own = mixed_score is not None and mixed_score == score
    return explanation(table, path, node, top_member if own else None)


def path_outside_photo(
    accession: str,
    aspect: str,
    t0_state: Mapping[str, Mapping[str, Collection[str]]],
    identity: float | None,
    residues: int,
) -> Path:
    """A protein's leaf read from a bundle instead of a window.

    ``t0_state`` is the closed t0 annotations at the cut by accession and aspect code (an
    accession absent from it is in no-knowledge), ``identity`` the closest truth member's
    identity as a percentage (None when the search hits none), ``residues`` the length.
    ``aspect`` is the single-character code.
    """
    category = categories_of([accession], t0_state)[(accession, aspect)].code
    return leaf_path(category, _THREE_LETTER_CODE[aspect], identity, residues)


__all__ = ["Mixed", "explanation", "mixed_scores", "path_outside_photo", "row_explanation"]
