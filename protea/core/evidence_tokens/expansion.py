"""Candidate expansion (extra ``candidate_expansion``): rows below the protein's known terms.

The children and grandchildren, under the window's direct ``is_a`` and ``part_of`` edges,
of each protein's most specific known terms (the leaves of its closed t0 experimental
state, :func:`~protea.core.evidence_tokens.tokens.known_leaves`) join the rows: a term no
source proposed may still be the protein's next annotation, one step below what it is
known to do. A term already among the candidates is not added again, and a term reached
at both depths keeps the nearer.

On a fitting window the rows are those inside its benchmark pairs, with the label and the
fitting flag the trees' rows take (:func:`~protea.core.operations._calibration_fit.row_targets`,
the trees' own function): the term is among the protein's gains, and a partial-knowledge
known term, a root and a term outside the terms of interest are not fitting rows. The read
window's rows cover every aspect of every target and read no label.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping

import pandas as pd
import pyarrow as pa

#: How far below a known term the rows reach: children, then grandchildren.
DEPTHS: tuple[int, ...] = (1, 2)

EXPANDED_SCHEMA = pa.schema(
    [
        ("window", pa.string()),
        ("accession", pa.string()),
        ("aspect", pa.string()),
        ("go_id", pa.string()),
        ("depth", pa.int8()),
    ]
)
#: A fitting window's rows add the trees' label and fitting flag.
EXPANDED_FIT_SCHEMA = pa.schema([*EXPANDED_SCHEMA, ("label", pa.int8()), ("fitting", pa.bool_())])


def children_of(parents: Mapping[str, Collection[str]]) -> dict[str, set[str]]:
    """Each term's children, from each term's parents."""
    children: dict[str, set[str]] = {}
    for child, found in parents.items():
        for parent in found:
            children.setdefault(parent, set()).add(child)
    return children


def expanded_rows(
    leaves: list[tuple[str, str, str]],
    children: Mapping[str, Collection[str]],
    candidates: Collection[tuple[str, str]],
    pairs: Collection[tuple[str, str]] | None = None,
) -> pd.DataFrame:
    """The rows each leaf adds, sorted by protein, aspect and term.

    ``leaves`` are ``(protein, aspect, term)``; ``candidates`` the (protein, term) rows
    already read; ``pairs`` the (protein, aspect) pairs rows may lie in (a fitting
    window's benchmark pairs), None for every one.
    """
    depth: dict[tuple[str, str, str], int] = {}
    for protein, aspect, term in leaves:
        if pairs is not None and (protein, aspect) not in pairs:
            continue
        level = {term}
        for step in DEPTHS:
            level = {c for t in level for c in children.get(t, ())}
            for found in level:
                key = (protein, aspect, found)
                if (protein, found) not in candidates and depth.get(key, step + 1) > step:
                    depth[key] = step
    rows = sorted(depth.items())
    return pd.DataFrame(
        {
            "accession": [k[0] for k, _ in rows],
            "aspect": [k[1] for k, _ in rows],
            "go_id": [k[2] for k, _ in rows],
            "depth": pd.array([d for _, d in rows], dtype="int8"),
        }
    )


__all__ = [
    "DEPTHS",
    "EXPANDED_FIT_SCHEMA",
    "EXPANDED_SCHEMA",
    "children_of",
    "expanded_rows",
]
