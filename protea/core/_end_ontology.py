"""One end's ontology as LAFA reads it, and how that end names an id: no database.

Split from :mod:`protea.core._own_graph_frame_data`, which reads the ontology from the
store, and from :mod:`protea.core.own_graph_frame`, which builds a window's truth with
it, so that a reader that only names ids under an end's ontology, as the literal
term frequency does (:mod:`protea.core.term_frequency`), imports neither the
database nor the evaluator. Both modules re-export the two names.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class EndOntology:
    """One end's ontology, read the way LAFA reads that end's go-basic.

    ``live`` maps every non-obsolete id to its aspect (``P``, ``F`` or ``C``).
    ``parents`` holds the ``is_a`` and ``part_of`` edges between two live terms
    of one aspect, the only edges LAFA propagates through. ``alt_ids`` and
    ``replaced_by`` are the two ways the ontology names an id it no longer uses
    as a primary one.
    """

    live: Mapping[str, str]
    parents: Mapping[str, frozenset[str]]
    alt_ids: Mapping[str, str]
    replaced_by: Mapping[str, str]


def named(
    ontology: EndOntology, go_ids: Iterable[str], counts: Counter[str], kind: str
) -> set[str]:
    """Step 2: each id as this end's ontology names it; what it cannot name is dropped.

    The two renamings run in LAFA's order and one step each: ``alt_id`` first,
    then ``replaced_by``. A secondary id of an obsolete term therefore reaches
    the successor, and a successor that is itself obsolete is dropped, not
    followed. ``counts`` gains one per renaming and per drop, under ``kind``.
    """
    out: set[str] = set()
    for raw in go_ids:
        go_id = ontology.alt_ids.get(raw, raw)
        if go_id != raw:
            counts[f"{kind}_renamed_alt_id"] += 1
        successor = ontology.replaced_by.get(go_id)
        if successor is not None:
            go_id = successor
            counts[f"{kind}_renamed_replaced_by"] += 1
        if go_id in ontology.live:
            out.add(go_id)
        else:
            counts[f"{kind}_dropped_not_live"] += 1
    return out


__all__ = ["EndOntology", "named"]
