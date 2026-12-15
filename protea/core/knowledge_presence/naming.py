"""Naming: each GO id as written, as one declared ontology names it (section 4.5).

**One naming function.** :func:`protea.core._end_ontology.named`: ``alt_id`` first, then
``replaced_by``, one step each; an obsolete successor is dropped, never followed;
``consider`` is never read; every drop is counted by reason.

**Fixed order: name, then distinct, then presence (invariant 11).** A reader names every
key's GO id under ONE ontology per (snapshot, axis) before anything is merged: two ids of
one protein that name the same term become one named key whose presence is the OR of
theirs, so no two histories of one named key overlap. November remapped after building
intervals and got 9,603 overlapping tuples.

**The naming report.** Per snapshot, under its own ontology (computed on the cluster from
the snapshot's obo file inside the store build): how many distinct ids and how many keys
each reason renamed or dropped.

Standard library only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any, Final

from protea.core._end_ontology import EndOntology, named

#: The reasons :func:`named` counts, by the suffix it gives them.
REASONS: Final[tuple[str, ...]] = ("renamed_alt_id", "renamed_replaced_by", "dropped_not_live")


def name_one(ontology: EndOntology, go_id: str) -> tuple[str | None, tuple[str, ...]]:
    """``go_id`` as ``ontology`` names it (None when dropped), and the reasons applied."""
    counts: Counter[str] = Counter()
    found = named(ontology, (go_id,), counts, "id")
    reasons = tuple(reason for reason in REASONS if counts[f"id_{reason}"])
    return (next(iter(found)) if found else None), reasons


class Namer:
    """Names under one ontology, each distinct id once, with the drops counted.

    One per (snapshot, axis): the reader keeps one for every axis it reads on, so an id is
    named the same way wherever it appears under that axis.
    """

    def __init__(self, ontology: EndOntology) -> None:
        self.ontology = ontology
        self._named: dict[str, str | None] = {}
        self.counts: Counter[str] = Counter()

    def __call__(self, go_id: str) -> str | None:
        if go_id not in self._named:
            name, reasons = name_one(self.ontology, go_id)
            self._named[go_id] = name
            for reason in reasons:
                self.counts[reason] += 1
        return self._named[go_id]

    def aspect(self, term: str) -> str:
        return self.ontology.live[term]


def naming_report(ontology: EndOntology, keys_by_id: Mapping[str, int]) -> dict[str, Any]:
    """Distinct ids and keys by reason, for the keys of one snapshot under one ontology.

    ``keys_by_id`` maps each GO id as written to how many keys hold it.
    """
    ids: Counter[str] = Counter()
    keys: Counter[str] = Counter()
    for go_id, count in keys_by_id.items():
        _name, reasons = name_one(ontology, go_id)
        for reason in reasons:
            ids[reason] += 1
            keys[reason] += int(count)
    return {
        "ids": len(keys_by_id),
        "keys": int(sum(keys_by_id.values())),
        "by_reason": {reason: {"ids": ids[reason], "keys": keys[reason]} for reason in REASONS},
    }


def named_terms(namer: Namer, go_ids: Iterable[str]) -> set[str]:
    """The named terms of several ids; dropped ones leave."""
    return {name for go_id in go_ids if (name := namer(go_id)) is not None}


__all__ = ["REASONS", "Namer", "name_one", "named_terms", "naming_report"]
