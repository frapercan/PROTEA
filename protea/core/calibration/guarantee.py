"""The coverage guarantee: the recipe's last step raises each protein's best unknown term.

Rule ``raise_best_unknown_term_to_declared_threshold``. Per target and aspect, from
the window's t0 side alone:

1. The cell is the t0 category in the aspect (never the evaluator's), and its
   declared threshold ``tau*_c`` the one the recipe's fit declared for it.
2. The candidates ``U(p)``: the set's terms of the aspect, without the roots, the
   terms the protein already holds in its closed t0 experimental state (the
   partial-knowledge known terms) and the terms not alive in the t0 graph.
3. If the best of ``U(p)``, as the evaluator reads it (written with four decimals,
   :func:`written`), is below ``tau*_c``, it is raised to ``g4``
   (:func:`written_threshold`) and flagged ``forced``; its ancestors take
   ``max(own, g4)``, so the set stays hierarchy-consistent. A score of 0.06003 is
   written ``0.0600`` and does not count at the grid's element for 0.06, so it is
   raised although it is numerically above it.
4. If ``U(p)`` is empty, the reserve set's best eligible term (the term frequency
   set, by the same rule) is forced at ``g4`` and flagged ``reserve``.

Never to 1: a forced term sits on the threshold, which lies near half the optimal
F. **Why ``g4``.** The evaluator reads a score written as ``'%.4f'`` and counts it at
a threshold ``tau`` when it is at least the grid's element for ``tau``; the grid's
element for 0.06 is 0.060000000000000005, so a score written ``0.0600`` would not
count there. ``g4`` is the smallest four-decimal value at or above the element, so
the forced term counts at ``tau*_c`` and at no higher element of the grid.

Every adoption comparison reads arms without the guarantee; its own comparison (the
recipe with it against the same recipe without it) reports its cost.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

#: The rule's name, as a payload names it (B42).
GUARANTEE_RULE = "raise_best_unknown_term_to_declared_threshold"
#: The flags of a row the guarantee wrote (B42).
FORCED = "forced"
RESERVE = "reserve"

#: The digits the evaluator writes a score with.
WRITTEN_DECIMALS = 4


def written(score: float) -> float:
    """A score as the evaluator reads it: written with :data:`WRITTEN_DECIMALS` digits."""
    return float(f"{score:.{WRITTEN_DECIMALS}f}")


def written_threshold(tau: float) -> float:
    """``g4``: the smallest four-decimal value whose written form the evaluator counts at ``tau``."""
    scale = 10**WRITTEN_DECIMALS
    k = max(0, math.floor(tau * scale) - 1)
    while float(f"{k / scale:.{WRITTEN_DECIMALS}f}") < tau:
        k += 1
    return float(f"{k / scale:.{WRITTEN_DECIMALS}f}")


@dataclass(frozen=True)
class TargetFacts:
    """What the guarantee reads of the window's t0 side: cells, thresholds, t0 state and live terms.

    ``t0_state`` is each protein's closed t0 experimental state by aspect code (the
    terms a method may know it holds), as :func:`protea.core.t0_category.t0_side` reads it.
    """

    cell_of: Mapping[tuple[str, str], str]
    taus: Mapping[str, float]
    t0_state: Mapping[str, Mapping[str, Collection[str]]]
    aspect_of: Mapping[str, str]
    ancestors_of: Callable[[str], frozenset[str]]
    roots: frozenset[str]

    def eligible(self, accession: str, aspect: str, terms: Mapping[str, float]) -> dict[str, float]:
        """The terms of ``aspect`` the protein may be forced to: alive, not a root, not known."""
        known = (self.t0_state.get(accession) or {}).get(aspect, ())
        return {
            term: score
            for term, score in terms.items()
            if self.aspect_of.get(term) == aspect and term not in self.roots and term not in known
        }


@dataclass
class GuaranteeResult:
    """The rows after the guarantee, the flag of each forced row, and the counts."""

    rows: dict[str, dict[str, float]]
    flags: dict[tuple[str, str], str] = field(default_factory=dict)
    counts: dict[str, Any] = field(default_factory=dict)


def _best(terms: Mapping[str, float]) -> tuple[str, float]:
    """The best term: the highest score, the smallest id on ties."""
    term = min(terms, key=lambda t: (-terms[t], t))
    return term, terms[term]


def _raise(rows: dict[str, float], term: str, value: float, facts: TargetFacts) -> tuple[int, int]:
    """``term`` to ``value`` and its ancestors to ``max(own, value)``: ancestors raised and added."""
    rows[term] = value
    raised = added = 0
    for ancestor in sorted(facts.ancestors_of(term) - {term}):
        own = rows.get(ancestor)
        if own is None:
            added += 1
        elif own < value:
            raised += 1
        else:
            continue
        rows[ancestor] = value
    return raised, added


#: What the guarantee counts per pair, overall and per cell.
_TALLIES: tuple[str, ...] = (
    "pairs",
    "covered",
    FORCED,
    RESERVE,
    "uncovered",
    "without_a_threshold",
)


def apply_guarantee(
    rows: Mapping[str, Mapping[str, float]],
    reserve: Mapping[str, Mapping[str, float]],
    targets: tuple[str, ...],
    facts: TargetFacts,
) -> GuaranteeResult:
    """The guarantee over ``targets``: ``rows`` and ``reserve`` are each target's term scores.

    Every (target, aspect) of ``facts.cell_of`` is a pair; a pair whose cell declares no
    threshold is counted (``without_a_threshold``) and left as it is. The counts are
    kept overall and per cell.
    """
    out = {target: dict(rows.get(target) or {}) for target in targets}
    result = GuaranteeResult(rows=out)
    counts = dict.fromkeys((*_TALLIES, "ancestors_raised", "ancestors_added"), 0)
    per_cell: dict[str, dict[str, int]] = {}
    aspects_of: dict[str, list[str]] = {}
    for target, aspect in facts.cell_of:
        aspects_of.setdefault(target, []).append(aspect)
    for target in targets:
        for aspect in sorted(aspects_of.get(target, ())):
            cell = facts.cell_of[(target, aspect)]
            tally = per_cell.setdefault(cell, dict.fromkeys(_TALLIES, 0))
            for found in (counts, tally):
                found["pairs"] += 1
            tau = facts.taus.get(cell)
            if tau is None:
                for found in (counts, tally):
                    found["without_a_threshold"] += 1
                continue
            g4 = written_threshold(tau)
            candidates = facts.eligible(target, aspect, out[target])
            if candidates:
                term, score = _best(candidates)
                if written(score) >= tau:
                    for found in (counts, tally):
                        found["covered"] += 1
                    continue
                flag = FORCED
            else:
                spare = facts.eligible(target, aspect, reserve.get(target) or {})
                if not spare:
                    for found in (counts, tally):
                        found["uncovered"] += 1
                    continue
                term, _ = _best(spare)
                flag = RESERVE
            raised, added = _raise(out[target], term, g4, facts)
            result.flags[(target, term)] = flag
            for found in (counts, tally):
                found[flag] += 1
            counts["ancestors_raised"] += raised
            counts["ancestors_added"] += added
    result.counts = {**counts, "cells": per_cell}
    return result


__all__ = [
    "FORCED",
    "GUARANTEE_RULE",
    "RESERVE",
    "WRITTEN_DECIMALS",
    "GuaranteeResult",
    "TargetFacts",
    "apply_guarantee",
    "written",
    "written_threshold",
]
