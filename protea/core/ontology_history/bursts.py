"""Bursts of ontology events, named by a description-length rule, and the declared seams.

**The rule (the knowledge-state design, 5.12, as the addendum 2.5 reuses it).** A category
of events is named at a step when describing that step with a category-specific rate saves
more bits than the extra parameter costs: the saving in log-likelihood, in bits, of the
step's own share over the null of one constant share over the steps considered exceeds
half the base-2 log of the step's event count. Only an excess is a burst. No fixed
threshold; the record lists the named steps in order of bits saved.

**Per instance, never once for the store.** The steps considered are the steps at or
before an instance's last GO release (its opening cut's), so a burst named for an
instance reads nothing after its cut, and a view of a store at a cut names what a build
at that cut names (invariant 34).

**Text bursts (invariant 49).** At every GO step of an instance, each text kind (name,
definition, synonym, xref, comment) is tested against all the step's fact-level events but
the record-only kinds' (:data:`.facts.RECORD_ONLY_KINDS`). A burst at a
declared pipeline seam (``ontology_format_seams.tsv``: the 2018-03 change of release
pipeline, the go-plus reader switch) is attributed ``instrument:ontology_format``; any other
burst is recorded unattributed, and none is ever dropped.

**Bulk events.** The same rule names (event, predicate) categories per instance among all
the step's events, the candidates the instrument history reads (addendum 6.1).

Standard library only.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Final

#: The attribution of a text burst at a declared pipeline seam.
FORMAT_ATTRIBUTION: Final[str] = "instrument:ontology_format"


@dataclass(frozen=True)
class Seam:
    """A declared pipeline seam: the GO step that crosses it is the seam's step."""

    name: str
    last_before: date
    first_after: date

    def crossed_by(self, before: date, after: date) -> bool:
        return before <= self.last_before and after >= self.first_after


def _bits(successes: int, trials: int, share: float) -> float:
    """The log-likelihood, in bits, of ``successes`` of ``trials`` at ``share``."""
    total = 0.0
    if successes:
        total += successes * math.log2(share)
    if trials - successes:
        total += (trials - successes) * math.log2(1.0 - share)
    return total


def bits_saved(successes: int, trials: int, null_share: float) -> float:
    """The bits a step-specific share saves over ``null_share`` on one step."""
    if trials == 0:
        return 0.0
    own = successes / trials
    if null_share <= 0.0 or null_share >= 1.0:
        return 0.0 if own == null_share else math.inf
    return _bits(successes, trials, own) - _bits(successes, trials, null_share)


def named_steps(counts: Sequence[tuple[int, int]], last: int | None = None) -> list[dict[str, Any]]:
    """The steps a category is named at, as ``(index, successes, trials, bits)`` records.

    ``counts[i]`` is the category's events and all events at step ``i``; only the steps up
    to ``last`` (all when ``None``) are considered, the null share pooled over them.
    """
    considered = list(counts if last is None else counts[: last + 1])
    successes = sum(s for s, _ in considered)
    trials = sum(t for _, t in considered)
    if trials == 0 or successes == 0:
        return []
    null = successes / trials
    found = []
    for index, (k, n) in enumerate(considered):
        if n == 0 or k / n <= null:
            continue
        saved = bits_saved(k, n, null)
        if saved > 0.5 * math.log2(n):
            found.append(
                {"step": index, "events": k, "step_events": n, "bits_saved": round(saved, 6)}
            )
    return sorted(found, key=lambda r: (-r["bits_saved"], r["step"]))


def text_bursts(
    per_step: Sequence[Mapping[str, int]],
    totals: Sequence[int],
    steps: Sequence[tuple[date, date]],
    seams: Sequence[Seam],
    text_events: Sequence[str],
    last: int | None = None,
) -> list[dict[str, Any]]:
    """The text-kind bursts over the steps up to ``last``, each with its seam attribution.

    ``per_step[i]`` counts the fact-level events of step ``i`` by fact kind, ``totals[i]``
    is the step's fact-level event count and ``steps[i]`` its two folder dates; the null
    share is pooled over the steps up to ``last`` only (all when ``None``), an instance's.
    """
    found = []
    for kind in text_events:
        counts = [
            (int(step.get(kind, 0)), int(total))
            for step, total in zip(per_step, totals, strict=True)
        ]
        for record in named_steps(counts, last):
            before, after = steps[record["step"]]
            seam = next((s.name for s in seams if s.crossed_by(before, after)), "")
            found.append(
                {
                    **record,
                    "event": kind,
                    "from": before.isoformat(),
                    "to": after.isoformat(),
                    "seam": seam,
                    "attribution": FORMAT_ATTRIBUTION if seam else "",
                }
            )
    return sorted(found, key=lambda r: (-r["bits_saved"], r["step"], r["event"]))


def bulk_events(per_step: Sequence[Mapping[str, int]], last: int) -> list[dict[str, Any]]:
    """The (event, predicate) categories named at a step among the steps up to ``last``."""
    categories = sorted({name for step in per_step[: last + 1] for name in step})
    totals = [sum(step.values()) for step in per_step[: last + 1]]
    found: list[dict[str, Any]] = []
    for name in categories:
        counts = [
            (int(step.get(name, 0)), total) for step, total in zip(per_step, totals, strict=False)
        ]
        found.extend({**record, "category": name} for record in named_steps(counts, last))
    return sorted(found, key=lambda r: (-r["bits_saved"], r["step"], r["category"]))


__all__ = [
    "FORMAT_ATTRIBUTION",
    "Seam",
    "bits_saved",
    "bulk_events",
    "named_steps",
    "text_bursts",
]
