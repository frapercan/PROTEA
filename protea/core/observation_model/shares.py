"""What an observation store says, read so that the two populations cannot be mixed.

Every figure taken from an observation store so far came from scripts written beside it,
and three readings in a row were wrong the same way: a share summed over the two
populations of section 5.6, and a committee share taken over a family mask filtered to one
value. Neither mistake is possible against a reader that will not do it.

A :class:`Reading` carries the population and the grain it was read at, and two of them
refuse to be added unless both agree. The grain matters as much as the population:
``attribution_counts`` holds one row per channel verdict, so its pairs count one movement
once per channel holding the term, while ``attribution_joint_counts`` holds one row per
transition. The two are different questions, and summing across them is the same class of
error as summing across populations.

**One file holds two grains.** The tier moves of ADR-D78 are written to
``attribution_counts`` with one row per (protein, term), not one per channel, which is why
``statement`` is a grain here and shares that file with ``channel``. Until those rows have
a table of their own, a reader has to be told them by name:
:func:`classes_per_channel` refuses them and :func:`tier_moves` reads them at their own
grain, so a share of statements can never be added to a share of channel verdicts.

**Adding is not the only way to cross a grain.** ADR-D77 multiplied a channel-grain share
of 19.52 % by a figure from elsewhere and compared the product against a transition-grain
share of 2.29 %, as though both were shares of one denominator. Nothing here refused it,
because nothing was added. :func:`commensurable` is the refusal the product case needed:
any code that multiplies, divides or subtracts two shares has to pass them through it
first, and a comparison that cannot be made is named rather than returned.

**Three classes cannot be compared across the populations even with one denominator each.**
Rule 10 maps a step's sequence state straight onto a primary class, and the sequence is known
at both ends exactly when the protein is in Swiss-Prot at both ends, which is half of the
reading population's predicate and, on the presence store, all of it: the md5 is recorded on
the Swiss-Prot runs and on no others. So ``instrument:signature_release`` holds every pair of
itself in the reading population, while ``world:sequence_change`` and ``unresolved`` hold
none, by their rule rather than by the data. Their counts are comparable across the
populations, uniquely; their shares differ by the denominator and nothing else.
:func:`commensurable` refuses the comparison as it refuses any across populations, which is
why nothing here was ever exposed to it, and
:data:`protea.core.observation_model.review_record.CLASSES_FIXED_BY_POPULATION` names them so
a reader meets the reason rather than the refusal alone.

Shares are returned, never printed, and a reading of no rows is an empty reading rather
than a zero: a population a store does not hold is a refusal, because a silent zero reads
like an answer.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

import pyarrow as pa

from protea.core.knowledge_presence.counts import POPULATIONS

#: The grains an observation store holds, and the file each is read from.
GRAINS: Final[Mapping[str, str]] = {
    "channel": "attribution_counts.parquet",
    "statement": "attribution_counts.parquet",
    "transition": "attribution_joint_counts.parquet",
}
#: The events ``attribution_counts`` holds at the statement grain: one row per (protein,
#: term), carrying the statement's best channel at the later end rather than the channel
#: that observed the change (ADR-D78). The joint table gives every one of them exactly one
#: channel, where a gain draws up to six, which is how the grain was found. Named here
#: rather than derived, because no column of either table distinguishes them: an event
#: added at this grain has to be added to this set too, and only a table of their own
#: removes the need for it.
STATEMENT_GRAIN_EVENTS: Final[frozenset[str]] = frozenset(
    {"evidence_upgrade", "evidence_downgrade"}
)


class SharesRefused(ValueError):
    """A reading that cannot be given as asked."""


@dataclass(frozen=True)
class Reading:
    """One population's counts of one event at one grain, by class or by family.

    ``total`` is the denominator the shares are of, and it is the sum of ``by_name``: a
    reading whose parts do not add to its total is refused at construction, because a
    share of a denominator that is not its own parts is the error this module exists for.
    """

    population: str
    grain: str
    event: str
    unit: str
    total: int
    by_name: Mapping[str, int]

    def __post_init__(self) -> None:
        if self.population not in POPULATIONS:
            raise SharesRefused(f"population {self.population!r} is not one of {list(POPULATIONS)}")
        if self.grain not in GRAINS:
            raise SharesRefused(f"grain {self.grain!r} is not one of {list(GRAINS)}")
        if sum(self.by_name.values()) != self.total:
            raise SharesRefused(
                f"the parts of {self.event!r} sum to {sum(self.by_name.values())}, "
                f"not to its total {self.total}"
            )

    def __add__(self, other: object) -> Reading:
        """Two readings of the same population, grain and unit, added.

        Anything else is refused by name rather than returning a number: adding across the
        populations of section 5.6, or across the channel and transition grains, is how
        three readings of this store went wrong.
        """
        if not isinstance(other, Reading):
            return NotImplemented
        for field in ("population", "grain", "unit"):
            mine, theirs = getattr(self, field), getattr(other, field)
            if mine != theirs:
                raise SharesRefused(
                    f"a reading of {field} {mine!r} cannot be added to one of {theirs!r}: "
                    "they count different things"
                )
        merged: Counter[str] = Counter(dict(self.by_name))
        merged.update(dict(other.by_name))
        event = self.event if self.event == other.event else f"{self.event}+{other.event}"
        return Reading(
            population=self.population,
            grain=self.grain,
            event=event,
            unit=self.unit,
            total=self.total + other.total,
            by_name=dict(merged),
        )

    def share(self, name: str) -> float:
        """The share of ``name``, as a fraction; a name the reading does not hold is 0.0."""
        return self.by_name.get(name, 0) / self.total if self.total else 0.0

    def ordered(self) -> list[tuple[str, int, float]]:
        """Every name with its count and share, the largest first."""
        return [
            (name, count, count / self.total if self.total else 0.0)
            for name, count in sorted(self.by_name.items(), key=lambda item: -item[1])
        ]


def commensurable(first: Reading, second: Reading) -> None:
    """Refuse two readings whose shares cannot be compared, multiplied or subtracted.

    :meth:`Reading.__add__` already refuses a sum across the populations of section 5.6
    and across the channel and transition grains. A product, a ratio or a difference of
    two shares crosses the same boundary with a different operator, and ADR-D77 published
    one that did: 19.52 % of 89,970,088 loss pairs set beside 2.29 % of 86,515,576 loss
    transitions, with a 0.22-point gap between them that was 0.13 points once both were
    read on one denominator.

    Returns nothing when the comparison is sound, so it reads as the precondition it is.
    """
    for field in ("population", "grain", "unit"):
        mine, theirs = getattr(first, field), getattr(second, field)
        if mine != theirs:
            raise SharesRefused(
                f"a share of a reading of {field} {mine!r} cannot be compared with one of "
                f"{theirs!r}: they are shares of different denominators"
            )
    if first.total != second.total:
        raise SharesRefused(
            f"two readings of the same population, grain and unit report totals "
            f"{first.total} and {second.total}: one of them is filtered, and a share of "
            "each is a share of a different denominator"
        )


def _populations_of(table: pa.Table) -> set[str]:
    if "population" not in table.schema.names:
        raise SharesRefused("the table has no population column; it is not an attribution table")
    return set(table.column("population").to_pylist())


def _checked(table: pa.Table, population: str, grain: str) -> dict[str, list]:
    if population not in POPULATIONS:
        raise SharesRefused(f"population {population!r} is not one of {list(POPULATIONS)}")
    held = _populations_of(table)
    if population not in held:
        raise SharesRefused(
            f"the table holds populations {sorted(held)} and not {population!r}; a reading "
            "of it would be an empty one, which reads like an answer"
        )
    if grain in ("channel", "statement") and "primary_class" not in table.schema.names:
        raise SharesRefused(f"the {grain} grain wants attribution_counts, with primary_class")
    if grain == "transition" and "families" not in table.schema.names:
        raise SharesRefused("the transition grain wants attribution_joint_counts, with families")
    return table.to_pydict()


def classes_per_channel(counts: pa.Table, population: str, event: str) -> Reading:
    """One population's channel verdicts of one event, by primary class.

    The unit is ``pairs``: one (protein, term) movement counted once per channel that holds
    the term, which is what ``attribution_counts`` is for every event but the tier moves.
    """
    if event in STATEMENT_GRAIN_EVENTS:
        raise SharesRefused(
            f"{event!r} is written once per (protein, term) and not once per channel: read "
            "it with tier_moves, because a channel share of it is a share of another grain"
        )
    rows = _checked(counts, population, "channel")
    by_name: Counter[str] = Counter()
    for index in range(len(rows["pairs"])):
        if rows["population"][index] == population and rows["event"][index] == event:
            by_name[rows["primary_class"][index]] += rows["pairs"][index]
    return Reading(
        population=population,
        grain="channel",
        event=event,
        unit="pairs",
        total=sum(by_name.values()),
        by_name=dict(by_name),
    )


def tier_moves(counts: pa.Table, population: str, event: str) -> Reading:
    """One population's tier moves of one direction, by the class they were given.

    The unit is ``statements`` and not ``pairs``: the column is still called ``pairs``,
    because these rows sit in the channel-grain table, but what it counts here is one
    (protein, term) once. Naming the unit is the point, since a :class:`Reading` of
    statements refuses to be added to one of channel verdicts.
    """
    if event not in STATEMENT_GRAIN_EVENTS:
        raise SharesRefused(
            f"{event!r} is written once per channel, not once per (protein, term): read it "
            "with classes_per_channel"
        )
    rows = _checked(counts, population, "statement")
    by_name: Counter[str] = Counter()
    for index in range(len(rows["pairs"])):
        if rows["population"][index] == population and rows["event"][index] == event:
            by_name[rows["primary_class"][index]] += rows["pairs"][index]
    return Reading(
        population=population,
        grain="statement",
        event=event,
        unit="statements",
        total=sum(by_name.values()),
        by_name=dict(by_name),
    )


def families_per_transition(
    joint: pa.Table, population: str, event: str, families: tuple[str, ...]
) -> Reading:
    """One population's transitions of one event, by the committee its channels formed.

    The name of a committee is its families joined by ``+``, in the bit order of
    ``families``, so a transition two families disagree about is its own name and is never
    counted inside either one. ``families`` is passed in rather than imported, so a store
    is read with the vocabulary ITS manifest records and not with the running revision's.
    """
    rows = _checked(joint, population, "transition")
    by_name: Counter[str] = Counter()
    for index in range(len(rows["transitions"])):
        if rows["population"][index] != population or rows["event"][index] != event:
            continue
        mask = rows["families"][index]
        name = "+".join(families[bit] for bit in range(len(families)) if mask >> bit & 1)
        by_name[name or "(no family)"] += rows["transitions"][index]
    return Reading(
        population=population,
        grain="transition",
        event=event,
        unit="transitions",
        total=sum(by_name.values()),
        by_name=dict(by_name),
    )


def in_any_committee(reading: Reading, family: str) -> int:
    """How many transitions of ``reading`` have ``family`` anywhere in their committee.

    A committee name is read apart rather than matched as a string, so ``world`` never
    counts ``withdrawn`` and a family that is a prefix of another cannot be confused with
    it. Refused at the channel grain, where a row is one verdict and the question has no
    meaning.
    """
    if reading.grain != "transition":
        raise SharesRefused(
            f"a committee is a transition, and this reading is at the {reading.grain} grain"
        )
    return sum(count for name, count in reading.by_name.items() if family in name.split("+"))


def channels_per_transition(
    counts: pa.Table, joint: pa.Table, population: str
) -> tuple[int, int, int, int]:
    """``(transitions, channel verdicts, cells whose grains disagree, cells agreeing only
    trivially)``.

    The third is the check worth having: every cell's ``sum(channels x transitions)`` must
    equal its ``sum(pairs)``, since the joint table is the same events regrouped. A
    non-zero count means the two tables were not built from one pass and no share of
    either can be trusted.

    The fourth is that check reporting its own strength. A cell every one of whose
    transitions drew exactly one channel verdict agrees whenever ``pairs == transitions``,
    which the statement-grain events satisfy by construction, so counting those as checks
    passed would overstate what was checked.
    """
    cells: Counter[tuple] = Counter()
    single: dict[tuple, bool] = {}
    joint_rows = _checked(joint, population, "transition")
    transitions = verdicts = 0
    for index in range(len(joint_rows["transitions"])):
        if joint_rows["population"][index] != population:
            continue
        key = tuple(
            joint_rows[name][index]
            for name in ("instance", "frame", "earlier", "later", "aspect", "event")
        )
        count = joint_rows["transitions"][index]
        transitions += count
        verdicts += count * joint_rows["channels"][index]
        cells[key] += count * joint_rows["channels"][index]
        single[key] = single.get(key, True) and joint_rows["channels"][index] == 1
    count_rows = _checked(counts, population, "channel")
    for index in range(len(count_rows["pairs"])):
        if count_rows["population"][index] != population:
            continue
        key = tuple(
            count_rows[name][index]
            for name in ("instance", "frame", "earlier", "later", "aspect", "event")
        )
        cells[key] -= count_rows["pairs"][index]
    return (
        transitions,
        verdicts,
        sum(1 for left in cells.values() if left),
        sum(1 for key, left in cells.items() if not left and single.get(key, False)),
    )


__all__ = [
    "GRAINS",
    "STATEMENT_GRAIN_EVENTS",
    "Reading",
    "SharesRefused",
    "channels_per_transition",
    "classes_per_channel",
    "families_per_transition",
    "in_any_committee",
    "tier_moves",
]
