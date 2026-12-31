"""The attribution counts: per step, stratum, primary class, flags and matching rules.

What the attribution pass adds up (addendum 6.5): each event counted once per population
of section 5.6 (``at_risk`` and ``swissprot_same_sequence``) in its cell, with its proteins
(counted once per cell in a slice; slices hold disjoint proteins, so the counts add up)
and pairs. A cell is the step, the event's strata (group, aspect, event, origin, cause),
the relation-class change of a ``relation_class_changed`` event (``<classes at s> ->
<classes at s'>``, empty for every other event), the attribution (primary class, first
matching rule, flags mask, matching-rules mask) and the event's block (the (assigner, code)
of a gain's or a relation change's key, or of the first key that supported a lost term).
The campaign blocks are named from the same pass's block counts
(:mod:`protea.core.knowledge_presence.counts`), on the instance's own steps, so the two
block flags are set when the rows are written: ``campaign_block`` on a gain whose block is
named at its step on the gains, ``bulk_retraction`` on a loss whose block is named there on
the keys gone (each flag on its own direction only).

Beside them: the graph-only gains of the own-axis steps per ontology event that caused
them (``unexplained`` counted, invariant 33), the own-axis steps whose truth views were not
served, and the published lag of every applied fact an ``instrument:mapping`` event
changed, per with/from source and direction (3.3 rule 1: for a gain, from the first release
of its latest publication; for a loss, symmetric, from the first release that no longer
publishes it; ``None``, a censored lag, when no GO release at or before ``go(s')`` does).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow as pa

from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.counts import POPULATIONS, bits_saved
from protea.core.observation_model.rules import FAMILIES, FLAGS, RULES, Attribution

#: The strata of an attribution counts row, in order, after its frame and population.
STRATA: Final[tuple[str, ...]] = (
    "earlier",
    "later",
    "group",
    "aspect",
    "event",
    "origin",
    "cause",
    "relation_change",
    "primary_class",
    "first_rule",
    "flags",
    "matching_rules",
    "block_assigner",
    "block_code",
)
#: The frames a count is read on: the cut axis (every event) and the own axis (graph-only
#: gains only, read on the platform with the ontology history store).
FRAMES: Final[tuple[str, ...]] = ("cut_axis", "own_axis")
_TYPES: Final[dict[str, pa.DataType]] = {
    "earlier": pa.int32(),
    "later": pa.int32(),
    "first_rule": pa.int8(),
    "flags": pa.int32(),
    "matching_rules": pa.int32(),
}
COUNTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [("instance", pa.int32()), ("frame", pa.string()), ("population", pa.string())]
    + [(name, _TYPES.get(name, pa.string())) for name in STRATA]
    + [("proteins", pa.int64()), ("pairs", pa.int64())]
)
CAUSE_COUNTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("instance", pa.int32()),
        ("earlier", pa.int32()),
        ("later", pa.int32()),
        ("cause", pa.string()),
        ("event_id", pa.int64()),
        ("from_ordinal", pa.int32()),
        ("to_ordinal", pa.int32()),
        ("graph_only_gains", pa.int64()),
    ]
)
#: The strata of a joint row, in order, after its frame and population. A joint row holds
#: one transition's whole committee rather than one channel's verdict: the same (protein,
#: term) movement is seen by every channel that holds the term, and ``attribution_counts``
#: carries one row per channel, so summing its pairs counts a transition once per channel.
#: A joint row counts it once, and records what its channels said: ``families``, a mask over
#: :data:`FAMILIES`; ``truth_family``, the family the aggregated ``truth`` channel gave, or
#: empty where it gave none; ``channels``, how many channel verdicts the transition drew;
#: and ``min_rule``, the lowest-numbered rule that matched any of them. No rollup rule is
#: applied here and none is implied: the row is the joint distribution a rollup is chosen
#: from, so a rule can be weighed afterwards without reading the stores again.
JOINT_STRATA: Final[tuple[str, ...]] = (
    "earlier",
    "later",
    "aspect",
    "event",
    "families",
    "truth_family",
    "channels",
    "min_rule",
)
_JOINT_TYPES: Final[dict[str, pa.DataType]] = {
    "earlier": pa.int32(),
    "later": pa.int32(),
    "families": pa.int32(),
    "channels": pa.int32(),
    "min_rule": pa.int8(),
}
JOINT_SCHEMA: Final[pa.Schema] = pa.schema(
    [("instance", pa.int32()), ("frame", pa.string()), ("population", pa.string())]
    + [(name, _JOINT_TYPES.get(name, pa.string())) for name in JOINT_STRATA]
    + [("proteins", pa.int64()), ("transitions", pa.int64())]
)
#: The channel whose verdict is the aggregate of the others, recorded on its own in a joint
#: row because a rollup that defers to it must be weighable against one that does not.
TRUTH_GROUP: Final[str] = "truth"
_CAMPAIGN: Final[int] = 1 << FLAGS.index("campaign_block")
_BULK_RETRACTION: Final[int] = 1 << FLAGS.index("bulk_retraction")


@dataclass
class AttributionTally:
    """What one instance's attribution pass adds up over its slices."""

    pairs: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    proteins: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    blocks: counts.Tally = field(default_factory=counts.Tally)
    causes: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    joint: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    joint_proteins: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    mapping_lag: Counter[tuple[str, str, int | None]] = field(default_factory=Counter)
    views_not_served: set[tuple[int, int]] = field(default_factory=set)

    def add_events(
        self, frame: str, events: Sequence[tuple[Mapping[str, Any], Attribution, tuple[str, str]]]
    ) -> None:
        """One step's attributed events of one slice; proteins once per cell."""
        seen: dict[tuple[Any, ...], set[str]] = defaultdict(set)
        for event, found, block in events:
            cell = (
                event["earlier"],
                event["later"],
                event["group"],
                event["aspect"],
                event["event"],
                event["origin"],
                event["cause"],
                event.get("relation_change") or "",
                found.primary,
                found.first_rule,
                found.flags,
                found.matching_rules,
                *block,
            )
            for population in POPULATIONS:
                if event.get(population):
                    self.pairs[(frame, population, *cell)] += 1
                    seen[(frame, population, *cell)].add(event["accession"])
        for cell, accessions in seen.items():
            self.proteins[cell] += len(accessions)
        self._add_joint(frame, events)

    def _add_joint(
        self, frame: str, events: Sequence[tuple[Mapping[str, Any], Attribution, tuple[str, str]]]
    ) -> None:
        """The same events counted once per transition rather than once per channel.

        A transition is one (protein, term) moving one way over one step, which every
        channel holding the term reports on its own. Grouped per population, because an
        event belongs to the populations its own row names and the channels of one
        transition need not agree on them.
        """
        for population in POPULATIONS:
            committee: dict[tuple[Any, ...], list[tuple[Mapping[str, Any], Attribution]]]
            committee = defaultdict(list)
            for event, found, _block in events:
                if event.get(population):
                    key = (event["earlier"], event["later"], event["term"], event["event"])
                    committee[(event["accession"], *key)].append((event, found))
            seen: dict[tuple[Any, ...], set[str]] = defaultdict(set)
            for (accession, earlier, later, _term, event_name), verdicts in committee.items():
                families = 0
                truth_family = ""
                for event, found in verdicts:
                    family = found.primary.split(":")[0]
                    families |= 1 << FAMILIES.index(family)
                    if event["group"] == TRUTH_GROUP:
                        truth_family = family
                cell = (
                    frame,
                    population,
                    earlier,
                    later,
                    verdicts[0][0]["aspect"],
                    event_name,
                    families,
                    truth_family,
                    len(verdicts),
                    min(found.first_rule for _event, found in verdicts),
                )
                self.joint[cell] += 1
                seen[cell].add(accession)
            for cell, accessions in seen.items():
                self.joint_proteins[cell] += len(accessions)

    def add_tally(self, other: AttributionTally) -> None:
        """Another slice's tally: disjoint proteins, so every count adds."""
        self.pairs.update(other.pairs)
        self.proteins.update(other.proteins)
        self.blocks.add_tally(other.blocks)
        self.causes.update(other.causes)
        self.joint.update(other.joint)
        self.joint_proteins.update(other.joint_proteins)
        self.mapping_lag.update(other.mapping_lag)
        self.views_not_served |= other.views_not_served


def named_loss_blocks(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The blocks named at a step on their keys gone, by the rule that names gain blocks."""
    total = sum({(r["earlier"], r["later"]): r["step_keys_gone"] for r in rows}.values())
    per_block: Counter[tuple[str, str]] = Counter()
    for row in rows:
        per_block[(row["assigner"], row["code"])] += row["keys_gone"]
    named = []
    for row in rows:
        if not row["step_keys_gone"] or not total:
            continue
        share = per_block[(row["assigner"], row["code"])] / total
        saved = bits_saved(row["keys_gone"], row["step_keys_gone"], share)
        cost = 0.5 * math.log2(row["step_keys_gone"])
        if saved > cost and row["keys_gone"] > share * row["step_keys_gone"]:
            named.append(
                {
                    "earlier": row["earlier"],
                    "later": row["later"],
                    "assigner": row["assigner"],
                    "code": row["code"],
                    "keys_gone": row["keys_gone"],
                    "step_keys_gone": row["step_keys_gone"],
                    "direction": "above",
                    "bits_saved": round(saved, 6),
                    "parameter_cost_bits": round(cost, 6),
                }
            )
    return sorted(named, key=lambda r: (-r["bits_saved"], r["earlier"], r["assigner"], r["code"]))


def instance_blocks(tally: AttributionTally) -> dict[str, list[dict[str, Any]]]:
    """The blocks named on the instance's steps: on the gains and on the keys gone."""
    rows = counts.block_rows(tally.blocks)
    return {"campaign_block": counts.named_blocks(rows), "bulk_retraction": named_loss_blocks(rows)}


#: Each block flag, the event direction it is set on, and its bit.
_BLOCK_FLAGS: Final[tuple[tuple[str, str, int], ...]] = (
    ("campaign_block", "gain", _CAMPAIGN),
    ("bulk_retraction", "loss", _BULK_RETRACTION),
)


def _block_flags(named: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[tuple[Any, ...], int]:
    found: dict[tuple[Any, ...], int] = defaultdict(int)
    for kind, event, bit in _BLOCK_FLAGS:
        for b in named.get(kind, ()):
            found[(b["earlier"], b["later"], event, b["assigner"], b["code"])] |= bit
    return found


def counts_rows(
    tally: AttributionTally, instance: int, named: Mapping[str, Sequence[Mapping[str, Any]]]
) -> list[dict[str, Any]]:
    """The attribution counts of one instance, the block flags set from its named blocks."""
    flags = _block_flags(named)
    rows: dict[tuple[Any, ...], dict[str, Any]] = {}
    for key, n in tally.pairs.items():
        frame, population, *cell = key
        row = {"instance": instance, "frame": frame, "population": population}
        row.update(zip(STRATA, cell, strict=True))
        row["flags"] |= flags.get((row["earlier"], row["later"], row["event"], *cell[-2:]), 0)
        merged = tuple(row.values())
        if merged in rows:
            rows[merged]["pairs"] += n
            rows[merged]["proteins"] += tally.proteins[key]
        else:
            rows[merged] = {**row, "proteins": tally.proteins[key], "pairs": n}
    return sorted(rows.values(), key=lambda r: tuple(map(str, r.values())))


def joint_rows(tally: AttributionTally, instance: int) -> list[dict[str, Any]]:
    """The joint rows of one instance: its transitions counted once, with their committee.

    No block flags here: a block is a property of one channel's key, and a joint row is
    the transition the channels share.
    """
    rows = []
    for key, n in tally.joint.items():
        frame, population, *cell = key
        row: dict[str, Any] = {"instance": instance, "frame": frame, "population": population}
        row.update(zip(JOINT_STRATA, cell, strict=True))
        rows.append({**row, "proteins": tally.joint_proteins[key], "transitions": n})
    return sorted(rows, key=lambda r: tuple(map(str, r.values())))


def cause_rows(tally: AttributionTally, instance: int) -> list[dict[str, Any]]:
    """The graph-only gains each ontology event made, ``unexplained`` among them."""
    return [
        {
            "instance": instance,
            "earlier": key[0],
            "later": key[1],
            "cause": key[2],
            "event_id": key[3],
            "from_ordinal": key[4],
            "to_ordinal": key[5],
            "graph_only_gains": n,
        }
        for key, n in sorted(tally.causes.items(), key=lambda item: tuple(map(str, item[0])))
    ]


def lag_record(tally: AttributionTally) -> list[dict[str, Any]]:
    """The published lag of the changed applied facts, per with/from source and direction
    (``gain``: from the first release of its latest publication; ``loss``: from the first
    release that no longer publishes it; ``None`` when no release at or before ``go(s')``
    does)."""
    return [
        {"source": source, "direction": direction, "lag_go_releases": lag, "applied_facts": n}
        for (source, direction, lag), n in sorted(
            tally.mapping_lag.items(), key=lambda i: str(i[0])
        )
    ]


def review_list(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The pairs classed ``unattributed`` and ``unresolved``, listed for review before any
    reading (invariant 45), per frame, step, group and event, on the training population."""
    found: Counter[tuple[Any, ...]] = Counter()
    for row in rows:
        if row["population"] == "at_risk" and row["primary_class"] in (
            "unattributed",
            "unresolved",
        ):
            key = (
                row["primary_class"],
                row["frame"],
                row["earlier"],
                row["later"],
                row["group"],
                row["event"],
            )
            found[key] += row["pairs"]
    listed = [
        {
            "class": key[0],
            "frame": key[1],
            "earlier": key[2],
            "later": key[3],
            "group": key[4],
            "event": key[5],
            "pairs": n,
        }
        for key, n in sorted(found.items(), key=lambda i: tuple(map(str, i[0])))
    ]
    return {
        "unattributed_pairs": sum(r["pairs"] for r in listed if r["class"] == "unattributed"),
        "unresolved_pairs": sum(r["pairs"] for r in listed if r["class"] == "unresolved"),
        "cells": listed,
    }


def order_effect(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The effect of the rule order (invariant 45): per rule that gave the class, every
    other rule that matched the same events too, with the pairs, on the training population.
    A rule that never matches beside an earlier one has no row: its order changes nothing.
    The last rule, which matches every event, is left out."""
    found: Counter[tuple[int, int, str]] = Counter()
    last = RULES[-1].order
    for row in rows:
        if row["population"] != "at_risk":
            continue
        first, mask = int(row["first_rule"]), int(row["matching_rules"])
        for order in range(1, last):
            if order != first and mask >> (order - 1) & 1:
                found[(first, order, row["primary_class"])] += row["pairs"]
    return [
        {"first_rule": first, "also_matching_rule": other, "primary_class": cls, "pairs": n}
        for (first, other, cls), n in sorted(found.items())
    ]


__all__ = [
    "CAUSE_COUNTS_SCHEMA",
    "COUNTS_SCHEMA",
    "FRAMES",
    "STRATA",
    "AttributionTally",
    "cause_rows",
    "counts_rows",
    "instance_blocks",
    "lag_record",
    "named_loss_blocks",
    "order_effect",
    "review_list",
]
