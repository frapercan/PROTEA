"""Every figure of ADR-D77 and ADR-D78 read back through the platform's own reader.

The families are taken from the store's OWN manifest, never imported, so the store is read
with the words it recorded. ``4ed61ca5`` was built before ADR-D78, so its tier rows carry
``unattributed``: that is the before state, and the point of reading it here is that the
reader reaches them at the grain they were written at.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.observation_model.shares import (
    STATEMENT_GRAIN_EVENTS,
    channels_per_transition,
    classes_per_channel,
    families_per_transition,
    in_any_committee,
    tier_moves,
)

STORE = Path(sys.argv[1])


def main() -> int:
    manifest = json.loads((STORE / "manifest.json").read_text())
    classes = None
    for key in ("vocabulary", "observation_model", "record"):
        if isinstance(manifest.get(key), dict) and "primary_classes" in manifest[key]:
            classes = manifest[key]["primary_classes"]
    if classes is None:
        found = json.dumps(manifest)
        for key in ("primary_classes",):
            assert key in found, "the manifest records no class vocabulary"
        classes = _dig(manifest, "primary_classes")
    families = tuple(sorted({name.split(":")[0] for name in classes}))
    print(f"the store's own vocabulary: {len(classes)} classes, families {families}")

    counts = pq.read_table(STORE / "attribution_counts.parquet")
    joint = pq.read_table(STORE / "attribution_joint_counts.parquet")
    for population in ("swissprot_same_sequence", "at_risk"):
        label = "reading" if population == "swissprot_same_sequence" else "training"
        print(f"\n=== {label} population ({population}) ===")
        transitions, verdicts, disagree, trivial = channels_per_transition(
            counts, joint, population
        )
        print(
            f"  {transitions:,} transitions, {verdicts:,} channel verdicts, "
            f"{verdicts / transitions:.4f} per transition"
        )
        print(f"  cells whose two grains DISAGREE: {disagree}")
        print(f"  cells agreeing only trivially (one channel throughout): {trivial}")
        for event in ("gain", "loss"):
            reading = classes_per_channel(counts, population, event)
            by_family: dict[str, int] = {}
            for name, count, _share in reading.ordered():
                by_family[name.split(":")[0]] = by_family.get(name.split(":")[0], 0) + count
            print(f"  -- {event}: {reading.total:,} {reading.unit}")
            for family, count in sorted(by_family.items(), key=lambda kv: -kv[1]):
                print(f"       {family:14s} {count:>13,}  {100 * count / reading.total:6.2f}%")
            committee = families_per_transition(joint, population, event, families)
            print(
                f"       committees: {committee.total:,} transitions, world anywhere "
                f"{in_any_committee(committee, 'world'):,} "
                f"({100 * in_any_committee(committee, 'world') / committee.total:.2f}%)"
            )
        total_moves = 0
        for event in sorted(STATEMENT_GRAIN_EVENTS):
            reading = tier_moves(counts, population, event)
            total_moves += reading.total
            print(f"  -- {event}: {reading.total:,} {reading.unit} at the {reading.grain} grain")
            for name, count, share in reading.ordered():
                print(f"       {name:24s} {count:>13,}  {100 * share:6.2f}%")
        print(f"  -- tier moves in all: {total_moves:,} statements")

    print("\n=== the failure review list the store generated, per instance and summed ===")
    # Never _dig for this: the manifest nests one review per instance and digging returns
    # the first, which reads like the whole and is a quarter of it.
    instances = manifest.get("instances") or {}
    if not instances:
        raise SystemExit("the manifest records no instances; it is not an observation store")
    totals = [0, 0, 0]
    for name in sorted(instances, key=int):
        held = instances[name].get("review") or {}
        row = (
            held.get("unattributed_pairs", 0),
            held.get("unresolved_pairs", 0),
            len(held.get("cells", ())),
        )
        totals = [a + b for a, b in zip(totals, row, strict=True)]
        print(
            f"  instance {name}: unattributed {row[0]:>12,}  unresolved {row[1]:>10,}  "
            f"cells {row[2]:>6,}"
        )
    print(
        f"  ALL FOUR:      unattributed {totals[0]:>12,}  unresolved {totals[1]:>10,}  "
        f"cells {totals[2]:>6,}  = {totals[0] + totals[1]:,} pairs"
    )
    print(
        "  PREDICTED before the build of 2026-12-30, from the counts of 4ed61ca5: the list "
        "falls to 127,244 pairs on the reading population and 2,933,962 on the training one "
        "(the review list is of the training population alone), with 90.3 % of the reading "
        "remainder in the no_data channel and 94.1 % of the training one in the "
        "signature-channel unresolved."
    )
    return 0


def _dig(node: object, key: str) -> object:
    if isinstance(node, dict):
        if key in node:
            return node[key]
        for value in node.values():
            found = _dig(value, key)
            if found is not None:
                return found
    return None


if __name__ == "__main__":
    raise SystemExit(main())
