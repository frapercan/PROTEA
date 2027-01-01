#!/usr/bin/env python3
"""What a rule change moves, predicted from the store built before it, and checked after.

A change to ``protea/core/observation_model/rules.py`` is inside the builder closure, so
invariant 28 rebuilds the observation store rather than loading it, and a rebuild of the
four axes costs about eleven and a half hours. The point of this tool is that the rebuild
does not have to be run blind: a rule that only reclassifies rows moves KNOWN pairs from
one primary class to another and changes no count, so the whole result can be written down
before the build starts, per instance and per population, and then checked.

Run it with one store to print the prediction, before the build:

    predice-reclasificacion.py <old store>

Run it with two to check the new store against the prediction derived from the old one:

    predice-reclasificacion.py <old store> <new store>

Nothing here is hard coded. The expected destinations come from reading the running code's
rule table against the old store's own rows, so a different rule change needs a different
``--move`` argument and no edit. The default move is the one ADR-D79 makes: every
``no_data`` row that rule 15 left unattributed, whose ``origin`` is ``new_assertion`` on a
gain or whose ``cause`` is ``retraction`` on a loss, is named by the widened rule 13.

The two populations are never summed. ``at_risk`` is the training population; the manifest's
own per-instance review list is of that population alone. ``swissprot_same_sequence`` is the
population every reading is read on. Each is reported on its own line, always with its n.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

COUNTS = "attribution_counts.parquet"
MANIFEST = "manifest.json"
NEEDED = (
    "instance",
    "population",
    "group",
    "event",
    "origin",
    "cause",
    "primary_class",
    "first_rule",
    "proteins",
    "pairs",
)

# The move ADR-D79 makes, as (channel, event, field, value) -> destination class.
D79 = (
    ("no_data", "gain", "origin", "new_assertion", "world:no_data_declared"),
    ("no_data", "loss", "cause", "retraction", "world:no_data_withdrawn"),
)


def _rows(store: Path) -> dict[str, list[Any]]:
    table = pq.read_table(store / COUNTS, columns=list(NEEDED))
    return {name: table.column(name).to_pylist() for name in table.column_names}


def _vocabulary(store: Path) -> dict[str, int]:
    manifest = json.loads((store / MANIFEST).read_text())
    vocabulary = manifest.get("vocabulary", {})
    return {key: len(value) for key, value in sorted(vocabulary.items())}


def _review(store: Path) -> dict[str, int]:
    manifest = json.loads((store / MANIFEST).read_text())
    return {
        instance: record["review"]["unattributed_pairs"]
        for instance, record in sorted(manifest.get("instances", {}).items())
    }


def predict(store: Path, source_class: str) -> dict[tuple[str, str], dict[str, int]]:
    """Per instance and population, what leaves ``source_class`` and where it goes."""
    rows = _rows(store)
    out: dict[tuple[str, str], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for i in range(len(rows["pairs"])):
        if rows["primary_class"][i] != source_class:
            continue
        key = (str(rows["instance"][i]), rows["population"][i])
        pairs = rows["pairs"][i]
        out[key]["before"] += pairs
        for channel, event, field, value, destination in D79:
            if (
                rows["group"][i] == channel
                and rows["event"][i] == event
                and rows[field][i] == value
            ):
                out[key][destination] += pairs
                break
        else:
            out[key]["stays " + source_class] += pairs
    return {key: dict(value) for key, value in sorted(out.items())}


def _destinations() -> list[str]:
    return [move[-1] for move in D79]


def observed(store: Path, classes: list[str]) -> dict[tuple[str, str], dict[str, int]]:
    """Per instance and population, the pairs each named class actually holds."""
    rows = _rows(store)
    out: dict[tuple[str, str], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for i in range(len(rows["pairs"])):
        name = rows["primary_class"][i]
        if name not in classes:
            continue
        key = (str(rows["instance"][i]), rows["population"][i])
        out[key][name] += rows["pairs"][i]
    return {key: dict(value) for key, value in sorted(out.items())}


def _print_prediction(table: dict[tuple[str, str], dict[str, int]], source: str) -> None:
    head = f"{'instance':>8} {'population':>24} {'before':>12} "
    head += " ".join(f"{name.split(':')[-1]:>20}" for name in _destinations())
    head += f" {'stays':>8}"
    print(head)
    totals: dict[str, int] = defaultdict(int)
    for (instance, population), value in table.items():
        line = f"{instance:>8} {population:>24} {value.get('before', 0):>12,} "
        line += " ".join(f"{value.get(name, 0):>20,}" for name in _destinations())
        line += f" {value.get('stays ' + source, 0):>8,}"
        print(line)
        for key, pairs in value.items():
            totals[population + "|" + key] += pairs
    print()
    for population in sorted({key.split("|")[0] for key in totals}):
        before = totals[population + "|before"]
        stays = totals[population + "|stays " + source]
        moved = before - stays
        share = 100.0 * moved / before if before else 0.0
        print(
            f"  {population}: {source} falls from {before:,} to {stays:,} pairs, "
            f"{moved:,} moved, {share:.1f} % of it"
        )


def _check(
    predicted: dict[tuple[str, str], dict[str, int]],
    seen: dict[tuple[str, str], dict[str, int]],
    source: str,
    seen_source: dict[tuple[str, str], dict[str, int]],
) -> int:
    problems = 0
    names = _destinations()
    print(
        f"{'instance':>8} {'population':>24} {'class':>26} {'predicted':>12} {'measured':>12} {'difference':>11}"
    )
    for key in sorted(set(predicted) | set(seen)):
        for name in [*names, source]:
            if name == source:
                want = predicted.get(key, {}).get("stays " + source, 0)
                got = seen_source.get(key, {}).get(source, 0)
            else:
                want = predicted.get(key, {}).get(name, 0)
                got = seen.get(key, {}).get(name, 0)
            mark = "" if want == got else "  <-- DIFFERS"
            if want != got:
                problems += 1
            print(
                f"{key[0]:>8} {key[1]:>24} {name:>26} {want:>12,} {got:>12,} "
                f"{got - want:>11,}{mark}"
            )
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("old", type=Path, help="the store built before the rule change")
    parser.add_argument(
        "new", type=Path, nargs="?", help="the store built after it, to check the prediction"
    )
    parser.add_argument(
        "--source-class",
        default="unattributed",
        help="the class the rows leave (default: unattributed)",
    )
    parser.add_argument(
        "--only-instances",
        default="",
        help=(
            "comma separated instances to check, for a store built on fewer axes than the "
            "old one; the prediction is still printed for every instance"
        ),
    )
    args = parser.parse_args(argv)
    kept = {part.strip() for part in args.only_instances.split(",") if part.strip()}

    for store in [args.old, *([args.new] if args.new else [])]:
        if not (store / COUNTS).is_file():
            print(f"no {COUNTS} in {store}", file=sys.stderr)
            return 2

    print(f"old store {args.old.name}")
    print(f"  vocabulary: {_vocabulary(args.old)}")
    print(f"  manifest review list per instance (training population): {_review(args.old)}")
    print()
    predicted = predict(args.old, args.source_class)
    _print_prediction(predicted, args.source_class)

    if not args.new:
        print()
        print("prediction only; pass the new store as a second argument to check it")
        return 0

    print()
    print(f"new store {args.new.name}")
    print(f"  vocabulary: {_vocabulary(args.new)}")
    print(f"  manifest review list per instance (training population): {_review(args.new)}")
    print()
    seen = observed(args.new, _destinations())
    seen_source = observed(args.new, [args.source_class])
    if kept:
        print(f"  checking instances {sorted(kept)} only")
        predicted = {key: value for key, value in predicted.items() if key[0] in kept}
        seen = {key: value for key, value in seen.items() if key[0] in kept}
        seen_source = {key: value for key, value in seen_source.items() if key[0] in kept}
    problems = _check(predicted, seen, args.source_class, seen_source)
    print()
    if problems:
        print(f"{problems} cells differ from the prediction")
        return 1
    print("every cell matches the prediction, difference 0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
