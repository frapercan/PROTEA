"""The record a reader checks a quoted number against, derived from the store itself.

Every number the observation decision records quote is a count of something, on one
population, at one grain, out of one denominator, under one filter. Quoted on its own it is
four of those five facts short, and the reader has no way to recover them. This module writes
them all together, from a verified store, so a figure in a record can be looked up rather
than trusted: :func:`review_record` takes a store folder and returns the record;
:func:`write_review_record` writes it to ``docs/source/_data/observation-review-<mark>.json``,
which the architecture page includes verbatim, so the documentation never retypes a number.

Two disciplines are the reason the record exists, and both are carried in the record as prose
beside the figures rather than left to the reader to remember:

**The two populations are never summed.** ``at_risk`` is the training population and
``swissprot_same_sequence`` is the reading population. They are not nested: a protein in one
need not be in the other, so their counts do not add up to anything and neither is a share of
the other. Every figure names the one it belongs to.

**The grains are never compared.** ``attribution_counts.parquet`` carries one row per channel
verdict, so the same (protein, term) movement appears once for every channel that held the
term: its ``pairs`` add up to channel verdicts, not to transitions.
``attribution_joint_counts.parquet`` carries one row per transition with the whole committee
its channels formed, so its ``transitions`` add up to transitions. A share taken from the
first and a share taken from the second are shares of different things, and the record names
which it is on every figure rather than calling both a percentage.

The record is derived, never typed. Its store facts come from the manifest, and its files are
verified by :func:`~protea.core.observation_model.files.verify_store` before anything is read,
so a record can only be written from a store whose every file hashes as recorded. Its
per-class counts are cut one key finer than the build's own log line, which pools the two
frames: :func:`~protea.core.observation_model.build.pairs_by_population_and_class` groups by
population and class alone, this module by instance, frame, population and class. The two are
not the same function and neither calls the other, which is what makes them worth comparing:
pooling this module's frames must reproduce that function's counts exactly, on a store it
never saw, and a test asserts it does. Agreement reached down two code paths is evidence;
agreement reached by calling the same helper twice is not.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import pyarrow.parquet as pq

from protea.core.observation_model.files import MANIFEST, verify_store
from protea.core.observation_model.rules import PRIMARY_CLASSES
from protea.core.observation_model.tally import FRAMES

#: What one row of each content file counts, and what must not be done to it. The record
#: carries these sentences beside its figures because a count is not interpretable without
#: them, and because the one error this record exists to prevent is reading a share of
#: channel verdicts as a share of transitions.
GRAINS: Final[dict[str, str]] = {
    "attribution_counts.parquet": (
        "one row per instance, frame, population and stratum, holding one channel's verdict "
        "on one (protein, term) movement. The same movement is seen by every channel that "
        "held the term, so pairs add up to channel verdicts and never to transitions, and a "
        "share taken here is a share of channel verdicts."
    ),
    "attribution_joint_counts.parquet": (
        "one row per instance, frame, population, step, aspect and direction, holding one "
        "transition once with the committee its channels formed. Transitions add up to "
        "transitions, so a share taken here is a share of transitions."
    ),
    "graph_only_cause_counts.parquet": (
        "one row per instance, own-axis step and ontology event, holding the gains that event "
        "made by the graph alone. It is a third grain and shares nothing with the two above."
    ),
    "instrument_events.parquet": (
        "one row per instrument event, declared or measured. The declared rows are reporting "
        "only and are never an input, so they are not a population of anything."
    ),
    "seam_checks.parquet": "one row per declared seam and instance.",
    "step_instrument_state.parquet": (
        "one row per instance and atomic step, holding the instrument kinds measured at or "
        "before its later snapshot."
    ),
}

#: The populations, and the warning that belongs with them. Keyed as the store keys them.
POPULATIONS: Final[dict[str, str]] = {
    "at_risk": "the training population: what the model is fitted on.",
    "swissprot_same_sequence": (
        "the reading population: what every reported measurement is read on."
    ),
}

#: Said once in the record so no reader has to infer it from the two descriptions above.
POPULATION_WARNING: Final[str] = (
    "The two populations are not nested and are never summed. A protein in one need not be in "
    "the other, so their counts do not add up to anything and neither is a share of the other. "
    "Every figure below names the population it belongs to; figures of different populations "
    "are not comparable even when they carry the same name."
)

#: Said once about the frame the store holds on one population only, because a reader who
#: does not know it will take an own-axis figure for a reading-population figure.
OWN_AXIS_WARNING: Final[str] = (
    "The own-axis frame is observed on the training population alone. No own-axis figure can "
    "be read on the reading population, and the absence of those cells below is the store's, "
    "not this record's."
)

_COUNTS: Final[str] = "attribution_counts.parquet"
_JOINT: Final[str] = "attribution_joint_counts.parquet"


def _rows(folder: Path, name: str) -> list[dict[str, Any]]:
    """One content file as rows, read with pyarrow as the store's writer wrote it."""
    return pq.read_table(folder / name).to_pylist()


def _quotient(value: int, total: int) -> float | None:
    """``value`` over ``total``, unrounded, or ``None`` where there is no denominator.

    Used both for a share, where the two are counts of the same thing, and for a mean, where
    they are not; the guard and the arithmetic are the same and the caller names which it is.

    Two decisions, both against hiding something.

    A share of nothing is not zero: a cell with no rows has no denominator, and writing 0.0
    there would read as "none of them" rather than "there were none", so it is ``None``.

    Unrounded because rounding a share is choosing how many of its digits matter, and this
    record is not the place that choice belongs: rounded to four places, the thirteen
    ``instrument:identity`` verdicts of one cell of 22,662,777 read as ``0.0``, which says
    none and means thirteen. The share is in any case derivable from the value and the ``n``
    beside it, both of which are exact integers here, so it is a convenience and not the
    figure: a reader who wants it to three places can round it, and one who wants to know
    whether it is zero can still find out.
    """
    return None if total == 0 else value / total


def class_cells(
    rows: Sequence[Mapping[str, Any]], classes: Sequence[str] = PRIMARY_CLASSES
) -> list[dict[str, Any]]:
    """Channel verdicts per instance, frame, population and primary class, with their n.

    One cell per (instance, frame, population), because those three are the only keys across
    which the counts must never be pooled: the frames are two different axes and the
    populations are two different sets of proteins. Within a cell the primary classes do
    partition the channel verdicts, so a share is meaningful there and nowhere else.

    Classes with no verdicts in a cell are named in ``absent_classes`` rather than written as
    zeroes, so the cell stays short without the reader having to wonder whether a missing class
    was zero or unmeasured.

    ``classes`` is the store's own vocabulary, which the manifest records, and not the running
    code's. The two can differ, and the case where they differ is exactly the one this record
    is wanted for: a figure is looked up long after the store was built, from code that has
    moved on. Ordering and naming the classes by the running code's list would either crash on
    a class the code no longer has or quietly rename one, so the store's list is what is used
    and :func:`review_record` reports whether the two agree.
    """
    order = list(classes)
    pairs: dict[tuple[Any, ...], Counter[str]] = defaultdict(Counter)
    proteins: dict[tuple[Any, ...], Counter[str]] = defaultdict(Counter)
    for row in rows:
        key = (row["instance"], row["frame"], row["population"])
        pairs[key][row["primary_class"]] += row["pairs"]
        proteins[key][row["primary_class"]] += row["proteins"]
    cells = []
    for key in sorted(pairs, key=lambda k: (k[0], FRAMES.index(k[1]), k[2])):
        instance, frame, population = key
        total = sum(pairs[key].values())
        present = {name: count for name, count in pairs[key].items() if count}
        cells.append(
            {
                "instance": instance,
                "frame": frame,
                "population": population,
                "counts": "channel verdicts",
                "n": total,
                "by_primary_class": {
                    name: {
                        "channel_verdicts": present[name],
                        "proteins": proteins[key][name],
                        "share_of_channel_verdicts": _quotient(present[name], total),
                    }
                    for name in sorted(present, key=order.index)
                },
                "absent_classes": [name for name in order if not pairs[key].get(name)],
            }
        )
    return cells


def transition_cells(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Transitions per instance, frame, population and direction, each counted once.

    The companion of :func:`class_cells` at the other grain. The joint table holds no class,
    so what can be counted here is the direction of the movement and how many channel verdicts
    it drew; that second number is the bridge between the two grains and the only honest way to
    say how far apart they are, which is why it is reported as a mean rather than left to be
    inferred from the two totals.
    """
    counted: dict[tuple[Any, ...], Counter[str]] = defaultdict(Counter)
    verdicts: dict[tuple[Any, ...], int] = defaultdict(int)
    for row in rows:
        key = (row["instance"], row["frame"], row["population"])
        counted[key][row["event"]] += row["transitions"]
        verdicts[key] += row["channels"] * row["transitions"]
    cells = []
    for key in sorted(counted, key=lambda k: (k[0], FRAMES.index(k[1]), k[2])):
        instance, frame, population = key
        total = sum(counted[key].values())
        cells.append(
            {
                "instance": instance,
                "frame": frame,
                "population": population,
                "counts": "transitions",
                "n": total,
                "by_event": {
                    name: {
                        "transitions": counted[key][name],
                        "share_of_transitions": _quotient(counted[key][name], total),
                    }
                    for name in sorted(counted[key])
                },
                "channel_verdicts_per_transition": _quotient(verdicts[key], total),
            }
        )
    return cells


def review_numbers(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """The per-instance review figures, counted from what the manifest holds.

    Counted and not copied. The manifest carries the review list, the named blocks and the
    rule-order effect as the rows themselves, tens of thousands of them; a record that copied
    them would be a second copy of the manifest rather than a record of its figures, and the
    figures would be harder to find in it than in the manifest. What a decision record quotes
    from here is how many, so how many is what this holds, and the manifest stays the one place
    the rows live.

    ``cut_axis_protein_steps`` is the sum the build reports in its own per-instance line. It is
    recomputed here from the manifest's steps rather than read from that line, so the record
    can be checked against the log and disagree with it.
    """
    instances: dict[str, Any] = {}
    for name, record in sorted(manifest.get("instances", {}).items(), key=lambda kv: int(kv[0])):
        review = record.get("review") or {}
        seams = record.get("seams") or {}
        steps = record.get("steps") or ()
        blocks = record.get("named_blocks") or {}
        order = record.get("rule_order_effect") or ()
        instances[name] = {
            "cut": record.get("cut"),
            "steps": len(steps),
            "cut_axis_protein_steps": sum(step.get("at_risk", 0) for step in steps),
            "unattributed_pairs": review.get("unattributed_pairs"),
            "unresolved_pairs": review.get("unresolved_pairs"),
            "review_cells": len(review.get("cells") or ()),
            "seams": {kind: len(named) for kind, named in sorted(seams.items())},
            "named_blocks": {kind: len(named) for kind, named in sorted(blocks.items())},
            "mapping_lag_sources": len(record.get("mapping_lag") or ()),
            "rule_order_effect_cells": len(order),
            "rule_order_effect_pairs": sum(cell.get("pairs", 0) for cell in order),
            "own_axis_views_not_served": record.get("own_axis_views_not_served"),
        }
    return {
        "counted_on": (
            "the training population alone, and for the two pair counts the two primary classes "
            "unattributed and unresolved alone, so these figures cannot check a figure about "
            "the reading population nor say where any pair went."
        ),
        "rule_order_effect_pairs_is": (
            "the pairs whose first matching rule was not their only matching rule, summed over "
            "the cells. It counts channel verdicts, like every pair count from the attribution "
            "table, and a pair is counted once per further rule that also matched it, so it is "
            "an upper bound on how many verdicts the rule order decided, not a count of them."
        ),
        "instances": instances,
    }


def review_record(folder: Path) -> dict[str, Any]:
    """Every figure the observation records quote, from a verified store, with its provenance.

    The store's files are verified before any of them is read, so a record exists only for a
    store whose manifest hashes to its folder name and whose every file hashes as the manifest
    records. The record names the store, the two stores it read and the revision that built it,
    because a figure without them is not attached to anything.

    The classes are the store's own, from its manifest, and the record says whether they are
    still the running code's. A record written from a store the code has moved past is the case
    this exists for, so it must not silently read that store through today's vocabulary.
    """
    manifest = verify_store(folder)
    counts = _rows(folder, _COUNTS)
    joint = _rows(folder, _JOINT)
    vocabulary = list(manifest.get("vocabulary", {}).get("primary_classes") or PRIMARY_CLASSES)
    return {
        "store": {
            "folder": folder.name,
            "manifest_sha256": folder.name,
            "mark": manifest["mark"],
            "status": manifest["status"],
            "format": manifest["format"],
            "revision": manifest["revision"],
            "primary_classes_are_the_running_codes": vocabulary == list(PRIMARY_CLASSES),
            "primary_classes_only_the_store_has": [
                name for name in vocabulary if name not in PRIMARY_CLASSES
            ],
            "primary_classes_only_the_code_has": [
                name for name in PRIMARY_CLASSES if name not in vocabulary
            ],
        },
        "read": {
            "knowledge_presence_manifest_sha256": manifest["knowledge_presence"],
            "ontology_history_manifest_sha256": manifest["ontology_history"],
            "axis_obo_sha256": manifest["inputs"]["axis_obo_sha256"],
        },
        "populations": {
            **POPULATIONS,
            "warning": POPULATION_WARNING,
            "own_axis_warning": OWN_AXIS_WARNING,
            "observed": [
                {"frame": frame, "population": population}
                for frame, population in sorted(
                    {(row["frame"], row["population"]) for row in counts},
                    key=lambda pair: (FRAMES.index(pair[0]), pair[1]),
                )
            ],
        },
        "grains": GRAINS,
        "channel_verdict_cells": class_cells(counts, vocabulary),
        "transition_cells": transition_cells(joint),
        "review_numbers": review_numbers(manifest),
    }


def write_review_record(folder: Path, out: Path) -> Path:
    """The record of ``folder`` written under ``out`` as ``observation-review-<mark>.json``."""
    record = review_record(folder)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"observation-review-{record['store']['mark']}.json"
    path.write_text(json.dumps(record, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return path


def _parse(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("store", type=Path, help="the observation store folder to read")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("docs/source/_data"),
        help="the folder the record is written in",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Write one store's review record; refuse a folder that is not a verified store."""
    args = _parse(argv)
    if not (args.store / MANIFEST).is_file():
        print(f"no {MANIFEST} in {args.store}", file=sys.stderr)
        return 2
    path = write_review_record(args.store, args.out)
    record = json.loads(path.read_text(encoding="utf-8"))
    cells: Iterable[Mapping[str, Any]] = record["channel_verdict_cells"]
    print(f"{path}: mark {record['store']['mark']}, {len(list(cells))} channel-verdict cells")
    return 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "GRAINS",
    "OWN_AXIS_WARNING",
    "POPULATIONS",
    "POPULATION_WARNING",
    "class_cells",
    "main",
    "review_numbers",
    "review_record",
    "transition_cells",
    "write_review_record",
]
