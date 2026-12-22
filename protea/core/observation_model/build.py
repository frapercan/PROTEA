"""Build an observation store on a cluster: every instance of a presence store, attributed.

The observation attribution job of the addendum's 8.3 (``deploy/cluster/observation_model.sh``)
runs this module with the builder code alone. From a knowledge presence store (of format 2
for the side reads; a store of format 1 is read too, its electronic and phylogenetic events
then ``unresolved``), the ontology history store of the same mark and
the cut axis of every instance (the obo file the presence store read for that cut's
snapshot, checked against the sha256 its manifest records), it observes each instance
(:func:`.reading.observe`): the attribution on the cut axis, the own-axis graph-only gains
counted by the ontology event that caused them (:mod:`.graph_only`), the instrument
history, the step states and the seam checks. Every axis is checked before the first
instance is read. Each instance's rows are written as soon as it is observed
(:class:`.files.StoreWriter`), and the store goes to ``OUT/<mark>/<manifest sha256>/``.

The processes are sized from a probe of the heaviest slices (``--processes sized``, the
default) or fixed; how each pass was sized, its probe's peak and this process's own peak
are written to standard error as they are known and recorded in the summary, so a request
for a larger store is sized from a measured run (the addendum's 8.3).

Exit 0 with a complete store, 2 when an input does not hold (a cut that is not a snapshot of
the presence store, an axis file that is not the one the store read, an ontology history
store of another mark). The summary is one JSON document on standard output.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence._process_budget import own_peak_bytes
from protea.core.knowledge_presence.manifest import builder_files
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.sized_work import Report, Sizing
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.observation_model.attribute import SLICE_SIZE, Request
from protea.core.observation_model.declared import declared_record
from protea.core.observation_model.files import (
    BUILDER_ENTRY_POINT,
    BUILDER_JOB,
    StoreWriter,
    file_sha256,
)
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.reading import NOT_READ, observe, vocabulary


class ObservationRefused(ValueError):
    """An input of the build that does not hold."""


def parse_axes(values: Sequence[str]) -> dict[int, Path]:
    """``CUT=OBO`` pairs, one per instance."""
    found = {}
    for value in values:
        cut, _, path = value.partition("=")
        if not cut.isdigit() or not path:
            raise ObservationRefused(f"--axis {value!r} is not CUT=OBO")
        found[int(cut)] = Path(path)
    return found


def checked_axis(store: Store, cut: int, path: Path) -> tuple[Any, str]:
    """The cut's axis, read from the obo file the presence store read for that snapshot."""
    sources = {int(s["release"]): s for s in store.manifest["sources"]}
    if cut not in sources:
        raise ObservationRefused(f"cut {cut} is not a snapshot of the presence store")
    sha = file_sha256(path)
    if sha != sources[cut]["obo_sha256"]:
        raise ObservationRefused(f"{path} is not the obo file the presence store read for {cut}")
    return read_end_ontology(path), sha


def processes(value: str) -> int | None:
    """``sized`` (None: sized from a probe) or a positive number of processes."""
    if value == "sized":
        return None
    if not value.isdigit() or int(value) < 1:
        raise argparse.ArgumentTypeError(f"{value!r} is not 'sized' or a positive count")
    return int(value)


class Progress:
    """What the passes of one instance tell: each sizing, and the progress every tenth."""

    def __init__(self, cut: int) -> None:
        self.cut = cut
        self.sizings: list[dict[str, Any]] = []

    def sized(self, sizing: Sizing) -> None:
        self.sizings.append(asdict(sizing))
        _tell({"instance": self.cut, "sized": asdict(sizing)})

    def piece(self, done: int, total: int, largest: int | None) -> None:
        if done == total or done % max(1, total // 10) == 0:
            _tell({"instance": self.cut, "done": done, "of": total, "largest_peak": largest})

    def report(self) -> Report:
        return Report(on_sized=self.sized, on_slice=self.piece)


def _tell(document: dict[str, Any]) -> None:
    print(json.dumps(document, sort_keys=True), file=sys.stderr, flush=True)


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--ontology-history", type=Path, required=True)
    parser.add_argument("--axis", action="append", default=[], required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--code-dir", type=Path, required=True)
    parser.add_argument("--job-id", default="")
    parser.add_argument("--processes", type=processes, default=None)
    parser.add_argument("--slice-size", type=int, default=SLICE_SIZE)
    return parser.parse_args(argv)


def build(args: argparse.Namespace) -> dict[str, Any]:
    """Every instance observed and the store written; the summary."""
    store = open_store(args.store)
    ontology = OntologySteps(args.ontology_history)
    if int(ontology.store.mark) != store.mark:
        raise ObservationRefused(
            f"the ontology history store is of mark {ontology.store.mark}, the presence "
            f"store of mark {store.mark}"
        )
    checked = {cut: checked_axis(store, cut, path) for cut, path in parse_axes(args.axis).items()}
    writer = StoreWriter(args.out, store.mark)
    instances: dict[str, dict[str, Any]] = {}
    summary: dict[str, dict[str, Any]] = {}
    try:
        for cut, (axis, _sha) in sorted(checked.items()):
            progress = Progress(cut)
            request = Request(store, axis, cut, ontology, args.processes, args.slice_size)
            observation = observe(request, report=progress.report())
            writer.add(observation.tables)
            instances[str(cut)] = observation.record
            summary[str(cut)] = {
                "unattributed_pairs": observation.record["review"]["unattributed_pairs"],
                "unresolved_pairs": observation.record["review"]["unresolved_pairs"],
                "unabsorbed_seams": observation.record["seams"]["unabsorbed"],
                "sizings": progress.sizings,
                "own_peak_bytes": own_peak_bytes(),
            }
            del observation
        record = {
            "knowledge_presence": store.folder.name,
            "ontology_history": ontology.manifest_sha256,
            "inputs": {
                "knowledge_presence_manifest_sha256": store.folder.name,
                "ontology_history_manifest_sha256": ontology.manifest_sha256,
                "axis_obo_sha256": {str(cut): sha for cut, (_a, sha) in sorted(checked.items())},
            },
            "declared": declared_record(),
            "vocabulary": vocabulary(),
            "not_read": NOT_READ,
            "instances": instances,
            "builder_files": builder_files(
                args.code_dir, entry_point=BUILDER_ENTRY_POINT, job=BUILDER_JOB
            ),
            "revision": args.revision,
            "job_id": args.job_id,
        }
        folder = writer.finish(record)
    except BaseException:
        writer.abandon()
        raise
    return {
        "status": "complete",
        "store": str(folder),
        "manifest_sha256": folder.name,
        "instances": summary,
    }


def main(argv: Sequence[str] | None = None) -> int:
    try:
        summary = build(_arguments(argv))
    except ObservationRefused as refused:
        print(json.dumps({"status": "refused", "reason": str(refused)}))
        return 2
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "ObservationRefused",
    "Progress",
    "build",
    "checked_axis",
    "main",
    "parse_axes",
    "processes",
]
