"""Build an observation store on a cluster: every instance of a presence store, attributed.

The observation attribution job of the addendum's 8.3 (``deploy/cluster/observation_model.sh``)
runs this module with the builder code alone. From a knowledge presence store (of format 2
for the side reads; a store of format 1 is read too, its electronic and phylogenetic events
then ``unresolved``), the ontology history store of the same mark and
the cut axis of every instance (the obo file the presence store read for that cut's
snapshot, checked against the sha256 its manifest records), it observes each instance
(:func:`.reading.observe`): the attribution on the cut axis, the instrument history, the
step states and the seam checks. The own-axis graph-only gains need the platform truth's
window frame, which imports the database layer, so the platform reading counts them
(:mod:`.graph_only`); this store records ``own_axis_read`` false. The store
goes to ``OUT/<mark>/<manifest sha256>/`` (:mod:`.files`).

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
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence.manifest import builder_files
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.observation_model.attribute import SLICE_SIZE, Request
from protea.core.observation_model.declared import declared_record
from protea.core.observation_model.files import (
    BUILDER_ENTRY_POINT,
    BUILDER_JOB,
    CONTENT_FILES,
    file_sha256,
    table_of,
    write_store,
)
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.observation_model.reading import NOT_READ, Observation, observe, vocabulary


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


def combined(observations: Sequence[Observation]) -> dict[str, Any]:
    """Every content file's rows over the instances, as tables."""
    return {
        name: table_of(name, [row for o in observations for row in o.tables[name]])
        for name in CONTENT_FILES
    }


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--ontology-history", type=Path, required=True)
    parser.add_argument("--axis", action="append", default=[], required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--code-dir", type=Path, required=True)
    parser.add_argument("--job-id", default="")
    parser.add_argument("--processes", type=int, default=1)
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
    observations, axes = [], {}
    for cut, path in sorted(parse_axes(args.axis).items()):
        axis, axes[str(cut)] = checked_axis(store, cut, path)
        request = Request(store, axis, cut, ontology, args.processes, args.slice_size)
        observations.append(observe(request))
    record = {
        "inputs": {
            "knowledge_presence_manifest_sha256": store.folder.name,
            "ontology_history_manifest_sha256": ontology.manifest_sha256,
            "axis_obo_sha256": axes,
        },
        "declared": declared_record(),
        "vocabulary": vocabulary(),
        "not_read": NOT_READ,
        "instances": {str(o.cut): o.record for o in observations},
        "builder_files": builder_files(
            args.code_dir, entry_point=BUILDER_ENTRY_POINT, job=BUILDER_JOB
        ),
        "revision": args.revision,
        "job_id": args.job_id,
    }
    folder = write_store(args.out, store.mark, combined(observations), record)
    return {
        "status": "complete",
        "store": str(folder),
        "manifest_sha256": folder.name,
        "instances": {
            str(o.cut): {
                "unattributed_pairs": o.record["review"]["unattributed_pairs"],
                "unresolved_pairs": o.record["review"]["unresolved_pairs"],
                "unabsorbed_seams": o.record["seams"]["unabsorbed"],
            }
            for o in observations
        },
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


__all__ = ["ObservationRefused", "build", "checked_axis", "combined", "main", "parse_axes"]
