"""The instance views of a store that is already built, compared on their own (invariant 7).

The build job answers invariant 7 in the same run that builds the store: ``--view-marks``
builds the store, then one store per mark from the same list, and compares each with the
store's view at that mark. That is the right shape for a first build and the wrong one
afterwards. A run cut short by its time limit leaves a complete store and the view builds it
reached on disk, and the job that follows it rebuilds every one of them. The series store of
instance 211 is the case this pass was written for: its store takes 1 h 41 min and its views
at 160 and 177 another 1 h 18 min, and all of that was on disk when the only work left was
the view at 194 and three comparisons of about five minutes each.

So this pass reads a store that is already built, reuses a mark's build when one is on disk
that was built from the same inputs by the same builder, builds only the marks that are
missing, and writes the record the build job writes, beside the store.

Two things about it are deliberate.

**It is outside the builder's import closure.** ``manifest.builder_files`` walks that closure
from the build entry point and records the sha256 of every file in it, and
``view.comparable_manifest`` has a store and its build carry the same ``revision`` and the
same ``builder_files``. A comparison pass written into ``build`` or ``view`` would therefore
change the builder of every store built after it and leave the stores built before it unable
to agree with any new build of their own views. This module imports those two and nothing in
the closure imports this module, so running it leaves the builder's files as they were.

**It refuses a builder that is not the store's.** For the same reason the revision the store
records must be the revision passed here, and the builder files under the code directory must
hash as the store's manifest says. Without that check the comparison would fail on the
manifests while the files agreed, which is a false alarm and not a reading.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence.build import build_store, request_from_list
from protea.core.knowledge_presence.keys import KeyRefused
from protea.core.knowledge_presence.manifest import StoreUnverified
from protea.core.knowledge_presence.ontology_files import OboRefused
from protea.core.knowledge_presence.reading_a_built_store import (
    builder_disagreements,
    built_already,
    marks_the_store_lacks,
    refused,
)
from protea.core.knowledge_presence.snapshots import StoreRefused
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.knowledge_presence.view import compare_view

#: The record a build job writes beside its store, which this pass writes the same way.
RECORD_SUFFIX: str = ".instance-views.json"


def compare_marks(store: Store, args: argparse.Namespace, marks: Sequence[int]) -> dict[str, Any]:
    """Every mark compared, the builds on disk reused; the record, written beside the store."""
    views_out = Path(args.views_out or Path(args.out) / "instance-views")
    results = []
    for mark in sorted(marks):
        request = request_from_list(args.snapshots, args, mark=mark)
        request = replace(
            request, out_root=views_out / str(mark), work=Path(args.work) / f"view-{mark}"
        )
        found = built_already(request.out_root, store, mark)
        reused = found is not None
        if found is None:
            found, _ = build_store(request)
        print(f"mark {mark}: {'reused' if reused else 'built'} {found.name}", file=sys.stderr)
        build = open_store(found, allow_refused=True)
        obo = request.snapshots[-1].obo
        compared = compare_view(store, build, Path(args.work), obo, args.view_sample)
        print(f"mark {mark}: {compared['status']}", file=sys.stderr)
        results.append({**compared, "reused": reused})
    record = {
        "store": store.folder.name,
        "mark": store.mark,
        "views": results,
        "status": "equal" if all(r["status"] == "equal" for r in results) else "differs",
    }
    target = store.folder.parent / f"{store.folder.name}{RECORD_SUFFIX}"
    target.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return record


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.knowledge_presence.instance_views")
    parser.add_argument("--store", required=True, type=Path, help="the complete store to read")
    parser.add_argument(
        "--snapshots", required=True, type=Path, help="the list the store was built from"
    )
    parser.add_argument("--out", required=True, help="the knowledge-presence root")
    parser.add_argument("--work", required=True, help="where the spill and the view files go")
    parser.add_argument("--revision", required=True, help="the revision the store was built at")
    parser.add_argument("--code-dir", default=".", help="where the builder files are read from")
    parser.add_argument("--job-id", default="")
    parser.add_argument("--view-marks", required=True, help="the marks to compare, as 160,177,194")
    parser.add_argument("--views-out", default="", help="where the view builds are and go")
    parser.add_argument(
        "--view-sample", type=int, default=2000, help="accessions the readers compare"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    marks = [int(mark) for mark in args.view_marks.split(",")]
    try:
        store = open_store(Path(args.store))
    except StoreUnverified as cannot:
        return refused(str(cannot))
    said = builder_disagreements(store, args.revision, Path(args.code_dir))
    lacked = marks_the_store_lacks(store, marks)
    if lacked:
        said.append(f"the store has no snapshot at {lacked}, so it has no view there")
    if said:
        return refused("; ".join(said))
    try:
        record = compare_marks(store, args, marks)
    except (StoreRefused, KeyRefused, OboRefused, StoreUnverified) as cannot:
        return refused(str(cannot))
    print(
        json.dumps(
            {
                "instance_views": record["status"],
                "store": record["store"],
                "reused": [view["mark"] for view in record["views"] if view["reused"]],
            },
            sort_keys=True,
        )
    )
    return 0 if record["status"] == "equal" else 4


if __name__ == "__main__":
    sys.exit(main())
