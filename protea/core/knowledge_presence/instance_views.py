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
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence.build import build_store, request_from_list
from protea.core.knowledge_presence.keys import KeyRefused
from protea.core.knowledge_presence.manifest import StoreUnverified, builder_files
from protea.core.knowledge_presence.ontology_files import OboRefused
from protea.core.knowledge_presence.snapshots import StoreRefused
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.knowledge_presence.view import compare_view

#: The record a build job writes beside its store, which this pass writes the same way.
RECORD_SUFFIX: str = ".instance-views.json"


def sources_up_to(manifest: Mapping[str, Any], mark: int) -> list[dict[str, Any]]:
    """The sources of the snapshots up to ``mark``: the inputs a build at that mark reads."""
    return [source for source in manifest["sources"] if int(source["release"]) <= mark]


def is_the_same_build(candidate: Mapping[str, Any], store: Store, mark: int) -> bool:
    """Whether ``candidate``'s manifest is a complete build of ``store``'s inputs at ``mark``.

    The inputs are the sources, each naming its files by sha256, so two builds that agree on
    them read the same bytes. The builder is the revision and the builder files, which
    ``view.comparable_manifest`` compares anyway: a build that disagrees on either would be
    reported as differing from the store's view whatever its files said.
    """
    return (
        candidate.get("status") == "complete"
        and int(candidate.get("mark", -1)) == mark
        and int(candidate.get("format", 1)) == store.format
        and candidate.get("revision") == store.manifest["revision"]
        and candidate.get("builder_files") == store.manifest["builder_files"]
        and candidate.get("sources") == sources_up_to(store.manifest, mark)
    )


def built_already(root: Path, store: Store, mark: int) -> Path | None:
    """A build of ``store``'s inputs at ``mark`` already under ``root``, if one is there.

    A folder whose name begins with a dot is a build that was cut short, never a store.
    """
    if not root.is_dir():
        return None
    folders = sorted(path for path in root.iterdir() if path.is_dir() and path.name[:1] != ".")
    for folder in folders:
        manifest = folder / "manifest.json"
        if not manifest.is_file():
            continue
        if is_the_same_build(json.loads(manifest.read_text(encoding="utf-8")), store, mark):
            return folder
    return None


def marks_the_store_lacks(store: Store, marks: Sequence[int]) -> list[int]:
    """The marks that are not snapshots of ``store``: a view is read at a snapshot it holds."""
    held = {snapshot.release for snapshot in store.snapshots}
    return [mark for mark in marks if mark not in held]


def builder_disagreements(store: Store, revision: str, code_dir: Path) -> list[str]:
    """Why the builder given is not the one that built ``store``, if it is not."""
    said = []
    if store.manifest["revision"] != revision:
        said.append(f"the store was built at revision {store.manifest['revision']}, not {revision}")
    files, recorded = builder_files(code_dir), store.manifest["builder_files"]
    if files != recorded:
        named = sorted(set(files) ^ set(recorded)) or sorted(
            name for name, sha in files.items() if recorded.get(name) != sha
        )
        said.append(f"the builder files under {code_dir} are not the store's: {named[:5]}")
    return said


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


def refused(reason: str) -> int:
    """A refusal is an answer: the reason on stdout, as the build job writes it, and exit 2."""
    print(json.dumps({"status": "refused", "reason": reason}))
    return 2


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
