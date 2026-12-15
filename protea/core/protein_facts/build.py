"""Build a protein facts store from a declared list (addendum 5.3; run by the cluster job).

Two commands, which ``deploy/cluster/protein_facts.sh`` runs in this order:

``passes``
    The flat-file passes the list asks for and its folders do not hold yet
    (:mod:`protea.core.protein_facts.passes`), ``--workers`` at once.
``store``
    The store of the list's mark under ``<out>/<mark>/<manifest sha256>/``
    (:mod:`protea.core.protein_facts.store`) and, with ``--view-marks``, the store of each of
    those marks under ``--views-out``, each compared with the store's view at it
    (invariant 44, :mod:`protea.core.protein_facts.view`).

The last line printed is a JSON summary. Exits: 0 complete (and every view equal), 2 the
inputs refused, 3 the manifest records refusals, 4 a view that differs from its build.

``pyarrow`` and the standard library.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from protea.core.cut_photo.measure import PhotoGuardError
from protea.core.protein_facts.passes import run_missing_passes
from protea.core.protein_facts.sources import ProteinFactsRefused, read_list, resolve_all
from protea.core.protein_facts.store import BuildRequest, build_store
from protea.core.protein_facts.view import compare_instance_views


def request_from_list(args: argparse.Namespace, mark: int | None = None) -> BuildRequest:
    """A build request from the declared list, cut at ``mark`` when given."""
    declared_mark, sources = read_list(Path(args.snapshots))
    mark = declared_mark if mark is None else mark
    if mark > declared_mark:
        raise ProteinFactsRefused(f"mark {mark} is after the list's own mark {declared_mark}")
    # At the list's own mark every snapshot is resolved, so one after it is refused rather
    # than dropped; a view at an earlier mark keeps the snapshots up to it.
    chosen = sources if mark == declared_mark else [s for s in sources if s.release <= mark]
    snapshots, releases = resolve_all(mark, chosen)
    return BuildRequest(
        mark=mark,
        snapshots=tuple(snapshots),
        releases=tuple(releases),
        out_root=Path(args.out) / str(mark),
        work=Path(args.work),
        revision=args.revision,
        code_dir=Path(args.code_dir),
        job_id=args.job_id,
    )


def build_at(args: argparse.Namespace, mark: int) -> Path:
    """The store of ``mark`` from the same list, under the views' folder."""
    views = argparse.Namespace(**{**vars(args), "out": args.views_out})
    folder, _ = build_store(request_from_list(views, mark))
    return folder


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.protein_facts.build")
    sub = parser.add_subparsers(dest="command", required=True)
    passes = sub.add_parser("passes", help="run the flat-file passes the list still needs")
    passes.add_argument("--snapshots", required=True, type=Path, help="the declared list")
    passes.add_argument("--workers", type=int, default=3)
    store = sub.add_parser("store", help="build the store of the list's mark")
    store.add_argument("--snapshots", required=True, type=Path, help="the declared list")
    store.add_argument("--out", required=True, help="the protein-facts root")
    store.add_argument("--work", required=True, help="where the spill files go")
    store.add_argument("--revision", required=True)
    store.add_argument("--code-dir", default=".", help="where the builder files are read from")
    store.add_argument("--job-id", default="")
    store.add_argument("--view-marks", default="", help="instance views to compare, as 160,194")
    store.add_argument("--views-out", default="", help="where the instance-view builds go")
    store.add_argument("--view-sample", type=int, default=2000, help="accessions read")
    return parser


def view_marks(args: argparse.Namespace) -> list[int]:
    """The marks of ``--view-marks``; one that is no snapshot of the list is refused.

    Checked before any build, so a mark the list cannot cut at costs no store.
    """
    if not args.view_marks:
        return []
    marks = [int(mark) for mark in args.view_marks.split(",")]
    _, sources = read_list(Path(args.snapshots))
    declared = {source.release for source in sources}
    unknown = sorted(set(marks) - declared)
    if unknown:
        raise ProteinFactsRefused(
            f"view marks {unknown} are not snapshots of the list ({sorted(declared)})"
        )
    return marks


def _store(args: argparse.Namespace) -> int:
    try:
        marks = view_marks(args)
        folder, manifest = build_store(request_from_list(args))
    except ProteinFactsRefused as refused:
        print(json.dumps({"status": "refused", "reason": str(refused)}))
        return 2
    summary: dict[str, Any] = {"status": manifest["status"], "folder": str(folder)}
    views_differ = False
    if marks and manifest["status"] == "complete":
        record = compare_instance_views(folder, args, marks, build_at)
        summary["instance_views"] = record["status"]
        views_differ = record["status"] != "equal"
    print(json.dumps(summary, sort_keys=True))
    if manifest["status"] != "complete":
        return 3
    return 4 if views_differ else 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "store":
        return _store(args)
    try:
        _, sources = read_list(Path(args.snapshots))
        ran = run_missing_passes(sources, args.workers)
    except (ProteinFactsRefused, PhotoGuardError) as refused:
        print(json.dumps({"status": "refused", "reason": str(refused)}))
        return 2
    print(json.dumps({"status": "complete", "passes": ran}, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
