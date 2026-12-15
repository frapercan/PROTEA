"""Build the ontology history store of a mark (addendum 2, 3; landing L2), on a cluster node.

From a release list (the snapshots and their paired GO folders) and a root that mirrors
the GO release archive, every paired release is read in axis order
(:mod:`.release`), accumulated (:mod:`.history`), and written to
``<out>/<mark>/<manifest sha256>/``: the seven content files of :mod:`.tables`, the four
declared tables copied from the builder code, and ``manifest.json``.

Run ``python -m protea.core.ontology_history.build --help``. Exit status: 0 a complete
store; 2 the inputs did not hold (a file dated after its snapshot, a missing go.obo, a
truth view that fails its check, a mark after the platform's), nothing written; 3 a store
written whose manifest records refusals (an undeclared mapping-file change, invariant 37);
4 a complete store whose instance views differ from their builds (invariant 34).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import resource
import shutil
import sys
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from protea.core.knowledge_presence.lattice import OPENING_CUT_LATTICES
from protea.core.ontology_history import manifest as store_manifest
from protea.core.ontology_history.axis import AxisRefused, GoRelease, read_release_list
from protea.core.ontology_history.bursts import bulk_events, text_bursts
from protea.core.ontology_history.dating import GoFileRefused
from protea.core.ontology_history.declared import (
    TABLES,
    DeclaredTableRefused,
    DeclaredTables,
    read_declared,
)
from protea.core.ontology_history.facts import PLUS_KINDS, TEXT_KINDS, Kind, kind_name
from protea.core.ontology_history.history import History
from protea.core.ontology_history.mappings import file_continuity
from protea.core.ontology_history.release import ReleaseRefused, read_release
from protea.core.ontology_history.tables import presence_table, rows_table, write_table
from protea.core.ontology_history.truth import TruthViewRefused

#: What refuses a build before anything is written (exit 2).
REFUSALS = (AxisRefused, GoFileRefused, DeclaredTableRefused, ReleaseRefused, TruthViewRefused)


@dataclass(frozen=True)
class BuildRequest:
    """One build: the mark, its releases, where the files are and where the store goes."""

    mark: int
    releases: tuple[GoRelease, ...]
    go_root: Path
    declared: Path
    out_root: Path
    revision: str
    code_dir: Path
    job_id: str


def instances_of(mark: int) -> list[int]:
    """The opening cuts at or before ``mark``, each an instance its bulk events are named for."""
    return sorted(cut for cut in OPENING_CUT_LATTICES if cut <= mark)


def accumulate(request: BuildRequest) -> History:
    """Every paired release read and accumulated, in axis order."""
    history = History()
    for release in request.releases:
        history.add(read_release(request.go_root, release))
    return history


def _event_rows(history: History) -> list[dict[str, Any]]:
    return [
        {
            "from_ordinal": before,
            "to_ordinal": after,
            "event_id": index,
            "level": event.level,
            "event": event.event,
            "subject": event.subject,
            "predicate": event.predicate,
            "object": event.object,
            "layer": event.layer,
            "fact_kind": event.fact_kind,
        }
        for index, (before, after, event) in enumerate(history.events)
    ]


def write_content(history: History, staging: Path, declared: Path) -> None:
    """The seven content files and the four declared tables, into ``staging``."""
    facts = sorted(history.facts)
    write_table(
        presence_table(facts, [history.facts[f] for f in facts], "ontology_facts.parquet"),
        staging / "ontology_facts.parquet",
    )
    mappings = sorted(history.mapping_facts)
    write_table(
        presence_table(
            mappings, [history.mapping_facts[m] for m in mappings], "mapping_facts.parquet"
        ),
        staging / "mapping_facts.parquet",
    )
    references = sorted(history.go_refs)
    write_table(
        presence_table(
            references, [history.go_refs[r] for r in references], "go_ref_facts.parquet"
        ),
        staging / "go_ref_facts.parquet",
    )
    for name, rows in (
        ("ontology_events.parquet", _event_rows(history)),
        ("ontology_releases.parquet", history.release_rows),
        ("truth_view_checks.parquet", history.truth_rows),
        ("mapping_files.parquet", history.mapping_file_rows),
    ):
        write_table(rows_table(rows, name), staging / name)
    for name in TABLES:
        shutil.copyfile(declared / name, staging / name)


def _step_dates(history: History) -> list[tuple[Any, Any]]:
    folders = [row["folder"] for row in history.release_rows]
    return [(folders[step["from"]], folders[step["to"]]) for step in history.steps]


def bulk_categories(history: History) -> list[dict[str, int]]:
    """Each step's events counted by ``event|predicate``, the bulk events' categories."""
    found: list[dict[str, int]] = [{} for _ in history.steps]
    for before, _, event in history.events:
        counts = found[before]
        name = f"{event.event}|{event.predicate}"
        counts[name] = counts.get(name, 0) + 1
    return found


def analyses(history: History, tables: DeclaredTables, mark: int) -> dict[str, Any]:
    """The manifest's derived parts: text bursts, bulk events per instance, continuity."""
    totals = [sum(step["fact_events"].values()) for step in history.steps]
    text = text_bursts(
        [step["fact_events_by_kind"] for step in history.steps],
        totals,
        _step_dates(history),
        tables.seams,
        sorted(kind_name(kind) for kind in TEXT_KINDS),
    )
    categories = bulk_categories(history)
    bulk = {}
    for cut in instances_of(mark):
        last = max(r["ordinal"] for r in history.release_records if min(r["snapshots"]) <= cut)
        bulk[str(cut)] = bulk_events(categories, last - 1) if last else []
    folders = [r["folder"] for r in history.release_records]
    report = file_continuity(
        history.file_names, folders, tables.alias_groups, tables.source_changes
    )
    return {"text_bursts": text, "bulk_events": bulk, "mapping_continuity": report}


def manifest_of(request: BuildRequest, history: History, staging: Path) -> dict[str, Any]:
    """The store's manifest, its status and refusals included."""
    tables = read_declared(request.declared)
    derived = analyses(history, tables, request.mark)
    refusals = [
        f"mapping files {entry['from']}->{entry['to']}: {', '.join(entry['undeclared'])}"
        for entry in derived["mapping_continuity"]
        if entry["undeclared"]
    ]
    verdicts: dict[str, int] = {}
    for row in history.truth_rows:
        verdicts[row["verdict"]] = verdicts.get(row["verdict"], 0) + 1
    return {
        "store": store_manifest.STORE,
        "format": store_manifest.FORMAT,
        "mark": request.mark,
        "revision": request.revision,
        "job_id": request.job_id,
        "builder_files": store_manifest.builder_files(request.code_dir),
        "declared_tables": tables.sha256,
        "files": store_manifest.store_sha256s(staging),
        "sources": history.sources,
        "releases": history.release_records,
        "steps": history.steps,
        "dating": history.dating,
        "go_plus_reader_disagreements": history.disagreements,
        "plus_layer_masked_kinds": sorted(kind_name(k) for k in Kind if k not in PLUS_KINDS),
        "truth_verdicts": dict(sorted(verdicts.items())),
        **derived,
        "refusals": refusals,
        "status": "refused" if refusals else "complete",
    }


def build_store(request: BuildRequest) -> tuple[Path, dict[str, Any]]:
    """Build one store; returns its folder (``<out_root>/<manifest sha256>``) and manifest."""
    history = accumulate(request)
    staging = request.out_root / f".building-{request.job_id or 'local'}-{request.mark}"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    write_content(history, staging, request.declared)
    manifest = manifest_of(request, history, staging)
    sha256 = store_manifest.write_manifest(staging, manifest)
    folder = request.out_root / sha256
    if folder.exists():
        shutil.rmtree(staging)
    else:
        staging.rename(folder)
    return folder, manifest


def request_from(args: argparse.Namespace, mark: int | None = None) -> BuildRequest:
    """A build request from the command line, at ``mark`` when given (an instance view)."""
    mark = int(args.mark) if mark is None else mark
    return BuildRequest(
        mark=mark,
        releases=read_release_list(Path(args.release_list), mark),
        go_root=Path(args.go_root),
        declared=Path(args.declared),
        out_root=Path(args.out) / str(mark),
        revision=args.revision,
        code_dir=Path(args.code_dir),
        job_id=args.job_id,
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.ontology_history.build")
    parser.add_argument("--release-list", required=True, help="the declared release list (TSV)")
    parser.add_argument("--mark", required=True, type=int, help="the store's mark, a GOA release")
    parser.add_argument("--go-root", required=True, help="the mirror of the GO release archive")
    parser.add_argument("--declared", required=True, help="the declared tables' folder")
    parser.add_argument("--out", required=True, help="the ontology-history root")
    parser.add_argument("--revision", required=True)
    parser.add_argument("--code-dir", default=".", help="where the builder files are read from")
    parser.add_argument("--job-id", default="")
    parser.add_argument("--view-marks", default="", help="instance views to compare, as 160,194")
    parser.add_argument("--views-out", default="", help="where the instance-view builds go")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        request = request_from(args)
        folder, manifest = build_store(request)
    except REFUSALS as refused:
        print(json.dumps({"status": "refused", "reason": str(refused)}))
        return 2
    summary: dict[str, Any] = {"status": manifest["status"], "folder": str(folder)}
    views_differ = False
    if args.view_marks and manifest["status"] == "complete":
        from protea.core.ontology_history.view import compare_instance_views

        marks = [int(mark) for mark in args.view_marks.split(",")]
        views = replace(request, out_root=Path(args.views_out or folder.parent / "views"))
        record = compare_instance_views(folder, views, args, marks)
        summary["instance_views"] = record["status"]
        views_differ = record["status"] != "equal"
    summary["peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps(summary, sort_keys=True))
    if manifest["status"] != "complete":
        return 3
    return 4 if views_differ else 0


if __name__ == "__main__":
    sys.exit(main())
