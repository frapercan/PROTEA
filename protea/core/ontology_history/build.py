"""Build the ontology history store of a mark (addendum 2, 3; landing L2), on a cluster node.

From a release list (the snapshots and their paired GO folders), the fetched GO root
(``SRC_DIR/go``, laid out by :mod:`.layout`) and the declaration of its files
(``go_history_files.tsv``), every paired release is checked against its declared files,
read in axis order (:mod:`.release`), accumulated (:mod:`.history`), and written to
``<out>/<mark>/<manifest sha256>/``: the seven content files of :mod:`.tables`, the four
declared tables copied from the builder code, and ``manifest.json``.

Run ``python -m protea.core.ontology_history.build --help``. Exit status: 0 a complete
store; 2 the inputs did not hold (a folder that differs from its declared files, a file
dated after its snapshot, a missing go.obo, a truth view that fails its check, a mark after
the platform's), nothing written; 3 a store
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
from typing import Any, Final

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
from protea.core.ontology_history.facts import (
    PLUS_KINDS,
    RECORD_ONLY_KINDS,
    TEXT_KINDS,
    Kind,
    kind_name,
)
from protea.core.ontology_history.history import History
from protea.core.ontology_history.layout import (
    DeclaredFilesRefused,
    check_folder,
    read_declared_files,
)
from protea.core.ontology_history.mappings import file_continuity
from protea.core.ontology_history.release import ReleaseRefused, read_release
from protea.core.ontology_history.tables import presence_table, rows_table, write_table
from protea.core.ontology_history.truth import TruthViewRefused

#: What refuses a build before anything is written (exit 2).
REFUSALS = (
    AxisRefused,
    DeclaredFilesRefused,
    DeclaredTableRefused,
    GoFileRefused,
    ReleaseRefused,
    TruthViewRefused,
)
#: The truth verdicts whose folders the manifest names one by one, because each is a
#: disagreement between two files of one folder that a reader of the store has to see.
NAMED_VERDICTS: Final[tuple[str, ...]] = ("not_comparable", "two_builds_one_data_version")
#: The record-only kinds by name: their events enter no bulk category and no burst total.
_RECORD_ONLY: frozenset[int] = frozenset(int(kind) for kind in RECORD_ONLY_KINDS)
_RECORD_NAMES: frozenset[str] = frozenset(kind_name(kind) for kind in RECORD_ONLY_KINDS)


@dataclass(frozen=True)
class BuildRequest:
    """One build: the mark, its releases, where the files are and where the store goes."""

    mark: int
    releases: tuple[GoRelease, ...]
    go_root: Path
    declared_files: Path
    declared: Path
    out_root: Path
    revision: str
    code_dir: Path
    job_id: str


def instances_of(mark: int) -> list[int]:
    """The opening cuts at or before ``mark``, each an instance its bulk events are named for."""
    return sorted(cut for cut in OPENING_CUT_LATTICES if cut <= mark)


def accumulate(request: BuildRequest) -> History:
    """Every paired release checked against its declared files, read and accumulated."""
    declared = read_declared_files(request.declared_files)
    two_builds = read_declared(request.declared).two_builds
    history = History()
    for release in request.releases:
        check_folder(request.go_root, release.folder, declared)
        history.add(read_release(request.go_root, release, two_builds))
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
    """Each step's events counted by ``event|predicate``, the bulk events' categories.

    The record-only kinds' events (header, provenance) are left out (invariant 42).
    """
    found: list[dict[str, int]] = [{} for _ in history.steps]
    for before, _, event in history.events:
        if event.fact_kind in _RECORD_ONLY:
            continue
        counts = found[before]
        name = f"{event.event}|{event.predicate}"
        counts[name] = counts.get(name, 0) + 1
    return found


def instance_lasts(history: History, mark: int) -> dict[int, int]:
    """The last ordinal each instance of ``mark`` reads (its opening cut's GO release)."""
    found = {}
    for cut in instances_of(mark):
        paired = [r["ordinal"] for r in history.release_records if min(r["snapshots"]) <= cut]
        if paired:
            found[cut] = max(paired)
    return found


def verdict_summary(
    rows: Sequence[dict[str, Any]],
) -> tuple[dict[str, int], dict[str, list[str]]]:
    """The truth verdicts counted, and the folders of each verdict the manifest names.

    A named verdict is one where two files of one folder disagree, which a reader of the
    store has to know about. The addendum expects ``not_comparable`` at 2013-04-01 only
    (2.7) and ``two_builds_one_data_version`` at 2017-04-01 only (decision B15); the lists
    make any other folder visible.
    """
    verdicts: dict[str, int] = {}
    for row in rows:
        verdicts[row["verdict"]] = verdicts.get(row["verdict"], 0) + 1
    folders = {
        verdict: [row["folder"].isoformat() for row in rows if row["verdict"] == verdict]
        for verdict in NAMED_VERDICTS
    }
    return dict(sorted(verdicts.items())), folders


def analyses(history: History, tables: DeclaredTables, mark: int) -> dict[str, Any]:
    """The manifest's derived parts: text bursts and bulk events per instance, continuity.

    Each instance's bursts pool their null over its own steps only (addendum 2.5), so a
    burst named for an earlier instance reads nothing after its cut.
    """
    text_kinds = sorted(kind_name(kind) for kind in TEXT_KINDS)
    totals = [
        sum(n for kind, n in step["fact_events_by_kind"].items() if kind not in _RECORD_NAMES)
        for step in history.steps
    ]
    categories = bulk_categories(history)
    text: dict[str, list[dict[str, Any]]] = {}
    bulk: dict[str, list[dict[str, Any]]] = {}
    for cut, last in instance_lasts(history, mark).items():
        text[str(cut)] = (
            text_bursts(
                [step["fact_events_by_kind"] for step in history.steps],
                totals,
                _step_dates(history),
                tables.seams,
                text_kinds,
                last - 1,
            )
            if last
            else []
        )
        bulk[str(cut)] = bulk_events(categories, last - 1) if last else []
    folders = [r["folder"] for r in history.release_records]
    report = file_continuity(
        history.file_names, folders, tables.alias_groups, tables.source_changes
    )
    _, named = verdict_summary(history.truth_rows)
    return {
        "text_bursts": text,
        "bulk_events": bulk,
        "mapping_continuity": report,
        "stale_plus_sources": [
            r["folder"] for r in history.release_records if r["plus_source_stale"]
        ],
        **{f"truth_{verdict}": named[verdict] for verdict in NAMED_VERDICTS},
    }


def manifest_of(request: BuildRequest, history: History, staging: Path) -> dict[str, Any]:
    """The store's manifest, its status and refusals included."""
    tables = read_declared(request.declared)
    derived = analyses(history, tables, request.mark)
    refusals = [
        f"mapping files {entry['from']}->{entry['to']}: {', '.join(entry['undeclared'])}"
        for entry in derived["mapping_continuity"]
        if entry["undeclared"]
    ]
    verdicts, _ = verdict_summary(history.truth_rows)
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
        "plus_kinds_masked_at_a_reader_switch": sorted(
            kind_name(k) for k in Kind if k not in PLUS_KINDS
        ),
        "truth_verdicts": verdicts,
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
        declared_files=Path(args.declared_files),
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
    parser.add_argument("--go-root", required=True, help="the fetched GO root (SRC_DIR/go)")
    parser.add_argument(
        "--declared-files",
        required=True,
        help="the declaration of its files (go_history_files.tsv)",
    )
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
