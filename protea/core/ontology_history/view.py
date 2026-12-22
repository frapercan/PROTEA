"""Instance views of an ontology history store, compared with builds at their cuts.

An instance at cut ``c`` reads the store of its mark through a view (invariant 34, the
GO-axis form of invariants 6 and 7): the facts, mapping facts and GO_REF facts with every
bit after ``go(c)`` cleared (and the rows left with none dropped), the events of the steps
up to ``go(c)``, and the release, truth and mapping-file rows up to it, each release's
snapshots cut at ``c``. The view must equal a store built at mark ``c`` from the same list:

* every file of the view, written by the same writer, hashes as the build's file does;
* the manifest's parts that describe releases up to ``go(c)`` (releases, steps, sources,
  dating, the go-plus readers' disagreements, the truth verdicts) equal the build's, and
  its derived parts (text bursts and bulk events per instance, mapping-file continuity,
  the stale plus sources, the folders whose truth views are not comparable), computed
  again from the view by the build's own functions, equal the build's.

The cluster job builds the views in the same job and writes the comparison beside the
store (``<store sha256>.instance-views.json``, never inside the store's folder); each
view's build and written view are removed once the comparison is written, the record kept.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import shutil
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence.manifest import canonical_json, file_sha256
from protea.core.ontology_history.axis import mask, words
from protea.core.ontology_history.build import (
    BuildRequest,
    analyses,
    build_store,
    request_from,
    verdict_summary,
)
from protea.core.ontology_history.declared import TABLES, read_declared
from protea.core.ontology_history.events import Event
from protea.core.ontology_history.history import History
from protea.core.ontology_history.manifest import STORE_FILES, verify_folder
from protea.core.ontology_history.tables import write_table

#: The manifest's parts every build of one code and list carries alike.
SHARED_PARTS: Final[tuple[str, ...]] = (
    "store",
    "format",
    "revision",
    "builder_files",
    "declared_tables",
    "plus_kinds_masked_at_a_reader_switch",
)
#: The manifest's parts compared after the view's cut.
CUT_PARTS: Final[tuple[str, ...]] = (
    "releases",
    "steps",
    "sources",
    "dating",
    "go_plus_reader_disagreements",
    "truth_verdicts",
    "text_bursts",
    "bulk_events",
    "mapping_continuity",
    "stale_plus_sources",
    "truth_not_comparable",
    "truth_two_builds_one_data_version",
)


#: An empty presence word, as a word and not as a Python integer: against a Python ``0``
#: pyarrow reads the pair as signed and casts the column, which refuses any word whose top
#: bit is set, that is any term present at ordinal 63 or 127.
NO_WORD: Final[pa.Scalar] = pa.scalar(0, pa.uint64())


def _masked(table: pa.Table, ordinal: int) -> pa.Table:
    low, high = words(mask(ordinal))
    masked_low = pc.bit_wise_and(table.column("presence_low"), pa.scalar(low, pa.uint64()))
    masked_high = pc.bit_wise_and(table.column("presence_high"), pa.scalar(high, pa.uint64()))
    table = table.set_column(
        table.schema.get_field_index("presence_low"), "presence_low", masked_low
    )
    table = table.set_column(
        table.schema.get_field_index("presence_high"), "presence_high", masked_high
    )
    return table.filter(
        pc.or_(pc.not_equal(masked_low, NO_WORD), pc.not_equal(masked_high, NO_WORD))
    )


def _up_to(column: str) -> Any:
    def view(table: pa.Table, ordinal: int) -> pa.Table:
        return table.filter(pc.less_equal(table.column(column), ordinal))

    return view


def _releases(table: pa.Table, ordinal: int, cut: int) -> pa.Table:
    table = table.filter(pc.less_equal(table.column("ordinal"), ordinal))
    snapshots = [[s for s in found if s <= cut] for found in table.column("snapshots").to_pylist()]
    index = table.schema.get_field_index("snapshots")
    return table.set_column(index, "snapshots", pa.array(snapshots, pa.list_(pa.uint16())))


_VIEWS: Final[dict[str, Any]] = {
    "ontology_facts.parquet": _masked,
    "mapping_facts.parquet": _masked,
    "go_ref_facts.parquet": _masked,
    "ontology_events.parquet": _up_to("to_ordinal"),
    "truth_view_checks.parquet": _up_to("ordinal"),
    "mapping_files.parquet": _up_to("ordinal"),
}


def last_ordinal(manifest: dict[str, Any], cut: int) -> int:
    """The last GO release a snapshot at or before ``cut`` reads."""
    found = [r["ordinal"] for r in manifest["releases"] if min(r["snapshots"]) <= cut]
    if not found:
        raise ValueError(f"no release of the store pairs with a snapshot at or before {cut}")
    return int(max(found))


def write_view(folder: Path, cut: int, target: Path) -> int:
    """The view of the store in ``folder`` at ``cut``, written into ``target``; its last ordinal."""
    manifest = verify_folder(folder)
    ordinal = last_ordinal(manifest, cut)
    target.mkdir(parents=True, exist_ok=True)
    for name in STORE_FILES:
        if name in TABLES:
            shutil.copyfile(folder / name, target / name)
            continue
        table = pq.read_table(folder / name)
        if name == "ontology_releases.parquet":
            write_table(_releases(table, ordinal, cut), target / name)
        else:
            write_table(_VIEWS[name](table, ordinal), target / name)
    return ordinal


def _history_of(view: Path, parts: dict[str, Any], ordinal: int) -> History:
    """The parts of a :class:`History` the derived analyses read, from a written view."""
    history = History()
    history.steps = parts["steps"]
    history.release_records = parts["releases"]
    history.release_rows = pq.read_table(view / "ontology_releases.parquet").to_pylist()
    for row in pq.read_table(view / "ontology_events.parquet").to_pylist():
        event = Event(
            row["level"],
            row["event"],
            row["subject"],
            row["predicate"],
            row["object"],
            row["layer"],
            row["fact_kind"],
        )
        history.events.append((row["from_ordinal"], row["to_ordinal"], event))
    history.truth_rows = pq.read_table(view / "truth_view_checks.parquet").to_pylist()
    files = pq.read_table(view / "mapping_files.parquet").to_pylist()
    for row in history.release_rows[: ordinal + 1]:
        held = {f["file"] for f in files if f["ordinal"] == row["ordinal"] and f["present"]}
        history.file_names.append(held if row["external2go_present"] else None)
    return history


def manifest_view(manifest: dict[str, Any], view: Path, cut: int, ordinal: int) -> dict[str, Any]:
    """The manifest parts of the store's view at ``cut``."""
    folders = {r["folder"] for r in manifest["releases"] if r["ordinal"] <= ordinal}
    releases = [
        {**r, "snapshots": [s for s in r["snapshots"] if s <= cut]}
        for r in manifest["releases"]
        if r["ordinal"] <= ordinal
    ]
    verdicts, _ = verdict_summary(pq.read_table(view / "truth_view_checks.parquet").to_pylist())
    parts = {
        "releases": releases,
        "steps": [s for s in manifest["steps"] if s["to"] <= ordinal],
        "sources": [s for s in manifest["sources"] if s["folder"] in folders],
        "dating": [d for d in manifest["dating"] if d["folder"] in folders],
        "go_plus_reader_disagreements": [
            d for d in manifest["go_plus_reader_disagreements"] if d["folder"] in folders
        ],
        "truth_verdicts": verdicts,
    }
    history = _history_of(view, parts, ordinal)
    parts.update(analyses(history, read_declared(view), cut))
    return parts


def compare_view(folder: Path, build: Path, cut: int, target: Path) -> dict[str, Any]:
    """The store's view at ``cut`` against the store built at ``cut``."""
    ordinal = write_view(folder, cut, target)
    manifest, built = verify_folder(folder), verify_folder(build)
    files = {name: file_sha256(target / name) == built["files"][name] for name in STORE_FILES}
    view_parts = manifest_view(manifest, target, cut, ordinal)
    parts = {
        name: canonical_json({"part": view_parts[name]}) == canonical_json({"part": built[name]})
        for name in CUT_PARTS
    }
    parts.update({name: manifest[name] == built[name] for name in SHARED_PARTS})
    return {
        "mark": cut,
        "last_ordinal": ordinal,
        "build": build.name,
        "files_equal": all(files.values()),
        "files": files,
        "manifest_equal": all(parts.values()),
        "manifest_parts": parts,
    }


def compare_instance_views(
    folder: Path, request: BuildRequest, args: argparse.Namespace, marks: Sequence[int]
) -> dict[str, Any]:
    """Every instance view compared with its build; the record written beside the store."""
    views = []
    scratch: list[Path] = []
    for cut in marks:
        built = request_from(args, cut)
        built = replace(built, out_root=request.out_root / str(cut))
        build, _ = build_store(built)
        target = request.out_root / f"view-{cut}"
        views.append(compare_view(folder, build, cut, target))
        scratch += [target, build]
    equal = all(v["files_equal"] and v["manifest_equal"] for v in views)
    record = {"store": folder.name, "status": "equal" if equal else "differ", "views": views}
    (folder.parent / f"{folder.name}.instance-views.json").write_bytes(canonical_json(record))
    # The record names every file's equality and each build's sha256; the builds and the
    # written views are not kept beside the store.
    for path in scratch:
        if path == folder:
            continue
        shutil.rmtree(path, ignore_errors=True)
        if path.parent != request.out_root and not any(path.parent.iterdir()):
            path.parent.rmdir()
    return record


__all__ = [
    "CUT_PARTS",
    "SHARED_PARTS",
    "compare_instance_views",
    "compare_view",
    "last_ordinal",
    "manifest_view",
    "write_view",
]
