"""Instance views of a store, compared with builds at their cuts (invariant 7).

An instance at cut ``c`` reads the store of its mark through a view: the keys with every
bit after ``c`` cleared (and the keys left with none dropped), the member runs cut at
``c``, and the snapshot, support and fan-out rows up to ``c``. The view must equal a
store built at mark ``c`` from the same snapshot list:

* every content file of the view, written by the same row-group writer, hashes as the
  build's file does;
* the manifest's parts that describe snapshots up to ``c`` (per-snapshot records,
  sources, assigner names first seen by ``c``, continuity steps ending by ``c``, the
  lattices of the opening cuts up to ``c``) equal the build's;
* the readers at ``c`` on a deterministic sample of accessions, on snapshot ``c``'s own
  ontology, give byte-identical outputs on both.

A store of format 2 compares its side files the same way (each side table's bits after
``c`` cleared, the per-snapshot files' rows up to ``c``), its seam report up to ``c``, and,
among the readers, the side state of the sampled accessions and the digests of the
whole-store tables at ``c`` (invariant 7 extended to every side table).

The cluster job builds the views of store 211 at 160, 177 and 194 in the same job and
writes the comparison beside the store (``<store sha256>.instance-views.json``, never
inside the store's folder, whose files are hashed).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import shutil
from collections.abc import Iterator
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence import read, side_read
from protea.core.knowledge_presence.build_sides import SIDE_SCHEMAS
from protea.core.knowledge_presence.history_links import AXES_SCHEMA, SNAPSHOT_AXES
from protea.core.knowledge_presence.keys import CODES
from protea.core.knowledge_presence.manifest import content_files_of, file_sha256
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.reduce import (
    FANOUT_SCHEMA,
    KEYS_SCHEMA,
    MEMBERS_SCHEMA,
    SUPPORT_SCHEMA,
)
from protea.core.knowledge_presence.snapshots import SNAPSHOT_SCHEMA, SNAPSHOT_SCHEMA_SIDES
from protea.core.knowledge_presence.spill import ROW_GROUP_ROWS, RowGroups
from protea.core.knowledge_presence.store import Store, accession_slices, dumps, open_store

_WORD: Final[int] = (1 << 64) - 1
#: The manifest's parts that every build carries alike.
_SHARED_PARTS: Final[tuple[str, ...]] = (
    "store",
    "format",
    "revision",
    "builder_files",
    "codes",
    "electronic_kinds",
    "channels",
)


def mask_words(ordinal: int) -> tuple[int, int]:
    """The low and high words of the bits ``0..ordinal``."""
    bits = (1 << (ordinal + 1)) - 1
    return bits & _WORD, bits >> 64


#: An empty presence word, as a word and not as a Python integer: see ``_masked``.
NO_WORD: Final[pa.Scalar] = pa.scalar(0, pa.uint64())


def _masked(table: pa.Table, ordinal: int, words: tuple[str, str]) -> tuple[pa.Table, pa.Array]:
    """``table`` with the bits after ``ordinal`` cleared in ``words``; which rows keep one.

    The zero is a word of its own type: against a Python ``0`` pyarrow reads the pair as
    signed and casts the column, which refuses any word whose top bit is set, that is any
    row present at ordinal 63 or 127.
    """
    low, high = mask_words(ordinal)
    masked_low = pc.bit_wise_and(table.column(words[0]), pa.scalar(low, pa.uint64()))
    masked_high = pc.bit_wise_and(table.column(words[1]), pa.scalar(high, pa.uint64()))
    table = table.set_column(table.schema.get_field_index(words[0]), words[0], masked_low)
    table = table.set_column(table.schema.get_field_index(words[1]), words[1], masked_high)
    return table, pc.or_(pc.not_equal(masked_low, NO_WORD), pc.not_equal(masked_high, NO_WORD))


def _keys_view(table: pa.Table, ordinal: int) -> pa.Table:
    """Keys (and every side table with presence words): the bits up to the cut, the rows
    that keep one."""
    table, keep = _masked(table, ordinal, ("presence_low", "presence_high"))
    return table.filter(keep)


def _gaf_presence_view(table: pa.Table, ordinal: int) -> pa.Table:
    """The any-row set: both words masked, the rows that are in a set up to the cut."""
    table, keep = _masked(table, ordinal, ("set_low", "set_high"))
    table, _ = _masked(table, ordinal, ("any_row_low", "any_row_high"))
    return table.filter(keep)


def _members_view(table: pa.Table, ordinal: int) -> pa.Table:
    table = table.filter(pc.less_equal(table.column("first"), ordinal))
    last = pc.min_element_wise(table.column("last"), pa.scalar(ordinal, pa.uint8()))
    return table.set_column(table.schema.get_field_index("last"), "last", last)


def _rows_up_to(column: str) -> Any:
    def view(table: pa.Table, ordinal: int) -> pa.Table:
        return table.filter(pc.less_equal(table.column(column), ordinal))

    return view


_VIEWS: Final[dict[str, Any]] = {
    "keys.parquet": _keys_view,
    "members.parquet": _members_view,
    "support.parquet": _rows_up_to("snapshot"),
    "reference_fanout.parquet": _rows_up_to("snapshot"),
    "snapshots.parquet": _rows_up_to("ordinal"),
    SNAPSHOT_AXES: _rows_up_to("ordinal"),
    **{name: _keys_view for name in SIDE_SCHEMAS},
    "gaf_presence.parquet": _gaf_presence_view,
    "applied_mapping_counts.parquet": _rows_up_to("snapshot"),
    "census.parquet": _rows_up_to("snapshot"),
}


def _batches(path: Path) -> Iterator[pa.Table]:
    reader = pq.ParquetFile(path)
    for batch in reader.iter_batches(batch_size=ROW_GROUP_ROWS):
        yield pa.Table.from_batches([batch])


#: The schema the builder writes each file with: a list column read back from Parquet
#: names its item ``element``, and the bytes record the name the writer was given.
_SCHEMAS: Final[dict[str, pa.Schema]] = {
    "keys.parquet": KEYS_SCHEMA,
    "members.parquet": MEMBERS_SCHEMA,
    "support.parquet": SUPPORT_SCHEMA,
    "reference_fanout.parquet": FANOUT_SCHEMA,
    "snapshots.parquet": SNAPSHOT_SCHEMA,
    SNAPSHOT_AXES: AXES_SCHEMA,
    **SIDE_SCHEMAS,
}
#: The files the builder writes in one shot, which a view writes the same way or its bytes
#: would not hash as the build's.
_WHOLE: Final[tuple[str, ...]] = ("snapshots.parquet", SNAPSHOT_AXES)


def view_file(source: Path, ordinal: int, target: Path, rows: int = ROW_GROUP_ROWS) -> str:
    """One content file's view at ``ordinal``, written as the builder writes it; its sha256."""
    schema = _SCHEMAS[source.name]
    view = _VIEWS[source.name]
    if source.name in _WHOLE:
        table = pq.read_table(source)
        if source.name == "snapshots.parquet" and "companion_sha256" in table.column_names:
            schema = SNAPSHOT_SCHEMA_SIDES
        table = view(table, ordinal).cast(schema)
        pq.write_table(table, target, compression="zstd")
        return file_sha256(target)
    writer = RowGroups(target, schema, rows)
    for table in _batches(source):
        writer.write(view(table, ordinal))
    writer.close()
    return file_sha256(target)


def comparable_manifest(manifest: dict[str, Any], mark: int) -> dict[str, Any]:
    """The parts of a manifest that describe the snapshots up to ``mark``."""

    def up_to(entries: list[dict[str, Any]], field: str) -> list[dict[str, Any]]:
        return [entry for entry in entries if int(entry[field]) <= mark]

    aliases = []
    for group in manifest["aliases"]:
        names = [
            {**name, "rows": {r: n for r, n in name["rows"].items() if int(r) <= mark}}
            for name in group["names"]
            if int(name["first_snapshot"]) <= mark
        ]
        if names:
            aliases.append({"canonical": group["canonical"], "names": names})
    lattice = manifest["lattice"]
    sides = {}
    if "relation_seams" in manifest:
        sides = {
            "presence_list": manifest["presence_list"],
            "relation_seams": up_to(manifest["relation_seams"], "to"),
            "electronic_references_kept": up_to(manifest["electronic_references_kept"], "release"),
        }
    return {
        **sides,
        **{part: manifest[part] for part in _SHARED_PARTS},
        "snapshots": up_to(manifest["snapshots"], "release"),
        "sources": up_to(manifest["sources"], "release"),
        "aliases": aliases,
        "continuity": up_to(manifest["continuity"], "to"),
        "lattice": {
            "bands": lattice["bands"],
            "instances": {c: v for c, v in lattice["instances"].items() if int(c) <= mark},
        },
    }


def sample_accessions(store: Store, release: int, size: int) -> list[str]:
    """A deterministic sample of the members at ``release``: every k-th in sorted order."""
    every = [
        a for piece in accession_slices(store, 1_000_000, store.ordinal(release)) for a in piece
    ]
    if size <= 0 or not every:
        return []
    stride = max(1, len(every) // size)
    return every[::stride][:size]


def reader_outputs(store: Store, release: int, accessions: list[str], obo: Path) -> str:
    """The readers at ``release`` on ``accessions``, as one canonical JSON text."""
    axis = read_end_ontology(obo)
    ordinal = store.ordinal(release)
    outputs: dict[str, Any] = {
        "snapshot": read.snapshots(store)[ordinal],
        "lattice": asdict(read.lattice(store, release, release)),
        "observed": read.observed(store, release, accessions, CODES),
        "state": read.state(store, release, accessions, axis),
        "history": read.history(store, release, accessions, axis),
    }
    if ordinal > 0:
        earlier = store.snapshots[ordinal - 1].release
        step = read.transition(store, earlier, release, accessions, axis, release)
        outputs["transition"] = {
            "events": step.events,
            "blocks_at_t0": sorted(step.blocks_at_t0.items()),
            "blocks_gone": sorted(step.blocks_gone.items()),
        }
        # Invariant 7 names it: a name or entry first seen after the cut fails here.
        outputs["action_vocabulary"] = read.action_vocabulary(store, release, accessions, axis)
    outputs["members"] = read.members(store, release, accessions)
    if store.format >= 2:
        outputs["sides"] = side_read.side_state(store, release, accessions)
        outputs["whole"] = side_read.whole_tables_at(store, release)
    return dumps(outputs)


def compare_view(store: Store, build: Store, work: Path, obo: Path, sample: int) -> dict[str, Any]:
    """One instance view of ``store`` at ``build``'s mark against ``build``."""
    mark = build.mark
    ordinal = store.ordinal(mark)
    folder = work / f"view-{mark}"
    folder.mkdir(parents=True, exist_ok=True)
    files = {}
    try:
        for name in content_files_of(store.format):
            files[name] = {
                "view": view_file(store.folder / name, ordinal, folder / name),
                "build": build.manifest["files"][name],
            }
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    accessions = sample_accessions(build, mark, sample)
    manifests_equal = comparable_manifest(store.manifest, mark) == comparable_manifest(
        build.manifest, mark
    )
    readers_equal = reader_outputs(store, mark, accessions, obo) == reader_outputs(
        build, mark, accessions, obo
    )
    files_equal = all(entry["view"] == entry["build"] for entry in files.values())
    return {
        "mark": mark,
        "build": build.folder.name,
        "files": files,
        "files_equal": files_equal,
        "manifest_equal": manifests_equal,
        "sampled_accessions": len(accessions),
        "readers_equal": readers_equal,
        "status": "equal" if files_equal and manifests_equal and readers_equal else "differs",
    }


def compare_instance_views(
    folder: Path, args: argparse.Namespace, marks: list[int]
) -> dict[str, Any]:
    """Build the store of each mark in ``marks`` from the same list and compare (invariant 7).

    The record is written beside ``folder`` as ``<folder name>.instance-views.json``.
    """
    from protea.core.knowledge_presence.build import build_store, request_from_list

    store = open_store(folder, allow_refused=True)
    views_out = Path(args.views_out or Path(args.out) / "instance-views")
    results = []
    for mark in sorted(marks):
        request = request_from_list(args.snapshots, args, mark=mark)
        request = replace(
            request, out_root=views_out / str(mark), work=Path(args.work) / f"view-{mark}"
        )
        built, _ = build_store(request)
        build = open_store(built, allow_refused=True)
        obo = request.snapshots[-1].obo
        results.append(compare_view(store, build, Path(args.work), obo, args.view_sample))
    record = {
        "store": folder.name,
        "mark": store.mark,
        "views": results,
        "status": "equal" if all(r["status"] == "equal" for r in results) else "differs",
    }
    target = folder.parent / f"{folder.name}.instance-views.json"
    target.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return record


__all__ = [
    "comparable_manifest",
    "compare_instance_views",
    "compare_view",
    "mask_words",
    "reader_outputs",
    "sample_accessions",
    "view_file",
]
