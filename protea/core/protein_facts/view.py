"""Instance views of a protein facts store (invariant 44, invariant 7 extended).

The view of a store at a snapshot t keeps what a store built with mark t would hold: the
Swiss-Prot facts' bits up to t's paired release (the UniProt axis), the bits of the facts
seen through a GAF up to t (the snapshot axis), a fact left with no bit dropped, and the
releases and snapshots up to those ordinals. :func:`view_folder` writes it; a view at t
must equal, byte for byte and file by file, the store built from the same list with mark
t, and every reading of a sample of accessions at every snapshot up to t must equal the
build's (:func:`compare_view`). The manifests' records of those releases and snapshots
must be equal too.

``pyarrow`` and the standard library.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence import spill
from protea.core.knowledge_presence.manifest import canonical_json, file_sha256
from protea.core.protein_facts.files import CONTENT_FILES, FACTS, RELEASES, SEEN, SNAPSHOTS
from protea.core.protein_facts.read import (
    ProteinFactsStore,
    dumps,
    open_store,
    reading_at,
    rows_of,
)

#: Accessions whose readings are compared by default.
SAMPLE: Final[int] = 2_000


def mask_words(ordinal: int) -> tuple[int, int]:
    """The low and high words with every bit up to ``ordinal`` set."""
    bits = (1 << (ordinal + 1)) - 1
    return bits & ((1 << 64) - 1), bits >> 64


def _masked(table: pa.Table, ordinal: int) -> pa.Table:
    low_mask, high_mask = mask_words(ordinal)
    low = pc.bit_wise_and(table.column("presence_low"), pa.scalar(low_mask, pa.uint64()))
    high = pc.bit_wise_and(table.column("presence_high"), pa.scalar(high_mask, pa.uint64()))
    table = table.set_column(table.schema.get_field_index("presence_low"), "presence_low", low)
    table = table.set_column(table.schema.get_field_index("presence_high"), "presence_high", high)
    zero = pa.scalar(0, pa.uint64())
    keep = pc.or_(pc.not_equal(table.column("presence_low"), zero), pc.not_equal(high, zero))
    return table.filter(keep)


def _view_facts(source: Path, ordinal: int, target: Path) -> None:
    parquet = pq.ParquetFile(source)
    writer = spill.RowGroups(target, parquet.schema_arrow)
    for group in range(parquet.num_row_groups):
        writer.write(_masked(parquet.read_row_group(group), ordinal))
    writer.close()


def _rows_up_to(source: Path, ordinal: int, target: Path) -> None:
    table = pq.read_table(source)
    kept = table.filter(pc.less_equal(table.column("ordinal"), ordinal))
    pq.write_table(kept, target)


def view_folder(store: ProteinFactsStore, release: int, target: Path) -> dict[str, str]:
    """Write the view of ``store`` at snapshot ``release`` into ``target``; its sha256s."""
    row = store.snapshot(release)
    snapshot, uniprot = int(row["ordinal"]), int(row["uniprot_ordinal"])
    target.mkdir(parents=True, exist_ok=True)
    _view_facts(store.folder / FACTS, uniprot, target / FACTS)
    _view_facts(store.folder / SEEN, snapshot, target / SEEN)
    _rows_up_to(store.folder / RELEASES, uniprot, target / RELEASES)
    _rows_up_to(store.folder / SNAPSHOTS, snapshot, target / SNAPSHOTS)
    return {name: file_sha256(target / name) for name in CONTENT_FILES}


def comparable_records(manifest: dict[str, Any], snapshot: int, uniprot: int) -> dict[str, Any]:
    """The manifest's records of the releases and snapshots up to the view's ordinals."""
    return {
        "uniprot_releases": [r for r in manifest["uniprot_releases"] if r["ordinal"] <= uniprot],
        "snapshots": [s for s in manifest["snapshots"] if s["ordinal"] <= snapshot],
    }


def sample_accessions(store: ProteinFactsStore, size: int = SAMPLE) -> list[str]:
    """Up to ``size`` accessions spread evenly over both facts files, sorted.

    The accessions are read one row group at a time, each group's distinct ones kept.
    """
    found: set[str] = set()
    for name in (FACTS, SEEN):
        parquet = pq.ParquetFile(store.folder / name)
        for group in range(parquet.num_row_groups):
            column = parquet.read_row_group(group, columns=["accession"]).column("accession")
            found.update(pc.unique(column).to_pylist())
    ordered = sorted(found)
    step = max(1, len(ordered) // max(1, size))
    return ordered[::step][:size]


def compare_view(
    store: ProteinFactsStore, build: ProteinFactsStore, work: Path, sample: int = SAMPLE
) -> dict[str, Any]:
    """The view of ``store`` at ``build``'s mark against ``build``: files, records, readings."""
    row = store.snapshot(build.mark)
    snapshot, uniprot = int(row["ordinal"]), int(row["uniprot_ordinal"])
    viewed = view_folder(store, build.mark, work / f"view-{build.mark}")
    built = {name: file_sha256(build.folder / name) for name in CONTENT_FILES}
    files_differ = sorted(name for name in CONTENT_FILES if viewed[name] != built[name])
    records_equal = canonical_json(
        comparable_records(store.manifest, snapshot, uniprot)
    ) == canonical_json(comparable_records(build.manifest, snapshot, uniprot))
    accessions = sample_accessions(build, sample)
    # The sample's rows are read once from each store; each snapshot asks them its own bits.
    store_rows, build_rows = rows_of(store, accessions), rows_of(build, accessions)
    readings_differ = [
        int(r["release"])
        for r in build.snapshots
        if dumps(reading_at(store, int(r["release"]), accessions, store_rows))
        != dumps(reading_at(build, int(r["release"]), accessions, build_rows))
    ]
    equal = not files_differ and records_equal and not readings_differ
    return {
        "mark": build.mark,
        "status": "equal" if equal else "differ",
        "files_differ": files_differ,
        "records_equal": records_equal,
        "readings_differ": readings_differ,
        "accessions_read": len(accessions),
        "build": build.folder.name,
    }


def compare_instance_views(
    folder: Path,
    args: argparse.Namespace,
    marks: Sequence[int],
    build_at: Callable[[argparse.Namespace, int], Path],
) -> dict[str, Any]:
    """Build the store of each mark and compare the store's view at it; the record is
    written beside the store as ``<manifest sha256>.instance-views.json``."""
    store = open_store(folder)
    work = Path(args.views_out)
    views = []
    for mark in marks:
        build = open_store(build_at(args, mark))
        views.append(compare_view(store, build, work, int(args.view_sample)))
    record = {
        "store": folder.name,
        "status": "equal" if all(v["status"] == "equal" for v in views) else "differ",
        "views": views,
    }
    (folder.parent / f"{folder.name}.instance-views.json").write_text(
        json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return record


__all__ = [
    "SAMPLE",
    "comparable_records",
    "compare_instance_views",
    "compare_view",
    "mask_words",
    "sample_accessions",
    "view_folder",
]
