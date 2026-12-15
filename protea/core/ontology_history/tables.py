"""The content files of an ontology history store: their schemas, rows and writer.

Every file is written by :func:`write_table` alone (zstd, one fixed row-group size, rows
in one declared order), so a store built twice from the same sources holds byte-identical
files, and a view of a store at a cut, written by the same function, hashes as a build at
that cut does (invariant 34). Strings are written plain; Parquet's own dictionary encoding
stores the repeated ones once.

* ``ontology_releases.parquet``: one row per paired release (addendum 2.4);
* ``ontology_facts.parquet``: one row per distinct fact, its presence on the GO axis as
  two words, sorted by key;
* ``ontology_events.parquet``: one row per event, in step order, with its id;
* ``truth_view_checks.parquet``: one row per release (2.7);
* ``mapping_facts.parquet``, ``mapping_files.parquet``, ``go_ref_facts.parquet``: the
  mapping history (3.2).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq

ROW_GROUP_ROWS: Final[int] = 1_000_000

RELEASES_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("folder", pa.date32()),
        ("snapshots", pa.list_(pa.uint16())),
        ("go_obo_bytes", pa.int64()),
        ("go_obo_sha256", pa.string()),
        ("data_version", pa.string()),
        ("date_header", pa.string()),
        ("format_version", pa.string()),
        ("go_basic_sha256", pa.string()),
        ("go_basic_data_version", pa.string()),
        ("go_plus_file", pa.string()),
        ("go_plus_sha256", pa.string()),
        ("go_plus_json_sha256", pa.string()),
        ("external2go_present", pa.bool_()),
        ("go_references_sha256", pa.string()),
        ("latest_datum_date", pa.date32()),
    ]
)
FACTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("kind", pa.uint8()),
        ("subject", pa.string()),
        ("predicate", pa.string()),
        ("object", pa.string()),
        ("layer", pa.uint8()),
        ("presence_low", pa.uint64()),
        ("presence_high", pa.uint64()),
    ]
)
EVENTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("from_ordinal", pa.uint8()),
        ("to_ordinal", pa.uint8()),
        ("event_id", pa.uint32()),
        ("level", pa.string()),
        ("event", pa.string()),
        ("subject", pa.string()),
        ("predicate", pa.string()),
        ("object", pa.string()),
        ("layer", pa.uint8()),
        ("fact_kind", pa.uint8()),
    ]
)
#: The counts every truth check records, zero where a check does not apply.
TRUTH_COUNTS: Final[tuple[str, ...]] = (
    "live_terms",
    "pairs",
    "cycles",
    "live_not_reaching_root",
    "replaced_by_not_live",
    "go_obo_to_go_basic_live_added",
    "go_obo_to_go_basic_live_removed",
    "go_obo_to_go_basic_pairs_added",
    "go_obo_to_go_basic_pairs_removed",
    "continuity_live_added",
    "continuity_live_removed",
    "continuity_pairs_added",
    "continuity_pairs_removed",
)
TRUTH_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("folder", pa.date32()),
        ("source", pa.string()),
        ("verdict", pa.string()),
        ("view_sha256", pa.string()),
        ("go_obo_view_sha256", pa.string()),
        ("go_basic_view_sha256", pa.string()),
        ("go_obo_data_version", pa.string()),
        ("go_basic_data_version", pa.string()),
        *[(name, pa.int64()) for name in TRUTH_COUNTS],
    ]
)
MAPPING_FACTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("source_file", pa.string()),
        ("external_id", pa.string()),
        ("go_id", pa.string()),
        ("presence_low", pa.uint64()),
        ("presence_high", pa.uint64()),
    ]
)
MAPPING_FILES_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("ordinal", pa.uint8()),
        ("folder", pa.date32()),
        ("folder_present", pa.bool_()),
        ("file", pa.string()),
        ("present", pa.bool_()),
        ("bytes", pa.int64()),
        ("sha256", pa.string()),
        ("version_lines", pa.string()),
        ("facts", pa.int64()),
        ("unreadable_lines", pa.int64()),
    ]
)
GO_REF_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("go_ref", pa.string()),
        ("year", pa.string()),
        ("title", pa.string()),
        ("obsolete", pa.bool_()),
        ("presence_low", pa.uint64()),
        ("presence_high", pa.uint64()),
    ]
)
#: Each content file with its schema, in the order the manifest lists them.
SCHEMAS: Final[dict[str, pa.Schema]] = {
    "go_ref_facts.parquet": GO_REF_SCHEMA,
    "mapping_facts.parquet": MAPPING_FACTS_SCHEMA,
    "mapping_files.parquet": MAPPING_FILES_SCHEMA,
    "ontology_events.parquet": EVENTS_SCHEMA,
    "ontology_facts.parquet": FACTS_SCHEMA,
    "ontology_releases.parquet": RELEASES_SCHEMA,
    "truth_view_checks.parquet": TRUTH_SCHEMA,
}


def write_table(table: pa.Table, path: Path) -> None:
    """Write one content file the one way every store writes it.

    The table is made one chunk first: the writer cuts its pages where its input's chunks
    end, so a view read back and filtered would otherwise write the same rows as other bytes.
    """
    pq.write_table(
        table.cast(SCHEMAS[path.name]).combine_chunks(),
        path,
        compression="zstd",
        row_group_size=ROW_GROUP_ROWS,
        write_statistics=True,
    )


def rows_table(rows: Sequence[Mapping[str, Any]], name: str) -> pa.Table:
    """A content file's table from its rows (dictionaries with every column)."""
    schema = SCHEMAS[name]
    return pa.table({f.name: pa.array([r[f.name] for r in rows], f.type) for f in schema})


def presence_table(keys: Sequence[tuple[Any, ...]], presence: Sequence[int], name: str) -> pa.Table:
    """A table of keys and their presence words, the key columns in schema order."""
    schema = SCHEMAS[name]
    key_fields = [f for f in schema if not f.name.startswith("presence_")]
    columns: dict[str, pa.Array] = {
        f.name: pa.array([key[index] for key in keys], f.type) for index, f in enumerate(key_fields)
    }
    mask = (1 << 64) - 1
    columns["presence_low"] = pa.array([p & mask for p in presence], pa.uint64())
    columns["presence_high"] = pa.array([p >> 64 for p in presence], pa.uint64())
    return pa.table(columns)


__all__ = [
    "EVENTS_SCHEMA",
    "FACTS_SCHEMA",
    "GO_REF_SCHEMA",
    "MAPPING_FACTS_SCHEMA",
    "MAPPING_FILES_SCHEMA",
    "RELEASES_SCHEMA",
    "ROW_GROUP_ROWS",
    "SCHEMAS",
    "TRUTH_COUNTS",
    "TRUTH_SCHEMA",
    "presence_table",
    "rows_table",
    "write_table",
]
