"""The observation store's files, its manifest and its folder (addendum 6.5).

``observation/<mark>/<manifest sha256>/`` holds, for every instance read:

``instrument_events.parquet``
    the declared rows (reporting only, ``first_is_input`` false) and the measured rows per
    instance (:mod:`.instruments`);
``step_instrument_state.parquet``
    per instance and atomic step, the instrument kinds measured at or before its later
    snapshot, the blocks the instance names there, the format era and the pairing gaps;
``seam_checks.parquet``
    one check per declared seam and instance (:mod:`.seams`);
``attribution_counts.parquet``
    per frame, population, step and stratum, the primary class, flags and matching-rule
    bitmasks, with proteins and pairs (:mod:`.tally`);
``graph_only_cause_counts.parquet``
    the graph-only gains each ontology event made on the own-axis steps;
``manifest.json``
    the inputs with their sha256 (the presence store, the ontology history store, each
    cut axis), the declared tables' sha256s, per instance the review list, the rule-order
    effect, the seam report, the named blocks and the published lag, every file with its
    sha256, the builder files, the code revision and the job.

Per-transition classes are computed on the fly by the reader, like events, and only
materialised inside exports (the world-model consumers, landing L7). Every content file is
written by one function (zstd, rows in a declared order), so a store built twice from the
same inputs holds byte-identical files.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.observation_model.seams import SEAM_SCHEMA
from protea.core.observation_model.tally import CAUSE_COUNTS_SCHEMA, COUNTS_SCHEMA

#: Where the observation stores live, ``<PREFIX>/<mark>/<manifest sha256>/``.
PREFIX: Final[str] = "observation"
MANIFEST: Final[str] = "manifest.json"
FORMAT: Final[int] = 1
#: The cluster entry point and its job, whose files the manifest records (invariant 28).
BUILDER_ENTRY_POINT: Final[str] = "protea.core.observation_model.build"
BUILDER_JOB: Final[str] = "deploy/cluster/observation_model.sh"

INSTRUMENT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("instance", pa.int32()),
        ("row_kind", pa.string()),
        ("event_id", pa.string()),
        ("component", pa.string()),
        ("when", pa.string()),
        ("event", pa.string()),
        ("evidence", pa.string()),
        ("status", pa.string()),
        ("status_note", pa.string()),
        ("scope", pa.list_(pa.string())),
        ("first_release", pa.int32()),
        ("last_release", pa.int32()),
        ("first_is_input", pa.bool_()),
        ("last_is_input", pa.bool_()),
    ]
)
STATE_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("instance", pa.int32()),
        ("earlier", pa.int32()),
        ("later", pa.int32()),
        ("active_kinds", pa.list_(pa.string())),
        ("new_values", pa.list_(pa.string())),
        ("ontology_bulk", pa.list_(pa.string())),
        ("mapping_bulk", pa.list_(pa.string())),
        ("named_blocks", pa.list_(pa.string())),
        ("format_era", pa.string()),
        ("uniprot_gap_days_t0", pa.int32()),
        ("uniprot_gap_days_t1", pa.int32()),
        ("go_gap_days_t0", pa.int32()),
        ("go_gap_days_t1", pa.int32()),
        ("horizon_days", pa.int32()),
    ]
)
#: Every content file of a store, with its schema.
SCHEMAS: Final[dict[str, pa.Schema]] = {
    "instrument_events.parquet": INSTRUMENT_SCHEMA,
    "step_instrument_state.parquet": STATE_SCHEMA,
    "seam_checks.parquet": SEAM_SCHEMA,
    "attribution_counts.parquet": COUNTS_SCHEMA,
    "graph_only_cause_counts.parquet": CAUSE_COUNTS_SCHEMA,
}
CONTENT_FILES: Final[tuple[str, ...]] = tuple(SCHEMAS)


class ObservationStoreUnverified(ValueError):
    """A folder that is not the observation store its name and manifest say it is."""


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def table_of(name: str, rows: Sequence[Mapping[str, Any]]) -> pa.Table:
    """A content file's rows as a table of its schema, every column filled."""
    schema = SCHEMAS[name]
    return pa.Table.from_pylist(
        [{f.name: row.get(f.name) for f in schema} for row in rows], schema=schema
    )


def write_table(table: pa.Table, path: Path) -> None:
    """One content file, written the one way every store writes it."""
    pq.write_table(table, path, compression="zstd", row_group_size=1_000_000)


def canonical(document: Mapping[str, Any]) -> bytes:
    return json.dumps(document, indent=1, sort_keys=True, default=str).encode("utf-8")


def write_store(
    out_root: Path, mark: int, tables: Mapping[str, pa.Table], record: Mapping[str, Any]
) -> Path:
    """The store under ``out_root/<mark>/<manifest sha256>/``; its folder."""
    staging = out_root / str(mark) / ".writing"
    staging.mkdir(parents=True, exist_ok=True)
    files = {}
    for name in CONTENT_FILES:
        write_table(tables[name], staging / name)
        files[name] = file_sha256(staging / name)
    manifest = {**record, "status": "complete", "format": FORMAT, "mark": mark, "files": files}
    blob = canonical(manifest)
    (staging / MANIFEST).write_bytes(blob)
    folder = out_root / str(mark) / hashlib.sha256(blob).hexdigest()
    if folder.is_dir():
        for name in (*CONTENT_FILES, MANIFEST):
            (staging / name).unlink()
        staging.rmdir()
        return folder
    staging.rename(folder)
    return folder


def verify_store(folder: Path) -> dict[str, Any]:
    """The manifest of a store folder, refused unless every file hashes as recorded."""
    path = folder / MANIFEST
    if not path.is_file() or file_sha256(path) != folder.name:
        raise ObservationStoreUnverified(f"{folder}: its manifest does not hash to its name")
    manifest: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if sorted(manifest.get("files", {})) != sorted(CONTENT_FILES):
        raise ObservationStoreUnverified(f"{folder}: it records other files")
    for name, sha in manifest["files"].items():
        if file_sha256(folder / name) != sha:
            raise ObservationStoreUnverified(f"{folder / name} does not hash as recorded")
    return manifest


__all__ = [
    "BUILDER_ENTRY_POINT",
    "BUILDER_JOB",
    "CONTENT_FILES",
    "FORMAT",
    "INSTRUMENT_SCHEMA",
    "MANIFEST",
    "PREFIX",
    "SCHEMAS",
    "STATE_SCHEMA",
    "ObservationStoreUnverified",
    "canonical",
    "file_sha256",
    "table_of",
    "verify_store",
    "write_store",
]
