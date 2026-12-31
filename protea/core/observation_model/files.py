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
``attribution_joint_counts.parquet``
    per frame, population, step, aspect and direction, each transition counted once with
    the committee its channels formed, so a share can be read without counting a
    transition once per channel (:mod:`.tally`);
``graph_only_cause_counts.parquet``
    the graph-only gains each ontology event made on the own-axis steps;
``manifest.json``
    the inputs with their sha256 (the presence store, the ontology history store, each
    cut axis), the declared tables' sha256s, per instance the review list, the rule-order
    effect, the seam report, the named blocks and the published lag, every file with its
    sha256, the builder files, the code revision and the job.

Per-transition *classes* are computed on the fly by the reader, like events, and only
materialised inside exports (the world-model consumers, landing L7); the joint counts hold
no class and no identity, only how many transitions drew each committee, which is an
aggregate of the same kind as the attribution counts beside them. Every content file is
written by one writer (:class:`StoreWriter`: zstd, each instance's rows appended in a
declared order as soon as the instance is observed, so no instance's rows wait in memory
for the next), so a store built twice from the same inputs holds byte-identical files. The
writer stages its files in a folder of its own process (``.writing-<pid>``), kept as
``.failed-<when>-<pid>`` when the build does not finish, so two builds of one mark never
write over each other and a failure in the tenth hour does not throw away the nine before
it.

The manifest names the store's kind (``store``: ``observation``) and the two stores it read
by their manifest sha256 (``knowledge_presence`` and ``ontology_history``), as the platform's
loader of observation stores reads them (``load_observation_store``).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.observation_model.seams import SEAM_SCHEMA
from protea.core.observation_model.tally import (
    CAUSE_COUNTS_SCHEMA,
    COUNTS_SCHEMA,
    JOINT_SCHEMA,
)

#: Where the observation stores live, ``<PREFIX>/<mark>/<manifest sha256>/``; also the
#: store kind its manifest names.
PREFIX: Final[str] = "observation"
#: The rows of one row group of a content file.
ROW_GROUP_ROWS: Final[int] = 1_000_000
MANIFEST: Final[str] = "manifest.json"
FORMAT: Final[int] = 1
#: Where a build stages its content files while it runs, one folder per process.
STAGING_PREFIX: Final[str] = ".writing-"
#: What a staging folder is renamed to when its build does not finish: it holds the row
#: groups of the instances that were observed and no manifest, so it is not a store, nothing
#: can read it as one, and its name says so. The leading dot keeps both out of a shell glob
#: of the mark's stores, and no store folder can collide with either, a store folder being
#: named by the sha256 of its manifest.
FAILED_PREFIX: Final[str] = ".failed-"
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
    "attribution_joint_counts.parquet": JOINT_SCHEMA,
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
    """One content file of one table, written the way every store writes its files."""
    pq.write_table(table, path, compression="zstd", row_group_size=ROW_GROUP_ROWS)


def canonical(document: Mapping[str, Any]) -> bytes:
    return json.dumps(document, indent=1, sort_keys=True, default=str).encode("utf-8")


class StoreWriter:
    """A store's content files, written an instance at a time, then its manifest and folder.

    The files are staged under ``out_root/<mark>/.writing-<pid>/``; :meth:`finish` renames
    the folder to the manifest's sha256 (or drops it when that store already exists), and
    :meth:`abandon` keeps it under a name that says the build did not finish.
    ``unfinished_before`` names every folder of this mark that an unfinished build left: one
    that failed and kept its rows (``.failed-``), one killed outright, whose files hold no
    footer and cannot be read (``.writing-``), or a build of the same mark still running. It is
    read BEFORE the staging folder of this very process is removed, so it names that folder
    too: a pid comes round again, and the rows of the build that left it are the ones nothing
    else will ever report. The build reports the listing in its opening line so that nothing
    accumulates unseen.
    """

    def __init__(self, out_root: Path, mark: int) -> None:
        self.root, self.mark = out_root / str(mark), mark
        self.staging = self.root / f"{STAGING_PREFIX}{os.getpid()}"
        self.unfinished_before = sorted(
            str(path)
            for prefix in (FAILED_PREFIX, STAGING_PREFIX)
            for path in self.root.glob(f"{prefix}*")
        )
        if self.staging.exists():
            shutil.rmtree(self.staging)
        self.staging.mkdir(parents=True)
        self.writers = {
            name: pq.ParquetWriter(self.staging / name, SCHEMAS[name], compression="zstd")
            for name in CONTENT_FILES
        }

    def add(self, tables: Mapping[str, Sequence[Mapping[str, Any]] | pa.Table]) -> None:
        """One instance's rows of every content file, appended."""
        for name in CONTENT_FILES:
            rows = tables[name]
            table = rows if isinstance(rows, pa.Table) else table_of(name, rows)
            if table.num_rows:
                self.writers[name].write_table(table, row_group_size=ROW_GROUP_ROWS)

    def _close(self) -> None:
        for writer in self.writers.values():
            writer.close()
        self.writers = {}

    def finish(self, record: Mapping[str, Any]) -> Path:
        """The manifest written and the store in its folder; that folder."""
        self._close()
        files = {name: file_sha256(self.staging / name) for name in CONTENT_FILES}
        manifest = {
            **record,
            "store": PREFIX,
            "status": "complete",
            "format": FORMAT,
            "mark": self.mark,
            "files": files,
        }
        blob = canonical(manifest)
        (self.staging / MANIFEST).write_bytes(blob)
        folder = self.root / hashlib.sha256(blob).hexdigest()
        if folder.is_dir():
            shutil.rmtree(self.staging)
            return folder
        self.staging.rename(folder)
        return folder

    def abandon(self, say_where: Callable[[Path], None] | None = None) -> Path:
        """What was written kept, under a name that says the build did not finish; that folder.

        A build that fails in its tenth hour has already written the row groups of every
        instance that was observed, so the folder is renamed rather than removed, and nothing
        here removes it: the build tells its path, the next build of the mark reports it, and
        a person decides. The whole of a four-instance store's content files is three and a
        half megabytes, so what is kept is bounded by how many builds a person starts and
        loses. No reader can take it for a store, and not because it holds no manifest, which
        it does hold when :meth:`finish` wrote one and then failed: a store folder is named by
        the sha256 of its manifest and this one is named by the time it was lost, so
        :func:`verify_store` refuses it on the name it carries, and the leading dot keeps it
        out of a glob of the mark's stores.

        The rename comes BEFORE the close, measured: with every writer still open, renaming
        the folder and then closing writes each file's footer into the renamed folder and
        every file reads back. A rename allocates nothing, so the folder is marked as failed
        even when the failure is a full disk and no byte can be written, and an open writer
        follows its file descriptor rather than its path. The close is what writes the
        footers, and a parquet file without its footer cannot be read at all, so the close is
        what makes the kept row groups usable: a build killed outright (a SIGKILL, a reboot)
        never runs this and leaves its ``.writing-`` folder with no footer in any file.
        ``say_where`` is told the folder between the two, so a caller's log carries the path
        before the step a full disk kills: the operator needs the path more than the footers,
        and a close that raises must not take the only line that says where the rows are with
        it.

        The name carries the time the folder was abandoned, read from the clock here, and the
        process that abandoned it: one mark's kept folders then sort by when they were lost
        and two of them can never collide, so nothing on this path ever has to remove a
        folder to make room for another, and each ties to the log of the run that wrote it.
        The time is in the basic form, the only one a folder name can hold, and in UTC for
        the same reason the log's stamps are.
        """
        when = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        failed = self.root / f"{FAILED_PREFIX}{when}-{os.getpid()}"
        self.staging.rename(failed)
        self.staging = failed
        if say_where is not None:
            say_where(failed)
        self._close()
        return failed


def write_store(
    out_root: Path, mark: int, tables: Mapping[str, pa.Table], record: Mapping[str, Any]
) -> Path:
    """The store of ``tables`` under ``out_root/<mark>/<manifest sha256>/``; its folder."""
    writer = StoreWriter(out_root, mark)
    try:
        writer.add(tables)
        return writer.finish(record)
    except BaseException:
        writer.abandon()
        raise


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
    "FAILED_PREFIX",
    "FORMAT",
    "INSTRUMENT_SCHEMA",
    "MANIFEST",
    "PREFIX",
    "ROW_GROUP_ROWS",
    "SCHEMAS",
    "STAGING_PREFIX",
    "STATE_SCHEMA",
    "ObservationStoreUnverified",
    "StoreWriter",
    "canonical",
    "file_sha256",
    "table_of",
    "verify_store",
    "write_store",
]
