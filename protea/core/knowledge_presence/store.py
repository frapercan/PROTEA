"""A built store, opened and read by accession slices.

:func:`open_store` verifies a folder as exports are verified (the manifest hashes to the
folder's name, every content file hashes as recorded, :mod:`.manifest`) and refuses a
store whose manifest says refused unless asked. :func:`read_slice` reads the keys and the
member runs of some accessions, and nothing else: no reader holds a whole store. It reads
only the row groups whose accession statistics can hold one of them; the files are written
sorted by accession, so a slice of neighbouring accessions reads a few groups, not all.

A store of format 2 also holds side tables keyed by the same keys; :mod:`.side_read` reads
them, and every reader here reads both formats alike (the key is the same in both).

A key's presence is held as one Python integer (bit ``i`` set when the key is present at
the snapshot of ordinal ``i``); :func:`present` is the only test of it, and every reader
asks it only about the snapshots it was asked about, so a read at a snapshot never sees a
later bit (invariant 6).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import bisect
import json
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.knowledge_presence.keys import CODES, go_id_text
from protea.core.knowledge_presence.manifest import StoreUnverified, verify_folder


@dataclass(frozen=True)
class SnapshotInfo:
    """One row of ``snapshots.parquet``."""

    ordinal: int
    release: int
    goa_date: date
    kind: str
    member_kind: str
    go_release: date
    uniprot_release: str
    uniprot_gap_days: int
    go_gap_days: int
    merges_known: bool


@dataclass(frozen=True)
class Store:
    """An opened store: its folder, manifest and snapshots."""

    folder: Path
    manifest: dict[str, Any]
    snapshots: tuple[SnapshotInfo, ...]

    @property
    def mark(self) -> int:
        return int(self.manifest["mark"])

    @property
    def format(self) -> int:
        """1 the keys alone; 2 the keys and their side tables (:mod:`.side_read`)."""
        return int(self.manifest.get("format", 1))

    def ordinal(self, release: int) -> int:
        """The ordinal of a release; a release after the mark or not in the store is refused."""
        if release > self.mark:
            raise ValueError(f"snapshot {release} is after the store's mark {self.mark}")
        for snapshot in self.snapshots:
            if snapshot.release == release:
                return snapshot.ordinal
        raise ValueError(f"release {release} is not a snapshot of this store")

    def releases(self) -> dict[int, date]:
        return {s.release: s.goa_date for s in self.snapshots}


def open_store(
    folder: Path, expected_sha256: str | None = None, *, allow_refused: bool = False
) -> Store:
    """A store folder, verified; a refused store only with ``allow_refused``."""
    manifest = verify_folder(Path(folder), expected_sha256)
    if manifest.get("status") != "complete" and not allow_refused:
        raise StoreUnverified(f"store {Path(folder).name} is {manifest.get('status')}")
    table = pq.read_table(Path(folder) / "snapshots.parquet")
    snapshots = tuple(
        SnapshotInfo(
            ordinal=int(row["ordinal"]),
            release=int(row["release"]),
            goa_date=row["goa_date"],
            kind=str(row["kind"]),
            member_kind=str(row["member_kind"]),
            go_release=row["go_release"],
            uniprot_release=str(row["uniprot_release"]),
            uniprot_gap_days=int(row["uniprot_gap_days"]),
            go_gap_days=int(row["go_gap_days"]),
            merges_known=bool(row["secondaries_sha256"]),
        )
        for row in table.to_pylist()
    )
    return Store(folder=Path(folder), manifest=manifest, snapshots=snapshots)


@dataclass(frozen=True)
class Key:
    """One key of the store, decoded."""

    accession: str
    go_id: str
    code: str
    negated: bool
    assigner: str
    electronic_kind: int
    presence: int


def present(key: Key, ordinal: int) -> bool:
    """Whether ``key`` is present at the snapshot of ``ordinal``: the one test of a bit."""
    return bool((key.presence >> ordinal) & 1)


@dataclass(frozen=True)
class Run:
    """One member run, decoded."""

    accession: str
    first: int
    last: int
    superset: bool
    truth: bool
    curated: bool
    neighbour: bool
    in_swissprot: bool
    sequence_md5: str | None
    taxon_id: int | None
    secondary_of: tuple[str, ...]
    protein_existence: int | None

    def flags(self) -> dict[str, bool]:
        return {
            "superset": self.superset,
            "truth": self.truth,
            "curated": self.curated,
            "neighbour": self.neighbour,
        }


@dataclass
class Slice:
    """The keys and member runs of some accessions."""

    accessions: tuple[str, ...]
    keys: dict[str, list[Key]] = field(default_factory=dict)
    runs: dict[str, list[Run]] = field(default_factory=dict)

    def run_at(self, accession: str, ordinal: int) -> Run | None:
        for run in self.runs.get(accession, ()):
            if run.first <= ordinal <= run.last:
                return run
        return None

    def keys_of(self, accession: str) -> list[Key]:
        return self.keys.get(accession, [])


def _row_groups_holding(file: pq.ParquetFile, wanted: Sequence[str]) -> list[int]:
    """The row groups that can hold one of ``wanted`` (sorted): a group whose least and
    greatest accession bracket none of them holds none of its rows, and is not read. A group
    without statistics is read."""
    metadata = file.metadata
    paths = [metadata.schema.column(i).path for i in range(len(metadata.schema))]
    column = paths.index("accession")
    groups = []
    for group in range(metadata.num_row_groups):
        stats = metadata.row_group(group).column(column).statistics
        if stats is not None and stats.has_min_max:
            at = bisect.bisect_left(wanted, stats.min)
            if at == len(wanted) or wanted[at] > stats.max:
                continue
        groups.append(group)
    return groups


def _filtered(path: Path, accessions: Sequence[str]) -> list[dict[str, Any]]:
    """The rows of ``accessions``, in file order, read from the row groups that can hold
    them: a slice of a file sorted by accession reads a few of its groups, not all. Each
    group is filtered as it is read, so a slice spread over the whole file holds one decoded
    group at a time, never the file."""
    wanted = sorted(set(accessions))
    if not wanted:
        return []
    values = pa.array(wanted, pa.string())
    rows: list[dict[str, Any]] = []
    with pq.ParquetFile(path) as file:
        for group in _row_groups_holding(file, wanted):
            table = file.read_row_group(group)
            held = pc.is_in(table.column("accession"), value_set=values)
            rows.extend(table.filter(held).to_pylist())
    return rows


#: The rows of some accessions in a file sorted by accession: every side table of format 2
#: keyed by the annotation key or by accession is read with it (:mod:`.side_read`).
rows_of_accessions = _filtered


def read_slice(store: Store, accessions: Iterable[str]) -> Slice:
    """The keys and runs of ``accessions`` (sorted, distinct)."""
    wanted = tuple(sorted(set(accessions)))
    keys: dict[str, list[Key]] = defaultdict(list)
    for row in _filtered(store.folder / "keys.parquet", wanted):
        keys[row["accession"]].append(
            Key(
                accession=row["accession"],
                go_id=go_id_text(row["go_id"]),
                code=CODES[row["code"]],
                negated=bool(row["negated"]),
                assigner=row["assigner"],
                electronic_kind=int(row["electronic_kind"]),
                presence=int(row["presence_low"]) | (int(row["presence_high"]) << 64),
            )
        )
    runs: dict[str, list[Run]] = defaultdict(list)
    for row in _filtered(store.folder / "members.parquet", wanted):
        runs[row["accession"]].append(
            Run(**{**row, "secondary_of": tuple(row["secondary_of"] or ())})
        )
    return Slice(accessions=wanted, keys=dict(keys), runs=dict(runs))


def secondary_runs(store: Store, primaries: Iterable[str]) -> dict[str, list[tuple[str, int, int]]]:
    """For each primary, its secondary accessions with the first and last snapshot of each
    run that names it, read once from the runs that carry a ``secondary_of``."""
    wanted = set(primaries)
    table = pq.read_table(
        store.folder / "members.parquet", columns=["accession", "first", "last", "secondary_of"]
    )
    table = table.filter(pc.greater(pc.list_value_length(table.column("secondary_of")), 0))
    found: dict[str, list[tuple[str, int, int]]] = defaultdict(list)
    for row in table.to_pylist():
        for primary in row["secondary_of"]:
            if primary in wanted:
                found[primary].append((row["accession"], int(row["first"]), int(row["last"])))
    return {primary: sorted(found[primary]) for primary in sorted(found)}


def secondaries_at(
    runs: dict[str, list[tuple[str, int, int]]], ordinal: int
) -> dict[str, list[str]]:
    """The secondaries of each primary at ``ordinal``, from :func:`secondary_runs`."""
    found = {
        primary: sorted({s for s, first, last in held if first <= ordinal <= last})
        for primary, held in runs.items()
    }
    return {primary: held for primary, held in found.items() if held}


def secondaries_of(store: Store, primaries: Iterable[str], ordinal: int) -> dict[str, list[str]]:
    """For each primary, the accessions that are its secondaries at ``ordinal``."""
    return secondaries_at(secondary_runs(store, primaries), ordinal)


def accession_slices(store: Store, size: int, ordinal: int | None = None) -> Iterable[list[str]]:
    """Every accession of the members file in sorted slices of ``size``; at one snapshot's
    runs only when ``ordinal`` is given."""
    filters = None if ordinal is None else [("first", "<=", ordinal), ("last", ">=", ordinal)]
    table = pq.read_table(store.folder / "members.parquet", columns=["accession"], filters=filters)
    accessions = sorted(set(table.column("accession").to_pylist()))
    for start in range(0, len(accessions), size):
        yield accessions[start : start + size]


def manifest_snapshot(store: Store, release: int) -> dict[str, Any]:
    """The manifest's record of one snapshot."""
    for record in store.manifest["snapshots"]:
        if int(record["release"]) == release:
            return dict(record)
    raise ValueError(f"release {release} is not a snapshot of this store")


def dumps(value: Any) -> str:
    """A reader output as canonical JSON, the form two reads are compared in."""
    return json.dumps(value, sort_keys=True, default=str)


__all__ = [
    "Key",
    "Run",
    "Slice",
    "SnapshotInfo",
    "Store",
    "accession_slices",
    "dumps",
    "manifest_snapshot",
    "open_store",
    "present",
    "read_slice",
    "rows_of_accessions",
    "secondaries_at",
    "secondaries_of",
    "secondary_runs",
]
