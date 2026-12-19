"""The photo companion: one more read of a photo's GAF before it is deleted (ontology and
annotation history, section 4.3; decisions B1 (a) and B2 (a)).

A version 1 photo keeps only its members' rows, in the columns the store reads. The
companion keeps what that drops, beside the photo and without touching it (the photo's
files stay byte-identical), from the same GAF, whose sha256 must be the one the photo
recorded:

``entries.parquet``
    Per member accession, its symbol, object name, synonyms and object type (GAF columns
    3, 10, 11 and 12); an accession whose rows disagree keeps each variant with its rows.
``row_extras.parquet``
    The member rows with an annotation extension or an isoform (columns 16 and 17), keyed by
    the version 1 row identity (accession, GO id, qualifier, code, reference, with/from,
    aspect, taxon, assigner; never the date), with their multiplicity.
``other_objects_rows.parquet``
    Every row whose database (column 1) is not UniProtKB (ComplexPortal, RNAcentral,
    others), all 17 columns, in the file's order. It keeps the date column by design (4.3),
    so it is the one content file outside invariant 42's date independence.
``census.parquet``
    Counts over every data line, members or not (:class:`.companion_tables.Census`).
``applied_mappings.parquet``
    The mappings GOA applied at this release (:class:`.companion_tables.AppliedMappings`).
``gaf_presence.<list>.parquet``
    For an accession set chosen at or before the snapshot (the critique's blocker 1): every
    accession of the snapshot's paired Swiss-Prot release (its photo's ``sequences.parquet``)
    and every member of the snapshot or of an earlier snapshot of the declared release list;
    whether the GAF holds any row of it. Written by the companion's pass when the earlier
    snapshots have all ended, else by a later scan of column 2 alone (:func:`presence_pass`).
``companion.json``
    The photo manifest's sha256, the GAF's, the revision, the counts, every file's sha256,
    the pass's wall time and peak resident memory (``resources``, which size the cluster
    requests), and the alignment check (invariant 38): the identity digest recounted from
    the GAF's member rows equals the one of ``rows.parquet``. The census check (invariant
    39): its member rows equal the photo's rows, an independent count; that each census
    table sums to the GAF's data lines is a self-consistency check of the tables (every
    table is a marginal of one joint count, so it cannot fail at run time). The census
    record also counts the with/from items of the lines of each mapping code (one applied
    row each), so a store sums the applied mappings to it exactly (invariant 36).

:func:`verify` re-reads every file and writes ``verified.<list>.json``, which the login
node's stream reads before it deletes the GAF (:mod:`.companion_records`). GAF lines on
stdin (``pigz -dc``), like the photo's own passes.
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import sys
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.cut_photo.companion_records import (
    COMPANION_DIR,
    MANIFEST,
    file_sha256,
    listed_releases,
    presence_file,
    presence_list_of,
    presence_record,
    verified_record,
)
from protea.core.cut_photo.companion_tables import (
    GAF_NAMES,
    GAF_WIDTH,
    IDENTITY,
    IDENTITY_COLUMNS,
    MAPPING_CODES,
    AppliedMappings,
    Census,
    EntryRuns,
    IdentityDigest,
    ValueClasses,
    digest_of_rows,
    write_table,
)
from protea.core.cut_photo.formats import reference_class
from protea.core.cut_photo.measure import _ParquetBuffer, _stdin_lines
from protea.core.cut_photo.release_series import (
    SNAPSHOT_MANIFEST,
    SnapshotRow,
    read_release_list,
)

#: The companion's table files, in the order its manifest lists them.
TABLES: tuple[str, ...] = (
    "entries.parquet",
    "row_extras.parquet",
    "other_objects_rows.parquet",
    "census.parquet",
    "applied_mappings.parquet",
)
ENTRY_FIELDS: tuple[str, ...] = ("accession", "symbol", "name", "synonyms", "object_type")
EXTRA_FIELDS: tuple[str, ...] = (*IDENTITY, "extension", "isoform")
#: The exit that asks the job to wait: an earlier snapshot of the list has not ended yet.
WAIT_EXIT = 75


class CompanionRefused(ValueError):
    """A photo, a GAF or a set the companion refuses to read."""


@dataclass(frozen=True)
class GafRead:
    """The GAF a pass reads: its release, its sha256 and the code revision that reads it."""

    release: int
    gaf_sha256: str
    revision: str

    def record(self) -> dict[str, Any]:
        return {"release": self.release, "gaf_sha256": self.gaf_sha256, "revision": self.revision}


@dataclass
class PresenceSet:
    """The accessions an any-row file reports on, chosen at its snapshot.

    ``declared`` names, for each accession, the EARLIEST declared release that put it in:
    the first release of the declaring list, at or before the snapshot, whose members hold
    it, or the snapshot's own release when only its paired Swiss-Prot does. A declaring
    list may be longer than the release list that reads it (``release_series.tsv`` reads
    the set of ``release_series_with_back_extension.tsv``), so an accession can be declared
    by a release no store of that list holds; the release it was declared by is written
    down beside it, and a store checks the set against it.
    """

    name: str
    declared: dict[str, int] = field(default_factory=dict)
    paired: set[str] = field(default_factory=set)
    sources: dict[str, Any] = field(default_factory=dict)


def _column(path: Path, name: str) -> list[str]:
    return [str(v) for v in pq.read_table(path, columns=[name]).column(name).to_pylist()]


def photo_folders(table: Path | None) -> dict[int, Path]:
    """``release<TAB>folder`` lines: the photos that are not ``<photos>/<release>``."""
    if table is None:
        return {}
    found: dict[int, Path] = {}
    for line in table.read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.startswith("#"):
            release, folder = line.split("\t")[:2]
            found[int(release)] = Path(folder)
    return found


def presence_set(
    list_path: Path,
    mark: int,
    release: int,
    photos_root: Path,
    folders: dict[int, Path],
) -> PresenceSet | list[int]:
    """The set of ``release``'s any-row file for the list ``list_path`` writes.

    Returns the earlier releases that have not ended yet (no snapshot manifest) instead,
    when there are any: the set is never chosen from a membership not yet known. Refuses
    at once when one of them is not in ``list_path`` itself (the declaring list is longer:
    ``release_series.tsv`` reads the set of ``release_series_with_back_extension.tsv``), as
    the run would wait for a snapshot it never builds.
    """
    name, declaring = presence_list_of(list_path)
    rows = [row for row in read_release_list(declaring, mark) if row.release <= release]
    if not rows or rows[-1].release != release:
        raise CompanionRefused(f"{declaring.name} does not list release {release}")
    waiting = [
        r.release for r in rows if not (photos_root / str(r.release) / SNAPSHOT_MANIFEST).is_file()
    ]
    if waiting and declaring != list_path:
        running = set(listed_releases(list_path))
        never = [r for r in waiting if r not in running]
        if never:
            raise CompanionRefused(
                f"{declaring.name} declares the any-row set of {list_path.name}, and its "
                f"earlier releases {' '.join(map(str, never))} have no snapshot manifest, "
                f"which {list_path.name} never builds: run {declaring.name}, or build those "
                "releases first"
            )
    if waiting:
        return waiting
    chosen = PresenceSet(name=name)
    members = _declared_members(chosen, rows, photos_root, folders)
    sequences = folders.get(release, photos_root / str(release)) / "sequences.parquet"
    if not sequences.is_file():
        raise CompanionRefused(f"the photo of {release} has no sequences.parquet")
    chosen.paired.update(_column(sequences, "accession"))
    for accession in chosen.paired:
        chosen.declared.setdefault(accession, release)
    chosen.sources = {
        "list": declaring.name,
        "list_sha256": file_sha256(declaring),
        "members_sha256": members,
        "paired_swissprot_sha256": file_sha256(sequences),
    }
    return chosen


def _declared_members(
    chosen: PresenceSet,
    rows: Sequence[SnapshotRow],
    photos_root: Path,
    folders: dict[int, Path],
) -> dict[str, str]:
    """Every listed release's members into ``chosen``, each accession declared by the
    earliest of them that holds it, and each release's members file by its sha256 (or why
    it was skipped: a snapshot that did not end complete or refused adds no member)."""
    members: dict[str, str] = {}
    for row in rows:
        ended = json.loads((photos_root / str(row.release) / SNAPSHOT_MANIFEST).read_text())
        if ended.get("status") not in ("complete", "refused"):
            members[str(row.release)] = f"skipped: {ended.get('status')}"
            continue
        folder = folders.get(row.release, photos_root / str(row.release))
        table = folder / "members.parquet"
        if not table.is_file():
            members[str(row.release)] = "skipped: no members.parquet"
            continue
        for accession in _column(table, "accession"):
            chosen.declared.setdefault(accession, row.release)
        members[str(row.release)] = file_sha256(table)
    return members


def _write_presence(
    out: Path, chosen: PresenceSet, seen: set[str], head: dict[str, Any]
) -> dict[str, Any]:
    ordered = sorted(chosen.declared)
    by_release: Counter[int] = Counter(chosen.declared.values())
    table = pa.table(
        {
            "accession": pa.array(ordered, pa.string()),
            "any_row": pa.array([a in seen for a in ordered], pa.bool_()),
            "paired_swissprot": pa.array([a in chosen.paired for a in ordered], pa.bool_()),
            "declared_by": pa.array([chosen.declared[a] for a in ordered], pa.int32()),
        }
    )
    out.mkdir(parents=True, exist_ok=True)
    path = out / presence_file(chosen.name)
    write_table(path, table)
    record = {
        **head,
        "manifest": "photo-companion-gaf-presence",
        "list": chosen.name,
        "set": chosen.sources,
        "accessions": len(ordered),
        "any_row": len(seen),
        "paired_swissprot": len(chosen.paired),
        "declared_by": {str(release): by_release[release] for release in sorted(by_release)},
        "files": {path.name: file_sha256(path)},
    }
    _write_json(out / presence_record(chosen.name), record)
    return record


class _Pass:
    """The running state of one companion read of a GAF."""

    def __init__(self, members: set[str], out: Path, chosen: PresenceSet | None) -> None:
        self.members, self.out, self.chosen = members, out, chosen
        self.classes = ValueClasses(reference_class)
        self.census = Census()
        self.mappings = AppliedMappings(out / ".spill-applied-mappings")
        self.digest = IdentityDigest()
        self.entries = EntryRuns(out / "entries.parquet", ENTRY_FIELDS)
        self.accessions_with_entries = 0
        self.seen: set[str] = set()
        self.counts: Counter[str] = Counter()
        #: The with/from items of the lines of each mapping code: one applied row each.
        self.mapping_items: Counter[str] = Counter()
        self.header: list[str] = []
        extras = pa.schema([pa.field(n, pa.string()) for n in EXTRA_FIELDS])
        self._extras_writer = pq.ParquetWriter(out / ".row_extras.partial.parquet", extras)
        self.extras = _ParquetBuffer(self._extras_writer, extras, 200_000)
        others = pa.schema([pa.field(n, pa.string()) for n in GAF_NAMES])
        self._others_writer = pq.ParquetWriter(
            out / "other_objects_rows.parquet", others, compression="zstd"
        )
        self.others = _ParquetBuffer(self._others_writer, others, 200_000)

    def feed(self, line: str) -> None:
        if line.startswith("!"):
            self.counts["header_lines"] += 1
            if len(self.header) < 200:
                self.header.append(line.rstrip("\r\n"))
            return
        # Split as the photo's rows pass splits (a trailing newline only), so the identities
        # recounted here are the photo's own strings.
        text = line.rstrip("\n")
        if not text:
            self.counts["blank_lines"] += 1
            return
        cols = text.split("\t")
        width = len(cols)
        if width < GAF_WIDTH:
            cols += [""] * (GAF_WIDTH - width)
        self.counts["data_lines"] += 1
        db, accession, code = cols[0], cols[1], cols[6]
        member = db == "UniProtKB" and width >= 15 and accession in self.members
        prefixes, items = self.classes.with_from(cols[7])
        self.census.add(
            (
                db,
                code,
                cols[14],
                self.classes.reference(cols[5], cols[7]),
                prefixes,
                cols[3],
                cols[8],
                cols[11],
                self.classes.extension(cols[15]),
                "member" if member else "not_member",
                str(width),
            )
        )
        if member:
            self._member(cols)
        elif db != "UniProtKB":
            self.counts["other_object_rows"] += 1
            self.others.append(*cols[:GAF_WIDTH])
        if code in MAPPING_CODES:
            negated = "NOT" if "NOT" in cols[3].split("|") else ""
            self.mapping_items[code] += len(items)
            keys = [(code, cols[5], item, cols[4], negated) for item in items or ("",)]
            self.mappings.add((db, accession), keys)
        if self.chosen is not None and db == "UniProtKB" and accession in self.chosen.declared:
            self.seen.add(accession)

    def _member(self, cols: list[str]) -> None:
        identity = [cols[i] for i in IDENTITY_COLUMNS]
        self.digest.add(identity)
        self.entries.add(cols[1], (cols[2], cols[9], cols[10], cols[11]))
        if cols[15] or cols[16]:
            self.counts["member_rows_with_extras"] += 1
            self.extras.append(*identity, cols[15], cols[16])

    def finish(self) -> dict[str, str]:
        """Write the tables; their names and sha256. Sets ``accessions_with_entries``."""
        self.others.flush()
        self._others_writer.close()
        self.extras.flush()
        self._extras_writer.close()
        partial = self.out / ".row_extras.partial.parquet"
        extras = pq.read_table(partial)
        extras = extras.append_column("rows", pa.array([1] * extras.num_rows, pa.int64()))
        summed = extras.group_by(list(EXTRA_FIELDS)).aggregate([("rows", "sum")])
        extras = summed.select([*EXTRA_FIELDS, "rows_sum"]).rename_columns([*EXTRA_FIELDS, "rows"])
        write_table(
            self.out / "row_extras.parquet",
            extras.sort_by([(n, "ascending") for n in EXTRA_FIELDS]),
        )
        partial.unlink()
        self.accessions_with_entries = self.entries.finish()
        write_table(self.out / "census.parquet", self.census.table())
        # One reduced partition in memory at a time, each written as it comes.
        schema = self.mappings.schema()
        path = self.out / "applied_mappings.parquet"
        with pq.ParquetWriter(path, schema, compression="zstd") as writer:
            for table in self.mappings.finish():
                writer.write_table(table)
        shutil.rmtree(self.out / ".spill-applied-mappings", ignore_errors=True)
        return {name: file_sha256(self.out / name) for name in TABLES}


def _photo(photo: Path, gaf_sha256: str) -> dict[str, Any]:
    path = photo / "photo.json"
    if not path.is_file() or not (photo / "rows.parquet").is_file():
        raise CompanionRefused(f"{photo} holds no photo.json and rows.parquet")
    record: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    recorded = record.get("sources", {}).get("goa", {}).get("sha256")
    if recorded != gaf_sha256:
        raise CompanionRefused(f"the GAF hashes to {gaf_sha256}, the photo recorded {recorded}")
    return record


def _checks(state: _Pass, photo_digest: IdentityDigest) -> dict[str, Any]:
    data_lines = state.counts["data_lines"]
    tables = state.census.tables()
    sums = {name: sum(c.values()) for name, c in tables.items()}
    member_rows = tables["member"].get(("member",), 0)
    return {
        "alignment": {
            "gaf": state.digest.record(),
            "photo": photo_digest.record(),
            "equal": state.digest.record() == photo_digest.record(),
        },
        "census": {
            "data_lines": data_lines,
            "every_table_sums_to_the_data_lines": all(n == data_lines for n in sums.values()),
            "member_rows": member_rows,
            "member_rows_equal_the_photo_rows": member_rows == photo_digest.rows,
            "with_from_items_by_mapping_code": {
                code: state.mapping_items[code] for code in sorted(MAPPING_CODES)
            },
        },
    }


def companion_pass(
    lines: Iterable[str],
    *,
    photo: Path,
    out: Path,
    read: GafRead,
    chosen: PresenceSet | None = None,
) -> dict[str, Any]:
    """Read the GAF once and write the companion (and the any-row file when ``chosen``)."""
    manifest = _photo(photo, read.gaf_sha256)
    started = time.monotonic()
    out.mkdir(parents=True, exist_ok=True)
    members = set(_column(photo / "members.parquet", "accession"))
    state = _Pass(members, out, chosen)
    for line in lines:
        state.feed(line)
    files = state.finish()
    head = read.record()
    record = {
        **head,
        "manifest": "photo-companion",
        "photo": {
            "folder": str(photo),
            "manifest_sha256": file_sha256(photo / "photo.json"),
            "status": manifest.get("status"),
            "rows_sha256": file_sha256(photo / "rows.parquet"),
        },
        "counts": {
            **dict(state.counts),
            "accessions_with_entries": state.accessions_with_entries,
            "entry_order_breaks": state.entries.order_breaks,
            "applied_mapping_order_breaks": state.mappings.order_breaks,
            "applied_mapping_keys_spilled": state.mappings.spilled,
        },
        "resources": {
            "wall_seconds": round(time.monotonic() - started, 1),
            # Linux reports the peak resident set in KiB.
            "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        },
        "gaf_header": state.header,
        **_checks(state, digest_of_rows(photo / "rows.parquet")),
        "files": files,
    }
    _write_json(out / MANIFEST, record)
    if chosen is not None:
        _write_presence(out, chosen, state.seen, head)
    return record


def presence_pass(
    lines: Iterable[str],
    *,
    out: Path,
    chosen: PresenceSet,
    read: GafRead,
) -> dict[str, Any]:
    """The any-row file alone, from one scan of the GAF's column 2."""
    seen: set[str] = set()
    prefix = "UniProtKB\t"
    start = len(prefix)
    for line in lines:
        if line.startswith(prefix):
            accession = line[start : line.find("\t", start)]
            if accession in chosen.declared:
                seen.add(accession)
    return _write_presence(out, chosen, seen, read.record())


def companion_current(out: Path, gaf_sha256: str) -> bool:
    """Whether ``out`` holds a companion of this GAF whose files hash as it records.

    Then a later list needs only its any-row file, from a scan of column 2 (4.3): the series
    stream reaches a lattice or loaded photo whose companion the lattice job wrote. A
    companion whose own checks failed (invariants 38 and 39) is not current: it is read
    again.
    """
    path = out / MANIFEST
    if not path.is_file():
        return False
    record = json.loads(path.read_text(encoding="utf-8"))
    if record.get("gaf_sha256") != gaf_sha256 or _check_problems(record):
        return False
    files = record.get("files", {})
    return bool(files) and all(
        (out / name).is_file() and file_sha256(out / name) == sha for name, sha in files.items()
    )


def verify(out: Path, gaf_sha256: str, name: str, revision: str) -> list[str]:
    """Re-read the companion and the list's any-row file; write ``verified.<list>.json``.

    Returns the problems found (none when the record is written).
    """
    problems: list[str] = []
    records: dict[str, str] = {}
    for record_name in (MANIFEST, presence_record(name)):
        path = out / record_name
        if not path.is_file():
            problems.append(f"no {record_name}")
            continue
        record = json.loads(path.read_text(encoding="utf-8"))
        if record.get("gaf_sha256") != gaf_sha256:
            problems.append(f"{record_name} read the GAF {record.get('gaf_sha256')}")
        for file, recorded in record.get("files", {}).items():
            if not (out / file).is_file() or file_sha256(out / file) != recorded:
                problems.append(f"{file} does not hash as {record_name} records")
        if record_name == MANIFEST:
            problems += _check_problems(record)
        records[record_name] = file_sha256(path)
    if not problems:
        verified = {"gaf_sha256": gaf_sha256, "list": name, "records": records}
        verified |= {"revision": revision, "set_skipped": set_skipped(out, name)}
        _write_json(out / verified_record(name), verified)
    return problems


def _check_problems(record: dict[str, Any]) -> list[str]:
    """The companion manifest's own checks that failed (invariants 38 and 39)."""
    problems = []
    if not record.get("alignment", {}).get("equal"):
        problems.append("the identity digest of the GAF is not the photo's (invariant 38)")
    census = record.get("census", {})
    if not (
        census.get("every_table_sums_to_the_data_lines")
        and census.get("member_rows_equal_the_photo_rows")
    ):
        problems.append("the census does not count every line (invariant 39)")
    return problems


def set_skipped(out: Path, name: str) -> list[str]:
    """The earlier snapshots the list's any-row set left out, each with why (a failed photo,
    a photo without members): the set is then incomplete, and a rebuilt photo changes it.
    """
    path = out / presence_record(name)
    if not path.is_file():
        return []
    members = json.loads(path.read_text(encoding="utf-8")).get("set", {}).get("members_sha256", {})
    return [
        f"{release} ({value.removeprefix('skipped: ')})"
        for release, value in sorted(members.items(), key=lambda item: int(item[0]))
        if str(value).startswith("skipped")
    ]


def _write_json(path: Path, record: dict[str, Any]) -> None:
    partial = path.with_name(f".{path.name}.partial")
    partial.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(partial, path)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.cut_photo.companion")
    sub = parser.add_subparsers(dest="command", required=True)
    helps = {
        "build": "GAF lines on stdin: the companion and the list's any-row file (the any-row "
        "file alone when a companion of this GAF is already there)",
        "presence": "GAF lines on stdin: the list's any-row file alone",
        "ready": f"exit 0 when every earlier snapshot of the list has ended, {WAIT_EXIT} if not",
    }
    for command, text in helps.items():
        p = sub.add_parser(command, help=text)
        p.add_argument("--list", required=True, type=Path)
        p.add_argument("--mark", required=True, type=int)
        p.add_argument("--release", required=True, type=int)
        p.add_argument("--photos-root", required=True, type=Path)
        p.add_argument("--photo-folders", type=Path, default=None)
        p.add_argument("--gaf-sha256", default="")
        p.add_argument("--revision", default="")
    check = sub.add_parser("verify")
    check.add_argument("--list", required=True, type=Path)
    check.add_argument("--out", required=True, type=Path, help="the release's folder")
    check.add_argument("--gaf-sha256", required=True)
    check.add_argument("--revision", default="")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "verify":
            name, _ = presence_list_of(args.list)
            out = args.out / COMPANION_DIR
            problems = verify(out, args.gaf_sha256, name, args.revision)
            if problems:
                print("NOT VERIFIED: " + "; ".join(problems))
                return 1
            skipped = set_skipped(out, name)
            print(
                "COMPANION_VERIFIED"
                + (f"; set incomplete: skipped {', '.join(skipped)}" if skipped else "")
            )
            return 0
        folders = photo_folders(args.photo_folders)
        chosen = presence_set(args.list, args.mark, args.release, args.photos_root, folders)
        if isinstance(chosen, list):
            print("WAITING for the earlier snapshots " + " ".join(map(str, chosen)))
            return WAIT_EXIT
        if args.command == "ready":
            print(f"READY {chosen.name}: {len(chosen.declared)} accessions")
            return 0
        out = args.photos_root / str(args.release) / COMPANION_DIR
        out.mkdir(parents=True, exist_ok=True)
        read = GafRead(args.release, args.gaf_sha256, args.revision)
        if args.command == "presence" or companion_current(out, args.gaf_sha256):
            record = presence_pass(_stdin_lines(), out=out, chosen=chosen, read=read)
        else:
            photo = folders.get(args.release, args.photos_root / str(args.release))
            record = companion_pass(_stdin_lines(), photo=photo, out=out, read=read, chosen=chosen)
        print(json.dumps({k: record[k] for k in ("release", "manifest", "files")}, sort_keys=True))
        return 0
    except CompanionRefused as exc:
        print(f"REFUSED: {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
