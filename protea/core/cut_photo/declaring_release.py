"""Write the declaring release into any-row files that were made before it was recorded.

An any-row file (``gaf_presence.<list>.parquet``) now carries, beside each accession, the
earliest declared release that put it in the set, which a store of format 2 checks the set
against. A file written before that column existed holds the same accessions and the same
``any_row`` bits, both already verified against the GAF the companion read, and only the
column is missing. Rewriting it from its GAF would mean fetching the GAF again; the column
itself needs no GAF, because it comes from the member tables of the photos, which are on
disk.

This pass therefore adds the column in place, and refuses to do it blind:

- it walks the declaring list in release order, reading each release's ``members.parquet``
  exactly once, and skipping, as the companion skips, a release whose snapshot did not end
  complete or refused. A loaded photo lives outside the photos root, named in the folders
  table, but its companion does not: the companion module writes every one of them to
  ``photos_root/<release>/companion``, so the members and the paired Swiss-Prot come from
  the photo, wherever it is, and the any-row file always from the photos root;
- at each release the list builds, it checks that the accessions it computed are EXACTLY the
  accessions the file already holds, and that the paired bit of every row is the one the
  photo's own ``sequences.parquet`` gives. A file that disagrees on either is left alone and
  reported;
- it then writes the file with the column and updates the record: the file's new sha256, the
  accessions counted by the release that declared them, and ``migrated`` naming the sha256
  of the file it was migrated from, so the chain back to the GAF stays readable.

The file is written through the companion's own ``write_table`` and the record through its own
``write_record``, so a migrated file is byte for byte the file the companion would have
written, with the same sha256, and a migrated record differs from a fresh one in one key only:
the one that says it was migrated. A store built over migrated companions therefore differs
from a store built over companions read again from their GAFs only in that key, which is what
makes the migration worth doing instead of fetching 71 GAFs again.

The file is written beside itself and moved over itself, because 71 of the 86 GAFs these
files were read from are gone and a write that fails halfway must not be what is left
behind. A release that raises is recorded and the pass goes on, so one bad photo does not
take the report of the other 85 with it, and the exit code counts it as a refusal. A file
that already carries the column whose record does not name it is a run that stopped between
the two writes: the record is completed from the file, which says what it holds, so running
the pass again finishes what the one before it left.

With ``--check-against`` it also rebuilds the whole set of the named releases through the
companion's own ``presence_set``, and refuses unless the declaring release of every accession
agrees with the walk. Three releases, one early, one middle and one late, pin this pass to the
code path a rebuild would take.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.cut_photo.companion import PresenceSet, presence_set
from protea.core.cut_photo.companion_records import (
    COMPANION_DIR,
    file_sha256,
    listed_releases,
    presence_file,
    presence_list_of,
    presence_record,
    write_record,
)
from protea.core.cut_photo.companion_tables import write_table
from protea.core.cut_photo.release_series import SNAPSHOT_MANIFEST, read_release_list


def _accessions(path: Path) -> list[str]:
    return [
        str(v) for v in pq.read_table(path, columns=["accession"]).column("accession").to_pylist()
    ]


def _photo_of(release: int, photos_root: Path, folders: dict[int, Path]) -> Path:
    return folders.get(release, photos_root / str(release))


def _ended(release: int, photos_root: Path) -> str | None:
    """The release's photo status, or None when it has no snapshot manifest."""
    path = photos_root / str(release) / SNAPSHOT_MANIFEST
    if not path.is_file():
        return None
    status: str | None = json.loads(path.read_text(encoding="utf-8")).get("status")
    return status


def _declared_record(table: pa.Table) -> dict[str, int]:
    """The accessions of an any-row file counted by the release that declared each."""
    by_release: Counter[int] = Counter(table.column("declared_by").to_pylist())
    return {str(r): by_release[r] for r in sorted(by_release)}


def _finish_the_record(
    record_path: Path, record: dict[str, Any], path: Path, name: str, table: pa.Table
) -> dict[str, Any]:
    """The record of a file that already carries the column, completed from the file."""
    record["declared_by"] = _declared_record(table)
    record["migrated"] = {
        "what": "the release that declared each accession was written into the file in place",
        "recovered": "the file already carried the column, so the sha256 before it is lost",
    }
    record["files"][presence_file(name)] = file_sha256(path)
    write_record(record_path, record)
    return {"record_completed": table.num_rows, "sha256_to": record["files"][presence_file(name)]}


def _disagrees(
    table: pa.Table, held: list[str], declared: dict[str, int], paired: set[str]
) -> dict[str, Any] | None:
    """Why the walk does not recognise the file it was about to write into, or None."""
    missing = sorted(set(declared) - set(held))
    extra = sorted(set(held) - set(declared))
    if missing or extra:
        return {
            "refused": "the accessions the walk computed are not the ones the file holds",
            "the_walk_has_that_the_file_lacks": len(missing),
            "the_file_has_that_the_walk_lacks": len(extra),
            "examples": [*missing[:3], *extra[:3]],
        }
    claimed = table.column("paired_swissprot").to_pylist()
    differ = sum(1 for a, c in zip(held, claimed, strict=True) if (a in paired) != bool(c))
    if differ:
        return {
            "refused": "the paired bit of the file is not the photo's own Swiss-Prot",
            "rows_that_differ": differ,
        }
    return None


def _migrate_one(
    folder: Path,
    name: str,
    declared: dict[str, int],
    paired: set[str],
    dry_run: bool,
) -> dict[str, Any]:
    """One any-row file given its column, or what disagreed with the walk."""
    path = folder / presence_file(name)
    record_path = folder / presence_record(name)
    table = pq.read_table(path)
    if "declared_by" in table.column_names:
        record = json.loads(record_path.read_text(encoding="utf-8"))
        if "declared_by" in record:
            return {"skipped": "it already names the release that declared each accession"}
        # The file was written and the record was not: the run before this one stopped
        # between the two. Only the record is missing, and the file itself says what it
        # holds, so the record is completed from it and the pass stays repeatable.
        return _finish_the_record(record_path, record, path, name, table)
    held = table.column("accession").to_pylist()
    disagreed = _disagrees(table, held, declared, paired)
    if disagreed is not None:
        return disagreed
    before = file_sha256(path)
    if dry_run:
        return {"would_write": len(held), "sha256_now": before}
    # Written beside the file and moved over it: 71 of the 86 GAFs these files were read
    # from are gone, so a write that fails halfway must not be what is left behind.
    # Hidden and named like the companion's own partials, so a write that dies before the
    # move leaves nothing that a glob of the folder's parquet files would pick up.
    beside = path.with_name(f".{path.name}.migrating")
    write_table(
        beside,
        table.append_column("declared_by", pa.array([declared[a] for a in held], pa.int32())),
    )
    os.replace(beside, path)
    record = json.loads(record_path.read_text(encoding="utf-8"))
    by_release: Counter[int] = Counter(declared[a] for a in held)
    record["declared_by"] = {str(r): by_release[r] for r in sorted(by_release)}
    record["migrated"] = {
        "from_sha256": before,
        "what": "the release that declared each accession was written into the file in place",
    }
    record["files"][presence_file(name)] = file_sha256(path)
    write_record(record_path, record)
    return {
        "written": len(held),
        "sha256_from": before,
        "sha256_to": record["files"][presence_file(name)],
    }


def _checked(
    list_path: Path,
    mark: int,
    release: int,
    photos_root: Path,
    folders: dict[int, Path],
    declared: dict[str, int],
) -> dict[str, Any]:
    """The set of one release rebuilt through the companion's own code, against the walk."""
    rebuilt = presence_set(list_path, mark, release, photos_root, folders)
    if not isinstance(rebuilt, PresenceSet):
        return {"release": release, "refused": f"the companion waits for {rebuilt}"}
    differ = [a for a, r in rebuilt.declared.items() if declared.get(a) != r]
    missing = sorted(set(rebuilt.declared) - set(declared))
    return {
        "release": release,
        "accessions": len(rebuilt.declared),
        "accessions_the_walk_lacks": len(missing),
        "accessions_declared_by_another_release": len(differ),
        "agrees": not differ and not missing and len(rebuilt.declared) == len(declared),
    }


@dataclass(frozen=True)
class Walk:
    """What one pass over a list's any-row files reads and writes with."""

    list_path: Path
    mark: int
    photos_root: Path
    folders: dict[int, Path]
    name: str
    wanted: set[int]
    dry_run: bool


def _one_release(
    release: int, earliest: dict[str, int], walk: Walk, report: dict[str, Any]
) -> None:
    """One release of the list the walk has reached: its paired Swiss-Prot added to what the
    earlier releases declared, the file written, and the check run when it was asked for."""
    photo = _photo_of(release, walk.photos_root, walk.folders)
    # A loaded photo lives outside the photos root, but its companion does not: the
    # companion module writes every one of them to photos_root/<release>/companion, and the
    # store list names them there. So the members and the paired Swiss-Prot come from the
    # photo, which may be elsewhere, and the any-row file always from the photos root.
    folder = walk.photos_root / str(release) / COMPANION_DIR
    if not (folder / presence_file(walk.name)).is_file():
        report["files"][str(release)] = {"skipped": "it has no any-row file"}
        return
    # One release that raises must not take the report of the other 85 with it, so the pass
    # records what it raised, goes on, and the exit code counts it as a refusal. The photo's
    # own Swiss-Prot is read inside the guard: a photo whose sequences are gone is the most
    # likely thing to raise here.
    declared: dict[str, int] = {}
    try:
        paired = set(_accessions(photo / "sequences.parquet"))
        declared = dict(earliest)
        for accession in paired:
            declared.setdefault(accession, release)
        report["files"][str(release)] = _migrate_one(
            folder, walk.name, declared, paired, walk.dry_run
        )
    except Exception as exc:  # noqa: BLE001
        report["files"][str(release)] = {"refused": f"{type(exc).__name__}: {exc}"}
    if release in walk.wanted:
        try:
            report["checks"].append(
                _checked(
                    walk.list_path, walk.mark, release, walk.photos_root, walk.folders, declared
                )
            )
        except Exception as exc:  # noqa: BLE001
            report["checks"].append({"release": release, "agrees": False, "raised": str(exc)})
    print(f"{release}: {report['files'][str(release)]}", file=sys.stderr, flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("list_path", type=Path, help="the release list whose files to migrate")
    parser.add_argument("mark", type=int, help="the instance's mark")
    parser.add_argument("photos_root", type=Path, help="the folder of the photos")
    parser.add_argument(
        "--folders", type=Path, default=None, help="photo_folders.tsv, for loaded photos"
    )
    parser.add_argument(
        "--check-against",
        default="",
        help="releases whose set is rebuilt through presence_set and compared, comma separated",
    )
    parser.add_argument("--dry-run", action="store_true", help="write nothing")
    args = parser.parse_args(argv)

    from protea.core.cut_photo.companion import photo_folders

    folders = photo_folders(args.folders)
    name, declaring = presence_list_of(args.list_path)
    rows = read_release_list(declaring, args.mark)
    builds = set(listed_releases(args.list_path))
    report: dict[str, Any] = {
        "list": name,
        "declaring_list": declaring.name,
        "releases_declared": len(rows),
        "releases_the_list_builds": len(builds),
        "files": {},
        "checks": [],
    }
    walk = Walk(
        list_path=args.list_path,
        mark=args.mark,
        photos_root=args.photos_root,
        folders=folders,
        name=name,
        wanted={int(r) for r in args.check_against.split(",") if r.strip()},
        dry_run=args.dry_run,
    )
    earliest: dict[str, int] = {}
    for row in rows:
        status = _ended(row.release, args.photos_root)
        table = _photo_of(row.release, args.photos_root, folders) / "members.parquet"
        if status in ("complete", "refused") and table.is_file():
            for accession in _accessions(table):
                earliest.setdefault(accession, row.release)
        if row.release in builds:
            _one_release(row.release, earliest, walk, report)
    refused = [r for r in report["files"].values() if "refused" in r]
    disagreed = [c for c in report["checks"] if not c.get("agrees")]
    report["refused"] = len(refused)
    report["checks_that_disagree"] = len(disagreed)
    print(json.dumps(report, indent=1, sort_keys=True))
    return 1 if refused or disagreed else 0


if __name__ == "__main__":
    sys.exit(main())
