"""Where a photo companion's files are, which any-row lists it owes, and when its GAF may go.

The photo companion (ontology and annotation history, section 4.3; decisions B1 (a) and
B2 (a)) is written by :mod:`.companion` on a compute node into ``<photos>/<release>/
companion/``. The login node's stream asks this module, which imports the standard library
only, two questions about it:

- whether a release still needs its raw GAF (:func:`needs_gaf`): its companion, or the
  any-row file of the list being run, is not verified yet;
- whether a raw GAF may be deleted (:func:`deletable`): every companion file read from it
  is verified, for every declared release list that holds the release. A lattice or loaded
  photo is in both declared lists of its instance (``lattice``: the lookback lattice and the
  loaded photos; ``series``: the full series 89..211), so its GAF is held until the series
  stream has written its series-list any-row file (4.3).

Both answers fail closed. On the command line each exits 0 only for the answer that lets
the stream go on without the GAF (``companion verified``, ``deletable``) and
:data:`KEEP_EXIT` for the answer that keeps it; any other exit (a crash, an argument
error) is a failed check, which the scripts read as keeping the GAF.

The any-row file of a snapshot is chosen per declared list (the critique's blocker 1): the
list's name is ``lattice`` for ``lookback_lattice.tsv`` and ``series`` for the three series
lists, whose set is read from the full list ``release_series_with_back_extension.tsv``; any
other list (a test list) is its own declaring list, named by its stem.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

#: The companion's folder inside a release's folder of the series.
COMPANION_DIR = "companion"
#: The companion's manifest: the files, their sha256, the GAF read and the checks.
MANIFEST = "companion.json"
#: The exit of a check whose answer keeps the GAF: still needed, or not deletable.
KEEP_EXIT = 3
#: Each declared any-row list, and the release-list files that read it; the first declares it.
DECLARED_PRESENCE_LISTS: dict[str, tuple[str, ...]] = {
    "lattice": ("lookback_lattice.tsv",),
    "series": (
        "release_series_with_back_extension.tsv",
        "release_series.tsv",
        "release_series_back_extension.tsv",
    ),
}


def presence_file(name: str) -> str:
    return f"gaf_presence.{name}.parquet"


def presence_record(name: str) -> str:
    return f"gaf_presence.{name}.json"


def verified_record(name: str) -> str:
    """The record the job writes once the companion and the list's any-row file verify."""
    return f"verified.{name}.json"


def presence_list_of(list_path: Path) -> tuple[str, Path]:
    """The any-row list a release list writes, and the list file that declares its set."""
    for name, files in DECLARED_PRESENCE_LISTS.items():
        if list_path.name in files:
            return name, list_path.with_name(files[0])
    return list_path.stem, list_path


def listed_releases(list_path: Path) -> list[int]:
    """The releases a release list names, in its order (its first column, header skipped)."""
    lines = [
        line
        for line in list_path.read_text(encoding="ascii").splitlines()
        if line and not line.startswith("#")
    ]
    return [int(line.split("\t", 1)[0]) for line in lines[1:]]


def required_lists(list_path: Path, release: int) -> list[str]:
    """Every declared any-row list of the instance that holds ``release``."""
    name, declaring = presence_list_of(list_path)
    if declaring == list_path and name == list_path.stem:
        return [name]
    found = []
    for other, files in DECLARED_PRESENCE_LISTS.items():
        path = list_path.with_name(files[0])
        if path.is_file() and release in listed_releases(path):
            found.append(other)
    return found


def write_record(path: Path, record: Mapping[str, Any]) -> None:
    """A companion record, written the one way every companion record is written: two-space
    indent, keys sorted, a trailing newline, through a partial file moved into place. The
    pass that migrates a record (``declaring_release``) writes with this too, so a migrated
    record differs from a fresh one only in the keys it carries, never in its shape."""
    partial = path.with_name(f".{path.name}.partial")
    partial.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(partial, path)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def _read(path: Path) -> dict[str, Any] | None:
    try:
        record: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return record


def verified_for(companion: Path, gaf_sha256: str, name: str) -> str:
    """``""`` when the list's verified record names this GAF and the records as they are.

    An empty ``gaf_sha256`` accepts the GAF the record names (asked before a download).
    """
    record = _read(companion / verified_record(name))
    if record is None:
        return f"no {verified_record(name)}"
    if gaf_sha256 and record.get("gaf_sha256") != gaf_sha256:
        return f"{verified_record(name)} names the GAF {record.get('gaf_sha256')}"
    for file, recorded in (record.get("records") or {}).items():
        path = companion / file
        if not path.is_file() or file_sha256(path) != recorded:
            return f"{file} is not the record {verified_record(name)} verified"
    if not record.get("records"):
        return f"{verified_record(name)} names no record"
    return ""


def needs_gaf(out: Path, gaf_sha256: str, list_path: Path) -> str:
    """Why the release of ``out`` still needs its GAF for this list (``""`` when it does not)."""
    name, _ = presence_list_of(list_path)
    return verified_for(out / COMPANION_DIR, gaf_sha256, name)


def deletable(out: Path, gaf_sha256: str, list_path: Path, release: int) -> str:
    """Why the GAF must stay (``""`` when every list holding the release has verified it)."""
    for name in required_lists(list_path, release):
        reason = verified_for(out / COMPANION_DIR, gaf_sha256, name)
        if reason:
            return f"the {name} list: {reason}"
    return ""


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m protea.core.cut_photo.companion_records")
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("needs-gaf", "deletable"):
        p = sub.add_parser(command)
        p.add_argument("--out", required=True, type=Path, help="the release's folder")
        p.add_argument("--gaf-sha256", required=True)
        p.add_argument("--list", required=True, type=Path)
        p.add_argument("--release", required=True, type=int)
    name = sub.add_parser("presence-list", help="the any-row list a release list writes")
    name.add_argument("--list", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.command == "presence-list":
        print(presence_list_of(args.list)[0])
        return 0
    if args.command == "needs-gaf":
        reason = needs_gaf(args.out, args.gaf_sha256, args.list)
        print(f"needs its GAF: {reason}" if reason else "companion verified")
        return KEEP_EXIT if reason else 0
    reason = deletable(args.out, args.gaf_sha256, args.list, args.release)
    print(f"kept: {reason}" if reason else "deletable")
    return KEEP_EXIT if reason else 0


if __name__ == "__main__":
    sys.exit(main())
