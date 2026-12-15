"""The history sources of a release list: GO's files per paired folder, GOA's GPAD and GPI.

Ontology and annotation history (design addendum, B3 (a) and B13 (a)). Every snapshot of a
release list is paired with one GO release folder; the folder's files are the history of
the ontology and of the published mappings at that snapshot, and the login node's stream
fetches them beside the GAF and the Swiss-Prot archive:

``go_history_files.tsv``
    Declared data beside the release lists of an instance: one row per file of every
    paired folder (``go_release``, ``kind``, ``path`` inside the folder, ``bytes``). The
    kinds are ``go_obo`` (``ontology/go.obo``, every folder), ``go_basic_obo``
    (``ontology/go-basic.obo``, from 2013-04-01), ``go_plus_obo`` and ``go_plus_json``
    (``ontology/extensions/go-plus.obo`` up to 2018-02-01 and ``.json`` from 2017-02-01,
    both in the folders of the overlap), ``external2go`` (every file of
    ``ontology/external2go/``, its README and index page excluded) and ``go_references``
    (``metadata/GO.references``, from 2019-03-10). OWL files are never read.
    :func:`read_history_files` refuses a file it cannot place, and :func:`check_against`
    refuses a list whose ``go_obo_bytes``, ``go_basic_obo_bytes``, ``go_plus_file``,
    ``go_plus_bytes`` or ``external2go_bytes`` disagree with it.
``gpad_gpi_pilot.tsv``
    The GPAD and GPI files GOA publishes beside the GAFs of the pilot's releases (125 and
    142 under B13 (a)), with their sizes: counted by the pilot's census, never read into a
    store before the author's reading.

The marker kinds the stream writes for a folder's files are the declared kinds, an
external2go file as ``external2go/<name>``. The standard library only.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from protea.core.cut_photo.release_series import SnapshotRow, read_release_list
from protea.core.source_guards import SourceGuardError, refuse_a_cut_after_the_mark

#: The header of ``go_history_files.tsv``.
HISTORY_COLUMNS: tuple[str, ...] = ("go_release", "kind", "path", "bytes")
#: The header of ``gpad_gpi_pilot.tsv``.
PILOT_COLUMNS: tuple[str, ...] = ("release", "gpad_url", "gpad_bytes", "gpi_url", "gpi_bytes")
#: Each declared kind and the paths it may have inside a release folder.
KIND_PATHS: dict[str, re.Pattern[str]] = {
    "go_obo": re.compile(r"ontology/go\.obo"),
    "go_basic_obo": re.compile(r"ontology/go-basic\.obo"),
    "go_plus_obo": re.compile(r"ontology/extensions/go-plus\.obo"),
    "go_plus_json": re.compile(r"ontology/extensions/go-plus\.json"),
    "external2go": re.compile(r"ontology/external2go/[A-Za-z0-9._-]+"),
    "go_references": re.compile(r"metadata/GO\.references"),
}
#: The kinds a folder holds at most once.
SINGLE_KINDS = frozenset(KIND_PATHS) - {"external2go"}
#: Files of ``ontology/external2go/`` that are not mappings.
NOT_MAPPINGS = frozenset({"README", "README.md", "index.html"})
GO_ARCHIVE = "https://release.geneontology.org/"
GOA_ARCHIVE = "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/"
_GPAD = re.compile(r"(?:gp_association\.goa_uniprot|goa_uniprot_all\.gpa)\.(\d+)\.gz")
_GPI = re.compile(r"(?:gp_information\.goa_uniprot|goa_uniprot_all\.gpi)\.(\d+)\.gz")


class HistorySourcesRefused(SourceGuardError):
    """A declared history-source file the stream refuses to read."""


@dataclass(frozen=True)
class HistoryFile:
    """One file of a GO release folder."""

    go_release: date
    kind: str
    path: str
    bytes: int

    @property
    def url(self) -> str:
        return f"{GO_ARCHIVE}{self.go_release.isoformat()}/{self.path}"

    @property
    def marker_kind(self) -> str:
        """The kind the stream's marker records (``external2go/<name>`` for a mapping)."""
        if self.kind == "external2go":
            return f"external2go/{self.path.rsplit('/', 1)[-1]}"
        return self.kind

    @property
    def local_path(self) -> str:
        """Where the stream keeps it under ``SRC_DIR/go``: ``<folder>/<name>``, a mapping
        under ``<folder>/external2go/``. An obo file sits directly in its dated folder, where
        the store's readers find its folder date (``ontology_files.folder_date``), and the
        go-basic files fetched before the history sources are found again in place.
        """
        name = self.path.rsplit("/", 1)[-1]
        folder = self.go_release.isoformat()
        return f"{folder}/external2go/{name}" if self.kind == "external2go" else f"{folder}/{name}"


def _data_lines(path: Path, columns: tuple[str, ...]) -> list[tuple[int, list[str]]]:
    lines = [
        (number, line.split("\t"))
        for number, line in enumerate(path.read_text(encoding="ascii").splitlines(), 1)
        if line and not line.startswith("#")
    ]
    if not lines or tuple(lines[0][1]) != columns:
        raise HistorySourcesRefused(f"{path.name}: the header is not {' '.join(columns)}")
    for number, values in lines[1:]:
        if len(values) != len(columns):
            raise HistorySourcesRefused(f"{path.name} line {number}: {len(values)} columns")
    return lines[1:]


def read_history_files(path: Path) -> dict[date, list[HistoryFile]]:
    """The declared files of every folder, each placed by its kind and path."""
    folders: dict[date, list[HistoryFile]] = defaultdict(list)
    for number, (folder, kind, inside, size) in _data_lines(path, HISTORY_COLUMNS):
        try:
            entry = HistoryFile(date.fromisoformat(folder), kind, inside, int(size))
        except ValueError as exc:
            raise HistorySourcesRefused(f"{path.name} line {number}: {exc}") from exc
        pattern = KIND_PATHS.get(kind)
        if pattern is None or not pattern.fullmatch(inside):
            raise HistorySourcesRefused(f"{path.name} line {number}: {kind} {inside}")
        if kind == "external2go" and inside.rsplit("/", 1)[-1] in NOT_MAPPINGS:
            raise HistorySourcesRefused(f"{path.name} line {number}: {inside} is not a mapping")
        # An empty file is declared as such (external2go/rfam2go of 2021-02-01 is 0 bytes):
        # the stream writes it empty instead of asking for an empty byte range.
        if entry.bytes < 0 or (entry.bytes == 0 and kind != "external2go"):
            raise HistorySourcesRefused(f"{path.name} line {number}: {entry.bytes} bytes")
        folders[entry.go_release].append(entry)
    for go_release, entries in folders.items():
        kinds = [e.kind for e in entries]
        for kind in SINGLE_KINDS:
            if kinds.count(kind) > 1:
                raise HistorySourcesRefused(f"the folder {go_release} lists {kind} twice")
        if "go_obo" not in kinds:
            raise HistorySourcesRefused(f"the folder {go_release} lists no go.obo")
    return dict(folders)


def _go_plus_file(kinds: Iterable[str]) -> str:
    held = [k.removeprefix("go_plus_") for k in ("go_plus_obo", "go_plus_json") if k in kinds]
    return "obo_and_json" if len(held) == 2 else held[0] if held else "none"


def check_against(folders: dict[date, list[HistoryFile]], rows: Sequence[SnapshotRow]) -> None:
    """Refuse a release list whose history-source columns disagree with the declared files."""
    for row in rows:
        folder, release = row.go_release, row.release
        entries = folders.get(folder)
        if entries is None:
            raise HistorySourcesRefused(f"release {release}: the folder {folder} is not declared")
        by_kind: dict[str, int] = defaultdict(int)
        for entry in entries:
            by_kind[entry.kind] += entry.bytes
        listed = {
            "go_obo_bytes": by_kind["go_obo"],
            "go_basic_obo_bytes": by_kind["go_basic_obo"],
            "go_plus_file": _go_plus_file(by_kind),
            "go_plus_bytes": by_kind["go_plus_obo"] + by_kind["go_plus_json"],
            "external2go_bytes": by_kind["external2go"],
        }
        for column, declared in listed.items():
            if getattr(row, column) != declared:
                raise HistorySourcesRefused(
                    f"release {release}: {column} is {getattr(row, column)}, the folder "
                    f"{folder} declares {declared}"
                )


@dataclass(frozen=True)
class PilotRow:
    """The GPAD and GPI files of one GOA release, with their sizes."""

    release: int
    gpad_url: str
    gpad_bytes: int
    gpi_url: str
    gpi_bytes: int


def read_pilot(path: Path, mark: int) -> list[PilotRow]:
    """The GPAD and GPI rows of the pilot list, none after ``mark``, each named by its release."""
    try:
        refuse_a_cut_after_the_mark(mark)
    except SourceGuardError as exc:
        raise HistorySourcesRefused(f"the mark {mark}: {exc}") from exc
    rows: list[PilotRow] = []
    for number, values in _data_lines(path, PILOT_COLUMNS):
        try:
            row = PilotRow(int(values[0]), values[1], int(values[2]), values[3], int(values[4]))
        except ValueError as exc:
            raise HistorySourcesRefused(f"{path.name} line {number}: {exc}") from exc
        for url, pattern in ((row.gpad_url, _GPAD), (row.gpi_url, _GPI)):
            name = pattern.fullmatch(url.removeprefix(GOA_ARCHIVE))
            if not url.startswith(GOA_ARCHIVE) or not name or int(name.group(1)) != row.release:
                raise HistorySourcesRefused(f"{path.name} line {number}: {url}")
        if row.release > mark or min(row.gpad_bytes, row.gpi_bytes) <= 0:
            raise HistorySourcesRefused(f"{path.name} line {number}: release or size")
        rows.append(row)
    return rows


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.cut_photo.history_sources")
    sub = parser.add_subparsers(dest="command", required=True)
    files = sub.add_parser("files", help="a folder's files: marker kind, url, path, bytes")
    files.add_argument("--files", required=True, type=Path)
    files.add_argument("--go-release", required=True, type=date.fromisoformat)
    check = sub.add_parser("check", help="the declared files against a release list")
    check.add_argument("--files", required=True, type=Path)
    check.add_argument("--list", required=True, type=Path)
    check.add_argument("--mark", required=True, type=int)
    pilot = sub.add_parser("pilot", help="the GPAD and GPI rows: release, kind, url, bytes")
    pilot.add_argument("--pilot", required=True, type=Path)
    pilot.add_argument("--mark", required=True, type=int)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "pilot":
            for row in read_pilot(args.pilot, args.mark):
                print(f"{row.release}\tgpad\t{row.gpad_url}\t{row.gpad_bytes}")
                print(f"{row.release}\tgpi\t{row.gpi_url}\t{row.gpi_bytes}")
            return 0
        folders = read_history_files(args.files)
        if args.command == "files":
            if args.go_release not in folders:
                raise HistorySourcesRefused(f"the folder {args.go_release} is not declared")
            for entry in folders[args.go_release]:
                print(f"{entry.marker_kind}\t{entry.url}\t{entry.local_path}\t{entry.bytes}")
            return 0
        rows = read_release_list(args.list, args.mark)
        check_against(folders, rows)
        print(f"HISTORY_SOURCES {len(rows)} releases agree with {len(folders)} declared folders")
        return 0
    except (HistorySourcesRefused, ValueError) as exc:
        print(f"REFUSED: {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
