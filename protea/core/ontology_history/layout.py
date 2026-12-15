"""Where the history-source fetch keeps a GO release folder's files, and their declaration.

**One layout.** The login node's stream fetches the declared files of every paired GO
folder into ``SRC_DIR/go`` (decision B3 (a)), flat: ``<folder>/go.obo``,
``<folder>/go-basic.obo``, ``<folder>/go-plus.obo``, ``<folder>/go-plus.json``,
``<folder>/GO.references`` and ``<folder>/external2go/<name>``. An obo file sits directly
in its dated folder, where version 1's readers find its folder date
(``knowledge_presence.ontology_files.folder_date``) and the go-basic files fetched before the
history sources are found again in place. :func:`local_path` is that layout, the one
definition: the fetch writes each declared file there and the ontology history store
(:class:`.release.ReleaseFiles`) reads it from there.

**One declaration.** ``go_history_files.tsv``, beside the release lists of an instance,
declares every file of every paired folder (``go_release``, ``kind``, ``path`` inside the
archive folder, ``bytes``). The store checks each folder it reads against it
(:func:`check_folder`): a declared file missing or of another size, or a file the
declaration does not list, refuses the build. So a file the fetch skipped or refused is
never read as a gap in GO's archive, which the store records and never fills (invariant
35), and a gap is only ever the archive's.

Standard library only.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Final

#: The header of ``go_history_files.tsv``.
DECLARED_COLUMNS: Final[tuple[str, ...]] = ("go_release", "kind", "path", "bytes")
#: The file name of the declaration, beside the release lists of an instance.
DECLARED_FILES_NAME: Final[str] = "go_history_files.tsv"
#: Each declared kind and the paths it may have inside an archive folder.
KIND_PATHS: Final[dict[str, re.Pattern[str]]] = {
    "go_obo": re.compile(r"ontology/go\.obo"),
    "go_basic_obo": re.compile(r"ontology/go-basic\.obo"),
    "go_plus_obo": re.compile(r"ontology/extensions/go-plus\.obo"),
    "go_plus_json": re.compile(r"ontology/extensions/go-plus\.json"),
    "external2go": re.compile(r"ontology/external2go/[A-Za-z0-9._-]+"),
    "go_references": re.compile(r"metadata/GO\.references"),
}
#: The archive path of each kind a folder holds at most once.
SINGLE_PATHS: Final[dict[str, str]] = {
    "go_obo": "ontology/go.obo",
    "go_basic_obo": "ontology/go-basic.obo",
    "go_plus_obo": "ontology/extensions/go-plus.obo",
    "go_plus_json": "ontology/extensions/go-plus.json",
    "go_references": "metadata/GO.references",
}
#: The folder of a release's mapping files, inside its local folder.
MAPPING_FOLDER: Final[str] = "external2go"


class DeclaredFilesRefused(ValueError):
    """A declaration that does not read, or a folder on disk that differs from it."""


def local_path(go_release: date, kind: str, path: str) -> str:
    """Where a declared file is kept under the fetched GO root (``SRC_DIR/go``).

    ``<folder>/<name>``, a mapping file under ``<folder>/external2go/``.
    """
    name = path.rsplit("/", 1)[-1]
    folder = go_release.isoformat()
    return f"{folder}/{MAPPING_FOLDER}/{name}" if kind == MAPPING_FOLDER else f"{folder}/{name}"


def single_file(root: Path, go_release: date, kind: str) -> Path:
    """The local path of a kind a folder holds at most once."""
    return root / local_path(go_release, kind, SINGLE_PATHS[kind])


def mapping_folder(root: Path, go_release: date) -> Path:
    """The local folder of a release's mapping files."""
    return root / go_release.isoformat() / MAPPING_FOLDER


@dataclass(frozen=True)
class DeclaredFile:
    """One declared file of a GO release folder."""

    go_release: date
    kind: str
    path: str
    bytes: int

    @property
    def local_path(self) -> str:
        return local_path(self.go_release, self.kind, self.path)


def read_declared_files(path: Path) -> dict[date, list[DeclaredFile]]:
    """The declared files of every folder; a line that does not read refuses."""
    if not path.is_file():
        raise DeclaredFilesRefused(f"the declaration {path} is missing")
    lines = [
        (number, line.split("\t"))
        for number, line in enumerate(path.read_text(encoding="ascii").splitlines(), 1)
        if line and not line.startswith("#")
    ]
    if not lines or tuple(lines[0][1]) != DECLARED_COLUMNS:
        raise DeclaredFilesRefused(f"{path.name}: the header is not {' '.join(DECLARED_COLUMNS)}")
    folders: dict[date, list[DeclaredFile]] = defaultdict(list)
    for number, values in lines[1:]:
        try:
            folder, kind, inside, size = values
            entry = DeclaredFile(date.fromisoformat(folder), kind, inside, int(size))
        except ValueError as exc:
            raise DeclaredFilesRefused(f"{path.name} line {number}: {exc}") from exc
        pattern = KIND_PATHS.get(kind)
        if pattern is None or not pattern.fullmatch(inside) or entry.bytes < 0:
            raise DeclaredFilesRefused(f"{path.name} line {number}: {kind} {inside} {size}")
        folders[entry.go_release].append(entry)
    for go_release, entries in folders.items():
        places = [entry.local_path for entry in entries]
        if len(set(places)) != len(places):
            raise DeclaredFilesRefused(f"the folder {go_release} declares a file twice")
    return dict(folders)


def check_folder(
    root: Path, go_release: date, declared: Mapping[date, Sequence[DeclaredFile]]
) -> None:
    """Refuse a fetched folder that differs from its declaration.

    Every declared file must be on disk at its local path with its declared size, and no
    other file may be in the folder.
    """
    entries = declared.get(go_release)
    if not entries:
        raise DeclaredFilesRefused(f"the folder {go_release} is not declared")
    expected = {entry.local_path: entry.bytes for entry in entries}
    folder = root / go_release.isoformat()
    found = {
        held.relative_to(root).as_posix(): held.stat().st_size
        for held in (folder.rglob("*") if folder.is_dir() else ())
        if held.is_file()
    }
    problems = [f"{name} is missing" for name in sorted(set(expected) - set(found))]
    problems += [
        f"{name} holds {found[name]} bytes, {expected[name]} declared"
        for name in sorted(set(expected) & set(found))
        if found[name] != expected[name]
    ]
    problems += [f"{name} is not declared" for name in sorted(set(found) - set(expected))]
    if problems:
        raise DeclaredFilesRefused(f"the folder {go_release}: {'; '.join(problems)}")


__all__ = [
    "DECLARED_COLUMNS",
    "DECLARED_FILES_NAME",
    "KIND_PATHS",
    "MAPPING_FOLDER",
    "SINGLE_PATHS",
    "DeclaredFile",
    "DeclaredFilesRefused",
    "check_folder",
    "local_path",
    "mapping_folder",
    "read_declared_files",
    "single_file",
]
