"""The mapping history: GO's published mappings and its GO_REF catalogue, per release.

**Published mappings (addendum 3.1, 3.2).** Every file named ``<source>2go`` under a paired
folder's ``ontology/external2go/`` is read (the README and the version-control files some
folders carry are not mapping files). Each line ``<DB>:<id> <text> > GO:<name> ; GO:<id>``
is one mapping fact, keyed ``(source file, external id, GO id)``. File names are stored AS
WRITTEN (``spkw2go`` and ``uniprotkb_kw2go`` both): the rename table is declared data a
reader applies at snapshot ``t`` only when both names were seen at or before ``t``
(decision 22's rule; the critique, issue 18).

**Gaps recorded, never filled (invariant 35).** A folder without a file holds no fact of it
and a row marked absent; a folder without ``external2go`` at all (2012-09-01, 2018-03-06 ..
2018-06-01) is recorded so. Rows are written for every file name seen at or before the
release, so a store's view at a cut lists what a build at that cut lists.

**Renames declared (invariant 37, invariant 12's form).** Between consecutive releases that
hold the folder, a file that vanishes while another appears must be explained: by its
alias group (another name of the group holds on the other side) or by a declared source
change; otherwise the store records the change as undeclared and is refused.

**The GO_REF catalogue.** ``metadata/GO.references`` (from 2019-03-10) is read into
``(GO_REF id, year, title as written, obsolete)`` facts; obsolete when the title says
OBSOLETE or the record says ``is_obsolete: true``.

Standard library only.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from protea.core.ontology_history.canonical import canonical_text

_MAPPING_FILE = re.compile(r".*2go", re.IGNORECASE)
_GO_ID = re.compile(r"(GO:\d{7})\s*$")
#: The catalogue's tags each fact reads.
_GO_REF_TAGS: Final[frozenset[str]] = frozenset({"go_ref_id", "title", "year", "is_obsolete"})


def is_mapping_file(name: str) -> bool:
    """A file of ``external2go/`` that GO names as a mapping (``<source>2go``)."""
    return bool(_MAPPING_FILE.fullmatch(name))


@dataclass
class MappingFile:
    """One mapping file read: its facts, its version lines and what it holds."""

    name: str
    sha256: str
    size: int
    version_lines: list[str] = field(default_factory=list)
    facts: set[tuple[str, str, str]] = field(default_factory=set)
    unreadable_lines: int = 0


def mapping_line(line: str) -> tuple[str, str] | None:
    """The external id and GO id of one mapping line, or ``None``."""
    left, separator, _ = line.partition(" > ")
    found = _GO_ID.search(line)
    if not separator or found is None or not left.strip():
        return None
    return left.split()[0], found.group(1)


def read_mapping_file(path: Path) -> MappingFile:
    """One mapping file's facts, its leading comment lines and its sha256."""
    digest = hashlib.sha256()
    read = MappingFile(name=path.name, sha256="", size=path.stat().st_size)
    leading = True
    with open(path, "rb") as handle:
        for raw_bytes in handle:
            digest.update(raw_bytes)
            line = raw_bytes.decode("utf-8", errors="replace").rstrip("\r\n")
            if line.startswith("!"):
                if leading:
                    read.version_lines.append(line)
                continue
            leading = False
            if not line.strip():
                continue
            found = mapping_line(line)
            if found is None:
                read.unreadable_lines += 1
            else:
                read.facts.add((path.name, *found))
    read.sha256 = digest.hexdigest()
    return read


def read_mapping_folder(folder: Path) -> list[MappingFile] | None:
    """Every mapping file of an ``external2go`` folder, by name; ``None`` when it is absent."""
    if not folder.is_dir():
        return None
    return [
        read_mapping_file(path)
        for path in sorted(folder.iterdir())
        if path.is_file() and is_mapping_file(path.name)
    ]


def _step_report(
    before: set[str],
    after: set[str],
    group_of: Mapping[str, tuple[str, ...]],
    source_changes: Mapping[str, str],
) -> dict[str, list[str]]:
    """The names that vanished and appeared over one step, and the undeclared among them."""

    def explained(name: str, other: set[str]) -> bool:
        group = group_of.get(name, ())
        return name in source_changes or any(n in other for n in group if n != name)

    vanished, appeared = sorted(before - after), sorted(after - before)
    open_vanished = [n for n in vanished if not explained(n, after)]
    open_appeared = [n for n in appeared if not explained(n, before)]
    undeclared = sorted(open_vanished + open_appeared) if open_vanished and open_appeared else []
    return {"vanished": vanished, "appeared": appeared, "undeclared": undeclared}


def file_continuity(
    names_by_release: Sequence[set[str] | None],
    folders: Sequence[str],
    alias_groups: Sequence[Sequence[str]],
    source_changes: Mapping[str, str],
) -> list[dict[str, Any]]:
    """Every step between releases holding the folder where a mapping file came or went.

    A name is explained when it is a declared source change or another name of its alias
    group holds on the other side; ``undeclared`` lists, for a step where an unexplained
    name vanished while another appeared, those names.
    """
    group_of = {name: tuple(group) for group in alias_groups for name in group}
    report: list[dict[str, Any]] = []
    previous: tuple[int, set[str]] | None = None
    for ordinal, names in enumerate(names_by_release):
        if names is None:
            continue
        if previous is not None and previous[1] != names:
            step = _step_report(previous[1], names, group_of, source_changes)
            report.append({"from": folders[previous[0]], "to": folders[ordinal], **step})
        previous = (ordinal, names)
    return report


def _records(lines: Iterable[str]) -> Iterable[dict[str, list[str]]]:
    record: dict[str, list[str]] = {}
    for raw in lines:
        line = raw.rstrip("\r\n")
        if line.startswith("!"):
            continue
        if not line.strip():
            if record:
                yield record
            record = {}
            continue
        tag, separator, value = line.partition(":")
        if separator and tag.strip() in _GO_REF_TAGS:
            record.setdefault(tag.strip(), []).append(canonical_text(value))
    if record:
        yield record


def go_ref_facts(lines: Iterable[str]) -> set[tuple[str, str, str, bool]]:
    """The ``(GO_REF id, year, title, obsolete)`` facts of a GO_REF catalogue."""
    found = set()
    for record in _records(lines):
        identifier = (record.get("go_ref_id") or [""])[0]
        if not identifier:
            continue
        title = (record.get("title") or [""])[0]
        year = (record.get("year") or [""])[0]
        obsolete = "OBSOLETE" in title.upper() or (record.get("is_obsolete") or [""])[0] == "true"
        found.add((identifier, year, title, obsolete))
    return found


__all__ = [
    "MappingFile",
    "file_continuity",
    "go_ref_facts",
    "is_mapping_file",
    "mapping_line",
    "read_mapping_file",
    "read_mapping_folder",
]
