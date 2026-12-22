"""The declared tables an ontology history store is built and read with.

Five tab-separated files, shipped with the builder code
(``deploy/cluster/declared_tables/ontology_history/``) and copied into every store, each
with its sha256 in the store's manifest (addendum 3.2):

* ``mapping_file_aliases.tsv``: the names one mapping file has gone by (the 2012 rename);
* ``mapping_file_source_changes.tsv``: mapping files that started or stopped for a reason of
  their own (invariant 37);
* ``go_ref_renumbering.tsv``: GO_REF ids GO renumbered or made obsolete;
* ``ontology_format_seams.tsv``: the history's own pipeline and reader seams;
* ``releases_with_two_builds.tsv``: the releases whose two obo files are two builds the
  release stamped alike (decision B15); a release in that state that the table does not
  declare refuses the build.

**Tables built from later files (the critique, issue 18).** The rename and renumbering
tables are read from the 2012 archive listing and the 2022-07-01 catalogue, after cuts
160-194. Values are therefore stored as written everywhere, and a pair of the table is
applied by a reader at snapshot ``t`` only when both of its ids were seen at or before
``t`` (:func:`pairs_seen_by`), so no view at a cut depends on a pairing first seen after it.

Standard library only.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Final

from protea.core.ontology_history.bursts import Seam

#: The declared tables, by file name.
TABLES: Final[tuple[str, ...]] = (
    "go_ref_renumbering.tsv",
    "mapping_file_aliases.tsv",
    "mapping_file_source_changes.tsv",
    "ontology_format_seams.tsv",
    "releases_with_two_builds.tsv",
)


class DeclaredTableRefused(ValueError):
    """A declared table missing or not readable."""


def _rows(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        raise DeclaredTableRefused(f"the declared table {path} is missing")
    header: list[str] | None = None
    rows = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        if raw.startswith("#") or not raw.strip():
            continue
        fields = raw.split("\t")
        if header is None:
            if len(set(fields)) != len(fields):
                raise DeclaredTableRefused(f"the declared table {path} repeats a column")
            header = fields
            continue
        rows.append({name: fields[i] if i < len(fields) else "" for i, name in enumerate(header)})
    if header is None:
        raise DeclaredTableRefused(f"the declared table {path} has no header")
    return rows


@dataclass(frozen=True)
class DeclaredTables:
    """The five tables, read, with the sha256 of each file."""

    alias_groups: tuple[tuple[str, ...], ...]
    two_builds: dict[str, str]
    source_changes: dict[str, str]
    renumbering: dict[str, str]
    seams: tuple[Seam, ...]
    sha256: dict[str, str]


def read_declared(folder: Path) -> DeclaredTables:
    """The declared tables of ``folder``."""
    groups: dict[str, list[str]] = {}
    for row in _rows(folder / "mapping_file_aliases.tsv"):
        groups.setdefault(row["group"], []).append(row["name"])
    try:
        seams = tuple(
            Seam(
                row["seam"],
                date.fromisoformat(row["last_before"]),
                date.fromisoformat(row["first_after"]),
            )
            for row in _rows(folder / "ontology_format_seams.tsv")
        )
    except ValueError as exc:
        raise DeclaredTableRefused(f"{folder}: a seam's dates do not parse: {exc}") from exc
    return DeclaredTables(
        alias_groups=tuple(tuple(names) for _, names in sorted(groups.items())),
        two_builds={
            row["folder"]: row["reason"] for row in _rows(folder / "releases_with_two_builds.tsv")
        },
        source_changes={
            row["name"]: row["reason"] for row in _rows(folder / "mapping_file_source_changes.tsv")
        },
        renumbering={row["old"]: row["new"] for row in _rows(folder / "go_ref_renumbering.tsv")},
        seams=seams,
        sha256={name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in TABLES},
    )


def pairs_seen_by(
    pairs: Mapping[str, str], first_seen: Mapping[str, int], ordinal: int
) -> dict[str, str]:
    """The pairs of a declared table a reader at ``ordinal`` may apply.

    A pair applies only when both of its ids were first seen at or before ``ordinal``; a
    pair with no successor (an id made obsolete) applies when its id was.
    """
    found = {}
    for old, new in pairs.items():
        seen_old = first_seen.get(old)
        if seen_old is None or seen_old > ordinal:
            continue
        if new and (first_seen.get(new) is None or first_seen[new] > ordinal):
            continue
        found[old] = new
    return found


def file_aliases_seen_by(
    groups: tuple[tuple[str, ...], ...], first_seen: Mapping[str, int], ordinal: int
) -> dict[str, str]:
    """Each mapping file name a reader at ``ordinal`` reads under its group's canonical name.

    The canonical name is the group's earliest-seen name among those seen at or before
    ``ordinal`` (ties in the group's declared order); a group with one name seen by then
    renames nothing.
    """
    found = {}
    for group in groups:
        seen = sorted(
            (first_seen[name], index, name)
            for index, name in enumerate(group)
            if name in first_seen and first_seen[name] <= ordinal
        )
        for _, _, name in seen[1:]:
            found[name] = seen[0][2]
    return found


__all__ = [
    "TABLES",
    "DeclaredTableRefused",
    "DeclaredTables",
    "file_aliases_seen_by",
    "pairs_seen_by",
    "read_declared",
]
