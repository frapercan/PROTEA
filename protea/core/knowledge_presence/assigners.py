"""The assigner alias table and the continuity report (decision 22, invariant 12).

An assigner that renames itself between two releases would turn every row it holds into
a loss and a gain. The store therefore keys rows by the assigner AFTER a declared alias
table, :data:`ALIAS_GROUPS`, each group a set of names one source has gone by, found by
the continuity report and measured on the photos:

- ``ASPGD`` holds 8,266 rows at 160 and none after; ``AspGD`` holds 8,434, 8,354, 7,946
  and 6,335 from 177 on;
- ``WormBase`` holds 23,410 and 23,535 rows at 160 and 177; ``WB`` holds 23,093, 22,732
  and 22,569 from 194 on.

**Direction.** The canonical name of a group is its EARLIEST-SEEN name in the store's
snapshot order, and each name's first snapshot is recorded (decision 22). A view at a
snapshot therefore never shows a name first seen after it, and a store built with an
earlier mark picks the same canonical name. Two names of one group first seen at the same
snapshot are ordered as the group declares them.

**Continuity.** Between two consecutive snapshots, an assigner that vanishes while another
appears is either in an alias group or declared in :data:`REAL_SOURCE_CHANGES`, with its
reason. Anything else is reported as undeclared and refuses the store, as an unlisted
reference refuses a photo: the entry is added after reading the rows, never by default.
A refused build is classified by reading its continuity report: a rename joins
:data:`ALIAS_GROUPS`, a source that really stopped or started joins
:data:`REAL_SOURCE_CHANGES` under its own name with the reason, in a pull request; the
store is then rebuilt, and its manifest records the changed builder file (invariant 28).

Standard library only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

#: Every group of names one assigner has gone by, in the order that breaks a tie.
ALIAS_GROUPS: Final[tuple[tuple[str, ...], ...]] = (
    ("ASPGD", "AspGD"),
    ("WormBase", "WB"),
)

#: Assigners declared as real source changes, name -> reason: a name that vanishes or
#: appears between two consecutive snapshots and is no rename of another. Only the names
#: (the keys) explain a change.
REAL_SOURCE_CHANGES: Final[dict[str, str]] = {}


@dataclass(frozen=True)
class AliasTable:
    """Each raw name's canonical name and the snapshot (ordinal) it was first seen at."""

    canonical: dict[str, str]
    first_seen: dict[str, int]

    def canonical_name(self, name: str) -> str:
        return self.canonical.get(name, name)


def _group_of(groups: Sequence[Sequence[str]]) -> dict[str, int]:
    """Each declared name's group; a name declared in two groups is refused."""
    found: dict[str, int] = {}
    for index, group in enumerate(groups):
        for name in group:
            if name in found:
                raise ValueError(f"assigner {name!r} is declared in two alias groups")
            found[name] = index
    return found


def alias_table(
    first_seen: Mapping[str, int], groups: Sequence[Sequence[str]] = ALIAS_GROUPS
) -> AliasTable:
    """The alias table of a store whose raw assigners were first seen at ``first_seen``.

    ``first_seen`` maps every raw name the store's photos hold to the ordinal of the first
    snapshot that holds it. A group's canonical name is the seen name with the smallest
    ordinal, the group's declared order breaking a tie; a name outside every group is its
    own canonical name.
    """
    group_of = _group_of(groups)
    canonical: dict[str, str] = {}
    for group in groups:
        seen = [name for name in group if name in first_seen]
        if not seen:
            continue
        chosen = min(seen, key=lambda name: (first_seen[name], group.index(name)))
        for name in seen:
            canonical[name] = chosen
    for name in first_seen:
        if name not in group_of:
            canonical[name] = name
    return AliasTable(canonical=dict(sorted(canonical.items())), first_seen=dict(first_seen))


def first_seen_of(rows_by_snapshot: Sequence[Mapping[str, int]]) -> dict[str, int]:
    """The ordinal of the first snapshot at which each raw name holds a row."""
    first: dict[str, int] = {}
    for ordinal, rows in enumerate(rows_by_snapshot):
        for name, count in rows.items():
            if count and name not in first:
                first[name] = ordinal
    return dict(sorted(first.items()))


def alias_record(
    table: AliasTable,
    rows_by_snapshot: Sequence[Mapping[str, int]],
    releases: Sequence[int],
    groups: Sequence[Sequence[str]] = ALIAS_GROUPS,
) -> list[dict[str, Any]]:
    """The alias table as the manifest records it: each group with its names' first
    snapshot (as a release) and rows per snapshot."""
    record = []
    for group in groups:
        seen = [name for name in group if name in table.first_seen]
        if not seen:
            continue
        names = [
            {
                "name": name,
                "first_snapshot": releases[table.first_seen[name]],
                "rows": {
                    str(releases[ordinal]): int(rows[name])
                    for ordinal, rows in enumerate(rows_by_snapshot)
                    if rows.get(name)
                },
            }
            for name in seen
        ]
        record.append({"canonical": table.canonical[seen[0]], "names": names})
    return record


def _explained(
    name: str, other_side: Mapping[str, int], group_of: Mapping[str, int], real: set[str]
) -> bool:
    """Whether a name that vanished (or appeared) is explained: a declared real source
    change, or a name of its alias group holding rows on the other side of the step."""
    if name in real:
        return True
    group = group_of.get(name)
    return group is not None and any(
        group_of.get(other) == group and rows for other, rows in other_side.items() if other != name
    )


def continuity_report(
    rows_by_snapshot: Sequence[Mapping[str, int]],
    releases: Sequence[int],
    groups: Sequence[Sequence[str]] = ALIAS_GROUPS,
    real_changes: Mapping[str, str] = REAL_SOURCE_CHANGES,
) -> list[dict[str, Any]]:
    """Every consecutive pair where a raw assigner vanished or appeared, with its rows.

    A name is explained when it is a declared real source change (a key of
    ``real_changes``, which maps a name to the reason it vanished or appeared; the reason
    explains nothing), or when another name of its alias group holds rows on the other side
    of the step.
    ``undeclared`` lists, for a pair where an unexplained name vanished while another
    appeared, those names; a store whose report lists any is refused. A name that only
    vanishes, or only appears, is a source that stopped or started, not a rename, and is
    listed without refusing.
    """
    group_of = _group_of(groups)
    real = set(real_changes)
    report = []
    for ordinal in range(1, len(rows_by_snapshot)):
        before, after = rows_by_snapshot[ordinal - 1], rows_by_snapshot[ordinal]
        vanished = {n: int(c) for n, c in sorted(before.items()) if c and not after.get(n)}
        appeared = {n: int(c) for n, c in sorted(after.items()) if c and not before.get(n)}
        if not (vanished or appeared):
            continue
        open_vanished = [n for n in vanished if not _explained(n, after, group_of, real)]
        open_appeared = [n for n in appeared if not _explained(n, before, group_of, real)]
        undeclared = (
            sorted([*open_vanished, *open_appeared]) if open_vanished and open_appeared else []
        )
        report.append(
            {
                "from": releases[ordinal - 1],
                "to": releases[ordinal],
                "vanished": vanished,
                "appeared": appeared,
                "undeclared": undeclared,
            }
        )
    return report


def undeclared_changes(report: Sequence[Mapping[str, Any]]) -> list[str]:
    """Each undeclared name of a continuity report, as ``<from>-><to> <name>``."""
    return [
        f"{entry['from']}->{entry['to']} {name}" for entry in report for name in entry["undeclared"]
    ]


__all__ = [
    "ALIAS_GROUPS",
    "REAL_SOURCE_CHANGES",
    "AliasTable",
    "alias_record",
    "alias_table",
    "continuity_report",
    "first_seen_of",
    "undeclared_changes",
]
