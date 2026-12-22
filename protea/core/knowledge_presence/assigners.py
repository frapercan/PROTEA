"""The assigner alias table and the continuity report (decision 22, invariant 12).

An assigner that renames itself between two releases would turn every row it holds into
a loss and a gain. The store therefore keys rows by the assigner AFTER a declared alias
table, :data:`ALIAS_GROUPS`, each group a set of names one source has gone by, found by
the continuity report and measured on the photos:

- ``ASPGD`` holds 8,266 rows at 160 and none after; ``AspGD`` holds 8,434, 8,354, 7,946
  and 6,335 from 177 on;
- ``WormBase`` holds 23,410 and 23,535 rows at 160 and 177; ``WB`` holds 23,093, 22,732
  and 22,569 from 194 on.

The continuity report of the lattice store 211 refused nine changes. The author read them
on the annotations the refused store holds (accession, GO id, evidence code and negation),
an annotation continuing when the same one is present under the other name on the other
side of the step (2026-12-15). These counts are store keys; the manifest counts photo rows,
a few more:

- ``GeneDB_Pfalciparum``, ``GeneDB_Lmajor`` and ``GeneDB_Tbrucei`` hold 5,169, 541 and
  3,082 annotations at 136 and none after; 96.2, 92.4 and 98.4 % of them continue under
  ``GeneDB``, first seen at 142 with 13,288;
- ``RefGenome`` holds 30,336 annotations at 136 and none after; 64.7 % of them continue
  under ``GO_Central``, which holds 15 at 136 and 120,770 at 142;
- ``EnsemblPlants/Gramene`` holds 5,304 annotations at 148 and none after, 11.2 % of them
  continuing under ``EnsemblPlants``; ``EnsemblPlants``, first seen at 154, holds 1,068
  there, 55.8 % of them annotations ``EnsemblPlants/Gramene`` held at 148;
- ``HGNC-UCL``, first seen at 192, holds 4,792 annotations there, 99.0 % of them held by
  ``HGNC`` at 183, when ``HGNC`` falls from 5,055 annotations to 245;
- ``EnsemblProtists`` holds 8 annotations at 183, none at 192 and 6 at 200, all truth-only
  photos (5,595 at the full photo 194): absent from one truth-only photo, no rename, it is
  declared in :data:`REAL_SOURCE_CHANGES`.

The series store of 86 snapshots refused five more names at one step, 121 to 122, which the
lattice never saw because it starts at 125. A key carries no assigner, so a key held by a
vanishing name can be present at the later snapshot because another assigner already held it
at the earlier one: the reading therefore takes the keys each vanishing name held that NO
other of the five held at 121 (2026-12-19, off the refused store's own keys).

- ``ENSEMBL`` holds 261,592 keys at 121 and none after; ``Ensembl`` holds 271,783 at 122 and
  none before. Of the 236,846 keys ``ENSEMBL`` alone held, 232,895 continue under ``Ensembl``
  (98.3 %), and 94.6 % of ``Ensembl``'s keys at 122 were ``ENSEMBL``'s at 121: a rename;
- ``UniProtKB`` holds 3,647,953 keys at 121 and none after; ``UniProt`` holds 3,726,210 at
  122. Of the 3,537,902 keys ``UniProtKB`` alone held, 3,536,272 continue under ``UniProt``
  (100.0 %): a rename;
- ``UniPathway`` holds 114,358 keys at 121 and none after, with no arrival of its size. Of
  the 59,641 keys it alone held, every one but 23 is present under ``UniProt`` at 122
  (100.0 %), so it was absorbed and did not stop. It is no rename of ``UniProt``, because it
  held its own keys beside ``UniProtKB`` at 121, 47.7 % of them keys ``UniProtKB`` held too.
  It needs no declaration: once the two renames are grouped, nothing appears at that step for
  it to be a rename of, so the report lists it as a name that only vanished and refuses
  nothing. The reading is written down here because the report says that a source stopped,
  and this one did not: its annotations went on under another name.

**Direction.** The canonical name of a group is its EARLIEST-SEEN name in the store's
snapshot order, and each name's first snapshot is recorded (decision 22). A view at a
snapshot therefore never shows a name first seen after it, and a store built with an
earlier mark picks the same canonical name. Two names of one group first seen at the same
snapshot are ordered as the group declares them. On the lattice that starts at 125 the
groups above are keyed ``GeneDB_Pfalciparum``, ``RefGenome``, ``EnsemblPlants/Gramene``
and ``HGNC``: the canonical name is only a key; the manifest's alias record lists every raw
name with its first snapshot and rows. A series store that starts at 118 keys the two groups
of the step 121 to 122 ``ENSEMBL`` and ``UniProtKB``, and the lattice store, which starts at
125 and never sees either name, keys them ``Ensembl`` and ``UniProt``.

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
    ("GeneDB_Pfalciparum", "GeneDB_Lmajor", "GeneDB_Tbrucei", "GeneDB"),
    ("RefGenome", "GO_Central"),
    ("EnsemblPlants/Gramene", "EnsemblPlants"),
    ("HGNC", "HGNC-UCL"),
    ("ENSEMBL", "Ensembl"),
    ("UniProtKB", "UniProt"),
)

#: Assigners declared as real source changes, name -> reason: a name that vanishes or
#: appears between two consecutive snapshots and is no rename of another. Only the names
#: (the keys) explain a change.
REAL_SOURCE_CHANGES: Final[dict[str, str]] = {
    "EnsemblProtists": (
        "8 annotations at 183, none at 192 and 6 at 200, all truth-only photos (5,595 at the "
        "full photo 194): absent from one truth-only photo, no rename (the author, 2026-12-15)"
    ),
}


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
