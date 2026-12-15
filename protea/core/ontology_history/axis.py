"""The GO axis: the paired GO releases of a mark, in order, and their presence words.

The store's axis is the GO release, not the snapshot (addendum 2.1): the 117 snapshots of
store 211 pair with 106 distinct GO folders, so a fact's presence is 106 bits, two 64-bit
words. A snapshot ``s`` reads release ``go(s)``; a transition ``(s, s')`` reads the GO step
``go(s) -> go(s')``, empty when both share a folder.

The pairing is declared data, read from a release list (``release``, ``goa_date`` and
``go_release`` columns, by name, so a list with more columns reads alike): every row at or
before the mark pairs its snapshot with its GO folder. Ordinals follow the folder dates;
pairing is monotone, so the releases of an earlier mark are a prefix of a later mark's,
with the same ordinals (invariant 34).

Standard library only.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Final

from protea.core.marks import MARK_RELEASE

#: Two 64-bit presence words: at most 128 releases on the axis.
MAX_RELEASES: Final[int] = 128
_WORD: Final[int] = (1 << 64) - 1


class AxisRefused(ValueError):
    """A release list the GO axis cannot be built from."""


@dataclass(frozen=True)
class PairedSnapshot:
    """One snapshot of the list: its GOA release and date."""

    release: int
    goa_date: date


@dataclass(frozen=True)
class GoRelease:
    """One paired GO release: its ordinal on the axis, its folder and its snapshots."""

    ordinal: int
    folder: date
    snapshots: tuple[PairedSnapshot, ...]

    @property
    def earliest_goa_date(self) -> date:
        """The GOA date no file of the release may be dated after (invariant 31)."""
        return min(snapshot.goa_date for snapshot in self.snapshots)


def _rows(lines: Iterable[str]) -> list[dict[str, str]]:
    header: list[str] | None = None
    rows = []
    for raw in lines:
        if raw.startswith("#") or not raw.strip():
            continue
        fields = raw.rstrip("\n").split("\t")
        if header is None:
            if len(set(fields)) != len(fields):
                raise AxisRefused("the release list repeats a column")
            header = fields
            continue
        rows.append({name: fields[i] if i < len(fields) else "" for i, name in enumerate(header)})
    return rows


def paired_releases(rows: Sequence[Mapping[str, str]], mark: int) -> tuple[GoRelease, ...]:
    """The GO releases the snapshots at or before ``mark`` pair with, in folder order."""
    if mark > MARK_RELEASE:
        raise AxisRefused(f"mark {mark} is after the platform's mark {MARK_RELEASE}")
    by_folder: dict[date, list[PairedSnapshot]] = {}
    for row in rows:
        try:
            release, goa_date = int(row["release"]), date.fromisoformat(row["goa_date"])
            folder = date.fromisoformat(row["go_release"])
        except (KeyError, ValueError) as exc:
            raise AxisRefused(f"a release list row is not readable: {dict(row)}") from exc
        if release > mark:
            continue
        if folder > goa_date:
            raise AxisRefused(
                f"snapshot {release} pairs with the GO folder {folder.isoformat()}, after its "
                f"GOA date {goa_date.isoformat()}"
            )
        by_folder.setdefault(folder, []).append(PairedSnapshot(release, goa_date))
    if not by_folder:
        raise AxisRefused(f"the release list holds no snapshot at or before {mark}")
    if len(by_folder) > MAX_RELEASES:
        raise AxisRefused(f"{len(by_folder)} GO releases exceed the {MAX_RELEASES} bits")
    releases = []
    for ordinal, folder in enumerate(sorted(by_folder)):
        snapshots = tuple(sorted(by_folder[folder], key=lambda s: s.release))
        releases.append(GoRelease(ordinal, folder, snapshots))
    _refuse_unordered(releases)
    return tuple(releases)


def _refuse_unordered(releases: Sequence[GoRelease]) -> None:
    """Pairing must be monotone: a later snapshot never reads an earlier GO release."""
    for before, after in zip(releases, releases[1:], strict=False):
        if max(s.release for s in before.snapshots) > min(s.release for s in after.snapshots):
            raise AxisRefused(
                f"GO {before.folder.isoformat()} and {after.folder.isoformat()} pair with "
                "snapshots out of order"
            )


def read_release_list(path: Path, mark: int) -> tuple[GoRelease, ...]:
    """The GO axis of ``mark`` from a release list file."""
    with open(path, encoding="utf-8") as handle:
        return paired_releases(_rows(handle), mark)


def last_ordinal_at(releases: Sequence[GoRelease], mark: int) -> int:
    """The last ordinal a snapshot at or before ``mark`` reads (a view's limit)."""
    found = [r.ordinal for r in releases if any(s.release <= mark for s in r.snapshots)]
    if not found:
        raise AxisRefused(f"no GO release pairs with a snapshot at or before {mark}")
    return max(found)


def words(presence: int) -> tuple[int, int]:
    """A presence integer as its low and high 64-bit words."""
    return presence & _WORD, presence >> 64


def mask(ordinal: int) -> int:
    """The bits ``0..ordinal``."""
    return (1 << (ordinal + 1)) - 1


__all__ = [
    "MAX_RELEASES",
    "AxisRefused",
    "GoRelease",
    "PairedSnapshot",
    "last_ordinal_at",
    "mask",
    "paired_releases",
    "read_release_list",
    "words",
]
