"""The lookback lattice: three snapshots about one, two and three years before a snapshot.

**The rule (section 5.1).** For a snapshot ``c``, the releases nearest to ``c - 1,096``,
``c - 730`` and ``c - 365`` days among the releases strictly before ``c`` (two releases
equally near: the earlier one). It gives every opening cut the same structure whatever the
release density before it: cut 211 has 13 releases in its three-year lookback, cut 160 has
35, because releases 206 to 210 were never published.

**The bands.** The fitting instance's four opening cuts (160, 177, 194 and 211) show their
own lattice distances, recomputed from the EBI index and declared here
(:data:`OPENING_CUT_LATTICES`). Each point's band is the range those four show: 1,065 to
1,106 days, 709 to 743 days and 311 to 378 days. The bands are declared, not measured per
store, so a store built with an earlier mark reads the same bands as the instance's store
and its view at that mark (invariant 7).

**Eligible training snapshots (invariant 17).** A training snapshot ``t0`` reads lattice
history only when each of its three lattice distances falls inside its band; a store that
starts at 125 leaves the early snapshots without one. The eligible ``t0`` before each
opening cut are what the manifest declares as the training depth per instance; a
snapshot that is not eligible reads masked history, with its flag.

Standard library only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Final

#: The three lookback points, farthest first, as days before the snapshot.
LOOKBACK_DAYS: Final[tuple[int, int, int]] = (1096, 730, 365)

#: Each opening cut of the fitting instance with its GOA date and its three lattice points
#: (release, GOA date), recomputed from the EBI index (section 5.1, checked 2026-12-14).
OPENING_CUT_LATTICES: Final[dict[int, tuple[date, tuple[tuple[int, date], ...]]]] = {
    160: (
        date(2016, 11, 1),
        ((125, date(2013, 11, 12)), (136, date(2014, 10, 28)), (148, date(2015, 11, 10))),
    ),
    177: (
        date(2018, 4, 24),
        ((142, date(2015, 4, 27)), (154, date(2016, 4, 11)), (165, date(2017, 4, 11))),
    ),
    194: (
        date(2019, 11, 12),
        ((160, date(2016, 11, 1)), (172, date(2017, 11, 22)), (183, date(2018, 11, 7))),
    ),
    211: (
        date(2022, 9, 16),
        ((192, date(2019, 10, 17)), (200, date(2020, 10, 7)), (205, date(2021, 11, 9))),
    ),
}


@dataclass(frozen=True)
class LatticePoint:
    """One lookback point of a snapshot: the release found and how many days back it is."""

    release: int
    goa_date: date
    days_back: int


@dataclass(frozen=True)
class Lattice:
    """A snapshot's three lookback points, farthest first, and whether each is in its band."""

    release: int
    points: tuple[LatticePoint, ...]
    in_band: tuple[bool, ...]

    @property
    def eligible(self) -> bool:
        return len(self.points) == len(LOOKBACK_DAYS) and all(self.in_band)


def declared_bands() -> tuple[tuple[int, int], ...]:
    """Each point's band: the range of days back the four opening cuts show."""
    distances = [
        [(cut_date - point_date).days for _release, point_date in points]
        for cut_date, points in OPENING_CUT_LATTICES.values()
    ]
    return tuple((min(column), max(column)) for column in zip(*distances, strict=True))


def _nearest(earlier: Sequence[tuple[date, int]], at: date, days: int) -> LatticePoint:
    """The release nearest to ``days`` before ``at``; of two equally near, the earlier."""
    when, found = min(earlier, key=lambda item: (abs((at - item[0]).days - days), item[0]))
    return LatticePoint(release=found, goa_date=when, days_back=(at - when).days)


def lattice_of(
    release: int,
    releases: Mapping[int, date],
    bands: Sequence[tuple[int, int]] | None = None,
) -> Lattice:
    """The lattice of ``release`` among ``releases`` (release -> GOA date) strictly before it.

    A snapshot with no earlier release has no point; a point repeats when one release is
    the nearest to two targets (the early series collapses onto its first release).
    """
    bands = declared_bands() if bands is None else bands
    at = releases[release]
    earlier = sorted((d, r) for r, d in releases.items() if d < at)
    points = [_nearest(earlier, at, days) for days in LOOKBACK_DAYS] if earlier else []
    in_band = tuple(
        low <= point.days_back <= high for point, (low, high) in zip(points, bands, strict=False)
    )
    return Lattice(release=release, points=tuple(points), in_band=in_band)


def eligible_training_snapshots(
    cut: int, releases: Mapping[int, date], bands: Sequence[tuple[int, int]] | None = None
) -> list[int]:
    """Every release strictly before the opening cut ``cut`` whose lattice is in its bands."""
    return [
        release
        for release in sorted(releases)
        if releases[release] < releases[cut] and lattice_of(release, releases, bands).eligible
    ]


def declared_lattice_disagreements(releases: Mapping[int, date]) -> list[str]:
    """Where a store's snapshots disagree with the declared opening-cut lattices.

    A declared release present in the store must have the declared GOA date, and an
    opening cut whose three points are all in the store must find exactly those points.
    """
    found = []
    for cut, (cut_date, points) in OPENING_CUT_LATTICES.items():
        for release, when in ((cut, cut_date), *points):
            if release in releases and releases[release] != when:
                found.append(f"release {release} is dated {releases[release]}, declared {when}")
        if cut in releases and all(release in releases for release, _ in points):
            got = tuple(p.release for p in lattice_of(cut, releases).points)
            if got != tuple(release for release, _ in points):
                found.append(f"cut {cut} finds {got}, declared {[r for r, _ in points]}")
    return sorted(set(found))


def lattice_record(releases: Mapping[int, date]) -> dict[str, object]:
    """What the manifest declares: the bands, and per opening cut in the store its lattice
    and its eligible training snapshots."""
    bands = declared_bands()
    instances = {}
    for cut in sorted(OPENING_CUT_LATTICES):
        if cut not in releases:
            continue
        lattice = lattice_of(cut, releases, bands)
        instances[str(cut)] = {
            "lattice": [[p.release, p.days_back] for p in lattice.points],
            "in_band": list(lattice.in_band),
            "eligible_training_snapshots": eligible_training_snapshots(cut, releases, bands),
        }
    return {
        "lookback_days": list(LOOKBACK_DAYS),
        "bands": [list(band) for band in bands],
        "instances": instances,
        "disagreements": declared_lattice_disagreements(releases),
    }


__all__ = [
    "LOOKBACK_DAYS",
    "OPENING_CUT_LATTICES",
    "Lattice",
    "LatticePoint",
    "declared_bands",
    "declared_lattice_disagreements",
    "eligible_training_snapshots",
    "lattice_of",
    "lattice_record",
]
