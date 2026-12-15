"""Invariant 17: equal lookback at the opening cuts.

Each opening cut's three declared lattice snapshots are found among the declared releases
and lie inside the declared bands; the bands hold every opening cut.
"""

from __future__ import annotations

from datetime import date

from protea.core.knowledge_presence.lattice import (
    LOOKBACK_DAYS,
    OPENING_CUT_LATTICES,
    declared_bands,
    declared_lattice_disagreements,
    lattice_of,
)


def _declared_releases() -> dict[int, date]:
    releases: dict[int, date] = {}
    for cut, (cut_date, points) in OPENING_CUT_LATTICES.items():
        releases[cut] = cut_date
        releases.update(points)
    return releases


def test_every_opening_cut_has_the_same_lookback() -> None:
    releases = _declared_releases()
    bands = declared_bands()
    assert len(bands) == len(LOOKBACK_DAYS) == 3
    for cut, (_, points) in OPENING_CUT_LATTICES.items():
        found = lattice_of(cut, releases, bands)
        assert tuple(p.release for p in found.points) == tuple(r for r, _ in points), cut
        assert found.eligible and all(found.in_band)
        for point, (low, high) in zip(found.points, bands, strict=True):
            assert low <= point.days_back <= high
    assert declared_lattice_disagreements(releases) == []
