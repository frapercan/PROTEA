"""The store's slice readers: secondary accessions per snapshot and accession slices."""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.store import (
    accession_slices,
    secondaries_at,
    secondaries_of,
    secondary_runs,
)
from tests.helpers.presence_photos import N7, O3, P1, P4, Q2, scenario_store


def test_secondaries_are_read_per_snapshot(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    assert secondaries_of(store, [P1, Q2], store.ordinal(172)) == {}
    assert secondaries_of(store, [P1, Q2], store.ordinal(183)) == {P1: [P4]}
    assert secondaries_of(store, [Q2], store.ordinal(194)) == {}
    runs = secondary_runs(store, [P1])
    assert runs == {P1: [(P4, store.ordinal(183), store.ordinal(194))]}
    assert secondaries_at(runs, store.ordinal(194)) == {P1: [P4]}


def test_accession_slices_cover_every_member_in_order(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    every = [a for piece in accession_slices(store, 3) for a in piece]
    assert every == sorted(set(every)) and {P1, O3, N7, P4} <= set(every)
    assert all(len(piece) <= 3 for piece in accession_slices(store, 3))
    at_172 = [a for piece in accession_slices(store, 3, store.ordinal(172)) for a in piece]
    assert N7 in at_172 and P4 in at_172
    at_194 = [a for piece in accession_slices(store, 3, store.ordinal(194)) for a in piece]
    assert N7 not in at_194 and O3 not in at_194
