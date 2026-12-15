"""Invariant 17: a non-eligible t0 reads masked history.

A snapshot whose lattice falls outside the declared bands reads no history rows and says
so; an eligible one reads its three lattice points and itself.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.lattice import eligible_training_snapshots
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import P1, SCENARIO_DATES, scenario_store


def test_only_eligible_training_snapshots_read_history(tmp_path: Path) -> None:
    assert eligible_training_snapshots(194, SCENARIO_DATES) == []
    folder, manifest = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    eligible = read.history(store, 194, [P1], axis)
    assert eligible["eligible"] and eligible["points"] == [160, 172, 183, 194] and eligible["rows"]
    masked = read.history(store, 183, [P1], axis)
    assert masked["eligible"] is False and masked["rows"] == []
    instance = manifest["lattice"]["instances"]["194"]
    assert instance["in_band"] == [True, True, True]
    assert instance["eligible_training_snapshots"] == []
