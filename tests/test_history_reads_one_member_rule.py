"""Invariant 25: one member rule in history.

History reads the truth-only member rule at every point: a neighbour of a full photo is no
member there, so its electronic keys are unobserved, never present, whatever the photo's
own rule would say.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.observation import PHOTO
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import N7, scenario_store


def test_history_reads_one_member_rule(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    assert read.history(store, 194, [N7], axis)["rows"] == []
    (row,) = read.history(store, 194, [N7], axis, member_rule=PHOTO)["rows"]
    assert row["present"] == [False, True, False, False]
    assert row["observed"] == [False, True, False, False]
