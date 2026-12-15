"""Invariant 14: the visible state is the photo's.

The state at a snapshot is what its photo holds, rows removed later included;
``held_at_cut`` is a flag, never a filter.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import P1, scenario_store


def test_state_includes_later_removed_rows(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    rows = read.state(store, 160, [P1], axis, cut=194)
    truth = {
        r["term"]: r["held_at_cut"] for r in rows if r["group"] == "truth" and r["kind"] == "closed"
    }
    assert truth["GO:0005515"] is False
    assert truth["GO:0006412"] is True
    unflagged = read.state(store, 160, [P1], axis)
    assert [{k: v for k, v in r.items() if k != "held_at_cut"} for r in rows] == unflagged
