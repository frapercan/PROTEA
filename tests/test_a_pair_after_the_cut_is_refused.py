"""Invariant 19 (the reader's half): a pair after the instance's cut is refused.

A transition, a window, a lattice or a history asked past the cut raises an error instead
of reading less; a snapshot after the store's mark is refused by every reader.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.window import window_events
from tests.helpers.presence_photos import P1, scenario_store


def test_a_pair_after_the_cut_is_refused(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    with pytest.raises(ValueError, match="after the instance's cut"):
        read.transition(store, 172, 194, [P1], axis, cut=183)
    with pytest.raises(ValueError, match="after the instance's cut"):
        window_events(store, 172, 194, [P1], (axis, axis), cut=183)
    with pytest.raises(ValueError):
        read.lattice(store, 194, cut=183)
    with pytest.raises(ValueError):
        read.state(store, 211, [P1], axis)
    with pytest.raises(ValueError):
        read.transition(store, 183, 172, [P1], axis)
    assert read.transition(store, 172, 183, [P1], axis, cut=183).events
