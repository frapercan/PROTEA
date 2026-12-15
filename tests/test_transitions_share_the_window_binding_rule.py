"""Invariant 18 (the store's half): one binding rule, on target states only.

The cut axis and the window frame apply the platform truth's rule through the same shared
function, to the later state only: a protein first annotated with protein binding alone
gains nothing, and keeps that binding, untouched, as the input of its next step.
"""

from __future__ import annotations

from pathlib import Path

from protea.core import own_graph_frame
from protea.core.knowledge_presence import read, states
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.window import window_events
from tests.helpers.presence_photos import R6, scenario_store


def test_transitions_share_the_window_binding_rule(tmp_path: Path) -> None:
    assert states.BINDING_RULE == own_graph_frame.BINDING_RULE
    assert states.PROTEIN_BINDING == own_graph_frame.PROTEIN_BINDING
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    assert read.transition(store, 172, 183, [R6], axis).events == []
    assert window_events(store, 172, 183, [R6], (axis, axis))["gains"] == []
    held = {r["term"] for r in read.state(store, 183, [R6], axis) if r["kind"] == "closed"}
    assert held == {"GO:0005515", "GO:0005488", "GO:0003674"}
    later = read.transition(store, 183, 194, [R6], axis).events
    assert {e["term"] for e in later if e["event"] == "gain"} == {"GO:0016787", "GO:0003824"}
    assert all(e["binding_only_function_t0"] for e in later)
