"""Invariant 16: no future admission.

A protein first admitted after t1 has no event at the step; one admitted at t1 is never
at risk at t0; a step's population is read at t0 alone.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import N7, P1, R6, scenario_store


def test_future_admission_never_selects_at_t0(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    assert read.transition(store, 160, 172, [R6], axis).events == []
    for pair in ((160, 172), (172, 183), (183, 194)):
        events = read.transition(store, *pair, [P1, R6, N7], axis).events
        members = {m["accession"]: m["flags"] for m in read.members(store, pair[0], [P1, R6, N7])}
        for event in events:
            flags = members[event["accession"]] or {}
            assert event["at_risk"] == any(flags.get(f) for f in ("superset", "truth", "curated"))
    assert all(not e["at_risk"] for e in read.transition(store, 172, 183, [N7], axis).events)
