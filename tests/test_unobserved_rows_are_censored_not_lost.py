"""Invariant 8: unobserved is censored.

An IBA, IBD, IEA or ND key of an accession that is not a member at a snapshot is never a
gain or a loss there: a neighbour-only accession across a truth-only photo, and an
accession that left the members, give censored pairs and no electronic loss.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.observation import MEMBER_OBSERVED_CODES, code_observed
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import A0, N7, scenario_store


def test_unobserved_rows_are_censored_not_lost(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    for earlier, later in ((160, 172), (172, 183)):
        events = read.transition(store, earlier, later, [A0, N7], axis).events
        electronic = [e for e in events if e["group"] == "orthology_electronic"]
        assert electronic and {e["event"] for e in electronic} == {"censored"}
        assert all(e["cause"] is None and e["origin"] is None for e in electronic)
    assert MEMBER_OBSERVED_CODES == frozenset({"IBA", "IBD", "IEA", "ND"})
    assert not any(code_observed(code, member=False) for code in MEMBER_OBSERVED_CODES)
    assert all(code_observed(code, member=True) for code in MEMBER_OBSERVED_CODES)
