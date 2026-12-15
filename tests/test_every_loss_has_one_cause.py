"""Invariant 13: one cause per loss.

Every loss carries exactly one cause of the declared five, the causes of the scenario's
steps are the expected ones, and censored pairs are reported apart, with no cause.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.events import LOSS_CAUSES
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import A0, N7, O3, P1, P4, P5, Q2, R6, scenario_store

ACCESSIONS = [P1, Q2, A0, O3, P4, P5, R6, N7]
EXPECTED = {
    (160, 172): {(P1, "retraction"), (A0, "retraction"), (P5, "sequence_changed")},
    (172, 183): {(O3, "protein_left"), (P4, "protein_merged"), (Q2, "negation")},
    (183, 194): set(),
}


def test_every_loss_has_one_cause(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    for pair, expected in EXPECTED.items():
        events = read.transition(store, *pair, ACCESSIONS, axis).events
        losses = [e for e in events if e["event"] == "loss"]
        assert all(e["cause"] in LOSS_CAUSES and e["origin"] is None for e in losses)
        keys = [(e["accession"], e["group"], e["term"]) for e in losses]
        assert len(keys) == len(set(keys))
        assert {(e["accession"], e["cause"]) for e in losses} == expected
        censored = [e for e in events if e["event"] == "censored"]
        assert all(e["cause"] is None for e in censored)
        assert not {(e["accession"], e["group"], e["term"]) for e in censored} & set(keys)
