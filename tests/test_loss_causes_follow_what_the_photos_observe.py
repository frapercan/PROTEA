"""Invariant 27: a loss outside Swiss-Prot is never ``protein_left``.

A TrEMBL accession whose last curated row is retracted while its electronic rows remain
in the GAF leaves the photo with all its rows: its loss is a retraction flagged
``left_membership``. A Swiss-Prot entry absent from the paired release at t1, and no
secondary there, is ``protein_left``.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import A0, O3, scenario_store


def test_loss_causes_follow_what_the_photos_observe(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    losses = [
        e for e in read.transition(store, 160, 172, [A0], axis).events if e["event"] == "loss"
    ]
    assert losses and {(e["cause"], e["left_membership"]) for e in losses} == {("retraction", True)}
    left = [e for e in read.transition(store, 172, 183, [O3], axis).events if e["event"] == "loss"]
    assert left and {(e["cause"], e["left_membership"]) for e in left} == {("protein_left", False)}
