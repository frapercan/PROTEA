"""The events of the scenario's steps, each origin, cause, kind and depth pinned.

The scenario (``tests/helpers/presence_photos.py``) holds every event the store reads;
this test reads them per atomic step and over the long pair 160 -> 194, beside the
blocks of (assigner, code) keys at t0 and gone at t1.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.events import EVENT_FIELDS
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import A0, N7, O3, P1, P4, P5, Q2, R6, scenario_store

ACCESSIONS = [P1, Q2, A0, O3, P4, P5, R6, N7]
COMPONENT = ("GO:0005575", "GO:0005622")


def _steps(tmp_path: Path) -> dict[tuple[int, int], read.Transition]:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    return {(s.earlier, s.later): s for s in read.atomic_steps(store, ACCESSIONS, axis)}


def _seen(result: read.Transition, event: str) -> set[tuple[object, ...]]:
    return {
        (e["accession"], e["term"], e["origin"] or e["cause"], e["kind"], e["history_depth"])
        for e in result.events
        if e["event"] == event
    }


def test_every_event_carries_every_field(tmp_path: Path) -> None:
    for result in _steps(tmp_path).values():
        assert all(tuple(event) == EVENT_FIELDS for event in result.events)


def test_the_gains_of_each_step(tmp_path: Path) -> None:
    steps = _steps(tmp_path)
    assert _seen(steps[(160, 172)], "gain") == set()
    assert _seen(steps[(172, 183)], "gain") == {
        (P1, COMPONENT[0], "merged_in", "first_appearance", 2),
        (P1, COMPONENT[1], "merged_in", "first_appearance", 2),
        (P1, "GO:0006414", "new_assertion", "first_appearance", 2),
    }
    assert _seen(steps[(183, 194)], "gain") == {
        (Q2, COMPONENT[0], "negation_lifted", "reassertion", 3),
        (Q2, COMPONENT[1], "negation_lifted", "reassertion", 3),
        (Q2, "GO:0005634", "negation_lifted", "reassertion", 3),
        (R6, "GO:0003824", "new_assertion", "first_appearance", 3),
        (R6, "GO:0016787", "new_assertion", "first_appearance", 3),
    }
    (new,) = [e for e in steps[(172, 183)].events if e["origin"] == "new_assertion"]
    assert (new["action_group"], new["action_code"], new["action_assigner"]) == (
        "truth",
        "IMP",
        "UniProt",
    )
    assert new["known_at"] == 183


def test_the_losses_of_each_step(tmp_path: Path) -> None:
    steps = _steps(tmp_path)
    first = {(a, t, c) for a, t, c, _, _ in _seen(steps[(160, 172)], "loss")}
    assert {c for a, _, c in first if a == A0} == {"retraction"}
    assert {c for a, _, c in first if a == P1} == {"retraction"}
    assert {c for a, _, c in first if a == P5} == {"sequence_changed"}
    left = [e for e in steps[(160, 172)].events if e["accession"] == A0 and e["event"] == "loss"]
    assert left and all(e["left_membership"] for e in left)
    second = {(a, c) for a, _, c, _, _ in _seen(steps[(172, 183)], "loss")}
    assert second == {(O3, "protein_left"), (P4, "protein_merged"), (Q2, "negation")}
    merged = {e["term"] for e in steps[(172, 183)].events if e["cause"] == "protein_merged"}
    inherited = {e["term"] for e in steps[(172, 183)].events if e["origin"] == "merged_in"}
    assert merged == inherited == set(COMPONENT)


def test_tiers_flicker_and_blocks(tmp_path: Path) -> None:
    steps = _steps(tmp_path)
    upgrades = {
        (e["accession"], e["term"], e["tier_from"], e["tier_to"])
        for e in steps[(172, 183)].events
        if e["event"] == "evidence_upgrade"
    }
    assert upgrades == {(P1, COMPONENT[0], 3, 0), (P1, COMPONENT[1], 3, 0)}
    downgrades = [e for e in steps[(160, 172)].events if e["event"] == "evidence_downgrade"]
    assert [(e["accession"], e["term"], e["tier_to"]) for e in downgrades] == [
        (P1, "GO:0003674", 3)
    ]
    first = steps[(160, 172)]
    assert first.blocks_at_t0[("UniProt", "ISS")] == first.blocks_gone[("UniProt", "ISS")] == 1
    assert first.blocks_gone[("IntAct", "IPI")] == 1 and first.blocks_at_t0[("IntAct", "IPI")] == 2
    assert first.blocks_gone[("Ensembl", "IEA")] == 0
    assert all(e["swissprot_same_sequence"] for e in first.events if e["accession"] == P1)
    assert not any(e["swissprot_same_sequence"] for e in first.events if e["accession"] == P5)


def test_a_term_absent_between_two_ends_flickers(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    events = read.transition(store, 160, 194, ACCESSIONS, axis).events
    flickers = {(e["accession"], e["term"]) for e in events if e["event"] == "flicker"}
    assert flickers == {(Q2, COMPONENT[0]), (Q2, COMPONENT[1]), (Q2, "GO:0005634")}
    blocks = read.counts(store, ACCESSIONS, axis)["blocks"]
    assert {(b["earlier"], b["later"]) for b in blocks} == {(160, 172), (172, 183), (183, 194)}
