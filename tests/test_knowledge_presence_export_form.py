"""The store's parts of an export of the form ``presence`` (section 9.2).

On the scenario's store at mark 194 (lattice points 160, 172 and 183): the cut's lattice is
read from the store and refused at a cut with none; the past is the real state at the
farthest lattice point, not intersected with the cut's, ``held_at_cut`` marking what the
cut's state also holds; the history spans the lattice and the cut; the transitions' panel is
chosen at each pair's earlier end by a salted hash alone, and every event is known at its
later snapshot, none after the cut.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from protea.core.knowledge_presence import export_form, read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import A0, N7, O3, P1, P4, P5, Q2, R6, scenario_store

EVERYONE = (P1, Q2, A0, O3, P4, P5, R6, N7)


@pytest.fixture()
def scenario(tmp_path: Path) -> tuple[read.Store, object]:
    folder, _manifest = scenario_store(tmp_path)
    return read.open_store(folder), read_end_ontology(tmp_path / "obo" / "194.obo")


def test_the_cut_lattice_is_the_stores_and_refused_where_there_is_none(scenario) -> None:
    store, _axis = scenario
    lattice = export_form.cut_lattice(store, 194)
    assert [p.release for p in lattice.points] == [160, 172, 183]
    assert [p.days_back for p in lattice.points] == [1106, 720, 370]
    with pytest.raises(export_form.PresenceFormRefused):
        export_form.cut_lattice(store, 172)


def test_the_past_is_real_and_not_intersected(scenario) -> None:
    store, axis = scenario
    # P11111 held a binding-only function at 160 (IPI GO:0005515) that 172 retracted; the
    # cut's like-for-like state holds GO:0006412 only.
    held = {P1: frozenset({"GO:0006412", "GO:0009987", "GO:0008150"})}
    table = export_form.earlier_states(store, 160, [P1, O3], axis, held)
    rows = {(r["accession"], r["go_id"]): r["held_at_cut"] for r in table.to_pylist()}
    assert rows[(P1, "GO:0005515")] is False
    assert rows[(P1, "GO:0006412")] is True
    # O33333 left Swiss-Prot later: its past is kept, none of it held at the cut.
    assert rows[(O3, "GO:0003824")] is False


def test_the_history_spans_the_lattice_and_the_cut(scenario) -> None:
    store, axis = scenario
    table, points = export_form.history(store, 194, EVERYONE, axis)
    assert points == [160, 172, 183, 194]
    assert all(len(r["present"]) == len(r["observed"]) == 4 for r in table.to_pylist())
    alt = [r for r in table.to_pylist() if r["accession"] == P1 and r["code"] == "IDA"]
    assert any(r["go_id"] == "GO:0006412" and r["present"][-1] for r in alt)


def test_the_panel_is_a_salted_hash_of_the_accession_alone() -> None:
    assert all(export_form.in_panel(a, 1.0) for a in EVERYONE)
    picked = [a for a in EVERYONE if export_form.in_panel(a, 0.5)]
    # The same accession is in or out of a panel whatever else is read: no state, no label.
    assert picked == [a for a in reversed(EVERYONE) if export_form.in_panel(a, 0.5)][::-1]
    assert set(picked) <= {a for a in EVERYONE if export_form.in_panel(a, 0.75)}
    for share in (0.0, 1.5):
        with pytest.raises(ValueError):
            export_form.in_panel(P1, share)


def test_the_transitions_are_read_at_risk_at_the_earlier_end(scenario) -> None:
    store, axis = scenario
    lattice = export_form.cut_lattice(store, 194)
    table, record = export_form.transitions(store, lattice, 194, axis, 1.0)
    assert set(record) == {"160->172", "160->183", "160->194", "172->183", "172->194", "183->194"}
    assert {k: v["panel_at_risk"] for k, v in record.items()}["183->194"] == 4
    rows = table.to_pylist()
    assert rows and all(r["known_at"] == r["later"] and r["later"] <= 194 for r in rows)
    at_risk = {
        pair: set(export_form.members_at(store, int(pair.split("->")[0]))) for pair in record
    }
    assert all(r["accession"] in at_risk[f"{r['earlier']}->{r['later']}"] for r in rows)
    # Every evidence group is a target block: events of groups beside the truth are read.
    assert {"truth", "signature_electronic"} <= {r["group"] for r in rows}


def test_a_smaller_panel_is_a_subset_chosen_at_the_earlier_end(scenario) -> None:
    store, axis = scenario
    lattice = export_form.cut_lattice(store, 194)
    whole, _ = export_form.transitions(store, lattice, 194, axis, 1.0)
    part, record = export_form.transitions(store, lattice, 194, axis, 0.5)
    chosen = {a for a in EVERYONE if export_form.in_panel(a, 0.5)}
    assert set(part.column("accession").to_pylist()) <= chosen
    assert part.num_rows <= whole.num_rows
    assert all(v["panel_at_risk"] <= 6 for v in record.values())
