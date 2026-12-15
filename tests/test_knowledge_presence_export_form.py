"""The store's parts of an export of the form ``presence`` (section 9.2).

On the scenario's store at mark 194 (lattice points 160, 172 and 183): the cut's lattice is
read from the store and refused at a cut with none; the past is the real state at the
farthest lattice point, not intersected with the cut's, ``held_at_cut`` marking what the
cut's state also holds; the history spans the lattice and the cut; the transitions' panel is
chosen at each pair's earlier end by a salted hash alone, and every event is known at its
later snapshot, none after the cut, with the protein's sequence at t0 or the flag that the
store knows none. The states by group name a ``NOT`` row's term as denied, with its code, and
an id the cut cannot name as unnamed. The export's half of invariant 3 (no date read: the
parts are byte-identical whatever the photos' dates) and of invariant 7 (the parts of a
store read at a cut before its mark equal those of the store built at that cut) hold on the
parts' files.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import export_form, read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import (
    A0,
    N7,
    O3,
    P1,
    P4,
    P5,
    Q2,
    R6,
    build_from,
    scenario_specs,
    scenario_store,
    write_snapshot_list,
)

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


def _read(path: Path) -> pa.Table:
    return pq.read_table(path)


def test_the_history_spans_the_lattice_and_the_cut(scenario, tmp_path: Path) -> None:
    store, axis = scenario
    found = export_form.history(store, 194, EVERYONE, axis, tmp_path / "history.parquet")
    table = _read(tmp_path / "history.parquet")
    assert found["points"] == [160, 172, 183, 194] and found["rows"] == table.num_rows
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


def test_the_transitions_are_read_at_risk_at_the_earlier_end(scenario, tmp_path: Path) -> None:
    store, axis = scenario
    lattice = export_form.cut_lattice(store, 194)
    path = tmp_path / "transitions.parquet"
    found = export_form.transitions(store, lattice, 194, axis, 1.0, path)
    record, table = found["pairs"], _read(path)
    assert set(record) == {"160->172", "160->183", "160->194", "172->183", "172->194", "183->194"}
    assert {k: v["panel_at_risk"] for k, v in record.items()}["183->194"] == 4
    assert sum(v["events"] for v in record.values()) == found["rows"] == table.num_rows
    rows = table.to_pylist()
    assert rows and all(r["known_at"] == r["later"] and r["later"] <= 194 for r in rows)
    at_risk = {
        pair: set(export_form.members_at(store, int(pair.split("->")[0]))) for pair in record
    }
    assert all(r["accession"] in at_risk[f"{r['earlier']}->{r['later']}"] for r in rows)
    # Every evidence group is a target block: events of groups beside the truth are read.
    assert {"truth", "signature_electronic"} <= {r["group"] for r in rows}


def test_a_smaller_panel_is_a_subset_chosen_at_the_earlier_end(scenario, tmp_path: Path) -> None:
    store, axis = scenario
    lattice = export_form.cut_lattice(store, 194)
    export_form.transitions(store, lattice, 194, axis, 1.0, tmp_path / "whole.parquet")
    found = export_form.transitions(store, lattice, 194, axis, 0.5, tmp_path / "part.parquet")
    whole, part = _read(tmp_path / "whole.parquet"), _read(tmp_path / "part.parquet")
    chosen = {a for a in EVERYONE if export_form.in_panel(a, 0.5)}
    assert set(part.column("accession").to_pylist()) <= chosen
    assert part.num_rows <= whole.num_rows
    assert all(v["panel_at_risk"] <= 6 for v in found["pairs"].values())


def test_each_event_carries_the_sequence_at_t0_or_the_flag_the_store_knows_none(
    scenario, tmp_path: Path
) -> None:
    store, axis = scenario
    lattice = export_form.cut_lattice(store, 194)
    path = tmp_path / "transitions.parquet"
    export_form.transitions(store, lattice, 194, axis, 1.0, path)
    rows = _read(path).to_pylist()
    at_160 = {r["accession"]: r for r in rows if r["earlier"] == 160}
    # P11111 is in Swiss-Prot at 160 with its sequence; A0A000 is not, and the store holds none.
    assert at_160[P1]["sequence_md5_t0"] == "a" * 32
    assert at_160[P1]["sequence_unknown_t0"] is False
    assert at_160[A0]["sequence_md5_t0"] is None
    assert at_160[A0]["sequence_unknown_t0"] is True
    assert all(r["sequence_unknown_t0"] == (r["sequence_md5_t0"] is None) for r in rows)


def test_a_not_row_is_denied_with_its_code_and_an_unnamed_id_is_kept(
    scenario, tmp_path: Path
) -> None:
    store, axis = scenario
    path = tmp_path / "states_by_group.parquet"
    # At 183 a NOT row of Q22222 denies GO:0005634, its positive row beside it.
    export_form.states_by_group(store, 183, [Q2], axis, path)
    rows = _read(path).to_pylist()
    denied = [r for r in rows if r["kind"] == "denied"]
    assert [(r["group"], r["go_id"]) for r in denied] == [("truth", "GO:0005634")]
    assert denied[0]["not_codes"] == ["IDA"] and denied[0]["codes"] == ["IDA"]
    # An id the cut's ontology cannot name is kept as unnamed, with no aspect.
    specs = scenario_specs()
    specs[3] = replace(
        specs[3], rows=[*specs[3].rows, (Q2, "GO:9999999", "", "IDA", "PMID:20", "", "AspGD")]
    )
    other = tmp_path / "unnamed"
    other.mkdir()
    folder, _manifest = build_from(other, write_snapshot_list(other, 194, specs))
    named = tmp_path / "named.parquet"
    export_form.states_by_group(read.open_store(folder), 194, [Q2], axis, named)
    unnamed = [r for r in _read(named).to_pylist() if r["kind"] == "unnamed"]
    assert [(r["go_id"], r["aspect"], r["codes"]) for r in unnamed] == [
        ("GO:9999999", None, ["IDA"])
    ]


def _parts(store: read.Store, axis: Any, cut: int, out: Path) -> dict[str, bytes]:
    """Every store part of an export at ``cut``, as the bytes of its file."""
    out.mkdir()
    lattice = export_form.cut_lattice(store, cut)
    export_form.states_by_group(store, cut, EVERYONE, axis, out / "states_by_group.parquet")
    export_form.history(store, cut, EVERYONE, axis, out / "history.parquet")
    export_form.transitions(store, lattice, cut, axis, 1.0, out / "transitions.parquet")
    held = {a: frozenset() for a in EVERYONE}
    earlier = export_form.earlier_states(store, lattice.points[0].release, EVERYONE, axis, held)
    pq.write_table(earlier, out / "earlier_states.parquet", compression="zstd")
    return {path.name: path.read_bytes() for path in sorted(out.iterdir())}


def _with_dates(when: str) -> list[Any]:
    specs = scenario_specs()
    for spec in specs:
        spec.rows = [(*row[:7], when) for row in spec.rows]
    return specs


def test_the_parts_read_no_date(tmp_path: Path) -> None:
    found = []
    for name, when in (("early", "20010101"), ("late", "20991231")):
        root = tmp_path / name
        root.mkdir()
        folder, _manifest = build_from(root, write_snapshot_list(root, 194, _with_dates(when)))
        axis = read_end_ontology(root / "obo" / "194.obo")
        found.append(_parts(read.open_store(folder), axis, 194, root / "parts"))
    assert found[0] == found[1]
    assert set(found[0]) == {
        "earlier_states.parquet",
        "history.parquet",
        "states_by_group.parquet",
        "transitions.parquet",
    }


def test_the_parts_of_a_store_read_before_its_mark_equal_a_build_at_that_cut(
    tmp_path: Path,
) -> None:
    specs = scenario_specs()
    later = replace(specs[3], release=205, goa_date=date(2021, 11, 9), go_release=None)
    later.rows = [*later.rows, (R6, "GO:0003824", "", "IDA", "PMID:21", "", "UniProt")]
    found = []
    for name, mark, listed in (("view", 205, [*specs, later]), ("build", 194, specs)):
        root = tmp_path / name
        root.mkdir()
        folder, _manifest = build_from(root, write_snapshot_list(root, mark, listed))
        axis = read_end_ontology(root / "obo" / "194.obo")
        found.append(_parts(read.open_store(folder), axis, 194, root / "parts"))
    assert found[0] == found[1]
