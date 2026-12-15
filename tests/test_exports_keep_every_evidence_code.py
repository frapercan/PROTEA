"""Invariant 2, the export's half: the form ``presence`` keeps every evidence code.

The store keeps every row and every code (its own half is in
``tests/test_knowledge_presence_build.py``); an export of the form ``presence`` must not drop
any on the way out. ``states_by_group.parquet`` names, per protein, evidence group and term,
the codes of every key present at the cut, so the codes it names sum, code by code, to the
keys the store holds present at the cut for those proteins, which is what the build's
manifest records for the snapshot; and every evidence group with a key there has its rows.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.knowledge_presence import export_form, read
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.store import manifest_snapshot
from tests.helpers.presence_photos import A0, N7, O3, P1, P4, P5, Q2, R6, scenario_store

EVERYONE = (P1, Q2, A0, O3, P4, P5, R6, N7)


def test_the_states_by_group_name_every_code_the_cut_holds(tmp_path: Path) -> None:
    folder, _manifest = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    found = export_form.states_by_group(store, 194, EVERYONE, axis, tmp_path / "groups.parquet")
    table, held = pq.read_table(tmp_path / "groups.parquet"), found["keys_by_code"]
    named = Counter(code for row in table.to_pylist() for code in row["codes"] + row["not_codes"])
    assert dict(named) == held
    assert held == dict(manifest_snapshot(store, 194)["keys_by_code"])
    # Electronic codes are kept beside the experimental ones: nothing is filtered by code.
    assert {"IEA", "IDA", "IMP", "IPI"} <= set(held)


def test_every_group_with_a_key_at_the_cut_has_its_rows(tmp_path: Path) -> None:
    folder, _manifest = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    export_form.states_by_group(store, 194, EVERYONE, axis, tmp_path / "groups.parquet")
    rows = pq.read_table(tmp_path / "groups.parquet").to_pylist()
    groups = {row["group"] for row in rows}
    assert {"truth", "signature_electronic"} <= groups
    # P11111's alt id is named under the cut's ontology, the state closed in its aspect.
    closed = {
        (r["group"], r["go_id"]) for r in rows if r["accession"] == P1 and r["kind"] == "closed"
    }
    assert ("truth", "GO:0006412") in closed and ("truth", "GO:0008150") in closed
