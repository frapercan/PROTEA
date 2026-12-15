"""Invariant 12: assigner renames declared.

A declared rename keeps one canonical name, the earliest seen, with each name's first
snapshot recorded; an assigner that vanishes while another appears, neither declared,
refuses the store; a source that only stops, or only starts, is reported and kept.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence.assigners import (
    alias_table,
    continuity_report,
    first_seen_of,
    undeclared_changes,
)
from tests.helpers.presence_photos import Q2, build_from, scenario_specs, write_snapshot_list


def test_assigner_renames_are_declared(tmp_path: Path) -> None:
    rows = [
        {"ASPGD": 3, "UniProt": 9},
        {"AspGD": 4, "UniProt": 9},
        {"AspGD": 4, "UniProt": 9, "NewDB": 1},
    ]
    table = alias_table(first_seen_of(rows))
    assert table.canonical_name("AspGD") == table.canonical_name("ASPGD") == "ASPGD"
    assert table.first_seen == {"ASPGD": 0, "AspGD": 1, "UniProt": 0, "NewDB": 2}
    report = continuity_report(rows, [160, 172, 183])
    assert undeclared_changes(report) == []
    assert report[1]["appeared"] == {"NewDB": 1}
    renamed = [{"OldDB": 2, "UniProt": 9}, {"NewDB": 2, "UniProt": 9}]
    assert undeclared_changes(continuity_report(renamed, [160, 172])) == [
        "160->172 NewDB",
        "160->172 OldDB",
    ]
    declared = {"OldDB": "a source that stopped", "NewDB": "a source that started"}
    assert undeclared_changes(continuity_report(renamed, [160, 172], real_changes=declared)) == []
    # A reason is no name: a reason that reads as an assigner explains nothing.
    both = [{"OldDB": 2, "GoneDB": 1}, {"NewDB": 2, "BornDB": 1}]
    reasons = {"GoneDB": "OldDB", "BornDB": "NewDB"}
    assert undeclared_changes(continuity_report(both, [160, 172], real_changes=reasons)) == [
        "160->172 NewDB",
        "160->172 OldDB",
    ]


def test_an_undeclared_rename_refuses_the_store(tmp_path: Path) -> None:
    specs = scenario_specs()
    for spec in specs[1:]:
        spec.rows = [(*row[:6], "SomeDB") if row[0] == Q2 else row for row in spec.rows]
    folder, manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["undeclared_assigner_changes"] == [
        "160->172 ASPGD",
        "160->172 SomeDB",
    ]
    (aliases,) = manifest["aliases"]
    assert aliases["canonical"] == "ASPGD"
