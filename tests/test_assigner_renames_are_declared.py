"""Invariant 12: assigner renames declared.

A declared rename keeps one canonical name, the earliest seen, with each name's first
snapshot recorded; an assigner that vanishes while another appears, neither declared,
refuses the store; a source that only stops, or only starts, is reported and kept.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.knowledge_presence.assigners import (
    ALIAS_GROUPS,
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
    # Every declared group a store has seen gets a record; the scenario's own assigners are
    # the later name of two more of them, each keying itself because the earlier never shows.
    recorded = {record["canonical"]: record for record in manifest["aliases"]}
    assert sorted(recorded) == ["ASPGD", "Ensembl", "UniProt"]
    # AspGD never shows here: the rename this scenario makes undeclared writes SomeDB instead.
    assert [name["name"] for name in recorded["ASPGD"]["names"]] == ["ASPGD"]
    assert recorded["ASPGD"]["names"][0]["first_snapshot"] == 160


#: The releases of the lattice store 211, and the annotations per release of the names
#: whose changes its continuity report refused and of their partners, as the refused store
#: holds them (the author's reading, 2026-12-15). ``UniProt`` stands for every name that
#: never changes.
LATTICE_RELEASES = [125, 136, 142, 148, 154, 160, 165, 172, 177, 183, 192, 194, 200, 205, 211]
# fmt: off
LATTICE_ANNOTATIONS = {
    "GeneDB_Pfalciparum": [3182, 5169, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    "GeneDB_Lmajor": [0, 541, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    "GeneDB_Tbrucei": [0, 3082, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    "GeneDB": [0, 0, 13288, 13232, 15465, 11068, 11057, 10987, 14321, 27542, 27805, 27769,
               27423, 26981, 27549],
    "RefGenome": [25425, 30336, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    "GO_Central": [0, 15, 120770, 197900, 216677, 657348, 200050, 238011, 584047, 459482,
                   514954, 1544024, 591506, 583022, 1696557],
    "EnsemblPlants/Gramene": [3882, 15958, 5541, 5304, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    "EnsemblPlants": [0, 0, 0, 0, 1068, 139774, 3714, 5596, 193815, 3176, 4078, 202088,
                      3844, 3137, 226965],
    "EnsemblProtists": [0, 0, 0, 0, 0, 0, 8, 8, 5653, 8, 0, 5595, 6, 6, 5708],
    "HGNC": [5086, 5015, 4998, 5045, 5043, 5038, 5076, 5053, 5051, 5055, 245, 242, 243, 389,
             388],
    "HGNC-UCL": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4792, 4788, 4757, 4725, 4701],
    "UniProt": [1] * 15,
}
# fmt: on


def _lattice_rows(names: dict[str, list[int]]) -> list[dict[str, int]]:
    return [
        {name: counts[ordinal] for name, counts in names.items() if counts[ordinal]}
        for ordinal in range(len(LATTICE_RELEASES))
    ]


def test_the_lattice_renames_are_declared() -> None:
    rows = _lattice_rows(LATTICE_ANNOTATIONS)
    before = continuity_report(
        rows, LATTICE_RELEASES, groups=(("ASPGD", "AspGD"), ("WormBase", "WB")), real_changes={}
    )
    # The refusal of the lattice store 211, name for name.
    assert undeclared_changes(before) == [
        "136->142 GeneDB",
        "136->142 GeneDB_Lmajor",
        "136->142 GeneDB_Pfalciparum",
        "136->142 GeneDB_Tbrucei",
        "136->142 RefGenome",
        "148->154 EnsemblPlants",
        "148->154 EnsemblPlants/Gramene",
        "183->192 EnsemblProtists",
        "183->192 HGNC-UCL",
    ]
    assert undeclared_changes(continuity_report(rows, LATTICE_RELEASES)) == []
    # Without the HGNC group, the step 183->192 is clear by the declared EnsemblProtists alone.
    no_hgnc = tuple(group for group in ALIAS_GROUPS if "HGNC" not in group)
    assert undeclared_changes(continuity_report(rows, LATTICE_RELEASES, groups=no_hgnc)) == []
    assert undeclared_changes(
        continuity_report(rows, LATTICE_RELEASES, groups=no_hgnc, real_changes={})
    ) == ["183->192 EnsemblProtists", "183->192 HGNC-UCL"]
    # The earliest-seen name keys each group; a name of no group keys itself.
    table = alias_table(first_seen_of(rows))
    canonical = {name: table.canonical_name(name) for name in LATTICE_ANNOTATIONS}
    assert canonical == {
        "GeneDB_Pfalciparum": "GeneDB_Pfalciparum",
        "GeneDB_Lmajor": "GeneDB_Pfalciparum",
        "GeneDB_Tbrucei": "GeneDB_Pfalciparum",
        "GeneDB": "GeneDB_Pfalciparum",
        "RefGenome": "RefGenome",
        "GO_Central": "RefGenome",
        "EnsemblPlants/Gramene": "EnsemblPlants/Gramene",
        "EnsemblPlants": "EnsemblPlants/Gramene",
        "EnsemblProtists": "EnsemblProtists",
        "HGNC": "HGNC",
        "HGNC-UCL": "HGNC",
        "UniProt": "UniProt",
    }
    # A store that starts at 142 never sees the older names, and keys the groups by the
    # names it sees first.
    later = alias_table(first_seen_of(rows[2:]))
    assert later.canonical_name("GeneDB") == "GeneDB"
    assert later.canonical_name("GO_Central") == "GO_Central"
    assert later.canonical_name("HGNC-UCL") == "HGNC"


def test_a_tie_at_the_first_snapshot_follows_the_declared_order() -> None:
    # GeneDB_Pfalciparum, GeneDB_Lmajor and GeneDB_Tbrucei are all first seen at 136 when
    # a store starts there; the group declares GeneDB_Pfalciparum first. RefGenome and
    # GO_Central are too, and the group declares RefGenome first.
    table = alias_table(first_seen_of(_lattice_rows(LATTICE_ANNOTATIONS)[1:]))
    assert table.canonical_name("GeneDB_Tbrucei") == "GeneDB_Pfalciparum"
    assert table.canonical_name("GO_Central") == "RefGenome"


#: The step 121 to 122 of the series store of 86 snapshots, in store keys, as the refused
#: store holds them (the reading of 2026-12-19). The lattice never sees it: it starts at 125.
SERIES_STEP = [
    {"ENSEMBL": 261592, "UniProtKB": 3647953, "UniPathway": 114358, "GO_Central": 1},
    {"Ensembl": 271783, "UniProt": 3726210, "GO_Central": 1},
]


def test_the_step_121_to_122_is_clear_under_the_two_groups_it_declares() -> None:
    """ENSEMBL to Ensembl and UniProtKB to UniProt are renames. UniPathway then vanishes with
    nothing left appearing beside it, so it is reported and refuses nothing, which is what a
    source that stopped looks like: the reading that it did not stop is in the module."""
    releases = [121, 122]
    assert undeclared_changes(
        continuity_report(SERIES_STEP, releases, groups=(), real_changes={})
    ) == [
        "121->122 ENSEMBL",
        "121->122 Ensembl",
        "121->122 UniPathway",
        "121->122 UniProt",
        "121->122 UniProtKB",
    ]
    (step,) = continuity_report(SERIES_STEP, releases)
    assert step["undeclared"] == []
    assert step["vanished"] == {
        "ENSEMBL": 261592,
        "UniPathway": 114358,
        "UniProtKB": 3647953,
    }
    assert step["appeared"] == {"Ensembl": 271783, "UniProt": 3726210}
    # Only the two groups clear it: they are what the store needed, and nothing else.
    assert undeclared_changes(continuity_report(SERIES_STEP, releases, real_changes={})) == []


def test_a_series_store_keys_the_step_by_the_name_it_sees_first() -> None:
    """A store that starts at 118 holds the earlier names; the lattice, starting at 125,
    never sees them and keys the same groups by the later ones."""
    series = alias_table(first_seen_of(SERIES_STEP))
    assert series.canonical_name("Ensembl") == "ENSEMBL"
    assert series.canonical_name("UniProt") == "UniProtKB"
    assert series.canonical_name("UniPathway") == "UniPathway"
    lattice = alias_table(first_seen_of(_lattice_rows(LATTICE_ANNOTATIONS)))
    assert lattice.canonical_name("UniProt") == "UniProt"
