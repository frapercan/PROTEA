"""The store's construction reports (section 8.5): restoration, naming per axis, continuity.

A key the store held, lost, and holds again is a restoration, counted in its evidence group
at the step it comes back, and a key that appears where its code is unobserved is censored,
never an addition; a key written by an alternative id is named on the cut axis by
that renaming at the snapshot that wrote it; the continuity and discontinuity reports are
the build's own records.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

from protea.core.knowledge_presence import read, reports
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import (
    N7,
    P1,
    build_from,
    scenario_specs,
    scenario_store,
    write_snapshot_list,
)


def test_a_key_held_again_is_a_restoration_of_its_group(tmp_path: Path) -> None:
    specs = scenario_specs()
    gone = [r for r in specs[1].rows if not (r[0] == P1 and r[1] == "GO:0006412")]
    specs[1] = replace(specs[1], rows=gone)
    folder, _manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))
    rows = reports.restoration(read.open_store(folder))
    step = {(r["earlier"], r["later"], r["group"]): r for r in rows}
    back = step[(172, 183, "truth")]
    assert back["seen_before"] == 1 and back["additions"] >= 2
    assert back["share_seen_before"] == round(1 / back["additions"], 6)
    assert all(r["seen_before"] == 0 for r in rows if (r["earlier"], r["later"]) == (160, 172))


def test_a_key_whose_code_is_unobserved_at_an_end_is_censored_not_added(tmp_path: Path) -> None:
    # N77777 is a neighbour of the full photo 172 only: no member under the truth-only rule at
    # 160 or 172, so its IEA key there is censored, while P11111's IEA keys, held since 160,
    # are no appearance at all.
    specs = scenario_specs()
    alone = [r for r in specs[1].rows if r[0] == N7]
    assert alone and all(r[3] == "IEA" for r in alone)
    folder, _manifest = scenario_store(tmp_path)
    rows = reports.restoration(read.open_store(folder))
    step = {(r["earlier"], r["later"], r["group"]): r for r in rows}
    first = step[(160, 172, "orthology_electronic")]
    assert first["additions"] == 0 and first["seen_before"] == 0
    assert first["censored_appearances"] == len(alone)
    assert first["share_seen_before"] is None
    without = list(specs)
    without[1] = replace(specs[1], rows=[r for r in specs[1].rows if r[0] != N7])
    other = tmp_path / "without"
    other.mkdir()
    folder, _manifest = build_from(other, write_snapshot_list(other, 194, without))
    rows = reports.restoration(read.open_store(folder))
    gone = {(r["earlier"], r["later"], r["group"]): r for r in rows}[
        (160, 172, "orthology_electronic")
    ]
    assert gone["censored_appearances"] == 0 and gone["additions"] == 0


def test_an_alternative_id_is_named_on_the_cut_axis_where_it_is_written(tmp_path: Path) -> None:
    folder, _manifest = scenario_store(tmp_path)
    store = read.open_store(folder)
    axis = read_end_ontology(tmp_path / "obo" / "194.obo")
    named = {r["release"]: r["naming"] for r in reports.naming_by_axis(store, axis, 194)}
    assert list(named) == [160, 172, 183, 194]
    assert named[194]["by_reason"]["renamed_alt_id"] == {"ids": 1, "keys": 1}
    assert named[183]["by_reason"]["renamed_alt_id"] == {"ids": 0, "keys": 0}


def test_continuity_and_discontinuity_are_the_builds_records(tmp_path: Path) -> None:
    folder, manifest = scenario_store(tmp_path)
    store = read.open_store(folder)
    continuity = reports.continuity(store)
    assert continuity["aliases"] == manifest["aliases"]
    assert continuity["continuity"] == manifest["continuity"]
    assert continuity["undeclared_assigner_changes"] == []
    assert reports.discontinuity(store) == manifest["discontinuity"]
