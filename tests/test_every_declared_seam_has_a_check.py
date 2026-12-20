"""Invariant 47: every declared seam has a check, in every instance.

The seams of the addendum's 6.3 are declared as data, each with the instrument events it
spans and how its steps are found. Every instance writes at least one row per declared
seam: on each step and cell the seam lies on, its events and its world-classed events beside
the neighbouring steps' and the description-length gain of a step boundary there
(``generic_cells_absorbed`` or ``unabsorbed``), or one row saying why it was not checked
(``not_held``: no step of the instance; ``not_dated``: an input the stores do not hold).
The seam report lists the unabsorbed ones for review (a seam unabsorbed on any of its rows
is unabsorbed) and names each seam's own comparison of 6.3 as not yet checked; the
declared tables are recorded by their sha256.
"""

from __future__ import annotations

import pytest

from protea.core.observation_model.declared import (
    DATED_BY,
    DECLARED_ARMS,
    DECLARED_INSTRUMENT_EVENTS,
    DECLARED_SEAMS,
    declared_record,
)
from protea.core.observation_model.reading import Observation
from protea.core.observation_model.seams import CELL_KINDS, STATUSES
from tests.helpers import observation_model as scenario


@pytest.fixture(scope="module")
def instances(tmp_path_factory: pytest.TempPathFactory) -> dict[int, Observation]:
    root = tmp_path_factory.mktemp("seams")
    store = scenario.presence_store(root / "presence")
    ontology = scenario.ontology_store(root / "ontology")
    return {
        cut: scenario.observed(store, scenario.cut_axis(root / "presence", cut), cut, ontology)
        for cut in (172, 194)
    }


def test_every_declared_seam_is_well_formed() -> None:
    names = [seam.name for seam in DECLARED_SEAMS]
    assert len(names) == len(set(names))
    events = {row.event_id for row in DECLARED_INSTRUMENT_EVENTS}
    for seam in DECLARED_SEAMS:
        assert seam.dated_by in DATED_BY, seam.name
        assert seam.instrument_events and set(seam.instrument_events) <= events, seam.name
        assert seam.compared, seam.name
        if seam.dated_by == "spans":
            assert seam.spans and all(a < b for a, b in seam.spans), seam.name


@pytest.mark.parametrize("cut", [172, 194])
def test_every_declared_seam_has_a_check(cut: int, instances: dict[int, Observation]) -> None:
    rows = instances[cut].tables["seam_checks.parquet"]
    assert {r["seam"] for r in rows} == {seam.name for seam in DECLARED_SEAMS}
    steps = {(s["earlier"], s["later"]) for s in instances[cut].record["steps"]}
    for row in rows:
        assert row["status"] in STATUSES and row["instance"] == cut
        if row["status"] in ("not_held", "not_dated"):
            assert row["reason"], row
        else:
            assert (row["earlier"], row["later"]) in steps, row
            assert row["cell_kind"] in CELL_KINDS, row
    report = instances[cut].record["seams"]
    assert set(report["status"]) == {seam.name for seam in DECLARED_SEAMS}
    assert report["unabsorbed"] == sorted(
        name for name, status in report["status"].items() if status == "unabsorbed"
    )
    # A seam unabsorbed on any of its steps or cells is unabsorbed.
    assert set(report["unabsorbed"]) == {r["seam"] for r in rows if r["status"] == "unabsorbed"}
    # Each seam's own comparison of 6.3 is named as not yet checked, never reported absorbed.
    assert report["specific_comparisons_not_checked"] == {
        seam.name: seam.compared for seam in DECLARED_SEAMS
    }


def test_a_seam_on_the_instances_steps_is_compared_with_its_neighbours(
    instances: dict[int, Observation],
) -> None:
    # The mapping archive's gap from 175 to 186 lies on the steps 172->183 and 183->194.
    rows = [
        r
        for r in instances[194].tables["seam_checks.parquet"]
        if r["seam"] == "mapping_archive_gaps"
    ]
    assert {(r["earlier"], r["later"]) for r in rows} == {(172, 183), (183, 194)}
    assert all(r["neighbour_step_events"] > 0 for r in rows)
    # An instance whose steps end before it has no step to check it on.
    (early,) = [
        r
        for r in instances[172].tables["seam_checks.parquet"]
        if r["seam"] == "mapping_archive_gaps"
    ]
    assert early["status"] == "not_held"


def test_a_seam_whose_input_no_store_holds_says_so(instances: dict[int, Observation]) -> None:
    (row,) = [
        r
        for r in instances[194].tables["seam_checks.parquet"]
        if r["seam"] == "declared_go_release_lag"
    ]
    assert row["status"] == "not_dated" and "GO release" in row["reason"]


def test_the_declared_tables_and_arms_are_recorded_as_data() -> None:
    record = declared_record()
    assert record == declared_record()
    assert record["instrument_events"]["input"] is False
    assert record["seams"]["rows"] == len(DECLARED_SEAMS)
    assert record["arms"]["names"] == [
        "instrument_blind",
        "attribution_head",
        "instrument_conditioned",
    ]
    assert all(arm.targets and arm.inputs and arm.reading for arm in DECLARED_ARMS)
    assert all(len(r["sha256"]) == 64 for r in record.values())
