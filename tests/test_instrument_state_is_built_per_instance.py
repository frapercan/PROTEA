"""Invariant 46: the instrument history and each step's instrument state are built per instance.

The measured instrument rows of an instance (the census's first releases, the named blocks,
the ontology and mapping bulk events) and the state of each of its atomic steps are read
from facts at or before the instance's cut, so the instance of cut 183 writes the same rows
from a store marked at 194 as from one marked at 183, and none of them names a release
after its cut. The declared instrument rows are reporting only, never an input; the state of
a step names only what was measured at or before its later snapshot.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from protea.core.observation_model.declared import DECLARED_INSTRUMENT_EVENTS
from protea.core.observation_model.reading import Observation
from tests.helpers import observation_model as scenario


def _instance(root: Path, mark: int, cut: int) -> Observation:
    store = scenario.presence_store(root / "presence", mark)
    ontology = scenario.ontology_store(root / "ontology", mark)
    return scenario.observed(store, scenario.cut_axis(root / "presence", cut), cut, ontology)


@pytest.fixture(scope="module")
def later(tmp_path_factory: pytest.TempPathFactory) -> dict[int, Observation]:
    root = tmp_path_factory.mktemp("later")
    return {cut: _instance(root, 194, cut) for cut in (183, 194)}


def test_the_rows_of_a_cut_are_the_same_from_a_store_marked_later(
    later: dict[int, Observation], tmp_path: Path
) -> None:
    at_cut = _instance(tmp_path, 183, 183)
    for name in ("instrument_events.parquet", "step_instrument_state.parquet"):
        assert later[183].tables[name] == at_cut.tables[name], name


def test_no_measured_row_of_an_instance_names_a_release_after_its_cut(
    later: dict[int, Observation],
) -> None:
    for cut, found in later.items():
        measured = [
            r for r in found.tables["instrument_events.parquet"] if r["row_kind"] != "declared"
        ]
        assert measured
        for row in measured:
            assert row["instance"] == cut
            assert row["first_release"] is None or row["first_release"] <= cut, row
            assert row["last_release"] is None or row["last_release"] <= cut, row
    # IMP is first written at 183: the instance of 183 measures it, on its last step.
    events = {r["event_id"]: r for r in later[183].tables["instrument_events.parquet"]}
    assert events["census:code:IMP"]["first_release"] == 183


def test_the_declared_rows_are_reporting_only(later: dict[int, Observation]) -> None:
    declared = [
        r for r in later[194].tables["instrument_events.parquet"] if r["row_kind"] == "declared"
    ]
    assert [r["event_id"] for r in declared] == [r.event_id for r in DECLARED_INSTRUMENT_EVENTS]
    assert not any(r["first_is_input"] or r["last_is_input"] for r in declared)


def test_each_step_state_names_what_was_measured_by_its_later_end(
    later: dict[int, Observation],
) -> None:
    states = {
        (r["earlier"], r["later"]): r for r in later[194].tables["step_instrument_state.parquet"]
    }
    assert sorted(states) == [(160, 172), (172, 183), (183, 194)]
    assert "code:IMP" in states[(172, 183)]["new_values"]
    assert not any("code:IMP" in states[s]["new_values"] for s in ((160, 172), (183, 194)))
    for state in states.values():
        for block in state["named_blocks"]:
            assert block.split(":", 1)[0] in ("campaign_block", "bulk_retraction")
        assert state["horizon_days"] > 0 and state["format_era"]
    # The instance of 183 states its two steps only.
    assert [
        (r["earlier"], r["later"]) for r in later[183].tables["step_instrument_state.parquet"]
    ] == [(160, 172), (172, 183)]
