"""Invariant 46: an instance names its campaign blocks from its own steps' counts.

A campaign block (a step's gains concentrated on one assigner and code beyond what the
counts over every step say) and a bulk retraction are named by the description-length rule
of the counts (decision 11) over the block counts of the instance's own steps, every one up
to its cut. The blocks the instance of cut 183 names are the same from the store marked at
194 as from the store marked at 183, each on a step that ends at or before 183, and the
events of a named block carry its flag in the instance's counts.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from protea.core.observation_model.reading import Observation
from protea.core.observation_model.rules import FLAGS
from tests.helpers import observation_model as scenario


def _instance(root: Path, mark: int, cut: int) -> Observation:
    store = scenario.presence_store(root, mark)
    return scenario.observed(store, scenario.cut_axis(root, cut), cut)


@pytest.fixture(scope="module")
def later(tmp_path_factory: pytest.TempPathFactory) -> dict[int, Observation]:
    root = tmp_path_factory.mktemp("later")
    return {cut: _instance(root, 194, cut) for cut in (183, 194)}


def test_the_blocks_of_a_cut_come_from_its_own_steps(
    later: dict[int, Observation], tmp_path: Path
) -> None:
    at_cut = _instance(tmp_path, 183, 183)
    assert later[183].record["named_blocks"] == at_cut.record["named_blocks"]
    for kind, named in later[183].record["named_blocks"].items():
        assert all(block["later"] <= 183 for block in named), kind
    # The scenario's last step names blocks the instance of 183 cannot see.
    seen = {
        (b["earlier"], b["later"]) for n in later[194].record["named_blocks"].values() for b in n
    }
    assert (183, 194) in seen


def test_the_events_of_a_named_block_carry_its_flag(later: dict[int, Observation]) -> None:
    found = later[194]
    bit = 1 << FLAGS.index("campaign_block")
    named = {
        (b["earlier"], b["later"], b["assigner"], b["code"])
        for b in found.record["named_blocks"].get("campaign_block", [])
    }
    assert named
    for row in found.tables["attribution_counts.parquet"]:
        if row["frame"] != "cut_axis" or row["event"] != "gain":
            continue
        cell = (row["earlier"], row["later"], row["block_assigner"], row["block_code"])
        assert bool(row["flags"] & bit) == (cell in named), row
