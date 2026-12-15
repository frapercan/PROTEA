"""Invariant 46: an instance's attribution reads nothing after its cut.

Every input the rules read of a step (the presence bits, the side tables, the census, the
member histories, the ontology history's events and published mappings) is read at or
before the step's later snapshot, and an instance reads only its steps up to its cut. So the
instance of cut 183 read from the scenario's store marked at 194, beside an ontology history
marked at 194, is the instance read from the stores marked at 183: every row of every file
and every part of its record, byte for byte once written.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from protea.core.observation_model.files import CONTENT_FILES, canonical, table_of
from protea.core.observation_model.reading import Observation
from tests.helpers import observation_model as scenario


def _instance(root: Path, mark: int, *, ontology: bool) -> Observation:
    store = scenario.presence_store(root / "presence", mark)
    history = scenario.ontology_store(root / "ontology", mark) if ontology else None
    return scenario.observed(store, scenario.cut_axis(root / "presence", 183), 183, history)


@pytest.mark.parametrize("ontology", [False, True], ids=["presence-only", "with-ontology"])
def test_the_instance_of_a_cut_is_the_same_from_a_store_marked_later(
    ontology: bool, tmp_path: Path
) -> None:
    later = _instance(tmp_path / "later", 194, ontology=ontology)
    at_cut = _instance(tmp_path / "at-cut", 183, ontology=ontology)
    assert later.record == at_cut.record
    for name in CONTENT_FILES:
        assert later.tables[name] == at_cut.tables[name], name
        assert table_of(name, later.tables[name]).equals(table_of(name, at_cut.tables[name]))
    assert canonical(later.record) == canonical(at_cut.record)


def test_the_instance_reads_only_its_own_steps(tmp_path: Path) -> None:
    found = _instance(tmp_path, 194, ontology=True)
    steps = {(r["earlier"], r["later"]) for r in found.tables["attribution_counts.parquet"]}
    assert steps == {(160, 172), (172, 183)}
    assert [(s["earlier"], s["later"]) for s in found.record["steps"]] == sorted(steps)
    checked = [r for r in found.tables["seam_checks.parquet"] if r.get("later") is not None]
    assert all(r["later"] <= 183 for r in checked)
