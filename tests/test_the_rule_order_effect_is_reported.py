"""Invariant 45: the effect of the rule order is reported with every attribution.

The first rule that matches gives the class; every other rule that matches the same event is
kept in its matching-rule bitmask, and the record reports, per rule that gave the class,
each other rule that matched too and the pairs, so a reader sees what another order would
have changed. The last rule matches every event and is left out of the report. The cluster
build writes the report into the store's manifest for every instance.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path

import pytest

from protea.core.knowledge_presence.store import Store
from protea.core.observation_model import build
from protea.core.observation_model.files import verify_store
from protea.core.observation_model.reading import Observation
from protea.core.observation_model.rules import RULES
from protea.core.observation_model.tally import order_effect
from tests.helpers import observation_model as scenario


@pytest.fixture(scope="module")
def presence(tmp_path_factory: pytest.TempPathFactory) -> tuple[Store, Path]:
    root = tmp_path_factory.mktemp("presence")
    return scenario.presence_store(root), root


@pytest.fixture(scope="module")
def observation(presence: tuple[Store, Path]) -> Observation:
    return scenario.observed(presence[0], scenario.cut_axis(presence[1], 194), 194)


def test_every_other_matching_rule_is_reported_with_its_pairs(observation: Observation) -> None:
    rows = [
        r for r in observation.tables["attribution_counts.parquet"] if r["population"] == "at_risk"
    ]
    expected: Counter[tuple[int, int, str]] = Counter()
    for row in rows:
        for order in range(1, RULES[-1].order):
            if order != row["first_rule"] and row["matching_rules"] >> (order - 1) & 1:
                expected[(row["first_rule"], order, row["primary_class"])] += row["pairs"]
    reported = {
        (r["first_rule"], r["also_matching_rule"], r["primary_class"]): r["pairs"]
        for r in observation.record["rule_order_effect"]
    }
    assert reported == dict(expected)
    assert reported == {
        (r["first_rule"], r["also_matching_rule"], r["primary_class"]): r["pairs"]
        for r in order_effect(observation.tables["attribution_counts.parquet"])
    }
    # A protein merged into another is an identity change before it is a truth change: rule 3
    # gives the class, and rule 13 would have called the merged-in gain a new assertion.
    assert reported[(3, 13, "instrument:identity")] > 0
    assert all(other != RULES[-1].order for (_first, other, _cls) in reported)


def test_the_build_records_the_report_of_every_instance(
    presence: tuple[Store, Path], tmp_path: Path
) -> None:
    store, root = presence
    ontology = scenario.ontology_store(tmp_path / "ontology")
    axes = [f"{cut}={root / 'obo' / f'{cut}.obo'}" for cut in (183, 194)]
    args = [
        "--store",
        str(store.folder),
        "--ontology-history",
        str(ontology.store.folder),
        *[item for axis in axes for item in ("--axis", axis)],
        "--out",
        str(tmp_path / "out"),
        "--revision",
        "0" * 40,
        "--code-dir",
        str(Path(__file__).resolve().parents[1]),
        "--job-id",
        "1",
    ]
    assert build.main(args) == 0
    (folder,) = (tmp_path / "out" / "194").iterdir()
    manifest = verify_store(folder)
    assert hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest() == folder.name
    assert sorted(manifest["instances"]) == ["183", "194"]
    for record in manifest["instances"].values():
        assert record["rule_order_effect"]
        assert {"unattributed_pairs", "unresolved_pairs", "cells"} <= set(record["review"])
    # Rule 1 holds the two event kinds whose row carries no verdict on a cause (ADR-D78),
    # and the last rule keeps its number, which is what every reading of the review list so
    # far cites.
    assert manifest["vocabulary"]["rules"][0] == {
        "order": 1,
        "name": "event_kind",
        "classes": ["censored", "statement:tier_move"],
    }
    assert manifest["vocabulary"]["rules"][-1] == {
        "order": 15,
        "name": "otherwise",
        "classes": ["unattributed"],
    }
    # The same inputs build the same store, byte for byte.
    assert build.main(args) == 0
    assert [p.name for p in (tmp_path / "out" / "194").iterdir()] == [folder.name]
    assert json.loads((folder / "manifest.json").read_text())["status"] == "complete"


def test_the_build_refuses_an_axis_the_store_did_not_read(
    presence: tuple[Store, Path], tmp_path: Path
) -> None:
    store, root = presence
    ontology = scenario.ontology_store(tmp_path / "ontology")
    args = [
        "--store",
        str(store.folder),
        "--ontology-history",
        str(ontology.store.folder),
        "--axis",
        f"194={root / 'obo' / '183.obo'}",
        "--out",
        str(tmp_path / "out"),
        "--revision",
        "0" * 40,
        "--code-dir",
        str(tmp_path),
    ]
    assert build.main(args) == 2
    assert not (tmp_path / "out").exists()
