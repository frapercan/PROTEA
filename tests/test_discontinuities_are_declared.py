"""Invariant 26: discontinuities declared.

The manifest records, for every consecutive pair, the ratio of rows by channel, lists the
largest ratios and names the pairs the design reviews by name.
"""

from __future__ import annotations

from pathlib import Path

from protea.core.cut_photo.channels import CHANNELS
from protea.core.knowledge_presence.build import discontinuity_report
from tests.helpers.presence_photos import scenario_store


def test_discontinuities_are_declared(tmp_path: Path) -> None:
    _, manifest = scenario_store(tmp_path)
    report = manifest["discontinuity"]
    pairs = report["pairs"]
    assert len(pairs) == 3 * len(CHANNELS)
    assert {(p["from"], p["to"]) for p in pairs} == {(160, 172), (172, 183), (183, 194)}
    for pair in pairs:
        expected = pair["rows_to"] / pair["rows_from"] if pair["rows_from"] else None
        assert pair["ratio"] == expected
    assert report["largest"] and all(item in pairs for item in report["largest"])
    assert report["named_for_review"] == []


def test_the_halved_release_is_named_for_review() -> None:
    records = [
        {"release": 140, "rows_by_channel": {"truth": 10}},
        {"release": 141, "rows_by_channel": {"truth": 5}},
    ]
    report = discontinuity_report(records)
    assert [(p["channel"], p["ratio"]) for p in report["named_for_review"] if p["rows_from"]] == [
        ("truth", 0.5)
    ]
