"""Invariant 26: a full photo next to a truth-only one is no discontinuity to rank.

A full photo holds its neighbours' rows and a truth-only photo does not, so the
electronic channels move by the member kind alone between them. The report records both
kinds of every pair, ranks only pairs of one kind and lists the others apart.
"""

from __future__ import annotations

from protea.core.knowledge_presence.build import discontinuity_report


def _record(release: int, kind: str, electronic: int) -> dict[str, object]:
    return {
        "release": release,
        "member_kind": kind,
        "rows_by_channel": {"truth": 100, "orthology_electronic": electronic},
    }


def test_discontinuities_rank_one_member_kind() -> None:
    records = [
        _record(194, "full", 6_000),
        _record(205, "truth_only", 400),
        _record(207, "truth_only", 380),
        _record(211, "full", 6_400),
        _record(213, "full", 600),
    ]
    report = discontinuity_report(records)
    assert report["cross_kind"] == [{"from": 194, "to": 205}, {"from": 207, "to": 211}]
    ranked = {(p["from"], p["to"]) for p in report["largest"]}
    assert ranked <= {(205, 207), (211, 213)}
    top = report["largest"][0]
    assert (top["from"], top["to"], top["channel"]) == (211, 213, "orthology_electronic")
    crossing = [p for p in report["pairs"] if p["from"] == 194]
    assert crossing and all(p["member_kinds"] == ["full", "truth_only"] for p in crossing)
    assert not any(p["same_kind"] for p in crossing)
