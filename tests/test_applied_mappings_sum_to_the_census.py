"""Invariant 36: the applied mappings sum to the census, per snapshot.

A line of a mapping code (``IEA``, ``IBA``) without a with/from item is one applied row with
an empty item: those rows equal the census's lines of that code without a with/from prefix.
A line with items is one applied row per item: those rows equal the with/from items the
companion counted on the lines of that code. Both are exact, so a lost, a doubled or an
invented applied row disagrees. The store records the sums per snapshot and code, and is
refused when a companion's applied mappings disagree.
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.knowledge_presence.companions import mapping_census
from protea.core.knowledge_presence.manifest import file_sha256
from tests.helpers.presence_companions import scenario_extras, with_companions
from tests.helpers.presence_photos import build_from, scenario_specs, write_snapshot_list


def _census(rows: list[tuple[str, str, int]]) -> pa.Table:
    return pa.table(
        {
            "table": ["code_by_with_from_prefixes"] * len(rows),
            "key_1": [code for code, _, _ in rows],
            "key_2": [prefixes for _, prefixes, _ in rows],
            "key_3": [""] * len(rows),
            "key_4": [""] * len(rows),
            "rows": [n for _, _, n in rows],
        }
    )


def test_applied_mappings_sum_to_the_census(tmp_path: Path) -> None:
    specs = scenario_specs()
    listed = with_companions(write_snapshot_list(tmp_path, 194, specs), specs, scenario_extras())
    _, manifest = build_from(tmp_path, listed)
    assert manifest["status"] == "complete"
    assert manifest["refusals"]["applied_mappings_disagree_with_the_census"] == []
    for record in manifest["snapshots"]:
        census = record["sides"]["applied_mappings_census"]
        assert census["agrees"] and census["other_codes"] == []
        electronic = census["codes"]["IEA"]
        assert electronic["applied_rows_with_item"] == electronic["census_with_from_items"] > 0
        assert electronic["census_with_from_items"] >= electronic["census_lines_with_with_from"]


def test_the_census_check_names_each_disagreement() -> None:
    # Three IEA lines carry four with/from items between them.
    census = _census([("IEA", "", 2), ("IEA", "InterPro", 3), ("IDA", "", 9)])
    items = {"IEA": 4, "IBA": 0}
    agreed = mapping_census(census, Counter({("IEA", False): 2, ("IEA", True): 4}), items)
    assert agreed["agrees"] and agreed["codes"]["IBA"]["agrees"]
    lost = mapping_census(census, Counter({("IEA", False): 1, ("IEA", True): 4}), items)
    assert not lost["agrees"] and not lost["codes"]["IEA"]["agrees"]
    short = mapping_census(census, Counter({("IEA", False): 2, ("IEA", True): 3}), items)
    assert not short["agrees"]
    # A doubled applied row: the bound of lines would have let it pass, the items do not.
    doubled = mapping_census(census, Counter({("IEA", False): 2, ("IEA", True): 5}), items)
    assert not doubled["agrees"]
    invented = mapping_census(
        census, Counter({("IEA", False): 2, ("IEA", True): 4, ("IBA", True): 1}), items
    )
    assert not invented["codes"]["IBA"]["agrees"]
    stray = mapping_census(
        census, Counter({("IEA", False): 2, ("IEA", True): 4, ("IDA", False): 1}), items
    )
    assert stray["other_codes"] == ["IDA"] and not stray["agrees"]


def test_a_companion_whose_mappings_lost_a_row_refuses_the_store(tmp_path: Path) -> None:
    specs = scenario_specs()
    listed = with_companions(write_snapshot_list(tmp_path, 194, specs), specs, scenario_extras())
    companion = Path(json.loads(listed.read_text(encoding="utf-8"))["snapshots"][1]["companion"])
    path = companion / "applied_mappings.parquet"
    table = pq.read_table(path)
    empty = [i for i, item in enumerate(table.column("with_from_item").to_pylist()) if item == ""]
    pq.write_table(table.take([i for i in range(table.num_rows) if i != empty[0]]), path)
    record = json.loads((companion / "companion.json").read_text(encoding="utf-8"))
    record["files"]["applied_mappings.parquet"] = file_sha256(path)
    (companion / "companion.json").write_text(json.dumps(record), encoding="utf-8")
    _, manifest = build_from(tmp_path, listed)
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["applied_mappings_disagree_with_the_census"] == [172]
