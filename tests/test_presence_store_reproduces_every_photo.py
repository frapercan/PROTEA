"""Invariant 1: each photo reproduced.

For every snapshot, the keys with its bit set are exactly the distinct keys of that
photo's rows, and the manifest's counts by code and by channel are the photo's.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.knowledge_presence.keys import CODES, go_number
from tests.helpers.presence_photos import scenario_specs, scenario_store

#: The scenario's electronic references and the kinds they name.
KINDS = {"GO_REF:0000002": 3, "GO_REF:0000107": 1}


def _photo_keys(photo: Path) -> set[tuple[object, ...]]:
    found = set()
    for row in pq.read_table(photo / "rows.parquet").to_pylist():
        assigner = "ASPGD" if row["assigned_by"] == "AspGD" else row["assigned_by"]
        kind = KINDS.get(row["reference"], 0) if row["code"] == "IEA" else 0
        negated = "NOT" in row["qualifier"].split("|")
        found.add((row["accession"], go_number(row["go_id"]), row["code"], negated, assigner, kind))
    return found


def test_presence_store_reproduces_every_photo(tmp_path: Path) -> None:
    folder, manifest = scenario_store(tmp_path)
    keys = pq.read_table(folder / "keys.parquet").to_pylist()
    for ordinal, spec in enumerate(scenario_specs()):
        photo = tmp_path / "photos" / str(spec.release) / "photo"
        held = {
            (
                k["accession"],
                k["go_id"],
                CODES[k["code"]],
                k["negated"],
                k["assigner"],
                k["electronic_kind"],
            )
            for k in keys
            if (k["presence_low"] | (k["presence_high"] << 64)) >> ordinal & 1
        }
        assert held == _photo_keys(photo), spec.release
        record = manifest["snapshots"][ordinal]
        assert record["reproduced"] is True
        rows = pq.read_table(photo / "rows.parquet").to_pylist()
        assert record["rows"] == len(rows)
        assert record["keys"] == len(held)
        assert record["rows_by_channel"] == dict(
            sorted(Counter(r["channel"] for r in rows).items())
        )
        assert record["keys_by_code"] == dict(sorted(Counter(k[2] for k in held).items()))
    assert manifest["refusals"]["photos_not_reproduced"] == []
