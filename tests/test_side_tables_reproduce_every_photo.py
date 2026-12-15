"""Invariant 41 (with invariant 1 extended to side values): side presence within key presence,
and every photo reproduced.

For every snapshot, the side tables of a store of format 2 decode to exactly what the photo's
rows and its companion hold: per key, its non-empty with/from fields, the references of a key
that is not ``IEA``, its interacting taxa, its extension sets and isoforms; per accession, its
entries and its any-row bits. Every side row is held only where its key is: a companion whose
row extras name a key the photo does not hold makes the store refused.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import read, side_read
from protea.core.knowledge_presence.manifest import file_sha256
from protea.core.knowledge_presence.side_values import extension_sets, interacting_taxa
from tests.helpers.presence_companions import (
    relation_specs,
    scenario_extras,
    with_companions,
)
from tests.helpers.presence_photos import (
    build_from,
    scenario_specs,
    write_snapshot_list,
)

Expected = dict[tuple[str, str, str, bool], dict[str, set[Any]]]


def _key(accession: str, go_id: str, code: str, qualifier: str) -> tuple[str, str, str, bool]:
    return (accession, go_id, code, "NOT" in qualifier.split("|"))


def _expected(photo: Path, companion: Path) -> tuple[Expected, dict[str, Any]]:
    """What the photo and its companion hold, read straight from their files."""
    keyed: Expected = defaultdict(lambda: defaultdict(set))
    for row in pq.read_table(photo / "rows.parquet").to_pylist():
        values = keyed[_key(row["accession"], row["go_id"], row["code"], row["qualifier"])]
        if row["with_from"]:
            values["with_from"].add(row["with_from"])
        if row["code"] != "IEA":
            values["reference"].add(row["reference"])
        taxon = interacting_taxa(pa.array([row["taxon"]])).to_pylist()[0]
        if taxon:
            values["interacting_taxon"].add(taxon)
    for row in pq.read_table(companion / "row_extras.parquet").to_pylist():
        values = keyed[_key(row["accession"], row["go_id"], row["code"], row["qualifier"])]
        values["extension_set"].update(extension_sets(row["extension"]))
        if row["isoform"]:
            values["isoform"].add(row["isoform"])
    accessions: dict[str, Any] = defaultdict(dict)
    for row in pq.read_table(companion / "entries.parquet").to_pylist():
        accessions[row["accession"]].setdefault("entries", set()).add(
            (row["symbol"], row["name"], row["synonyms"], row["object_type"])
        )
    for row in pq.read_table(companion / "gaf_presence.lattice.parquet").to_pylist():
        accessions[row["accession"]]["gaf_presence"] = {"in_set": True, "any_row": row["any_row"]}
    return keyed, accessions


def _decoded(state: dict[str, Any]) -> tuple[Expected, dict[str, Any]]:
    keyed: Expected = {}
    accessions: dict[str, Any] = defaultdict(dict)
    columns = ("with_from", "reference", "interacting_taxon", "extension_set", "isoform")
    for accession, held in state.items():
        for key in held["keys"]:
            values = {c: set(key[c]) for c in columns if key[c]}
            keyed[_key(accession, key["go_id"], key["code"], "NOT" if key["negated"] else "")] = (
                values
            )
        if "entries" in held:
            accessions[accession]["entries"] = {tuple(e) for e in held["entries"]}
        if "gaf_presence" in held:
            accessions[accession]["gaf_presence"] = held["gaf_presence"]
    return keyed, accessions


@pytest.mark.parametrize("scenario", ["annotation", "relations"])
def test_side_tables_reproduce_every_photo(tmp_path: Path, scenario: str) -> None:
    specs = scenario_specs() if scenario == "annotation" else relation_specs()
    extras = scenario_extras() if scenario == "annotation" else {}
    mark = specs[-1].release
    listed = with_companions(write_snapshot_list(tmp_path, mark, specs), specs, extras)
    folder, manifest = build_from(tmp_path, listed)
    assert manifest["status"] == "complete", manifest["refusals"]
    store = read.open_store(folder)
    entries = json.loads(listed.read_text(encoding="utf-8"))["snapshots"]
    for entry in entries:
        photo, companion = Path(entry["photo"]), Path(entry["companion"])
        members = pq.read_table(photo / "members.parquet").column("accession").to_pylist()
        wanted = sorted(
            set(members)
            | set(
                pq.read_table(companion / "gaf_presence.lattice.parquet")
                .column("accession")
                .to_pylist()
            )
        )
        expected_keys, expected_accessions = _expected(photo, companion)
        decoded_keys, decoded_accessions = _decoded(
            side_read.side_state(store, entry["release"], wanted)
        )
        assert decoded_keys == {
            k: {c: v for c, v in values.items() if v} for k, values in expected_keys.items()
        }
        assert decoded_accessions == expected_accessions, entry["release"]
    _assert_within_keys(folder)


def _bits(row: dict[str, Any], low: str = "presence_low", high: str = "presence_high") -> int:
    return int(row[low]) | (int(row[high]) << 64)


def _assert_within_keys(folder: Path) -> None:
    columns = ("accession", "go_id", "code", "negated", "assigner", "electronic_kind")
    keys = {
        tuple(r[c] for c in columns): _bits(r)
        for r in pq.read_table(folder / "keys.parquet").to_pylist()
    }
    for name in (
        "relations",
        "with_from",
        "references",
        "interacting_taxa",
        "extensions",
        "isoforms",
    ):
        for row in pq.read_table(folder / f"{name}.parquet").to_pylist():
            assert _bits(row) & ~keys[tuple(row[c] for c in columns)] == 0, (name, row)
    for row in pq.read_table(folder / "gaf_presence.parquet").to_pylist():
        assert _bits(row, "any_row_low", "any_row_high") & ~_bits(row, "set_low", "set_high") == 0


def test_a_side_row_outside_its_key_refuses_the_store(tmp_path: Path) -> None:
    specs = scenario_specs()
    listed = with_companions(write_snapshot_list(tmp_path, 194, specs), specs, scenario_extras())
    companion = Path(json.loads(listed.read_text(encoding="utf-8"))["snapshots"][0]["companion"])
    extras = pq.read_table(companion / "row_extras.parquet")
    stray = {name: [extras.column(name)[0].as_py()] for name in extras.column_names}
    stray.update(go_id=["GO:0016787"], code=["IDA"], extension=[""], isoform=["UniProtKB:P11111-9"])
    pq.write_table(
        pa.concat_tables([extras, pa.table(stray, schema=extras.schema)]),
        companion / "row_extras.parquet",
    )
    record = json.loads((companion / "companion.json").read_text(encoding="utf-8"))
    record["files"]["row_extras.parquet"] = file_sha256(companion / "row_extras.parquet")
    (companion / "companion.json").write_text(json.dumps(record), encoding="utf-8")
    _, manifest = build_from(tmp_path, listed)
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["side_rows_outside_their_keys"] == {"isoforms.parquet": 1}
