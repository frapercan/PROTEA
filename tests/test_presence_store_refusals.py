"""What the store refuses: repeats, a disorder, too many snapshots, a tampered photo,
tampered side tables, a key with two channels and a photo whose own row counts disagree.

Refused inputs raise :class:`protea.core.knowledge_presence.snapshots.StoreRefused`
before anything is written; refusals found while building are recorded in a manifest
whose status is ``refused``, which :func:`protea.core.knowledge_presence.read.open_store`
opens only when asked.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import read, snapshots
from protea.core.knowledge_presence.manifest import StoreUnverified
from protea.core.knowledge_presence.snapshots import StoreRefused
from tests.helpers.presence_photos import (
    P1,
    P4,
    PhotoSpec,
    build_from,
    scenario_specs,
    write_snapshot_list,
)


def _photo_json(snapshot_list: Path, index: int) -> Path:
    entry = json.loads(snapshot_list.read_text())["snapshots"][index]
    return Path(entry["photo"]) / "photo.json"


def _edit(path: Path, change: object) -> None:
    photo = json.loads(path.read_text())
    change(photo)  # type: ignore[operator]
    path.write_text(json.dumps(photo))


def test_two_snapshots_of_one_release_are_refused(tmp_path: Path) -> None:
    specs = scenario_specs()[:2]
    specs[1] = replace(specs[1], release=160)
    with pytest.raises(StoreRefused, match="share a release"):
        build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))


def test_two_byte_identical_gafs_are_refused(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    first = json.loads(_photo_json(snapshot_list, 0).read_text())["sources"]["goa"]["sha256"]
    _edit(_photo_json(snapshot_list, 1), lambda p: p["sources"]["goa"].update(sha256=first))
    with pytest.raises(StoreRefused, match="share a gaf_sha256"):
        build_from(tmp_path, snapshot_list)


def test_two_snapshots_of_one_goa_date_are_refused(tmp_path: Path) -> None:
    specs = scenario_specs()[:2]
    specs[1] = replace(specs[1], goa_date=specs[0].goa_date)
    with pytest.raises(StoreRefused, match="share a goa_date"):
        build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))


def test_releases_out_of_date_order_are_refused(tmp_path: Path) -> None:
    specs = scenario_specs()[:2]
    specs[1] = replace(specs[1], goa_date=date(2016, 6, 1), uniprot_published=date(2016, 5, 1))
    with pytest.raises(StoreRefused, match="order"):
        build_from(tmp_path, write_snapshot_list(tmp_path, 194, specs))


def test_more_snapshots_than_two_words_hold_are_refused(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs()[:1])
    mark, (source,) = snapshots.read_snapshot_list(snapshot_list)
    one = snapshots.resolve(source, mark)
    many = [
        replace(one, release=i, goa_date=one.goa_date + timedelta(days=i), gaf_sha256=str(i))
        for i in range(snapshots.MAX_SNAPSHOTS + 1)
    ]
    with pytest.raises(StoreRefused, match="presence words"):
        snapshots.ordered(many)
    assert len(snapshots.ordered(many[:-1])) == snapshots.MAX_SNAPSHOTS


def test_a_tampered_photo_file_is_refused(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    rows = _photo_json(snapshot_list, 1).parent / "rows.parquet"
    table = pq.read_table(rows)
    pq.write_table(table.slice(1), rows)
    with pytest.raises(StoreRefused, match="its photo records"):
        build_from(tmp_path, snapshot_list)


def test_a_tampered_secondaries_file_is_refused(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    tables = _photo_json(snapshot_list, 2).parent / "secondaries.tsv"
    tables.write_text(tables.read_text() + f"{P4}\tQ99999\n")
    with pytest.raises(StoreRefused, match="hashes to"):
        build_from(tmp_path, snapshot_list)


def _rewrite_rows(photo_json: Path, table: pa.Table) -> None:
    rows = photo_json.parent / "rows.parquet"
    pq.write_table(table, rows)
    digest = hashlib.sha256(rows.read_bytes()).hexdigest()
    channels = table.column("channel").to_pylist()

    def change(photo: dict) -> None:
        photo["outputs"]["rows.parquet"] = digest
        photo["counts"]["rows"] = {
            "member_rows": len(channels),
            **{f"member_rows_{c}": channels.count(c) for c in sorted(set(channels))},
        }

    _edit(photo_json, change)


def test_a_key_with_two_channels_refuses_the_store(tmp_path: Path) -> None:
    rows = [
        (P1, "GO:0006412", "", "IDA", "PMID:1", "", "UniProt"),
        (P1, "GO:0006412", "", "IDA", "PMID:2", "", "UniProt"),
    ]
    spec = PhotoSpec(160, date(2016, 11, 1), rows, swissprot={P1: "a" * 32})
    snapshot_list = write_snapshot_list(tmp_path, 194, [spec])
    photo_json = _photo_json(snapshot_list, 0)
    table = pq.read_table(photo_json.parent / "rows.parquet")
    channel = table.schema.get_field_index("channel")
    _rewrite_rows(photo_json, table.set_column(channel, "channel", pa.array(["truth", "curated"])))
    folder, manifest = build_from(tmp_path, snapshot_list)
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["keys_with_two_channels"] == 1
    with pytest.raises(StoreUnverified, match="refused"):
        read.open_store(folder)
    assert read.open_store(folder, allow_refused=True).mark == 194


@pytest.mark.parametrize("recorded", ["more", "none"])
def test_a_photo_whose_row_counts_disagree_is_refused(tmp_path: Path, recorded: str) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())

    def change(photo: dict) -> None:
        if recorded == "none":
            del photo["counts"]
        else:
            photo["counts"]["rows"]["member_rows_truth"] += 1

    _edit(_photo_json(snapshot_list, 1), change)
    _, manifest = build_from(tmp_path, snapshot_list)
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["photo_row_counts_differ"] == [172]
    assert manifest["refusals"]["photos_not_reproduced"] == []
    (record,) = [s for s in manifest["snapshots"] if s["release"] == 172]
    assert record["rows_match_photo"] is False
