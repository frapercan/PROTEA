"""A store of format 2 reads a companion only when it is its photo's (ontology and annotation
history, sections 4.3 and 4.4; invariants 36, 38, 39 and 41).

Every refusal of :func:`protea.core.knowledge_presence.companions.verified_companion` is a
mutation of one scenario companion that the build must refuse by name before it reads a
row: another GAF, another photo, an alignment or a census that failed, a census without the
with/from items of the mapping codes, another file set, a file that does not hash as its
record says, no companion at all. So are the declared list's own refusals (a format that is
not 1 or 2, a format-2 list without an any-row list or with a snapshot that names no
companion), an any-row file whose paired bits are not the photo's Swiss-Prot, and a side
reader asked for a store of format 1.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from protea.core.cut_photo.companion_records import presence_file, presence_record
from protea.core.knowledge_presence import read, side_read
from protea.core.knowledge_presence.manifest import file_sha256
from protea.core.knowledge_presence.snapshots import StoreRefused, read_list_header
from tests.helpers.presence_companions import scenario_list
from tests.helpers.presence_photos import build_from, scenario_specs, write_snapshot_list

Mutation = Callable[[Path], None]


def _companion_of(listed: Path, release: int) -> Path:
    declared = json.loads(listed.read_text(encoding="utf-8"))
    (entry,) = [e for e in declared["snapshots"] if int(e["release"]) == release]
    return Path(entry["companion"])


def _rewrite(path: Path, change: Callable[[dict[str, Any]], None]) -> None:
    record = json.loads(path.read_text(encoding="utf-8"))
    change(record)
    path.write_text(json.dumps(record), encoding="utf-8")


def _record(change: Callable[[dict[str, Any]], None]) -> Mutation:
    return lambda folder: _rewrite(folder / "companion.json", change)


def _set(*path: str, value: Any) -> Callable[[dict[str, Any]], None]:
    def change(record: dict[str, Any]) -> None:
        held = record
        for name in path[:-1]:
            held = held[name]
        held[path[-1]] = value

    return change


def _drop(*path: str) -> Callable[[dict[str, Any]], None]:
    def change(record: dict[str, Any]) -> None:
        held = record
        for name in path[:-1]:
            held = held[name]
        del held[path[-1]]

    return change


def _other_bytes(folder: Path) -> None:
    """``entries.parquet`` rewritten with the same rows and other bytes, its record kept."""
    path = folder / "entries.parquet"
    pq.write_table(pq.read_table(path), path, compression="gzip")


def _any_row_file_of_another_hash(folder: Path) -> None:
    _rewrite(
        folder / presence_record("lattice"),
        _set("files", presence_file("lattice"), value="2" * 64),
    )


def _no_companion(folder: Path) -> None:
    (folder / "companion.json").unlink()


MUTATIONS: dict[str, tuple[Mutation, str]] = {
    "another GAF": (_record(_set("gaf_sha256", value="0" * 64)), "read the GAF"),
    "another photo": (
        _record(_set("photo", "manifest_sha256", value="1" * 64)),
        "written beside another photo",
    ),
    "an alignment that failed": (
        _record(_set("alignment", "equal", value=False)),
        r"invariant 38",
    ),
    "a census that does not sum": (
        _record(_set("census", "every_table_sums_to_the_data_lines", value=False)),
        r"invariant 39",
    ),
    "a census whose members are not the photo's": (
        _record(_set("census", "member_rows_equal_the_photo_rows", value=False)),
        r"invariant 39",
    ),
    "a census without the mapping codes' items": (
        _record(_drop("census", "with_from_items_by_mapping_code")),
        "with/from items of each mapping code",
    ),
    "another file set": (_record(_drop("files", "census.parquet")), "records the files"),
    "a file recorded with another hash": (
        _record(_set("files", "entries.parquet", value="3" * 64)),
        "entries.parquet does not hash as its record says",
    ),
    "a file rewritten after its record": (
        _other_bytes,
        "entries.parquet does not hash as its record says",
    ),
    "an any-row file recorded with another hash": (
        _any_row_file_of_another_hash,
        "does not hash as its record says",
    ),
    "no companion manifest": (_no_companion, "does not exist"),
}


@pytest.mark.parametrize("name", sorted(MUTATIONS))
def test_a_store_refuses_a_companion_that_is_not_its_photos(tmp_path: Path, name: str) -> None:
    listed = scenario_list(tmp_path)
    mutate, message = MUTATIONS[name]
    mutate(_companion_of(listed, 172))
    with pytest.raises(StoreRefused, match=message):
        build_from(tmp_path, listed)


def test_an_any_row_file_whose_paired_bits_are_not_the_photos_is_refused(
    tmp_path: Path,
) -> None:
    listed = scenario_list(tmp_path)
    folder = _companion_of(listed, 172)
    path = folder / presence_file("lattice")
    table = pq.read_table(path)
    paired = table.column("paired_swissprot").to_pylist()
    paired[0] = not paired[0]
    index = table.schema.get_field_index("paired_swissprot")
    table = table.set_column(index, "paired_swissprot", pa.array(paired, pa.bool_()))
    pq.write_table(table, path)
    _rewrite(
        folder / presence_record("lattice"),
        _set("files", presence_file("lattice"), value=file_sha256(path)),
    )
    with pytest.raises(StoreRefused, match="marks accessions paired"):
        build_from(tmp_path, listed)


def _declared(tmp_path: Path, change: Callable[[dict[str, Any]], None]) -> Path:
    listed = scenario_list(tmp_path)
    _rewrite(listed, change)
    return listed


def _bare_snapshot(declared: dict[str, Any]) -> None:
    del declared["snapshots"][2]["companion"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (_set("format", value=3), "asks for format 3"),
        (_set("format", value=True), "asks for format True"),
        (_drop("presence_list"), "names no any-row list"),
        (_set("presence_list", value=""), "names no any-row list"),
        (_bare_snapshot, r"snapshots \[183\] name no companion"),
    ],
    ids=["format three", "format true", "no any-row list", "an empty any-row list", "bare"],
)
def test_a_declared_list_of_format_two_is_refused_when_incomplete(
    tmp_path: Path, change: Callable[[dict[str, Any]], None], message: str
) -> None:
    with pytest.raises(StoreRefused, match=message):
        read_list_header(_declared(tmp_path, change))


def test_a_list_that_names_no_format_is_of_format_one(tmp_path: Path) -> None:
    header = read_list_header(write_snapshot_list(tmp_path, 194, scenario_specs()))
    assert (header.format, header.presence_list) == (1, "")


def test_the_side_readers_refuse_a_store_of_format_one(tmp_path: Path) -> None:
    folder, manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 194, scenario_specs()))
    assert manifest["format"] == 1
    store = read.open_store(folder)
    readers: list[Callable[[], object]] = [
        lambda: side_read.side_state(store, 194, ["P11111"]),
        lambda: side_read.other_objects_at(store, 194),
        lambda: side_read.applied_mappings_at(store, 194),
        lambda: side_read.census_at(store, 194),
        lambda: side_read.whole_tables_at(store, 194),
    ]
    for reader in readers:
        with pytest.raises(ValueError, match="is of format 1: it holds no side table"):
            reader()


def test_a_whole_table_digest_does_not_depend_on_the_row_groups(tmp_path: Path) -> None:
    """The digests an instance view compares are the rows' in order, read batch by batch,
    whatever the row groups of the file they are read from."""
    folder, _ = build_from(tmp_path, scenario_list(tmp_path))
    store = read.open_store(folder)
    before = side_read.whole_tables_at(store, 172)
    path = folder / "census.parquet"
    table = pq.read_table(path)
    assert table.num_rows > 2
    pq.write_table(table, tmp_path / "census-in-groups-of-two.parquet", row_group_size=2)
    regrouped = tmp_path / "census-in-groups-of-two.parquet"
    assert pq.ParquetFile(regrouped).metadata.num_row_groups > 1
    at = pc.equal(table.column("snapshot"), pa.scalar(1, pa.uint8()))
    keep = side_read._at_snapshot(1)
    found = side_read._digest(regrouped, keep, ("snapshot",))
    assert found == before["census"]
    assert found["rows"] == int(pc.sum(pc.cast(at, pa.int64())).as_py())
