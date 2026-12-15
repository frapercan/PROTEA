"""A slice is read from the row groups that can hold its accessions, and nothing is lost.

``read_slice`` reads a file's rows of some accessions. It skips a row group whose least and
greatest accession bracket none of them, reads a group without statistics, and returns the
rows a filter over the whole file returns, in the same order, whether the file is sorted by
accession or not.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import read, spill, view
from protea.core.knowledge_presence import store as store_module
from protea.core.knowledge_presence.reduce import KEYS_SCHEMA
from tests.helpers.presence_photos import scenario_store


def _file(path: Path, accessions: list[str], group: int, statistics: bool = True) -> Path:
    table = pa.table(
        {
            "accession": accessions,
            "n": list(range(len(accessions))),
            "secondary_of": [[a.lower()] if i % 3 == 0 else [] for i, a in enumerate(accessions)],
        }
    )
    pq.write_table(table, path, row_group_size=group, write_statistics=statistics)
    return path


def _whole(path: Path, wanted: list[str]) -> list[dict[str, object]]:
    return pq.read_table(path, filters=[("accession", "in", wanted)]).to_pylist()


SORTED = sorted(f"P{i:05d}" for i in range(0, 600, 3) for _ in range(2))


@pytest.mark.parametrize(
    "wanted",
    [
        ["P00030"],
        ["P00030", "P00033", "P00300", "P00597"],
        ["P00000", "P00597"],
        ["A00000", "P00031", "Z99999"],
        ["P00031"],
        SORTED[::7],
    ],
    ids=["one", "spread", "both-ends", "outside", "absent", "many"],
)
def test_a_sorted_file_gives_the_whole_files_rows(tmp_path: Path, wanted: list[str]) -> None:
    path = _file(tmp_path / "keys.parquet", SORTED, group=25)
    assert store_module._filtered(path, wanted) == _whole(path, wanted)


def test_only_the_groups_that_can_hold_a_slice_are_read(tmp_path: Path) -> None:
    path = _file(tmp_path / "keys.parquet", SORTED, group=25)
    file = pq.ParquetFile(path)
    assert file.metadata.num_row_groups == 16
    assert store_module._row_groups_holding(file, ["P00030"]) == [0]
    assert store_module._row_groups_holding(file, ["P00031"]) == [0]
    assert store_module._row_groups_holding(file, ["A00000", "Z99999"]) == []
    assert store_module._row_groups_holding(file, ["P00000", "P00597"]) == [0, 15]


def test_an_unsorted_file_gives_the_whole_files_rows(tmp_path: Path) -> None:
    shuffled = SORTED[1::2] + SORTED[::2]
    path = _file(tmp_path / "members.parquet", shuffled, group=40)
    wanted = ["P00003", "P00300", "P00594"]
    assert store_module._filtered(path, wanted) == _whole(path, wanted)


def test_a_group_without_statistics_is_read(tmp_path: Path) -> None:
    path = _file(tmp_path / "keys.parquet", SORTED, group=25, statistics=False)
    file = pq.ParquetFile(path)
    assert store_module._row_groups_holding(file, ["P00030"]) == list(range(16))
    assert store_module._filtered(path, ["P00030"]) == _whole(path, ["P00030"])


def test_no_accessions_read_nothing(tmp_path: Path) -> None:
    path = _file(tmp_path / "keys.parquet", SORTED, group=25)
    assert store_module._filtered(path, []) == []


def test_repeated_and_unordered_accessions_read_each_row_once(tmp_path: Path) -> None:
    path = _file(tmp_path / "keys.parquet", SORTED, group=25)
    wanted = ["P00300", "P00030", "P00300"]
    assert store_module._filtered(path, wanted) == _whole(path, sorted(set(wanted)))


def test_a_list_column_before_the_accession_does_not_shift_its_statistics(
    tmp_path: Path,
) -> None:
    table = pa.table(
        {
            "secondary_of": [[a.lower(), a] for a in SORTED],
            "accession": SORTED,
        }
    )
    path = tmp_path / "members.parquet"
    pq.write_table(table, path, row_group_size=25)
    assert store_module._row_groups_holding(pq.ParquetFile(path), ["P00597"]) == [15]
    assert store_module._filtered(path, ["P00597"]) == _whole(path, ["P00597"])


def test_a_file_without_row_groups_reads_nothing(tmp_path: Path) -> None:
    path = tmp_path / "keys.parquet"
    writer = spill.RowGroups(path, KEYS_SCHEMA, rows=3)
    writer.close()
    assert pq.ParquetFile(path).metadata.num_row_groups == 0
    assert store_module._filtered(path, ["P00030"]) == []


def test_a_slice_spread_over_the_file_holds_one_group_at_a_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _file(tmp_path / "keys.parquet", SORTED, group=25)
    read_groups: list[object] = []
    original = pq.ParquetFile.read_row_group

    def one_group(self: pq.ParquetFile, i: int, *args: object, **kwargs: object) -> pa.Table:
        read_groups.append(i)
        return original(self, i, *args, **kwargs)

    def refused(*_args: object, **_kwargs: object) -> pa.Table:
        raise AssertionError("a slice never reads several groups in one call")

    monkeypatch.setattr(pq.ParquetFile, "read_row_group", one_group)
    monkeypatch.setattr(pq.ParquetFile, "read_row_groups", refused)
    monkeypatch.setattr(pq.ParquetFile, "read", refused)
    wanted = SORTED[::25]
    assert store_module._filtered(path, wanted) == _whole(path, wanted)
    assert read_groups == list(range(16))


@pytest.fixture()
def stores(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[read.Store, read.Store]:
    """The scenario's store as the builder writes it, and again in row groups of 3 rows."""
    one, _ = scenario_store(tmp_path / "one")
    monkeypatch.setattr(spill.RowGroups.__init__, "__defaults__", (3,))
    many, _ = scenario_store(tmp_path / "many")
    return read.open_store(one), read.open_store(many)


def test_the_built_files_in_small_groups_give_the_whole_files_rows(stores) -> None:
    _one, many = stores
    members = pq.read_table(many.folder / "members.parquet").column("accession").to_pylist()
    everyone = sorted(set(members))
    # The scenario holds no support rows, so its support file has no row group at all.
    groups = {"keys": 2, "members": 2, "support": 0}
    for name, least in groups.items():
        path = many.folder / f"{name}.parquet"
        assert pq.ParquetFile(path).metadata.num_row_groups >= least, name
        for wanted in (everyone[:2], everyone[2:5], everyone[::2], everyone, ["Z99999"]):
            assert store_module._filtered(path, wanted) == _whole(path, wanted), (name, wanted)


def test_the_readers_on_small_groups_equal_the_readers_on_one_group(stores, tmp_path: Path) -> None:
    one, many = stores
    for release in (160, 183, 194):
        sample = view.sample_accessions(one, release, 2000)
        assert sample == view.sample_accessions(many, release, 2000)
        obo = tmp_path / "one" / "obo" / f"{release}.obo"
        assert view.reader_outputs(one, release, sample, obo) == view.reader_outputs(
            many, release, sample, obo
        )
