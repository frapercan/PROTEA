"""Invariant 39: the census counts every line.

The companion's census (ontology and annotation history, section 4.3) counts every data
line of the GAF, members or not, other databases and short lines included, once in each of
its tables, and never reads the date column; its member rows are the photo's rows.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.cut_photo.companion import GafRead, companion_pass
from protea.core.cut_photo.companion_tables import CENSUS_TABLES
from tests.helpers.companion_photos import gaf_lines, write_photo


def _census(tmp_path: Path, lines: list[str]) -> tuple[dict, list[dict]]:
    photo = tmp_path / "photos" / "142"
    sha = write_photo(photo, lines)
    record = companion_pass(
        iter(lines),
        photo=photo,
        out=photo / "companion",
        read=GafRead(142, sha, "r"),
    )
    return record, pq.read_table(photo / "companion" / "census.parquet").to_pylist()


def test_every_census_table_sums_to_the_data_lines(tmp_path: Path) -> None:
    lines = gaf_lines()
    record, census = _census(tmp_path, lines)
    data_lines = sum(1 for line in lines if line.strip() and not line.startswith("!"))
    assert record["counts"]["data_lines"] == data_lines == 13
    sums: Counter[str] = Counter()
    for entry in census:
        sums[entry["table"]] += entry["rows"]
    assert set(sums) == set(CENSUS_TABLES)
    assert all(n == data_lines for n in sums.values()), sums
    assert record["census"]["every_table_sums_to_the_data_lines"]


def test_the_census_member_rows_are_the_photos_rows(tmp_path: Path) -> None:
    record, census = _census(tmp_path, gaf_lines())
    members = {e["key_1"]: e["rows"] for e in census if e["table"] == "member"}
    assert members == {"member": 9, "not_member": 4}
    assert pq.read_metadata(tmp_path / "photos" / "142" / "rows.parquet").num_rows == 9
    assert record["census"]["member_rows_equal_the_photo_rows"]


def test_the_census_names_every_value_class(tmp_path: Path) -> None:
    _, census = _census(tmp_path, gaf_lines())
    table = {(e["table"], e["key_1"]): e["rows"] for e in census}
    assert table[("database", "UniProtKB")] == 11
    assert table[("database", "ComplexPortal")] == table[("database", "RNAcentral")] == 1
    assert table[("reference_class", "GO_REF:0000002")] == 7
    assert table[("reference_class", "publication")] == 5
    assert table[("extension_relations", "part_of")] == 2
    assert table[("with_from_prefixes", "PANTHER|UniProtKB")] == 1
    assert table[("columns", "15")] == 1
    joint = {
        (e["key_1"], e["key_2"], e["key_3"], e["key_4"]): e["rows"]
        for e in census
        if e["table"] == "code_by_assigner_by_reference_class_by_member"
    }
    assert joint[("IEA", "UniProt", "GO_REF:0000002", "not_member")] == 3


def test_the_census_never_reads_the_date(tmp_path: Path) -> None:
    lines = gaf_lines()
    _census(tmp_path / "a", lines)
    shuffled = [line.replace("\t2015", "\t1999") for line in lines]
    _census(tmp_path / "b", shuffled)
    first = tmp_path / "a" / "photos" / "142" / "companion" / "census.parquet"
    second = tmp_path / "b" / "photos" / "142" / "companion" / "census.parquet"
    assert first.read_bytes() == second.read_bytes()
