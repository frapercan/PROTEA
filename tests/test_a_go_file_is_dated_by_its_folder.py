"""Invariant 31: dated by the folder and by the file, never after the snapshot.

Every GO file kind read is dated by its archive folder and by its own internal date or
version, recorded as written and parsed where it can be. The folder date and every parsed
internal date must be at or before the GOA date of the earliest snapshot the release pairs
with, or the build refuses. A header a day after its folder is accepted when still before
the GOA date; an unparseable date is recorded, not refused; a file with no internal date is
counted ``trusted_by_folder``; ``latest_datum_date`` is the later of folder and internal
date.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from protea.core.ontology_history.dating import (
    GoFileRefused,
    file_dating,
    graph_version_texts,
    header_comment_lines,
    refuse_after,
)
from protea.core.ontology_history.obo import obo_facts
from tests.helpers.ontology_history import (
    FOLDERS,
    scenario_store,
    write_archive,
    write_release_list,
)

FOLDER = date(2019, 11, 1)
GOA = date(2019, 11, 12)


def _obo_dating(*header: str) -> object:
    read = obo_facts([*header, "", "[Term]", "id: GO:0000001"], 0)
    texts = [v for tag, v in read.header if tag in ("data-version", "date", "import", "remark")]
    return file_dating("go_obo", FOLDER, texts)


@pytest.mark.parametrize(
    ("header", "status", "parsed"),
    [
        (("format-version: 1.2", "date: 31:10:2019 11:21"), "dated", [date(2019, 10, 31)]),
        (("data-version: 2012-08-32",), "unparseable", []),
        (("data-version: 2013-05-32",), "unparseable", []),
        (("data-version: releases/2019-11-02",), "dated", [date(2019, 11, 2)]),
        (("data-version: 2013-02-28",), "dated", [date(2013, 2, 28)]),
        (("format-version: 1.2",), "trusted_by_folder", []),
        (("data-version: go/releases/2019-11-01/extensions/go-plus.owl",), "dated", [FOLDER]),
    ],
)
def test_a_go_file_is_dated_by_its_folder(
    header: tuple[str, ...], status: str, parsed: list[date]
) -> None:
    dating = _obo_dating(*header)
    assert dating.status == status
    assert list(dating.parsed) == parsed
    assert dating.latest_datum_date == max([FOLDER, *parsed])
    refuse_after(dating, GOA, "the file")


def test_a_header_a_day_after_its_folder_is_read_and_dates_the_datum() -> None:
    dating = _obo_dating("data-version: releases/2019-11-02")
    assert dating.latest_datum_date == date(2019, 11, 2)
    refuse_after(dating, GOA, "go-basic of 194")


@pytest.mark.parametrize(
    "dating",
    [
        file_dating("go_obo", date(2019, 11, 13), []),
        file_dating("go_obo", FOLDER, ["data-version: releases/2019-11-13"]),
        file_dating(
            "go_plus_json",
            FOLDER,
            graph_version_texts(
                [{"version": "http://purl.obolibrary.org/obo/go/releases/2019-11-20/go-plus.owl"}]
            ),
        ),
        file_dating(
            "mapping:ec2go",
            FOLDER,
            header_comment_lines(["! Generated on 2019-11-14T07:53Z from the ontology 'go'"]),
        ),
        file_dating(
            "go_plus_obo",
            FOLDER,
            ["import: http://purl.obolibrary.org/obo/ncbitaxon/releases/2019-12-01/x.owl"],
        ),
        file_dating(
            "go_references",
            FOLDER,
            header_comment_lines(["!date: 2019-11-15", "", "go_ref_id: GO_REF:0000002"]),
        ),
    ],
)
def test_a_file_dated_after_its_snapshot_is_refused(dating: object) -> None:
    with pytest.raises(GoFileRefused):
        refuse_after(dating, GOA, "the file")  # type: ignore[arg-type]


def test_a_mapping_version_line_is_read_as_written() -> None:
    lines = header_comment_lines(
        ["!version date: 2010/10/16 07:10:24", "!description: a map", "EC:1 > GO:x ; GO:0000001"]
    )
    assert lines == ["!version date: 2010/10/16 07:10:24"]
    dating = file_dating("mapping:interpro2go", FOLDER, lines)
    assert dating.written == ("2010/10/16",) and dating.parsed == (date(2010, 10, 16),)
    rhea = file_dating("mapping:rhea2go", FOLDER, ["! date: $Date: 2012/06/01 00:25:54 $"])
    assert rhea.parsed == (date(2012, 6, 1),)


def test_the_store_records_the_dating_of_every_file(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    kinds = {d["kind"] for d in manifest["dating"]}
    assert {"go_obo", "go_basic", "go_plus_obo", "go_plus_json", "go_references"} <= kinds
    assert {"mapping:ec2go", "mapping:spkw2go", "mapping:uniprotkb_kw2go"} <= kinds
    catalogue = [d for d in manifest["dating"] if d["kind"] == "go_references"]
    assert [d["status"] for d in catalogue] == ["trusted_by_folder"]


def test_a_store_refuses_a_go_file_dated_after_its_snapshot(tmp_path: Path) -> None:
    write_archive(tmp_path / "archive")
    obo = tmp_path / "archive" / "2016-01-01" / "go.obo"
    obo.write_text(
        obo.read_text(encoding="utf-8").replace("releases/2015-12-30", "releases/2016-01-13"),
        encoding="utf-8",
    )
    write_release_list(tmp_path / "list.tsv")
    code, folder = scenario_store(tmp_path)
    assert code == 2 and folder is None


def test_a_stale_go_plus_source_is_recorded_beside_its_folder(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path / "fresh")
    assert code == 0 and folder is not None
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["stale_plus_sources"] == []
    assert [r["plus_file_dates"] for r in manifest["releases"]] == [
        {},
        {"obo": "2016-02-01"},
        {"json": "2016-03-01", "obo": "2016-03-01"},
        {"json": "2016-04-01"},
    ]
    # go-plus.obo of 2016-03-01 not regenerated: it still says 2016-01-15, before the
    # previous paired folder. Read as the plus source all the same, and flagged.
    write_archive(tmp_path / "archive")
    plus = tmp_path / "archive" / FOLDERS[2] / "go-plus.obo"
    text = plus.read_text(encoding="utf-8")
    assert text.count("releases/2016-03-01/") == 1
    plus.write_text(text.replace("releases/2016-03-01/", "releases/2016-01-15/"), encoding="utf-8")
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["stale_plus_sources"] == [FOLDERS[2]]
    release = manifest["releases"][2]
    assert release["plus_source"] == "obo" and release["plus_source_stale"]
    assert release["plus_file_dates"] == {"json": "2016-03-01", "obo": "2016-01-15"}
    assert release["plus_source_lag_days"] == 46
