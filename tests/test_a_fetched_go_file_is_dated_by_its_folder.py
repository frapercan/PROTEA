"""Invariant 31 at the fetch: dated by the folder and by the file, never after the snapshot.

Every GO history source read (ontology and annotation history, section 2.7, widened by the
critique's issue 8) is dated by its release folder and by its own dates: an obo header's
data-version in any of GO's forms and its 'date:' line, go-plus's imports, the obo-graph
JSON's version metadata, a mapping file's version lines. Any of them after the snapshot's
GOA date refuses the file; a date that does not parse is recorded, not refused; a file with
no date of its own is trusted by its folder; the latest datum date is the later of the
folder's and the file's. The login node's download applies the rule and removes a refused
file; the store's reader of an obo file falls back to the folder date instead of failing.
"""

from __future__ import annotations

import subprocess
from datetime import date
from pathlib import Path

import pytest

from protea.core.cut_photo.go_file_dates import (
    GoFileRefused,
    check_go_file,
    date_go_file,
    kind_of,
)
from protea.core.knowledge_presence.ontology_files import (
    OboRefused,
    data_version,
    read_data_version,
)

ROOT = Path(__file__).resolve().parents[1]
FETCH = ROOT / "deploy" / "cluster" / "fetch_source.sh"
GO_PLUS_IMPORT = (
    "remark: Includes Ontology(OntologyID(OntologyIRI(<http://purl.obolibrary.org/obo/go/"
    "extensions/chebi_import.owl>) VersionIRI(<http://purl.obolibrary.org/obo/go/releases/"
    "{0}/extensions/chebi_import.owl>)))"
)


def _file(folder: Path, name: str, text: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def _obo(header: str) -> str:
    return f"format-version: 1.2\n{header}\n\n[Term]\nid: GO:0000001\n"


@pytest.mark.parametrize(
    ("header", "written", "parsed"),
    [
        ("data-version: releases/2016-10-29", "2016-10-29", date(2016, 10, 29)),
        ("data-version: 2013-10-31", "2013-10-31", date(2013, 10, 31)),
        (
            "data-version: go/releases/2016-04-01/extensions/go-plus.owl",
            "2016-04-01",
            date(2016, 4, 1),
        ),
        ("data-version: 2013-05-32", "2013-05-32", None),
        ("data-version: 2012-08-32", "2012-08-32", None),
        ("date: 31:05:2011 11:21", "2011-05-31", date(2011, 5, 31)),
    ],
)
def test_each_form_of_an_obo_header_is_read_as_written(
    tmp_path: Path, header: str, written: str, parsed: date | None
) -> None:
    path = _file(tmp_path / "2016-11-01", "go.obo", _obo(header))
    dating = date_go_file(path, "obo", date(2016, 11, 1))
    assert [(d.written, d.parsed) for d in dating.internal] == [(written, parsed)]
    assert not dating.trusted_by_folder


def test_a_header_that_does_not_parse_is_recorded_not_refused(tmp_path: Path) -> None:
    path = _file(tmp_path / "2013-06-01", "go-basic.obo", _obo("data-version: 2013-05-32"))
    dating = check_go_file(path, "obo", date(2013, 6, 1), date(2013, 7, 9))
    assert dating.internal[0].parsed is None
    assert dating.latest_datum_date == date(2013, 6, 1)
    assert "INTERNAL_DATE data-version 2013-05-32 unparseable" in dating.lines()


def test_a_header_a_day_after_its_folder_is_accepted_and_dates_the_datum(tmp_path: Path) -> None:
    """Release 194: the folder 2019-11-01 holds releases/2019-11-02, before its GOA date."""
    path = _file(tmp_path / "2019-11-01", "go-basic.obo", _obo("data-version: releases/2019-11-02"))
    dating = check_go_file(path, "obo", date(2019, 11, 1), date(2019, 11, 18))
    assert dating.latest_datum_date == date(2019, 11, 2)


def test_a_file_without_a_date_of_its_own_is_trusted_by_its_folder(tmp_path: Path) -> None:
    path = _file(
        tmp_path / "2019-03-10",
        "GO.references",
        "!\n! Gene Ontology Reference Collection\n!\nGO_REF: GO_REF:0000001\n",
    )
    dating = check_go_file(path, "references", date(2019, 3, 10), date(2019, 4, 1))
    assert dating.trusted_by_folder
    assert dating.lines()[-2:] == ["DATED_BY trusted_by_folder", "LATEST_DATUM_DATE 2019-03-10"]


@pytest.mark.parametrize(
    ("kind", "name", "text", "said"),
    [
        ("obo", "go.obo", _obo("data-version: releases/2022-11-03"), "data-version 2022-11-03"),
        (
            "obo",
            "go-plus.obo",
            _obo("data-version: 2016-04-01\n" + GO_PLUS_IMPORT.format("2022-11-03")),
            "remark 2022-11-03",
        ),
        (
            "json",
            "go-plus.json",
            '{\n "graphs" : [ {\n  "nodes" : [ ],\n  "meta" : {\n   "version" : '
            '"http://purl.obolibrary.org/obo/go/releases/2022-11-03/extensions/go-plus.json"\n  }\n } ]\n}\n',
            "version 2022-11-03",
        ),
        (
            "json",
            "go-plus.json",
            '{"meta": {"basicPropertyValues": [{"pred": "http://www.w3.org/2002/07/owl#versionInfo",\n'
            ' "val": "2022-11-03"}]}}\n',
            "version 2022-11-03",
        ),
        (
            "mapping",
            "interpro2go",
            "!version date: 2022/11/03 07:10:24\n!\nInterPro:IPR1 > GO:x ; GO:0000001\n",
            "version line 2022-11-03",
        ),
        (
            "mapping",
            "ec2go",
            "! version: $Revision: 1.2 $\n! date: $Date: 2022/11/03 00:45:51 $\nEC:1 > GO:y ; GO:1\n",
            "version line 2022-11-03",
        ),
        (
            "mapping",
            "rhea2go",
            "!Generated on 2022-11-03 using data version 'releases/2022-11-03'\nRHEA:1 > GO:z ; GO:1\n",
            "version line 2022-11-03",
        ),
    ],
)
def test_any_date_of_its_own_after_the_snapshot_refuses_the_file(
    tmp_path: Path, kind: str, name: str, text: str, said: str
) -> None:
    path = _file(tmp_path / "2022-07-01", name, text)
    with pytest.raises(GoFileRefused, match=said):
        check_go_file(path, kind, date(2022, 7, 1), date(2022, 9, 16))


#: The first line of nine external2go files of GO's folder 2019-05-09 (ec2go among them), as
#: the archive holds it: generated the day after the folder, which is release 188's GOA date.
GENERATED_THE_DAY_AFTER = (
    "! Generated on 2019-05-10T00:02Z from the ontology 'go' with data version: "
    "'releases/2019-05-09'"
)


def test_a_mapping_generated_the_day_after_its_goa_date_is_refused(tmp_path: Path) -> None:
    """Release 188 (GOA 2019-05-09) cannot pair with 2019-05-09; it pairs with 2019-04-17."""
    text = f"{GENERATED_THE_DAY_AFTER}\n!\nEC:1 > GO:oxidoreductase activity ; GO:0016491\n"
    path = _file(tmp_path / "2019-05-09", "ec2go", text)
    with pytest.raises(GoFileRefused, match="2019-05-10 is after 2019-05-09"):
        check_go_file(path, "mapping", date(2019, 5, 9), date(2019, 5, 9))
    # A day later the same file is read, dated by its generation.
    dating = check_go_file(path, "mapping", date(2019, 5, 9), date(2019, 5, 10))
    assert dating.latest_datum_date == date(2019, 5, 10)


def test_a_folder_after_the_snapshot_refuses_the_file(tmp_path: Path) -> None:
    path = _file(tmp_path / "2022-11-03", "go.obo", _obo("date: 01:11:2022 01:00"))
    with pytest.raises(GoFileRefused, match="the folder 2022-11-03"):
        check_go_file(path, "obo", date(2022, 11, 3), date(2022, 9, 16))


def test_a_mapping_version_line_before_the_snapshot_is_read_not_its_content(tmp_path: Path) -> None:
    text = "!version date: 2016/03/26 07:10:24\nInterPro:IPR1 2099-01-01 > GO:x ; GO:1\n"
    path = _file(tmp_path / "2016-04-01", "interpro2go", text)
    dating = check_go_file(path, "mapping", date(2016, 4, 1), date(2016, 4, 26))
    assert [d.written for d in dating.internal] == ["2016-03-26"]


def test_every_history_source_path_has_a_kind() -> None:
    assert kind_of("ontology/go.obo") == kind_of("ontology/extensions/go-plus.obo") == "obo"
    assert kind_of("ontology/extensions/go-plus.json") == "json"
    assert kind_of("ontology/external2go/interpro2go") == "mapping"
    assert kind_of("metadata/GO.references") == "references"
    with pytest.raises(GoFileRefused):
        kind_of("ontology/extensions/go-plus.owl")


def _fetch(url: str, file: Path, not_after: str) -> subprocess.CompletedProcess[str]:
    """fetch_source.sh on a file already there: no byte is fetched, the dating runs."""
    size = str(file.stat().st_size)
    return subprocess.run(
        ["bash", str(FETCH), url, str(file), size, "1", "", "join", not_after],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.mark.parametrize(
    ("path", "text", "refused"),
    [
        (
            "ontology/extensions/go-plus.json",
            '{"meta": {"version": "go/releases/2022-11-03/go-plus.json"}}\n',
            True,
        ),
        (
            "ontology/extensions/go-plus.json",
            '{"meta": {"version": "go/releases/2022-07-01/go-plus.json"}}\n',
            False,
        ),
        ("ontology/external2go/interpro2go", "!version date: 2022/11/03\nx\n", True),
        ("ontology/external2go/interpro2go", "!version date: 2022/06/16\nx\n", False),
        ("metadata/GO.references", "!\n! no date\nGO_REF: GO_REF:0000001\n", False),
        (
            "ontology/extensions/go-plus.obo",
            _obo("data-version: 2022-07-01\n" + GO_PLUS_IMPORT.format("2022-11-03")),
            True,
        ),
    ],
)
def test_the_download_dates_every_history_source(
    tmp_path: Path, path: str, text: str, refused: bool
) -> None:
    file = _file(tmp_path / "2022-07-01", path.rsplit("/", 1)[-1], text)
    done = _fetch(f"https://release.geneontology.org/2022-07-01/{path}", file, "2022-09-16")
    if refused:
        assert done.returncode == 2 and "is dated after 2022-09-16" in done.stdout, done.stdout
        assert not file.exists()
    else:
        assert done.returncode == 0, done.stdout + done.stderr
        assert "SOURCE_FETCHED" in done.stdout and "LATEST_DATUM_DATE" in done.stdout


def test_the_download_writes_a_file_declared_empty(tmp_path: Path) -> None:
    file = tmp_path / "2021-02-01" / "external2go" / "rfam2go"
    url = "https://release.geneontology.org/2021-02-01/ontology/external2go/rfam2go"
    done = subprocess.run(
        ["bash", str(FETCH), url, str(file), "0", "1", "", "join", "2021-02-10"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert file.is_file() and file.stat().st_size == 0
    assert "DATED_BY trusted_by_folder" in done.stdout


def test_the_store_reader_dates_an_obo_by_its_folder_when_its_header_cannot(tmp_path: Path) -> None:
    """The version 1 defect (2.10): 2013-05-32 raised ValueError; it is now the folder's date."""
    bad = _file(tmp_path / "2013-06-01", "go-basic.obo", _obo("data-version: 2013-05-32"))
    assert read_data_version(bad) == date(2013, 6, 1)
    none = _file(tmp_path / "2011-06-01", "go.obo", _obo("date: 31:05:2011 11:21"))
    assert read_data_version(none) == date(2011, 6, 1)
    assert data_version(_obo("data-version: 2013-05-32").splitlines(), date(2013, 6, 1)) == date(
        2013, 6, 1
    )
    with pytest.raises(OboRefused):
        data_version(_obo("data-version: 2013-05-32").splitlines())
    loose = _file(tmp_path / "loose", "go.obo", _obo("date: 31:05:2011 11:21"))
    with pytest.raises(OboRefused):
        read_data_version(loose)
