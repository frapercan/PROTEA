"""Invariant 30: truth unchanged.

The truth view is the platform's own projection (``ontology_files.end_ontology``), of
go-basic where GO published one and of the full go.obo before it. Where go-basic and go.obo
share a data-version the two views hash equal (fixtures cut from the 2016-04-01 and
2022-07-01 releases: a closed set of terms, every stanza as GO wrote it), or the folder
holds two builds the release stamped alike and the manifest names it; two builds under two
data-versions are kept apart, go-basic the truth; before go-basic the view is checked for
its structure; consecutive views are differenced.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.ontology_history import read
from protea.core.ontology_history.truth import (
    TruthViewRefused,
    check_release,
    one_data_version,
    structure,
    view_sha256,
)
from tests.helpers.ontology_history import scenario_store

FIXTURES = Path(__file__).parent / "fixtures" / "ontology_history"


@pytest.mark.parametrize(
    ("folder", "data_version"),
    [("2016-04-01", "releases/2016-03-31"), ("2022-07-01", "releases/2022-07-01")],
)
def test_the_truth_view_from_go_obo_equals_go_basic(folder: str, data_version: str) -> None:
    go, basic = FIXTURES / f"go-{folder}.obo", FIXTURES / f"go-basic-{folder}.obo"
    assert go.read_bytes() != basic.read_bytes()
    found = check_release(go, basic, (data_version, data_version))
    record = found.record
    assert record["verdict"] == "equal" and record["source"] == "go-basic"
    assert record["go_obo_view_sha256"] == record["go_basic_view_sha256"]
    # The view is the platform's projection of the file, unchanged (invariant 9 holds).
    assert record["view_sha256"] == view_sha256(read_end_ontology(basic))
    assert record["live_terms"] == len(found.view.live) > 30
    assert record["pairs"] > 30
    assert structure(found.view) == {
        "cycles": 0,
        "live_not_reaching_root": 0,
        "replaced_by_not_live": 0,
    }


def _edit(tmp_path: Path, source: Path, old: str, new: str) -> Path:
    target = tmp_path / source.name
    text = source.read_text(encoding="utf-8")
    assert old in text
    target.write_text(text.replace(old, new, 1), encoding="utf-8")
    return target


def test_one_data_version_over_two_views_is_two_builds_the_release_stamped_alike(
    tmp_path: Path,
) -> None:
    """Decision B15: the difference is recorded, go-basic stays the truth, nothing refuses.

    GO's release of 2017-03-31 is the one folder of the published history in this state,
    and the fixture stands for it: a term created on the release's own day is in one file
    and not in the other, so the two builds straddle that minute.
    """
    go = FIXTURES / "go-2016-04-01.obo"
    basic = _edit(tmp_path, FIXTURES / "go-basic-2016-04-01.obo", "is_a: ", "comment: no edge ")
    found = check_release(go, basic, ("releases/2016-03-31", "releases/2016-03-31"))
    record = found.record
    assert record["verdict"] == "two_builds_one_data_version"
    # The earlier build is the truth view, which is the file the photo was scored against.
    assert (
        record["source"] == "go-basic" and record["view_sha256"] == record["go_basic_view_sha256"]
    )
    assert record["go_obo_view_sha256"] != record["go_basic_view_sha256"]
    # The difference is counted, so what the two builds disagree on is in the record.
    assert record["go_obo_to_go_basic_pairs_removed"] == 1


@pytest.mark.parametrize(
    "versions",
    [("releases/2016-03-31", "2016-03-31"), ("2016-03-31", "releases/2016-03-31")],
)
def test_one_data_version_written_in_two_forms_is_still_one_data_version(
    tmp_path: Path, versions: tuple[str, str]
) -> None:
    assert one_data_version(*versions)
    go = FIXTURES / "go-2016-04-01.obo"
    basic = _edit(tmp_path, FIXTURES / "go-basic-2016-04-01.obo", "is_a: ", "comment: no edge ")
    found = check_release(go, basic, versions)
    assert found.record["verdict"] == "two_builds_one_data_version"


def test_two_data_versions_are_two_builds_and_unparsed_ones_compare_as_written() -> None:
    assert not one_data_version("releases/2013-03-31", "releases/2013-03-28")
    assert not one_data_version("releases/2012-08-32", "releases/2012-08-31")
    assert one_data_version("releases/2012-08-32", "releases/2012-08-32")


def test_two_builds_in_one_folder_are_kept_apart(tmp_path: Path) -> None:
    go = FIXTURES / "go-2016-04-01.obo"
    basic = _edit(tmp_path, FIXTURES / "go-basic-2016-04-01.obo", "is_a: ", "comment: no edge ")
    found = check_release(go, basic, ("releases/2016-03-31", "releases/2016-03-28"))
    assert found.record["verdict"] == "not_comparable" and found.record["source"] == "go-basic"
    assert found.record["view_sha256"] == found.record["go_basic_view_sha256"]
    assert found.record["go_obo_to_go_basic_pairs_removed"] == 1


def test_before_go_basic_the_view_is_checked_for_its_structure(tmp_path: Path) -> None:
    go = FIXTURES / "go-2016-04-01.obo"
    found = check_release(go, None, ("releases/2016-03-31", ""))
    assert found.record["verdict"] == "structural" and found.record["source"] == "go.obo"
    cyclic = _edit(tmp_path, go, "id: GO:0008150\n", "id: GO:0008150\nis_a: GO:0000003\n")
    with pytest.raises(TruthViewRefused):
        check_release(cyclic, None, ("", ""))


def test_the_store_records_every_release_check_and_its_continuity(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    checks = [read.truth_check(store, ordinal) for ordinal in range(4)]
    assert [c["verdict"] for c in checks] == ["structural", "equal", "not_comparable", "equal"]
    assert [c["source"] for c in checks] == ["go.obo", "go-basic", "go-basic", "go-basic"]
    assert checks[0]["continuity_live_added"] == 0
    # GO:0000004 merged and GO:0000006 created between the first two releases.
    assert checks[1]["continuity_live_added"] == 1 and checks[1]["continuity_live_removed"] == 1
    assert store.manifest["truth_verdicts"] == {"equal": 2, "not_comparable": 1, "structural": 1}
    # Any folder not comparable is named, so one other than 2013-04-01 is visible.
    assert store.manifest["truth_not_comparable"] == ["2016-03-01"]
    # And the manifest carries the other named verdict's list too, empty in this scenario.
    assert store.manifest["truth_two_builds_one_data_version"] == []
