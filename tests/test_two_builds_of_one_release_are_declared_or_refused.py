"""Decision B15: a release of two builds stamped alike is declared, or the build refuses.

Where go.obo and go-basic.obo name one build and their truth views differ, the release is
recorded with the verdict ``two_builds_one_data_version`` and its difference counted, and
go-basic stays the truth view. The verdict states a fact about GO's packaging, so a release
in that state that ``releases_with_two_builds.tsv`` does not declare is more likely a defect
in our own reader: it refuses, which is what the refusal before B15 protected. On dev, a
loaded snapshot with no recorded obo sha256 whose data-version names both files of such a
folder is listed as ambiguous and compared against neither, instead of being joined to the
first match and reported as a difference it is not.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.ontology_history import read
from protea.core.ontology_history.declared import read_declared
from protea.core.ontology_history.loaded import LoadedSnapshot, compare_loaded
from protea.core.ontology_history.truth import TWO_BUILDS
from tests.helpers.ontology_history import DECLARED, FOLDERS, scenario_store, write_archive

#: The scenario folder whose two files hash equal, which these tests make differ.
FOLDER = FOLDERS[3]


def _two_builds_in(tmp_path: Path) -> Path:
    """The archive written, with FOLDER's go-basic giving a different view of one build."""
    archive = tmp_path / "archive"
    write_archive(archive)
    basic = archive / FOLDER / "go-basic.obo"
    text = basic.read_text(encoding="utf-8")
    assert "is_a: " in text
    basic.write_text(text.replace("is_a: ", "comment: no edge ", 1), encoding="utf-8")
    return archive


def _declaring(tmp_path: Path, folder: str) -> Path:
    """A copy of the declared tables that declares ``folder`` as a release of two builds."""
    target = tmp_path / "declared"
    shutil.copytree(DECLARED, target)
    (target / "releases_with_two_builds.tsv").write_text(
        f"folder\treason\n{folder}\tthe scenario's edited go-basic\n", encoding="utf-8"
    )
    return target


def test_the_shipped_table_declares_the_one_release_of_the_published_history() -> None:
    declared = read_declared(DECLARED)
    assert list(declared.two_builds) == ["2017-04-01"]
    assert "releases_with_two_builds.tsv" in declared.sha256


def test_a_release_of_two_builds_the_table_does_not_declare_refuses(tmp_path: Path) -> None:
    _two_builds_in(tmp_path)
    code, folder = scenario_store(tmp_path)
    assert code == 2 and folder is None


def test_a_declared_release_of_two_builds_is_recorded_with_its_difference(
    tmp_path: Path,
) -> None:
    _two_builds_in(tmp_path)
    code, folder = scenario_store(tmp_path, declared=str(_declaring(tmp_path, FOLDER)))
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    check = read.truth_check(store, 3)
    assert check["verdict"] == TWO_BUILDS and check["source"] == "go-basic"
    # go-basic stays the truth view, and what the two builds disagree on is in the record.
    assert check["view_sha256"] == check["go_basic_view_sha256"]
    assert check["go_obo_view_sha256"] != check["go_basic_view_sha256"]
    assert check["go_obo_to_go_basic_pairs_removed"] == 1
    # The folder is named in the manifest, beside the one of two data-versions.
    assert store.manifest["truth_two_builds_one_data_version"] == [FOLDER]
    assert store.manifest["truth_not_comparable"] == ["2016-03-01"]


def test_a_loaded_snapshot_of_such_a_folder_is_ambiguous_not_a_difference(
    tmp_path: Path,
) -> None:
    archive = _two_builds_in(tmp_path)
    code, folder = scenario_store(tmp_path, declared=str(_declaring(tmp_path, FOLDER)))
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    version = read.truth_check(store, 3)["go_basic_data_version"]

    def view_of(snapshot_id: str) -> EndOntology:
        return read_end_ontology(archive / FOLDER / "go.obo")

    # The snapshot was loaded from this folder's go.obo and records no sha256, so its
    # data-version names both files, whose views differ: the join cannot tell which.
    found = compare_loaded(store, [LoadedSnapshot("from-go-obo", version, "")], view_of)
    assert found["ambiguous"] == ["from-go-obo"]
    assert found["compared"] == [] and found["differ"] == 0 and found["not_in_store"] == 0
