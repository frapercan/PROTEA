"""The store reads GO's files where the history-source fetch keeps them, as declared.

The fetch writes every declared file of a paired GO folder to ``SRC_DIR/go`` through one
definition (:func:`protea.core.ontology_history.layout.local_path`): flat, an obo file in
its dated folder and a mapping file under ``external2go/``. The store is built from a root
written through that definition, and refuses a folder that differs from the declaration
of its files (``go_history_files.tsv``): a declared file missing or of another size, a file
it does not list, a folder it does not declare. A file the fetch skipped is never read as a
gap in GO's archive (invariant 35).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from protea.core.ontology_history import build
from protea.core.ontology_history.layout import (
    DECLARED_FILES_NAME,
    DeclaredFilesRefused,
    check_folder,
    local_path,
    read_declared_files,
)
from tests.helpers.ontology_history import (
    FOLDERS,
    build_args,
    scenario_store,
    write_archive,
    write_declared_files,
    write_release_list,
)

ROOT = Path(__file__).resolve().parents[1]
DECLARED_LIST = ROOT / "deploy" / "cluster" / "release_lists" / "instance_211" / DECLARED_FILES_NAME


def test_a_file_is_kept_flat_in_its_dated_folder() -> None:
    folder = date(2018, 2, 1)
    assert local_path(folder, "go_obo", "ontology/go.obo") == "2018-02-01/go.obo"
    assert (
        local_path(folder, "go_plus_json", "ontology/extensions/go-plus.json")
        == "2018-02-01/go-plus.json"
    )
    assert local_path(folder, "go_references", "metadata/GO.references") == (
        "2018-02-01/GO.references"
    )
    assert local_path(folder, "external2go", "ontology/external2go/ec2go") == (
        "2018-02-01/external2go/ec2go"
    )


def test_the_store_is_built_from_a_root_written_through_the_layout(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    archive = tmp_path / "archive"
    assert not list(archive.glob("*/ontology"))
    assert (archive / FOLDERS[1] / "go-plus.obo").is_file()
    assert (archive / FOLDERS[3] / "external2go" / "ec2go").is_file()
    declared = read_declared_files(tmp_path / DECLARED_FILES_NAME)
    for go_release, entries in declared.items():
        for entry in entries:
            assert (archive / entry.local_path).stat().st_size == entry.bytes
        check_folder(archive, go_release, declared)


def _built(tmp_path: Path) -> int:
    return build.main(build_args(tmp_path))


def _prepared(tmp_path: Path) -> Path:
    archive = write_archive(tmp_path / "archive")
    write_release_list(tmp_path / "list.tsv")
    write_declared_files(archive, tmp_path / DECLARED_FILES_NAME)
    return archive


@pytest.mark.parametrize(
    ("change", "said"),
    [
        (lambda a: (a / FOLDERS[1] / "go-plus.obo").unlink(), "go-plus.obo is missing"),
        (lambda a: (a / FOLDERS[3] / "external2go" / "ec2go").unlink(), "ec2go is missing"),
        (
            lambda a: (a / FOLDERS[2] / "go-basic.obo").write_text("format-version: 1.2\n"),
            "go-basic.obo holds",
        ),
        (
            lambda a: (a / FOLDERS[0] / "external2go" / "README").write_text("not a map\n"),
            "README is not declared",
        ),
    ],
)
def test_a_folder_that_differs_from_its_declared_files_refuses(
    tmp_path: Path, change: object, said: str, capsys: pytest.CaptureFixture[str]
) -> None:
    archive = _prepared(tmp_path)
    change(archive)  # type: ignore[operator]
    assert _built(tmp_path) == 2
    assert said in capsys.readouterr().out
    assert not (tmp_path / "stores").exists()


def test_a_folder_the_declaration_does_not_list_refuses(tmp_path: Path) -> None:
    archive = _prepared(tmp_path)
    declared = tmp_path / DECLARED_FILES_NAME
    kept = [
        line
        for line in declared.read_text(encoding="ascii").splitlines()
        if not line.startswith(FOLDERS[3])
    ]
    declared.write_text("\n".join(kept) + "\n", encoding="ascii")
    with pytest.raises(DeclaredFilesRefused, match="2016-04-01 is not declared"):
        check_folder(archive, date(2016, 4, 1), read_declared_files(declared))
    assert _built(tmp_path) == 2


@pytest.mark.parametrize(
    "line",
    [
        "2016-01-01\tgo_obo\tontology/go-plus.obo\t10",
        "2016-01-01\towl\tontology/go.owl\t10",
        "2016-01-01\tgo_obo\tontology/go.obo\tten",
        "2016-01-01\tgo_obo\tontology/go.obo\t-1",
    ],
)
def test_a_declaration_that_does_not_read_refuses(tmp_path: Path, line: str) -> None:
    path = tmp_path / DECLARED_FILES_NAME
    path.write_text(f"go_release\tkind\tpath\tbytes\n{line}\n", encoding="ascii")
    with pytest.raises(DeclaredFilesRefused):
        read_declared_files(path)


def test_the_fetch_and_the_store_keep_one_layout() -> None:
    """Once the history-source fetch lands, its local paths are this layout's, file by file."""
    history_sources = pytest.importorskip("protea.core.cut_photo.history_sources")
    if not DECLARED_LIST.is_file():
        pytest.skip("the instance's declaration of its GO files is not in this tree")
    theirs = history_sources.read_history_files(DECLARED_LIST)
    ours = read_declared_files(DECLARED_LIST)
    assert sorted(theirs) == sorted(ours)
    for go_release, entries in theirs.items():
        assert sorted((e.local_path, e.bytes) for e in entries) == sorted(
            (e.local_path, e.bytes) for e in ours[go_release]
        )
