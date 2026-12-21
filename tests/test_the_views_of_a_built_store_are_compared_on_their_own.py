"""Invariant 7, answered against a store that is already built.

The build job compares the views in the run that builds the store, so a run cut short by its
time limit leaves a complete store and the view builds it reached behind and the next run
rebuilds them. ``protea.core.knowledge_presence.instance_views`` starts from what is on disk:
it reuses a mark's build when one was made from the same inputs by the same builder, builds
only what is missing, and writes the same record beside the store.

The pass stays outside the builder's import closure on purpose, and refuses a builder that is
not the store's; both are checked here, because both are the reason the reading means
anything.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from protea.core.knowledge_presence import build, instance_views, reading_a_built_store
from protea.core.knowledge_presence.manifest import builder_files
from protea.core.knowledge_presence.store import open_store
from tests.helpers.presence_photos import scenario_specs, write_snapshot_list

ROOT = Path(__file__).resolve().parents[1]
MARKS = "160,172,183"
REVISION = "0" * 40


def _build(tmp_path: Path) -> int:
    """The store of the scenario and the builds of its three views, in one job."""
    return build.main(
        [
            "--snapshots",
            str(write_snapshot_list(tmp_path, 194, scenario_specs())),
            "--out",
            str(tmp_path / "stores"),
            "--work",
            str(tmp_path / "work"),
            "--revision",
            REVISION,
            "--job-id",
            "1",
            "--view-marks",
            MARKS,
            "--views-out",
            str(tmp_path / "views"),
        ]
    )


def _pass(tmp_path: Path, store: Path, *, views_out: Path, revision: str = REVISION) -> int:
    return instance_views.main(
        [
            "--store",
            str(store),
            "--snapshots",
            str(tmp_path / "snapshots.json"),
            "--out",
            str(tmp_path / "stores"),
            "--work",
            str(tmp_path / "work-views"),
            "--revision",
            revision,
            "--job-id",
            "2",
            "--view-marks",
            MARKS,
            "--views-out",
            str(views_out),
        ]
    )


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """The scenario built once: its folder and its store."""
    tmp_path = tmp_path_factory.mktemp("views-of-a-built-store")
    assert _build(tmp_path) == 0
    store = next(p for p in (tmp_path / "stores" / "194").iterdir() if p.is_dir())
    return tmp_path, store


def _record(store: Path) -> dict:
    return json.loads(
        store.with_name(store.name + instance_views.RECORD_SUFFIX).read_text(encoding="utf-8")
    )


def test_the_builds_on_disk_are_reused_and_the_record_is_written_again(
    built: tuple[Path, Path],
) -> None:
    tmp_path, store = built
    written = store.with_name(store.name + instance_views.RECORD_SUFFIX)
    first = _record(store)
    written.unlink()
    assert _pass(tmp_path, store, views_out=tmp_path / "views") == 0
    again = _record(store)
    assert again["status"] == "equal"
    assert [view["mark"] for view in again["views"]] == [160, 172, 183]
    assert all(view["reused"] for view in again["views"])
    # The same builds, so the same verdict: the reading does not depend on who built them.
    assert [view["build"] for view in again["views"]] == [view["build"] for view in first["views"]]
    assert all(view["files_equal"] and view["manifest_equal"] for view in again["views"])


def test_a_mark_with_no_build_on_disk_is_built(built: tuple[Path, Path]) -> None:
    tmp_path, store = built
    assert _pass(tmp_path, store, views_out=tmp_path / "views-elsewhere") == 0
    record = _record(store)
    assert record["status"] == "equal"
    assert not any(view["reused"] for view in record["views"])
    made = tmp_path / "views-elsewhere"
    assert all((made / str(view["mark"])).is_dir() for view in record["views"])


def test_a_builder_that_is_not_the_stores_refuses_before_anything_is_built(
    built: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    tmp_path, store = built
    assert _pass(tmp_path, store, views_out=tmp_path / "views-refused", revision="1" * 40) == 2
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said["status"] == "refused"
    assert REVISION in said["reason"] and "1" * 40 in said["reason"]
    assert not (tmp_path / "views-refused").exists()


def test_a_mark_the_store_has_no_snapshot_at_refuses(
    built: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    tmp_path, store = built
    assert (
        instance_views.main(
            [
                "--store",
                str(store),
                "--snapshots",
                str(tmp_path / "snapshots.json"),
                "--out",
                str(tmp_path / "stores"),
                "--work",
                str(tmp_path / "work-views"),
                "--revision",
                REVISION,
                "--view-marks",
                "160,165",
                "--views-out",
                str(tmp_path / "views-no-such-mark"),
            ]
        )
        == 2
    )
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said["status"] == "refused" and "165" in said["reason"]
    assert not (tmp_path / "views-no-such-mark").exists()


def test_a_store_that_does_not_verify_refuses_before_anything_is_built(
    built: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    tmp_path, _ = built
    not_a_store = tmp_path / "not-a-store"
    not_a_store.mkdir()
    assert (
        instance_views.main(
            [
                "--store",
                str(not_a_store),
                "--snapshots",
                str(tmp_path / "snapshots.json"),
                "--out",
                str(tmp_path / "stores"),
                "--work",
                str(tmp_path / "work-views"),
                "--revision",
                REVISION,
                "--view-marks",
                "160",
                "--views-out",
                str(tmp_path / "views-not-a-store"),
            ]
        )
        == 2
    )
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert said["status"] == "refused" and "manifest.json" in said["reason"]
    assert not (tmp_path / "views-not-a-store").exists()


def test_a_build_of_other_inputs_or_cut_short_is_not_reused(built: tuple[Path, Path]) -> None:
    tmp_path, store = built
    opened = open_store(store)
    at_160 = next(p for p in (tmp_path / "views" / "160").iterdir() if p.is_dir())
    assert reading_a_built_store.built_already(at_160.parent, opened, 160) == at_160
    # The same build is not a build at another mark, whatever its folder holds.
    assert reading_a_built_store.built_already(at_160.parent, opened, 172) is None
    # A build that was cut short keeps a dotted name and is never read as a store.
    cut_short = at_160.parent / ".building-7-160"
    cut_short.mkdir()
    (cut_short / "manifest.json").write_text(
        (at_160 / "manifest.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    assert reading_a_built_store.built_already(at_160.parent, opened, 160) == at_160
    # What a build has to agree on, clause by clause: the inputs, the cut, the builder and
    # that it finished. Each of these is a build of something else.
    manifest = json.loads((at_160 / "manifest.json").read_text(encoding="utf-8"))
    assert reading_a_built_store.is_the_same_build(manifest, opened, 160)
    assert not reading_a_built_store.is_the_same_build(
        {**manifest, "status": "refused"}, opened, 160
    )
    assert not reading_a_built_store.is_the_same_build({**manifest, "mark": 172}, opened, 160)
    assert not reading_a_built_store.is_the_same_build(
        {**manifest, "revision": "1" * 40}, opened, 160
    )
    assert not reading_a_built_store.is_the_same_build(
        {**manifest, "builder_files": {}}, opened, 160
    )
    sources = [{**source} for source in manifest["sources"]]
    sources[0]["gaf_sha256"] = "0" * 64
    assert not reading_a_built_store.is_the_same_build(
        {**manifest, "sources": sources}, opened, 160
    )


def test_the_pass_is_outside_the_builders_import_closure() -> None:
    """A store's builder files must not change because this pass exists."""
    files = builder_files(ROOT)
    assert "protea/core/knowledge_presence/build.py" in files
    assert "protea/core/knowledge_presence/view.py" in files
    assert "protea/core/knowledge_presence/instance_views.py" not in files
