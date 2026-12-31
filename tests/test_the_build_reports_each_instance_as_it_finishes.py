"""The build's running account: what it says at minute 0, and as each instance is observed.

A build of four instances takes about eleven and a half hours and its first instance about a
hundred minutes, so the log is the only place a prediction can be checked before the end.
Every line it writes is one JSON document stamped with the time the program printed it; the
opening lines say what the run is of and which builder closure its manifest will record,
before a byte of data is read; each instance is reported the moment it is observed, at the
grain a prediction of a rule change is written at; a closure that moved while the build ran
refuses the store at the end of the instance it moved in, rather than recording a builder the
build did not run with (invariant 28), keeping the row groups of every instance it did
observe; and the path of those rows reaches the log whatever else fails on the way out.
"""

from __future__ import annotations

import io
import json
import shutil
from contextlib import redirect_stderr
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence.manifest import builder_files
from protea.core.knowledge_presence.store import Store
from protea.core.observation_model import build
from protea.core.observation_model.files import (
    BUILDER_ENTRY_POINT,
    BUILDER_JOB,
    CONTENT_FILES,
    FAILED_PREFIX,
    MANIFEST,
    StoreWriter,
    verify_store,
)
from tests.helpers import observation_model as scenario

ROOT = Path(__file__).resolve().parents[1]
#: The scenario's instances, in the order the build reads them, and the mark they are of.
CUTS = (183, 194)
MARK = 194


def _closure() -> dict[str, str]:
    return builder_files(ROOT, entry_point=BUILDER_ENTRY_POINT, job=BUILDER_JOB)


def _argv(store: Store, root: Path, ontology: Path, out: Path) -> list[str]:
    axes = [f"{cut}={root / 'obo' / f'{cut}.obo'}" for cut in CUTS]
    return [
        "--store",
        str(store.folder),
        "--ontology-history",
        str(ontology),
        *[item for axis in axes for item in ("--axis", axis)],
        "--out",
        str(out),
        "--revision",
        "0" * 40,
        "--code-dir",
        str(ROOT),
        "--job-id",
        "1",
        "--processes",
        "1",
    ]


def _told(said: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in said.getvalue().splitlines()]


@pytest.fixture(scope="module")
def presence(tmp_path_factory: pytest.TempPathFactory) -> tuple[Store, Path]:
    root = tmp_path_factory.mktemp("presence")
    return scenario.presence_store(root), root


@pytest.fixture(scope="module")
def account(
    presence: tuple[Store, Path], tmp_path_factory: pytest.TempPathFactory
) -> tuple[list[dict[str, Any]], dict[str, Any], Path]:
    """One build of the scenario: every line it told, its summary, and the store it wrote."""
    store, root = presence
    out = tmp_path_factory.mktemp("out")
    ontology = scenario.ontology_store(out / "ontology").store.folder
    said = io.StringIO()
    with redirect_stderr(said):
        summary = build.build(build._arguments(_argv(store, root, ontology, out / "store")))
    return _told(said), summary, Path(summary["store"])


def test_the_opening_lines_say_what_the_run_is_of_before_any_data_is_read(
    account: tuple[list[dict[str, Any]], dict[str, Any], Path],
) -> None:
    told, _summary, folder = account
    start, closure = told[0]["start"], told[1]["code_at_the_start"]
    manifest = verify_store(folder)
    # What the run is of, and what it will claim at the end: the same inputs, read once.
    assert start["instances"] == sorted(CUTS)
    assert start["inputs"] == manifest["inputs"]
    assert start["revision"] == manifest["revision"] and start["job_id"] == manifest["job_id"]
    assert start["builder_files"] == len(closure["builder_files"])
    # The builder this process imported, which the hashed code directory need not hold.
    assert Path(start["running_builder"]) == Path(build.__file__).resolve()
    # Where the files are staged, so a failure can be found even if its own line is lost.
    assert start["staging"].startswith(str(folder.parent)) and start["unfinished_before"] == []
    assert start["processes"] == 1 and start["slice_size"] > 0


def test_every_line_of_the_running_account_is_stamped_with_a_time_that_sorts(
    account: tuple[list[dict[str, Any]], dict[str, Any], Path],
) -> None:
    told, _summary, _folder = account
    stamps = [line["at"] for line in told]
    assert len(stamps) > len(CUTS), "the build told less than one line per instance"
    # Lexicographic order IS chronological order: one zone, one width, no condition.
    assert stamps == sorted(stamps)
    assert len({len(stamp) for stamp in stamps}) == 1
    for line, stamp in zip(told, stamps, strict=True):
        when = datetime.fromisoformat(stamp)
        assert when.tzinfo is not None and when.utcoffset() == timedelta(0)
        assert next(iter(line)) == "at", "the time is not the first thing on the line"


def test_the_clock_a_line_is_stamped_with_is_the_programs_own() -> None:
    said = io.StringIO()
    with redirect_stderr(said):
        build._tell({"at": "1999-01-01T00:00:00.000+00:00", "instance": MARK})
    (line,) = _told(said)
    # A document is told what it says, never when it was said.
    assert line["instance"] == MARK and line["at"] != "1999-01-01T00:00:00.000+00:00"
    assert datetime.fromisoformat(line["at"]).year >= 2026


def test_each_instance_is_reported_the_moment_it_is_observed(
    account: tuple[list[dict[str, Any]], dict[str, Any], Path],
) -> None:
    told, summary, _folder = account
    observed = [line for line in told if "observed" in line]
    # One line per instance, in the order they are read, and no second line for any.
    assert [line["instance"] for line in observed] == sorted(CUTS)
    # One document, two destinations: what minute 100 says is what the summary says, read
    # through the serialisation the summary is printed with, which is the only difference
    # between them (a sizing's probe slices are a tuple in the program and a list in JSON).
    printed = json.loads(json.dumps(summary["instances"], sort_keys=True))
    assert {str(line["instance"]): line["observed"] for line in observed} == printed
    # The first instance is reported before anything of the second is said, not at the end.
    later = next(line["at"] for line in told if line.get("instance") == sorted(CUTS)[1])
    assert observed[0]["at"] <= later <= told[-1]["at"]


def test_the_instance_report_is_at_the_grain_a_prediction_is_written_at(
    account: tuple[list[dict[str, Any]], dict[str, Any], Path],
) -> None:
    _told_lines, summary, folder = account
    rows = pq.read_table(folder / "attribution_counts.parquet").to_pylist()
    manifest = verify_store(folder)
    for cut, reported in summary["instances"].items():
        mine = [row for row in rows if row["instance"] == int(cut)]
        counted = reported["pairs_by_population_and_class"]
        assert counted == build.pairs_by_population_and_class(mine)
        # Every population the instance holds, and the review numbers are two cells of one.
        assert set(counted) == {row["population"] for row in mine}
        assert len(counted) > 1, "the review numbers cover the training population alone"
        review = manifest["instances"][cut]["review"]
        training = counted["at_risk"]
        assert training.get("unattributed", 0) == review["unattributed_pairs"]
        assert training.get("unresolved", 0) == review["unresolved_pairs"]
        # Its measured size and its measured duration. They are not a rate: seconds spans
        # both passes and the write, cut_axis_protein_steps counts one pass, so dividing
        # one by the other reads about 1.9 times the true cost per protein-step.
        steps = manifest["instances"][cut]["steps"]
        assert reported["cut_axis_protein_steps"] == sum(step["at_risk"] for step in steps)
        assert reported["seconds"] >= 0


def test_the_manifest_records_the_closure_the_build_started_with(
    account: tuple[list[dict[str, Any]], dict[str, Any], Path],
) -> None:
    told, _summary, folder = account
    closure = told[1]["code_at_the_start"]
    manifest = verify_store(folder)
    assert closure["builder_files"] == _closure() and closure["builder_files"]
    # The three fields of the manifest are the reading of the start, not a second reading.
    for field in ("declared", "vocabulary", "builder_files"):
        assert manifest[field] == closure[field]
    assert set(closure) == {"declared", "vocabulary", "builder_files"}


@pytest.mark.parametrize("during", [0, 1])
def test_a_closure_that_moves_is_refused_before_the_next_instance_is_observed(
    during: int, presence: tuple[Store, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A move is refused at the end of the instance it moved in, not at the end of the run.

    This is the one error the running account adds a detector for, so a detector read once
    after the last instance would report it at hour eleven and a half, which is the hour the
    account exists to stop waiting for. The closure is read as each instance is observed: a
    move during the FIRST instance costs that instance alone, nothing of the second is even
    started, and a move during the last keeps every instance before it. The deploy checkout
    these builds read moves on every merge, so the trigger is routine.
    """
    store, root = presence
    ontology = scenario.ontology_store(tmp_path / "ontology").store.folder
    out = tmp_path / "store"
    real, readings = build.builder_files, []
    moved, observed = sorted(_closure())[0], CUTS[: during + 1]

    def one_file_elsewhere(code_dir: Path, **named: str) -> dict[str, str]:
        """The closure as it is, until the reading taken after the instance it moves in."""
        files = dict(real(code_dir, **named))
        readings.append(code_dir)
        return {**files, moved: "0" * 64} if len(readings) > during + 1 else files

    monkeypatch.setattr(build, "builder_files", one_file_elsewhere)
    said = io.StringIO()
    with redirect_stderr(said), pytest.raises(build.ObservationRefused) as refused:
        build.build(build._arguments(_argv(store, root, ontology, out)))
    told = _told(said)
    # One reading at the start and one as each instance is observed, the last the refusal.
    assert len(readings) == during + 2, "the closure is read once per instance, in the loop"
    assert "invariant 28" in str(refused.value) and moved in str(refused.value)
    # Nothing of the instance after the move was sized, run or reported. Read after the loop
    # instead, the detector lets every instance be observed before it refuses anything.
    assert {line["instance"] for line in told if "instance" in line} == set(observed)
    assert [line["instance"] for line in told if "observed" in line] == list(observed)
    # No store, and nothing a reader could take for one: a kept folder is named by its time.
    (kept,) = (out / str(MARK)).iterdir()
    assert kept.name.startswith(FAILED_PREFIX) and not (kept / MANIFEST).exists()
    # The rows of every instance that WAS observed, readable, which is why they are kept.
    for name in CONTENT_FILES:
        assert pq.ParquetFile(kept / name).metadata is not None
    rows = pq.read_table(kept / "attribution_counts.parquet").to_pylist()
    assert {row["instance"] for row in rows} == set(observed)
    # The last line says where they are and which instances are in there, for a person.
    assert told[-1]["kept"] == str(kept)
    assert told[-1]["instances_kept"] == [str(cut) for cut in observed]


def test_the_failure_path_loses_neither_the_failure_nor_the_path_to_the_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keeping the rows runs with a failure in flight, so it may not raise one of its own.

    Both steps of it can fail. The rename fails when the staging folder is already gone, which
    an interrupt between the store's rename and the build's return leaves behind; the close
    fails when the disk filled, which is the failure that brought the build here. Either way
    the path of the rows is told, because an operator who knows where they are can finish the
    job by hand, and a close that fails is told after it, because files whose footers were
    never written cannot be read at all.
    """

    def no_space() -> None:
        raise OSError("No space left on device")

    # The rename cannot be made, so the path told is the staged one the opening line named.
    gone = StoreWriter(tmp_path / "gone", MARK)
    shutil.rmtree(gone.staging)
    said = io.StringIO()
    with redirect_stderr(said):
        build.keep_what_was_written(gone, {"183": {}})
    (only,) = _told(said)
    assert only["kept"] == str(gone.staging) and only["instances_kept"] == ["183"]
    assert "FileNotFoundError" in only["trouble"]
    # The footers cannot be written: the path is told first and the trouble after it, so a
    # reader of the log finds the path under the same key whichever of the two steps failed.
    full = StoreWriter(tmp_path / "full", MARK)
    monkeypatch.setattr(full, "_close", no_space)
    said = io.StringIO()
    with redirect_stderr(said):
        build.keep_what_was_written(full, {"183": {}, "194": {}})
    told, instances = _told(said), ["183", "194"]
    assert [FAILED_PREFIX in Path(line["kept"]).name for line in told] == [True, True]
    assert [line["kept"] for line in told] == [str(full.staging)] * 2
    assert [line["instances_kept"] for line in told] == [instances, instances]
    assert "trouble" not in told[0], "the path waited for the close that failed"
    assert told[-1]["trouble"] == "OSError: No space left on device"
    assert told[0]["at"] <= told[-1]["at"]


def test_a_builder_file_that_entered_the_closure_is_a_move_the_recorded_names_cannot_show() -> None:
    closure = _closure()
    entered = sorted(closure)[0]
    started = {name: sha for name, sha in closure.items() if name != entered}
    # Nothing moved when both readings agree.
    assert build.closure_that_moved(ROOT, {"builder_files": closure}) == []
    # A file the start did not hold is named, which walking the recorded names cannot see.
    (said,) = build.closure_that_moved(ROOT, {"builder_files": started})
    assert said.startswith(entered) and "entered" in said


def test_a_closure_that_differs_only_in_the_reading_is_still_a_move(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closure = _closure()
    monkeypatch.setattr(
        build, "builder_files", lambda *a, **k: {**closure, sorted(closure)[0]: "0" * 64}
    )
    # The refusal is decided by comparing the two readings, never by what a disk walk finds.
    assert build.closure_that_moved(ROOT, {"builder_files": closure})
