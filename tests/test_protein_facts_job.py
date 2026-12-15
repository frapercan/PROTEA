"""The cluster job of the protein facts store: its refusals, run offline, and its runs.

The job runs the flat-file passes its list still needs, then builds the store and, when
asked, compares its instance views; a store whose manifest records refusals exits 3 and
names itself refused, without the success line.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from tests.helpers.protein_facts_photos import ROOT, scenario, write_list

JOB = ROOT / "deploy" / "cluster" / "protein_facts.sh"


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(JOB), *args], capture_output=True, text=True, timeout=120, check=False
    )


def test_the_job_refuses_view_marks_it_cannot_read(tmp_path: Path) -> None:
    done = _run(
        sys.executable, str(ROOT), str(tmp_path / "l.json"), str(tmp_path), "0", "160;1", "3"
    )
    assert done.returncode == 2 and "REFUSED" in done.stdout


def test_the_job_refuses_a_worker_count_out_of_range(tmp_path: Path) -> None:
    for workers in ("0", "7", "x"):
        done = _run(
            sys.executable, str(ROOT), str(tmp_path / "l.json"), str(tmp_path), "0", "none", workers
        )
        assert done.returncode == 2 and "WORKERS" in done.stdout


def test_the_job_names_a_missing_list(tmp_path: Path) -> None:
    done = _run(
        sys.executable, str(ROOT), str(tmp_path / "l.json"), str(tmp_path), "0", "none", "3"
    )
    assert done.returncode == 1 and "MISSING" in done.stdout


def test_the_job_runs_the_passes_builds_and_compares_the_views(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario(), separate_pass=(165,))
    done = _run(
        sys.executable, str(ROOT), str(list_path), str(tmp_path / "out"), "0", "160,172", "2"
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "PROTEIN_FACTS_BUILT" in done.stdout
    assert (tmp_path / "passes" / "2016_10" / "protein_facts.parquet").is_file()
    assert not list((tmp_path / "out").glob(".work-*"))
    (record,) = (tmp_path / "out" / "183").glob("*.instance-views.json")
    assert '"status": "equal"' in record.read_text(encoding="utf-8")


def test_a_refused_store_exits_3_without_the_success_line(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    declared = json.loads(list_path.read_text())
    record_path = Path(declared["snapshots"][3]["photo"]) / "secondaries.json"
    record = json.loads(record_path.read_text())
    record["protein_facts"]["by_family"]["keyword"] = 99
    record_path.write_text(json.dumps(record))
    done = _run(sys.executable, str(ROOT), str(list_path), str(tmp_path / "out"), "0", "none", "1")
    assert done.returncode == 3, done.stdout + done.stderr
    assert "(refused)" in done.stdout and "PROTEIN_FACTS_BUILT" not in done.stdout


def test_a_list_the_passes_refuse_stops_before_the_store(tmp_path: Path) -> None:
    list_path = write_list(tmp_path, 183, scenario(), separate_pass=(160,))
    declared = json.loads(list_path.read_text())
    declared["snapshots"][0].pop("flat_file_pass")
    list_path.write_text(json.dumps(declared))
    done = _run(sys.executable, str(ROOT), str(list_path), str(tmp_path / "out"), "0", "none", "1")
    assert done.returncode == 2, done.stdout + done.stderr
    assert "refused before the store" in done.stdout
    assert not (tmp_path / "out" / "183").exists()


def test_a_view_mark_that_is_no_snapshot_of_the_list_is_refused_before_any_build(
    tmp_path: Path,
) -> None:
    list_path = write_list(tmp_path, 183, scenario())
    done = _run(
        sys.executable, str(ROOT), str(list_path), str(tmp_path / "out"), "0", "160,166", "1"
    )
    assert done.returncode == 2, done.stdout + done.stderr
    assert "view marks [166] are not snapshots of the list" in done.stdout
    assert not (tmp_path / "out" / "183").exists()
