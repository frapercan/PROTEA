"""The cluster job of the knowledge presence store: its refusals, run offline, and its runs.

A store whose manifest records refusals exits 3 and names itself refused, without the
success line; a job whose CODE_DIR lacks the status helper stops before the builder runs.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from tests.helpers.presence_photos import Q2, ROOT, scenario_specs, write_snapshot_list

JOB = ROOT / "deploy" / "cluster" / "knowledge_presence.sh"


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(JOB), *args], capture_output=True, text=True, timeout=120, check=False
    )


def test_the_job_refuses_view_marks_it_cannot_read(tmp_path: Path) -> None:
    done = _run(
        sys.executable, str(ROOT), str(tmp_path / "list.json"), str(tmp_path), "0", "160;177"
    )
    assert done.returncode == 2, done.stdout + done.stderr
    assert "REFUSED" in done.stdout


def test_the_job_names_a_missing_list(tmp_path: Path) -> None:
    done = _run(sys.executable, str(ROOT), str(tmp_path / "list.json"), str(tmp_path), "0", "none")
    assert done.returncode == 1 and "MISSING" in done.stdout


def test_the_job_builds_and_compares_the_views(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    done = _run(
        sys.executable, str(ROOT), str(snapshot_list), str(tmp_path / "out"), "0", "160,183"
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "KNOWLEDGE_PRESENCE_BUILT" in done.stdout
    assert not list((tmp_path / "out").glob(".work-*"))
    (record,) = (tmp_path / "out" / "194").glob("*.instance-views.json")
    assert '"status": "equal"' in record.read_text(encoding="utf-8")


def test_a_refused_store_exits_3_without_the_success_line(tmp_path: Path) -> None:
    specs = scenario_specs()
    for spec in specs[1:]:
        spec.rows = [(*row[:6], "SomeDB") if row[0] == Q2 else row for row in spec.rows]
    snapshot_list = write_snapshot_list(tmp_path, 194, specs)
    done = _run(sys.executable, str(ROOT), str(snapshot_list), str(tmp_path / "out"), "0", "160")
    assert done.returncode == 3, done.stdout + done.stderr
    assert "(refused)" in done.stdout
    assert "KNOWLEDGE_PRESENCE_BUILT" not in done.stdout
    assert not list((tmp_path / "out" / "194").glob("*.instance-views.json"))


def test_a_job_whose_code_lacks_the_helper_stops_before_the_builder(tmp_path: Path) -> None:
    snapshot_list = write_snapshot_list(tmp_path, 194, scenario_specs())
    empty = tmp_path / "code"
    empty.mkdir()
    done = _run(sys.executable, str(empty), str(snapshot_list), str(tmp_path / "out"), "0", "none")
    assert done.returncode != 0
    assert "start knowledge presence" not in done.stdout
    assert not (tmp_path / "out" / "194").exists()
