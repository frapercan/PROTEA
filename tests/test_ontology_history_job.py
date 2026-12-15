"""The cluster job of the ontology history store: its refusals, run offline, and its runs.

The job refuses a mark or view marks it cannot read before the builder runs, names a
missing input, builds the scenario's store and compares the views at the marks asked for,
names a store whose manifest records refusals refused (exit 3, without the success line),
and stops before the builder when its CODE_DIR lacks the status helper.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from tests.helpers.ontology_history import write_archive, write_release_list

ROOT = Path(__file__).resolve().parents[1]
JOB = ROOT / "deploy" / "cluster" / "ontology_history.sh"


def _run(tmp_path: Path, code: Path = ROOT, mark: str = "154", views: str = "none") -> str:
    if not (tmp_path / "archive").exists():
        write_archive(tmp_path / "archive")
        write_release_list(tmp_path / "list.tsv")
    arguments = [sys.executable, str(code), str(tmp_path / "list.tsv"), str(tmp_path / "archive")]
    arguments += [str(tmp_path / "out"), "0", mark, views]
    done = subprocess.run(
        ["bash", str(JOB), *arguments], capture_output=True, text=True, timeout=300, check=False
    )
    return f"{done.returncode}\n{done.stdout}{done.stderr}"


def test_the_job_refuses_a_mark_or_view_marks_it_cannot_read(tmp_path: Path) -> None:
    for mark, views in (("15a", "none"), ("154", "150;151")):
        said = _run(tmp_path, mark=mark, views=views)
        assert said.startswith("2\n") and "REFUSED" in said, said
    assert not (tmp_path / "out").exists()


def test_the_job_names_a_missing_list(tmp_path: Path) -> None:
    write_archive(tmp_path / "archive")
    said = _run(tmp_path)
    assert said.startswith("1\n") and "MISSING" in said, said


def test_the_job_builds_and_compares_the_views(tmp_path: Path) -> None:
    said = _run(tmp_path, views="150,152")
    assert said.startswith("0\n") and "ONTOLOGY_HISTORY_BUILT" in said, said
    assert "(complete)" in said
    (record,) = (tmp_path / "out" / "154").glob("*.instance-views.json")
    assert '"status": "equal"' in record.read_text(encoding="utf-8")
    assert not list((tmp_path / "out").glob(".summary-*"))


def test_a_refused_store_exits_3_without_the_success_line(tmp_path: Path) -> None:
    write_archive(tmp_path / "archive")
    write_release_list(tmp_path / "list.tsv")
    mappings = tmp_path / "archive" / "2016-04-01" / "ontology" / "external2go"
    (mappings / "ec2go").rename(mappings / "enzyme2go")
    said = _run(tmp_path, views="150")
    assert said.startswith("3\n") and "(refused)" in said, said
    assert "ONTOLOGY_HISTORY_BUILT" not in said
    assert not list((tmp_path / "out" / "154").glob("*.instance-views.json"))


def test_a_job_whose_code_lacks_the_helper_stops_before_the_builder(tmp_path: Path) -> None:
    code = tmp_path / "code"
    (code / "deploy" / "cluster" / "declared_tables" / "ontology_history").mkdir(parents=True)
    said = _run(tmp_path, code=code)
    assert not said.startswith("0\n")
    assert "start ontology history" not in said
    assert not (tmp_path / "out" / "154").exists()
