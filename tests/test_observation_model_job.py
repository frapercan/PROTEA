"""The observation attribution job on a cluster, and where the platform reading finds its
ontology history store.

The job refuses what it cannot read before it starts, names a missing input, and on the
scenario's stores builds the observation store and closes with its success line. The
platform reading opens a ``file://`` ontology history store where it is and refuses an
``s3://`` prefix that is not a store of the presence store's mark.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from protea.core.observation_model.files import verify_store
from protea.core.operations import attribute_knowledge_transitions as operation
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from tests.helpers import observation_model as scenario

ROOT = Path(__file__).resolve().parents[1]
JOB = ROOT / "deploy" / "cluster" / "observation_model.sh"


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(JOB), sys.executable, str(ROOT), *args],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


@pytest.mark.parametrize(
    ("axes", "processes", "said"),
    [("194=/x.obo", "0", "PROCESSES"), ("194=/x.obo", "x", "PROCESSES"), ("194", "1", "AXES")],
)
def test_the_job_refuses_arguments_it_cannot_read(
    axes: str, processes: str, said: str, tmp_path: Path
) -> None:
    done = _run(str(tmp_path), str(tmp_path), str(tmp_path / "out"), "0", axes, processes)
    assert done.returncode == 2 and said in done.stdout


def test_the_job_names_a_missing_store(tmp_path: Path) -> None:
    done = _run(str(tmp_path), str(tmp_path), str(tmp_path / "out"), "0", "194=/x.obo", "1")
    assert done.returncode == 1 and "MISSING" in done.stdout


def test_the_job_builds_the_store_of_the_scenario(tmp_path: Path) -> None:
    store = scenario.presence_store(tmp_path / "presence")
    ontology = scenario.ontology_store(tmp_path / "ontology")
    axes = ",".join(f"{cut}={tmp_path / 'presence' / 'obo' / f'{cut}.obo'}" for cut in (183, 194))
    done = _run(
        str(store.folder), str(ontology.store.folder), str(tmp_path / "out"), "0" * 40, axes, "1"
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "(complete)" in done.stdout and "OBSERVATION_MODEL_BUILT" in done.stdout
    (folder,) = (tmp_path / "out" / "194").iterdir()
    manifest = verify_store(folder)
    assert manifest["builder_files"] and manifest["job_id"]
    assert sorted(manifest["instances"]) == ["183", "194"]


def test_the_job_names_a_refused_axis(tmp_path: Path) -> None:
    store = scenario.presence_store(tmp_path / "presence")
    ontology = scenario.ontology_store(tmp_path / "ontology")
    axis = f"194={tmp_path / 'presence' / 'obo' / '183.obo'}"
    done = _run(
        str(store.folder), str(ontology.store.folder), str(tmp_path / "out"), "0", axis, "1"
    )
    assert done.returncode == 2 and "(refused)" in done.stdout
    assert "OBSERVATION_MODEL_BUILT" not in done.stdout


def test_the_reading_opens_a_local_ontology_history_store_where_it_is(tmp_path: Path) -> None:
    folder = scenario.ontology_store(tmp_path).store.folder
    assert operation.ontology_history_folder(folder.as_uri(), 194) == folder


def test_the_reading_refuses_a_remote_prefix_of_another_mark() -> None:
    uri = "s3://bucket/ontology-history/183/" + "a" * 64
    with pytest.raises(KnowledgePresenceRefused, match="not at ontology-history/194"):
        operation.ontology_history_folder(uri, 194)
