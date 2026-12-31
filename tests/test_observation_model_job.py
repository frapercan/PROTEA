"""The observation attribution job on a cluster, and where the platform reading finds its
ontology history store.

The job refuses what it cannot read before it starts, names a missing input, and on the
scenario's stores builds the observation store (the own axis counted, the processes sized
from a probe) and closes with its success line; the store is the one the platform's loader
of observation stores verifies, and a complete build leaves no staged file behind, while a
build that fails keeps what it wrote under a name that says so and the next build of the
mark reports it. The platform reading opens a ``file://`` ontology history store where it is
and refuses an ``s3://`` prefix that is not a store of the presence store's mark.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from protea.core.observation_model.files import (
    CONTENT_FILES,
    FAILED_PREFIX,
    MANIFEST,
    StoreWriter,
    verify_store,
)
from protea.core.operations import _declared_store as declared
from protea.core.operations import attribute_knowledge_transitions as operation
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused
from protea.core.operations.load_observation_store import OBSERVATION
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
    [
        ("194=/x.obo", "0", "PROCESSES"),
        ("194=/x.obo", "x", "PROCESSES"),
        ("194=/x.obo", "100", "PROCESSES"),
        ("194", "1", "AXES"),
    ],
)
def test_the_job_refuses_arguments_it_cannot_read(
    axes: str, processes: str, said: str, tmp_path: Path
) -> None:
    done = _run(str(tmp_path), str(tmp_path), str(tmp_path / "out"), "0", axes, processes)
    assert done.returncode == 2 and said in done.stdout


def test_the_job_names_a_missing_store(tmp_path: Path) -> None:
    done = _run(str(tmp_path), str(tmp_path), str(tmp_path / "out"), "0", "194=/x.obo", "1")
    assert done.returncode == 1 and "MISSING" in done.stdout


@pytest.mark.parametrize("processes", ["1", "sized"])
def test_the_job_builds_the_store_of_the_scenario(processes: str, tmp_path: Path) -> None:
    store = scenario.presence_store(tmp_path / "presence")
    ontology = scenario.ontology_store(tmp_path / "ontology")
    axes = ",".join(f"{cut}={tmp_path / 'presence' / 'obo' / f'{cut}.obo'}" for cut in (183, 194))
    done = _run(
        str(store.folder),
        str(ontology.store.folder),
        str(tmp_path / "out"),
        "0" * 40,
        axes,
        processes,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "(complete)" in done.stdout and "OBSERVATION_MODEL_BUILT" in done.stdout
    (folder,) = (tmp_path / "out" / "194").iterdir()
    manifest = verify_store(folder)
    assert manifest["builder_files"] and manifest["job_id"]
    assert sorted(manifest["instances"]) == ["183", "194"]
    # The own axis is counted in the job, and its one graph-only gain named by its event.
    assert manifest["instances"]["194"]["own_axis_read"] is True
    assert manifest["instances"]["194"]["own_axis_views_not_served"] == []
    (cause,) = pq.read_table(folder / "graph_only_cause_counts.parquet").to_pylist()
    assert (cause["instance"], cause["earlier"], cause["later"]) == (194, 183, 194)
    # The platform's loader of observation stores reads the store as it is written.
    verified = declared.verify_store(OBSERVATION, folder, folder.name, ROOT)
    assert verified.manifest["knowledge_presence"] == store.folder.name
    assert verified.manifest["ontology_history"] == ontology.store.folder.name
    assert [p.name for p in (tmp_path / "out" / "194").iterdir()] == [folder.name]


def test_a_build_that_fails_keeps_what_it_wrote_and_the_next_one_says_so(tmp_path: Path) -> None:
    writer = StoreWriter(tmp_path, 194)
    writer.add({name: [] for name in CONTENT_FILES})
    staging = writer.staging
    assert staging.is_dir() and writer.unfinished_before == []
    kept = writer.abandon()
    # The staged folder is kept under a name no store can carry and no reader can take for
    # one: a store folder is named by the sha256 of a manifest, and this folder has none.
    assert not staging.exists() and kept.is_dir()
    assert [p.name for p in (tmp_path / "194").iterdir()] == [kept.name]
    assert kept.name.startswith(FAILED_PREFIX) and not (kept / MANIFEST).exists()
    # Closing the writers is what writes each footer, so every file is readable parquet.
    for name in CONTENT_FILES:
        assert pq.ParquetFile(kept / name).metadata.num_rows == 0
    # Nothing removes it, so the next build of the mark is the one that reports it.
    assert StoreWriter(tmp_path, 194).unfinished_before == [str(kept)]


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
