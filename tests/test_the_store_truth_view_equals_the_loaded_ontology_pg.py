"""Invariant 30, the database half: the store's truth view equals the loaded ontology.

A release the platform loads (``load_ontology_snapshot`` and ``load_ontology_aliases``)
is read back as the platform reads a loaded snapshot (``load_end_ontology``: the live terms,
their ``is_a`` and ``part_of`` pairs inside an aspect, ``alt_id`` and ``replaced_by``); its
canonical sha256 equals the truth view the ontology history store records for the same
release. Fixture: the go-basic cut from the 2016-04-01 release; on dev the same check runs
on the loaded ontologies through ``scripts/check_ontology_history_truth_views.py``, whose
reading of the database this test runs too.
"""

from __future__ import annotations

import hashlib
import shutil
import uuid
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy.orm import Session

from protea.core._own_graph_frame_data import load_end_ontology
from protea.core.ontology_history import read
from protea.core.ontology_history.truth import view_sha256
from protea.core.operations.load_ontology_aliases import LoadOntologyAliasesOperation
from protea.core.operations.load_ontology_snapshot import LoadOntologySnapshotOperation
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from tests.helpers.ontology_history import (
    scenario_store,
    truth_view_check_script,
    write_archive,
    write_release_list,
)
from tests.test_run_count_map import pg  # noqa: F401

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).parent / "fixtures" / "ontology_history"


def _emit(*_: object) -> None:
    return None


def _load(session: Session, basic: Path) -> OntologySnapshot:
    text = basic.read_text(encoding="utf-8")
    operation = LoadOntologySnapshotOperation()
    with patch.object(LoadOntologySnapshotOperation, "_download", return_value=text):
        result = operation.execute(session, {"obo_url": f"file://{basic}"}, emit=_emit)
    snapshot = session.get(OntologySnapshot, uuid.UUID(str(result.result["ontology_snapshot_id"])))
    assert snapshot is not None
    snapshot.obo_uri = f"file://{basic}"
    snapshot.obo_sha256 = hashlib.sha256(basic.read_bytes()).hexdigest()
    session.flush()
    LoadOntologyAliasesOperation().execute(
        session, {"ontology_snapshot_id": str(snapshot.id)}, emit=_emit
    )
    session.flush()
    return snapshot


def test_the_store_truth_view_equals_the_loaded_ontology(
    pg: Session,  # noqa: F811
    tmp_path: Path,
) -> None:
    write_archive(tmp_path / "archive")
    ontology = tmp_path / "archive" / "2016-04-01"
    shutil.copyfile(FIXTURES / "go-2016-04-01.obo", ontology / "go.obo")
    shutil.copyfile(FIXTURES / "go-basic-2016-04-01.obo", ontology / "go-basic.obo")
    write_release_list(tmp_path / "list.tsv", [(154, "2016-04-11", "2016-04-01")])
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    stored = read.truth_check(read.open_store(folder), 0)
    assert stored["source"] == "go-basic" and stored["verdict"] == "equal"
    snapshot = _load(pg, ontology / "go-basic.obo")
    loaded = load_end_ontology(pg, snapshot.id)
    assert view_sha256(loaded) == stored["view_sha256"]
    # The dev check reads the same: the loaded snapshot joins the store's go-basic by its
    # sha256 and its view is equal.
    found = truth_view_check_script().report(pg, folder)
    assert [(r["joined_by"], r["file"], r["equal"]) for r in found["compared"]] == [
        ("sha256", "go-basic.obo", True)
    ]
    assert found["differ"] == 0
