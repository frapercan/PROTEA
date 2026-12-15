"""Invariant 48: the attribution leaves the scored truth unchanged.

The observation model classes events; it never removes one from the store, the population
or the scored truth (the evidence group is a signal, never a filter). The scenario's store
at mark 194 is declared beside a window 160->194 of the own-graph frame whose truth the
platform built and stored. Attributing the store's transitions, with and without its
ontology history store, writes only its own reading: the window's stored truth keeps its
URI, bytes and sha256 and its statistics, the platform builds the same truth again, and the
construction check (invariant 9) finds no difference after it, as before.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy.orm import Session

from protea.core.evaluation import serialize_evaluation_data_to_parquet
from protea.core.observation_model.files import CONTENT_FILES
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.attribute_knowledge_transitions import (
    AttributeKnowledgeTransitionsOperation,
)
from protea.core.operations.check_presence_against_window_truth import frame_of
from protea.core.own_graph_frame import compute_evaluation_data_own_graph
from tests.helpers import observation_model as scenario
from tests.test_knowledge_presence_readings_pg import (  # noqa: F401
    Declared,
    _check,
    _quiet,
    declared,
    pg,
)


def _truth_state(session: Session, scene: Declared) -> dict[str, Any]:
    """The window's stored truth, its record and the truth the platform builds again."""
    window = scene.window
    session.refresh(window)
    rebuilt, stats = compute_evaluation_data_own_graph(session, frame_of(window))
    path = serialize_evaluation_data_to_parquet(rebuilt, scene.tmp / "rebuilt.parquet")
    return {
        "uri": window.groundtruth_uri,
        "sha256": window.groundtruth_sha256,
        "bytes_sha256": hashlib.sha256(scene.artifacts.get(window.groundtruth_uri)).hexdigest(),
        "stats": dict(window.stats or {}),
        "rebuilt_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "rebuilt_stats": stats,
    }


def _attribute(session: Session, scene: Declared, **extra: Any) -> dict[str, Any]:
    payload = {"knowledge_presence_set_id": scene.set_id, **extra}
    result: dict[str, Any] = (
        AttributeKnowledgeTransitionsOperation().execute(session, payload, emit=_quiet).result
    )
    session.flush()
    return result


@pytest.mark.parametrize("with_ontology", [False, True], ids=["presence-only", "with-ontology"])
def test_the_attribution_leaves_the_window_truth_unchanged(
    with_ontology: bool,
    pg: Session,  # noqa: F811
    declared: Declared,  # noqa: F811
) -> None:
    before = _truth_state(pg, declared)
    checked = _check(pg, declared)
    assert checked["differences"] == 0
    extra = {}
    if with_ontology:
        folder = scenario.ontology_store(declared.tmp / "ontology").store.folder
        extra["ontology_history_uri"] = folder.as_uri()
    result = _attribute(pg, declared, **extra)
    assert result["cut_release"] == 194 and result["ontology_history_read"] is with_ontology
    assert [(s["earlier"], s["later"], s["at_risk"]) for s in result["steps"]] == [
        (160, 172, 6),
        (172, 183, 5),
        (183, 194, 4),
    ]
    assert set(result["files"]) == {*CONTENT_FILES, "record.json"}
    counts = pq.read_table(load.local_folder(result["files"]["attribution_counts.parquet"]))
    assert counts.num_rows == result["counts_rows"] > 0
    record = json.loads(load.local_folder(result["files"]["record.json"]).read_text())
    assert record["instance"]["review"]["unattributed_pairs"] == result["unattributed_pairs"]
    assert record["instance"]["own_axis_read"] is with_ontology
    assert _truth_state(pg, declared) == before
    again = _check(pg, declared)
    assert again["differences"] == 0 and again["windows"] == checked["windows"]


def test_the_attribution_refuses_an_ontology_history_of_another_mark(
    pg: Session,  # noqa: F811
    declared: Declared,  # noqa: F811
) -> None:
    folder = scenario.ontology_store(declared.tmp / "ontology", 183).store.folder
    with pytest.raises(load.KnowledgePresenceRefused, match="of mark 183"):
        _attribute(pg, declared, ontology_history_uri=folder.as_uri())
