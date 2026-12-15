"""Invariant 18, the database's half: the t0 knowledge category of every (protein, aspect) a
fitting window scores, read from the store with the input states untouched, equals the
category the window's stored truth files its gains under, every difference attributed.

The window is 160->194 of the scenario. P11111 holds, at 160, a function side that is
protein binding alone beside a process term: the binding rule leaves t0 untouched in the
window frame, so the store reads the same category from its untouched input state. A stored
truth whose category for P11111 differs from the store's is attributed to its binding-only
side, the first cause that holds of it (the binding rule's moment, the declared difference 5
of S12b). The store's half is
``tests/test_store_reproduces_the_window_truth.py``.
"""

from __future__ import annotations

from typing import Any

import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.check_presence_against_window_truth import frame_of
from protea.core.own_graph_frame import compute_evaluation_data_own_graph
from tests.helpers.presence_photos import P1
from tests.test_knowledge_presence_readings_pg import (  # noqa: F401
    Declared,
    _check,
    _store_truth,
    declared,
    pg,
)


def _categories(result: dict[str, Any]) -> dict[str, Any]:
    (window,) = result["windows"]
    found: dict[str, Any] = window["t0_category"]
    return found


def test_the_t0_category_matches_the_stored_groundtruth(
    pg: Session,  # noqa: F811
    declared: Declared,  # noqa: F811
) -> None:
    result = _check(pg, declared)
    categories = _categories(result)
    assert categories["pairs"] > 0
    assert categories["equal"] == categories["pairs"]
    assert categories["differences"] == 0 == result["t0_category_differences"]
    assert set(categories["by_cause"].values()) == {0}
    # P11111's function side at 160 is protein binding alone.
    assert categories["binding_only_function_proteins"] >= 1
    assert all(r["stored"] == r["store"] for r in categories["stored_by_store"])
    assert result["every_difference_attributed"]


def test_a_category_the_binding_rule_would_change_is_attributed_to_the_binding_side(
    pg: Session,  # noqa: F811
    declared: Declared,  # noqa: F811
) -> None:
    truth, _stats = compute_evaluation_data_own_graph(pg, frame_of(declared.window))
    # Every gain P11111 makes in an aspect it held nothing in at 160 filed as no knowledge.
    gained = truth.lk.pop(P1, set())
    assert gained, "P11111 gains in an aspect it held nothing in at 160"
    truth.nk.setdefault(P1, set()).update(gained)
    _store_truth(declared.window, truth, declared.artifacts, declared.tmp)
    pg.flush()
    result = _check(pg, declared)
    categories = _categories(result)
    assert categories["differences"] == 1 == result["t0_category_differences"]
    assert categories["by_cause"]["binding_only_side"] == 1
    table = pq.read_table(load.local_folder(result["files"]["t0_category_differences.parquet"]))
    (row,) = table.to_pylist()
    assert (row["accession"], row["stored"], row["store"], row["cause"]) == (
        P1,
        "no_knowledge",
        "limited_knowledge",
        "binding_only_side",
    )
