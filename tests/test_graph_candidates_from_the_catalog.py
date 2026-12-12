"""The retriever node states the candidate total from the catalog's estimate.

An exact count read the whole of go_prediction on every request of the graph
(about 100 s on the development store), so the evaluation page never loaded.
"""

from __future__ import annotations

from protea.api.routers import _graph_nodes, _graph_reads


def test_the_candidate_read_never_scans_the_candidate_table() -> None:
    sql = str(_graph_reads.QUERIES["candidates"]).lower()
    assert "pg_class" in sql and "reltuples" in sql
    assert "from go_prediction" not in sql
    assert "count(" not in sql


def test_the_total_is_said_to_be_an_estimate() -> None:
    assert _graph_nodes._about(354_738_336) == "About 354,738,336"


def test_a_table_never_analysed_is_an_unknown_total_not_a_negative_one() -> None:
    assert _graph_nodes._about(None) == "An unknown number of"
