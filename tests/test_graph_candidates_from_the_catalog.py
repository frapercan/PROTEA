"""The retriever node states the candidate total from the catalog's estimate.

An exact count read the whole of go_prediction on every request of the graph
(about 100 s on the development store), so the evaluation page never loaded.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection

from protea.api.routers import _graph_producer_column, _graph_reads


def test_the_candidate_read_never_scans_the_candidate_table() -> None:
    sql = str(_graph_reads.QUERIES["candidates"]).lower()
    assert "pg_class" in sql and "reltuples" in sql
    assert "from go_prediction" not in sql
    assert "count(" not in sql


def test_the_total_is_said_to_be_an_estimate() -> None:
    record = {"candidates": [{"candidates": 354_000_000}, {"candidates": 738_336}]}
    assert _graph_producer_column.candidate_total(record) == "About 354,738,336"


def test_a_table_never_analysed_is_an_unknown_total_not_a_negative_one() -> None:
    record = {"candidates": [{"candidates": 354_738_336}, {"candidates": -1}]}
    assert _graph_producer_column.candidate_total(record) == "An unknown number of"


@pytest.fixture()
def probe_schema(postgres_url: str) -> Iterator[Connection]:
    """A schema of its own first on the search path, in a transaction rolled back.

    The query names ``'go_prediction'::regclass``, which resolves through the
    search path, so a table created here answers it whatever else the suite's
    Postgres holds; the rollback leaves the target as it was found.
    """
    engine = create_engine(postgres_url, future=True)
    conn = engine.connect()
    try:
        conn.execute(text("CREATE SCHEMA graph_candidates_probe"))
        conn.execute(text("SET LOCAL search_path TO graph_candidates_probe"))
        conn.execute(text("CREATE TABLE go_prediction (id integer)"))
        yield conn
    finally:
        conn.rollback()
        conn.close()
        engine.dispose()


def _total(conn: Connection) -> str:
    rows = conn.execute(_graph_reads.QUERIES["candidates"]).mappings().all()
    return _graph_producer_column.candidate_total({"candidates": [dict(r) for r in rows]})


@pytest.mark.integration
def test_the_estimate_is_unknown_until_analysed_then_the_count(probe_schema: Connection) -> None:
    conn = probe_schema
    conn.execute(text("INSERT INTO go_prediction SELECT generate_series(1, 1000)"))
    rows = conn.execute(_graph_reads.QUERIES["candidates"]).mappings().all()
    assert len(rows) == 1
    assert _total(conn) == "An unknown number of"
    conn.execute(text("ANALYZE go_prediction"))
    assert _total(conn) == "About 1,000"


@pytest.mark.integration
def test_a_parent_with_children_is_unknown_not_its_own_rows(probe_schema: Connection) -> None:
    conn = probe_schema
    conn.execute(text("CREATE TABLE go_prediction_child () INHERITS (go_prediction)"))
    conn.execute(text("INSERT INTO go_prediction_child SELECT generate_series(1, 1000)"))
    conn.execute(text("ANALYZE go_prediction"))
    assert conn.execute(_graph_reads.QUERIES["candidates"]).mappings().all() == []
    assert _total(conn) == "An unknown number of"
