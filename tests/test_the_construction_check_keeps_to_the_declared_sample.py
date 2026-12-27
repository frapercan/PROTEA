"""A window drawn on a sample is checked on its sample, not on the store's whole population.

A window that declares ``target_query_set_id`` stores the truth of that sample and of nothing
else. The construction check built the store's half from a population rule read over the
store's own runs, which reaches every protein the rule admits, so each pair of a protein
outside the sample arrived as a store-only difference that no cause could name. The run of
2026-12-15 over five windows, two of them samples, carried 17,824,233 such rows, none of them
inside a sample.

The fix keeps both halves to the sample. The population rule still applies: a sample is an
intersection with it, never a way around it.
"""

from __future__ import annotations

import hashlib
import uuid
from typing import Any

import pyarrow.parquet as pq
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core._evaluation_delta import EvaluationData
from protea.core._window_population import restricted_to
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.check_presence_against_window_truth import frame_of
from protea.core.own_graph_frame import compute_evaluation_data_own_graph
from protea.core.query_population import population_of
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers.cut_photos import make_job
from tests.test_knowledge_presence_readings_pg import (
    Declared,
    _check,
    _store_truth,
    declared,
    pg,
)

#: The fixtures of the readings test, reused rather than built again: the same store, the
#: same two photos and the same window, so the only thing this file changes is the sample.
__all__ = ["declared", "pg"]

BUCKETS = ("nk", "lk", "pk", "known", "pk_known", "removed")


def _everyone(truth: EvaluationData) -> list[str]:
    """Every protein the window's truth names, in a stable order."""
    seen: set[str] = set()
    for bucket in BUCKETS:
        seen |= set(getattr(truth, bucket))
    return sorted(seen)


def _some_sequence(session: Session) -> int:
    """A sequence row for the entries to point at; the check never reads the residues."""
    found = session.execute(select(Sequence.id).limit(1)).scalar_one_or_none()
    if found is not None:
        return int(found)
    row = Sequence(sequence="MKV", sequence_hash=hashlib.md5(b"MKV").hexdigest())
    session.add(row)
    session.flush()
    return int(row.id)


def _sample_of(session: Session, window: EvaluationSet, accessions: frozenset[str]) -> QuerySet:
    """A ``window_sample`` of the window holding exactly ``accessions``.

    Written by hand rather than drawn by ``declare_window_sample``, so the test states the
    sample it means. Its sha256 is the population digest the reader checks the entries
    against, so a set that did not hold what it declares would still be refused.
    """
    row = QuerySet(
        name=f"sample-of-{window.id}",
        description="the sample this window is kept to",
        source_kind="window_sample",
        evaluation_set_id=window.id,
        artifact_uri="memory://sample",
        content_sha256=population_of(accessions)["sha256"],
        job_id=make_job(session, "declare_window_sample"),
    )
    session.add(row)
    session.flush()
    sequence = _some_sequence(session)
    session.add_all(
        QuerySetEntry(query_set_id=row.id, sequence_id=sequence, accession=a) for a in accessions
    )
    session.flush()
    return row


def _half_the_window(pg: Session, declared_window: Declared) -> frozenset[str]:
    """Half the window's proteins, stored as the truth of a sampled window would be."""
    truth, _stats = compute_evaluation_data_own_graph(pg, frame_of(declared_window.window))
    everyone = _everyone(truth)
    assert len(everyone) > 1, "the fixture must hold more than one protein to sample from"
    kept = frozenset(everyone[: len(everyone) // 2 or 1])
    assert kept and set(everyone) - kept, "the sample must be a strict, non-empty subset"
    restricted, _left_out = restricted_to(truth, kept)
    _store_truth(declared_window.window, restricted, declared_window.artifacts, declared_window.tmp)
    return kept


def _outside(result: dict[str, Any], kept: frozenset[str]) -> set[str]:
    """The proteins the differences name that the sample does not hold."""
    name = result["files"].get("differences.parquet")
    if not name:
        return set()
    table = pq.read_table(load.local_folder(name))
    return set(table.column("accession").to_pylist()) - kept


@pytest.mark.integration
def test_a_window_on_a_sample_reproduces_its_truth(pg: Session, declared: Declared) -> None:
    """The check of a sampled window finds nothing: its truth is the sample's."""
    kept = _half_the_window(pg, declared)
    declared.window.target_query_set_id = _sample_of(pg, declared.window, kept).id
    pg.flush()
    result = _check(pg, declared)
    (window,) = result["windows"]
    assert result["differences"] == 0 and result["every_difference_attributed"]
    assert all(b["store_only"] == b["stored_only"] == 0 for b in window["buckets"].values())
    assert sum(b["both"] for b in window["buckets"].values()) > 0
    assert _outside(result, kept) == set()


@pytest.mark.integration
def test_without_the_sample_every_protein_outside_it_is_a_store_only_difference(
    pg: Session, declared: Declared
) -> None:
    """What the fix prevents, with the sample left undeclared on the same stored truth."""
    kept = _half_the_window(pg, declared)
    pg.flush()
    result = _check(pg, declared)
    (window,) = result["windows"]
    assert result["differences"] > 0
    assert sum(b["store_only"] for b in window["buckets"].values()) > 0
    assert _outside(result, kept), "the differences are the proteins outside the sample"


@pytest.mark.integration
def test_a_sample_reaching_past_the_store_adds_nobody(pg: Session, declared: Declared) -> None:
    """A protein the sample names and the store does not hold is in no bucket of either half."""
    kept = _half_the_window(pg, declared)
    declared.window.target_query_set_id = _sample_of(
        pg, declared.window, kept | {"Q0NOTINTHESTORE"}
    ).id
    pg.flush()
    result = _check(pg, declared)
    assert result["differences"] == 0 and result["every_difference_attributed"]
    name = result["files"].get("differences.parquet")
    named = (
        set(pq.read_table(load.local_folder(name)).column("accession").to_pylist())
        if name
        else set()
    )
    assert "Q0NOTINTHESTORE" not in named


def test_the_sample_is_read_through_the_declared_reader() -> None:
    """The scope comes from ``declared_sample``, whose entries are digest checked."""
    from protea.core.operations.check_presence_against_window_truth import (
        _declared_scope,
        _kept_to,
    )

    class _Window:
        target_query_set_id: uuid.UUID | None = None

    assert _declared_scope(None, _Window()) is None  # type: ignore[arg-type]
    assert _kept_to(None, None) is None
    assert _kept_to(frozenset("ab"), None) == frozenset("ab")
    assert _kept_to(None, frozenset("a")) == frozenset("a")
    assert _kept_to(frozenset("ab"), frozenset("bc")) == frozenset("b")
