"""A receipt says a run did not finish only on evidence that it stopped short.

On 2026-11-30 the public window's evaluation page drew a red "This run did not
finish" over 179 of the 192 receipts it could read. Every one was a scored set:
a set cut at a depth from a deeper search and scored by ``score_prediction_set``,
whose job never splits into batches and so never counts any. The receipt read
the missing count as a short one.

These tests read real rows through the endpoint: the scoring job is whole when it
succeeds, a scored set is as complete as the search behind its candidates, a
native method's set is attributed by the column its writer fills, and a set with
no job is unattributed rather than unfinished.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.api.routers.receipts import get_receipt
from protea.core.operation_catalog import build_operation_registry
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.job import Job
from tests.helpers.prediction_sets import make_parents, make_prediction_set

pytestmark = pytest.mark.integration


@pytest.fixture()
def factory(postgres_url: str) -> Iterator[sessionmaker[Session]]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield sessionmaker(engine, future=True)
    Base.metadata.drop_all(engine)
    engine.dispose()


def _job(session: Session, operation: str, status: str, **over: Any) -> uuid.UUID:
    job = Job(operation=operation, queue_name="protea.jobs", status=status, **over)
    session.add(job)
    session.flush()
    return job.id


def _set(
    session: Session, parents: dict[str, uuid.UUID], job: uuid.UUID | None, meta: dict[str, Any]
) -> uuid.UUID:
    set_id = make_prediction_set(session, parents, meta)
    if job is not None:
        from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

        session.get(PredictionSet, set_id).job_id = job  # type: ignore[union-attr]
        session.flush()
    return set_id


def _scored(session: Session, parents: dict[str, uuid.UUID], candidates: uuid.UUID) -> uuid.UUID:
    """A set cut at depth 20 from ``candidates`` and scored, as ``score_prediction_set`` writes it."""
    scoring = _job(session, "score_prediction_set", "SUCCEEDED")
    meta = {
        "job_id": str(scoring),
        "scored_from": str(candidates),
        "scoring": {"depth": {"max_k_position": 20}},
    }
    return _set(session, parents, scoring, meta)


@pytest.fixture()
def world(factory: sessionmaker[Session]) -> dict[str, uuid.UUID]:
    with factory() as session:
        parents = make_parents(session)
        cancelled = _job(
            session, "predict_go_terms", "CANCELLED", progress_current=13, progress_total=37
        )
        whole = _job(
            session, "predict_go_terms", "SUCCEEDED", progress_current=37, progress_total=37
        )
        remnant = _set(session, parents, cancelled, {"job_id": str(cancelled)})
        complete = _set(session, parents, whole, {"job_id": str(whole)})
        native_job = _job(session, "run_homology_transfer", "SUCCEEDED")
        ids = {
            "cancelled": cancelled,
            "remnant": remnant,
            "scored_remnant": _scored(session, parents, remnant),
            "scored_whole": _scored(session, parents, complete),
            "native_job": native_job,
            "native": _set(session, parents, native_job, {"algorithm": "homology_vote"}),
            "unattributed": _set(session, parents, None, {}),
        }
        session.commit()
    return ids


def _receipt(factory: sessionmaker[Session], set_id: uuid.UUID) -> dict[str, Any]:
    return get_receipt(set_id, factory=factory, registry=build_operation_registry())


def _run(factory: sessionmaker[Session], set_id: uuid.UUID) -> dict[str, Any]:
    receipt = _receipt(factory, set_id)
    return {**receipt["run"], "job": receipt["job_id"]}


def test_a_scored_set_of_a_whole_search_finished(
    factory: sessionmaker[Session], world: dict[str, uuid.UUID]
) -> None:
    run = _run(factory, world["scored_whole"])
    assert run["finished"] is True
    assert run["status"] == "SUCCEEDED"
    assert run["batches_total"] is None


def test_a_scored_set_of_a_cancelled_search_did_not_and_names_that_search(
    factory: sessionmaker[Session], world: dict[str, uuid.UUID]
) -> None:
    run = _run(factory, world["scored_remnant"])
    assert run["finished"] is False
    assert (run["status"], run["batches_done"], run["batches_total"]) == ("CANCELLED", 13, 37)
    assert run["job_id"] == str(world["cancelled"])
    assert run["prediction_set_id"] == str(world["remnant"])


def test_the_cancelled_search_itself_did_not_finish(
    factory: sessionmaker[Session], world: dict[str, uuid.UUID]
) -> None:
    run = _run(factory, world["remnant"])
    assert run["finished"] is False
    assert run["prediction_set_id"] == str(world["remnant"])


def test_a_native_set_is_attributed_by_the_column_its_writer_fills(
    factory: sessionmaker[Session], world: dict[str, uuid.UUID]
) -> None:
    run = _run(factory, world["native"])
    assert run["finished"] is True
    assert run["job"] == str(world["native_job"])


def test_a_set_with_no_job_is_unattributed_rather_than_unfinished(
    factory: sessionmaker[Session], world: dict[str, uuid.UUID]
) -> None:
    run = _run(factory, world["unattributed"])
    assert run["finished"] is None
    assert run["job"] is None


def test_a_cut_set_says_the_depth_it_read_beside_the_depth_its_search_returned(
    factory: sessionmaker[Session], world: dict[str, uuid.UUID]
) -> None:
    cut = _receipt(factory, world["scored_whole"])["search"]
    assert cut["neighbours"] == 30
    assert cut["scoring_depth"] == {
        "max_k_position": 20,
        "max_sequence_rank": None,
        "max_distance": None,
    }
    search = _receipt(factory, world["remnant"])["search"]
    assert (search["neighbours"], search["scoring_depth"]) == (30, None)
