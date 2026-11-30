"""A result's seal resolves to the fields it stands for, where the code can say.

The current results record no harness label, no window token and no arms, and
the evaluation page drew "frame ?", "window ?" and "arms ?" for them: 341 of the
public window's 341 results on 2026-11-30. Their seal is the one frame they
carry, and a digest alone names no window, no accretion table and no grid.

The evaluation seals its own result (``seal_one``) and records the material
nowhere, so the bulk seal's table (``evaluation_frame``) holds none of the
current frames: it was empty on the development store, whose 590 results all
resolve by the first way below. Two ways lead back from a seal to its fields,
and these tests read both on Postgres: the row's own material when it still
hashes to the stored seal, and the material a bulk seal stored under the digest.
A seal that resolves neither way is left out, never guessed.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from protea.core.operations.seal_evaluation_frames import frame_materials, seal_one
from protea.infrastructure.orm.base import Base
from protea.services._annotations_evaluation_helpers import get_evaluation_result_data

pytestmark = pytest.mark.integration

PIVOT = "fb8fef9b-1ed6-43eb-84f7-369149285d9e"
ACCRETION = "4c77dc1e-c010-4fd3-9386-c9fc531ce65a"
#: A seal no row's own fields hash to: a row whose producing job is gone, say.
FOREIGN_SEAL = "f-0123456789abcdef01234567"
STORED_MATERIAL = {"evaluation_set_id": "stored", "th_step": 0.01}


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine, future=True) as session:
        # The rows a result needs and nothing the frame reads is left out.
        session.execute(text("SET session_replication_role = 'replica'"))
        yield session
        session.rollback()
    with engine.begin() as connection:
        connection.execute(text("DROP TABLE IF EXISTS evaluation_frame"))
    Base.metadata.drop_all(engine)
    engine.dispose()


def _window(pg: Session) -> uuid.UUID:
    window = uuid.uuid4()
    pg.execute(
        text(
            "INSERT INTO evaluation_set (id, old_annotation_set_id, new_annotation_set_id, "
            "pivot_snapshot_id, old_native_snapshot_id, new_native_snapshot_id, stats) "
            "VALUES (:w, :o, :n, :s, :s, :s, CAST(:stats AS jsonb))"
        ),
        {
            "w": window,
            "o": uuid.uuid4(),
            "n": uuid.uuid4(),
            "s": PIVOT,
            "stats": json.dumps({"pivot_ontology_snapshot_id": PIVOT}),
        },
    )
    return window


def _result(pg: Session, window: uuid.UUID, seal: str | None) -> uuid.UUID:
    """A result evaluated by a job that read percentile ranks, as the current evaluator records it."""
    job = uuid.uuid4()
    payload = {"information_accretion_set_id": ACCRETION, "score_reading": "percentile_rank"}
    pg.execute(
        text(
            "INSERT INTO job (id, operation, queue_name, status, payload, meta, tags) "
            "VALUES (:j, 'run_cafa_evaluation', 'protea.evaluations', 'SUCCEEDED', "
            "CAST(:p AS jsonb), '{}'::jsonb, '{}')"
        ),
        {"j": job, "p": json.dumps(payload)},
    )
    result = uuid.uuid4()
    record = {
        "population": {"rule": "all_targets"},
        "terms_of_interest": {"rule": "live_in_both_ends"},
    }
    pg.execute(
        text(
            "INSERT INTO evaluation_result (id, evaluation_set_id, prediction_set_id, job_id, "
            "results, frame_digest, created_at) "
            "VALUES (:r, :w, :p, :j, CAST(:res AS jsonb), :seal, now())"
        ),
        {
            "r": result,
            "w": window,
            "p": uuid.uuid4(),
            "j": job,
            "res": json.dumps(record),
            "seal": seal,
        },
    )
    return result


def _sealed(pg: Session, window: uuid.UUID) -> uuid.UUID:
    result = _result(pg, window, None)
    assert seal_one(pg, result, lambda *_args: None) is not None
    return result


def _store_frame(pg: Session, digest: str, material: dict[str, Any]) -> None:
    """The bulk seal's table, as its migration creates it, with one frame stored."""
    pg.execute(
        text(
            "CREATE TABLE IF NOT EXISTS evaluation_frame (digest varchar(32) PRIMARY KEY, "
            "material jsonb NOT NULL, fields jsonb NOT NULL, provenance jsonb, "
            "first_sealed_at timestamptz NOT NULL DEFAULT now())"
        )
    )
    pg.execute(
        text(
            "INSERT INTO evaluation_frame (digest, material, fields) "
            "VALUES (:d, CAST(:m AS jsonb), '[]'::jsonb)"
        ),
        {"d": digest, "m": json.dumps(material)},
    )


def test_a_seal_its_evaluation_made_resolves_to_the_fields_it_was_taken_over(pg: Session) -> None:
    window = _window(pg)
    result = _sealed(pg, window)

    material = frame_materials(pg, [result])[str(result)]

    assert material["evaluation_set_id"] == str(window)
    assert material["pivot_snapshot_id"] == PIVOT
    assert material["information_accretion_set_id"] == ACCRETION
    assert material["score_reading"] == "percentile_rank"
    assert material["restrict_gt_to_predicted"] is False
    assert material["toi_rule"] == "live_in_both_ends"
    assert material["th_step"] == 0.01


def test_the_record_a_reader_opens_carries_it(pg: Session) -> None:
    window = _window(pg)
    result = _sealed(pg, window)

    record = get_evaluation_result_data(pg, window, result)

    assert record["frame_material"] == frame_materials(pg, [result])[str(result)]
    assert record["frame_digest"].startswith("f-")


def test_a_seal_its_fields_no_longer_hash_to_is_left_out(pg: Session) -> None:
    window = _window(pg)
    result = _result(pg, window, FOREIGN_SEAL)

    assert frame_materials(pg, [result]) == {}
    assert get_evaluation_result_data(pg, window, result)["frame_material"] is None


def test_the_material_a_bulk_seal_stored_resolves_it(pg: Session) -> None:
    window = _window(pg)
    result = _result(pg, window, FOREIGN_SEAL)
    _store_frame(pg, FOREIGN_SEAL, STORED_MATERIAL)

    assert frame_materials(pg, [result]) == {str(result): STORED_MATERIAL}


def test_an_unsealed_result_has_no_frame_to_resolve(pg: Session) -> None:
    window = _window(pg)
    result = _result(pg, window, None)

    assert frame_materials(pg, [result]) == {}
    assert frame_materials(pg, []) == {}
