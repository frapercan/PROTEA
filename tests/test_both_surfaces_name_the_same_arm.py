"""The list of a window's results names an arm the way the window summary does.

Two surfaces list the results of a window, and each built its own arm. The
summary read the fields an arm is told apart by; the list read three of them --
model, scoring and method -- and the page that serves a reader reads the list.
Measured on the public window of 341 results, those three gave 26 distinct
names, eleven of which named more than one arm and the worst of them 58, so the
only thing left to tell two rows apart was the row's hex id, which names nothing
to a reader. The fields the summary reads gave 339 names for the same rows.

``_arm_identity`` states the rule for the other three surfaces: the fields are
written once, because a copy is how a field comes to be in three surfaces and
not the fourth. These tests fail if either surface grows its own builder again.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.services._annotations_evaluation_helpers import list_evaluation_results_data
from protea.services._window_summary import window_summary_data

#: Every field beyond the first three that makes two arms two arms. A name built
#: without one of these merges two experiments under one label.
TELLING_FIELDS = (
    "depth",
    "reading",
    "exclude_self",
    "self_exclusion",
    "donors",
    "donor_set",
    "evidence_channels",
    "search_space",
)


@pytest.mark.integration
class TestBothSurfacesNameTheSameArm:
    @pytest.fixture()
    def window(self, postgres_url: str):
        engine = create_engine(postgres_url, future=True)
        Base.metadata.drop_all(engine)
        Base.metadata.create_all(engine)
        window, prediction_set = uuid.uuid4(), uuid.uuid4()
        with Session(engine, future=True) as session:
            session.execute(text("SET session_replication_role = 'replica'"))
            # Through the ORM, so the column defaults this table declares apply:
            # the real table refuses a set with no producer
            # (``ck_prediction_set_has_a_producer``), which a hand-written
            # INSERT of nulls discovers only against Postgres.
            config = EmbeddingConfig(model_name="facebook/esm2_t33_650M_UR50D", layer_indices=[-1])
            session.add(config)
            session.flush()
            ids = {"o": uuid.uuid4(), "n": uuid.uuid4(), "s": uuid.uuid4()}
            session.execute(
                text(
                    "INSERT INTO evaluation_set (id, old_annotation_set_id, "
                    "new_annotation_set_id, pivot_snapshot_id, old_native_snapshot_id, "
                    "new_native_snapshot_id, stats) "
                    "VALUES (:w, :o, :n, :s, :s, :s, '{}'::jsonb)"
                ),
                {"w": window, **ids},
            )
            session.execute(
                text(
                    "INSERT INTO prediction_set (id, annotation_set_id, ontology_snapshot_id, "
                    "embedding_config_id, limit_per_entry, meta) "
                    "VALUES (:p, :a, :o, :e, 30, CAST(:m AS jsonb))"
                ),
                {
                    "p": prediction_set,
                    "a": ids["o"],
                    "o": ids["s"],
                    "e": config.id,
                    "m": '{"self_exclusion": "accession", '
                    '"donor_policy": {"evidence_codes": ["EXP", "IDA"]}}',
                },
            )
            session.execute(
                text(
                    "INSERT INTO evaluation_result (id, evaluation_set_id, prediction_set_id, "
                    "results, created_at) VALUES (:r, :w, :p, '{}'::jsonb, :c)"
                ),
                {
                    "r": uuid.uuid4(),
                    "w": window,
                    "p": prediction_set,
                    "c": datetime(2026, 11, 30, 3, 0, tzinfo=UTC),
                },
            )
            session.commit()
        yield engine, window
        Base.metadata.drop_all(engine)
        engine.dispose()

    def test_the_two_surfaces_agree_field_by_field(self, window) -> None:
        engine, window_id = window
        with Session(engine, future=True) as session:
            listed = list_evaluation_results_data(session, window_id)
            summarised = window_summary_data(session, window_id)["results"]
        assert len(listed) == len(summarised) == 1
        assert listed[0]["arm"] == summarised[0]["arm"]

    def test_the_arm_carries_the_fields_that_tell_two_arms_apart(self, window) -> None:
        engine, window_id = window
        with Session(engine, future=True) as session:
            arm = list_evaluation_results_data(session, window_id)[0]["arm"]
        missing = [f for f in TELLING_FIELDS if f not in arm]
        assert not missing, f"the list's arm cannot distinguish by {missing}"

    def test_what_the_set_declared_reaches_the_list(self, window) -> None:
        """Not just the keys: a value the record holds must survive the trip."""
        engine, window_id = window
        with Session(engine, future=True) as session:
            arm = list_evaluation_results_data(session, window_id)[0]["arm"]
        assert arm["self_exclusion"] == "accession"
        assert arm["donors"] == "experimental"
        assert arm["model"] == "facebook/esm2_t33_650M_UR50D"
        assert arm["depth"] == 30  # what it retrieved, with no declared cut
