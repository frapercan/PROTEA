"""The migration that admits the content names of the binding rule and the parity frame.

``3c8f1a6d2b94`` widens three check constraints so a row may hold the current name
(``binding_and_ancestors_t1``, ``parity``) beside the earlier one (``cafa``, ``lafa``),
which stored rows keep (:mod:`protea.core.earlier_names`). It writes no row; its
downgrade refuses while a row holds a current name the restored checks would reject.
"""

from __future__ import annotations

import importlib.util
import pathlib
import re
import uuid
from types import ModuleType

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from protea.core.operations._evaluate_prediction_set_payload import RESULT_FRAMES
from protea.core.window_declarations import OWN_GRAPH_FRAME
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation import evaluation_result as result_model
from protea.infrastructure.orm.models.annotation import evaluation_set as model
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

_VERSIONS = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"


def _module(revision: str) -> ModuleType:
    """A migration loaded by path: ``alembic/`` is not a package."""
    (path,) = _VERSIONS.glob(f"{revision}_*.py")
    spec = importlib.util.spec_from_file_location(f"_{revision}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


MIGRATION = _module("3c8f1a6d2b94")


def test_it_follows_the_migration_that_widens_every_short_name() -> None:
    assert MIGRATION.down_revision == "6b1e4d8a2f57"


def test_it_installs_the_models_texts() -> None:
    assert MIGRATION.BINDING_RULE_CHECK == model.BINDING_RULE_CHECK
    assert MIGRATION.TRUTH_RULES_CHECK == model.TRUTH_RULES_CHECK
    assert MIGRATION.RESULT_FRAME_CHECK == result_model.RESULT_FRAME_CHECK


def test_it_restores_the_texts_the_chain_installed() -> None:
    assert MIGRATION.PREVIOUS_BINDING_RULE_CHECK == _module("7c2e9b4d1a6f").BINDING_RULE_CHECK
    assert MIGRATION.PREVIOUS_TRUTH_RULES_CHECK == _module("5d3a8c1f7b24").TRUTH_RULES_CHECK
    (frame,) = _VERSIONS.glob("c3d5e7f9a1b2_*.py")
    assert f'"{MIGRATION.PREVIOUS_RESULT_FRAME_CHECK}"' in frame.read_text()


def test_the_frame_check_admits_the_labels_and_the_earlier_spelling() -> None:
    quoted = re.findall(r"'([^']*)'", result_model.RESULT_FRAME_CHECK)
    assert quoted == [*RESULT_FRAMES, "lafa"]


def test_it_writes_no_row() -> None:
    text = (_VERSIONS / pathlib.Path(MIGRATION.__file__).name).read_text()
    assert not re.search(r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM)\b", text, re.I)


# --------------------------------------------------------------- against Postgres


@pytest.fixture()
def pg_engine(postgres_url: str):
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _store_a_window(engine, binding: str) -> uuid.UUID:
    with Session(engine, future=True) as session:
        snapshot = OntologySnapshot(
            obo_version=f"releases/{uuid.uuid4().hex[:8]}", obo_url="file:///dev/null"
        )
        session.add(snapshot)
        session.flush()
        corpus = AnnotationSet(source="goa", ontology_snapshot_id=snapshot.id)
        session.add(corpus)
        session.flush()
        row = EvaluationSet(
            old_annotation_set_id=corpus.id,
            new_annotation_set_id=corpus.id,
            pivot_snapshot_id=snapshot.id,
            old_native_snapshot_id=snapshot.id,
            new_native_snapshot_id=snapshot.id,
            truth_profile="own_graph",
            toi_rule="both_ends_trimmed",
            not_codes="experimental",
            target_population="swissprot_same_sequence",
            binding_rule=binding,
            stats={},
            truth_rules={**OWN_GRAPH_FRAME.as_json(), "binding": binding},
        )
        session.add(row)
        session.commit()
        return row.id


def _migrate(engine, step: str) -> None:
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(MIGRATION, step)()


@pytest.mark.integration
def test_a_window_under_either_name_is_stored(pg_engine) -> None:
    assert _store_a_window(pg_engine, "binding_and_ancestors_t1")
    assert _store_a_window(pg_engine, "cafa")


@pytest.mark.integration
def test_the_downgrade_refuses_while_a_row_holds_a_current_name(pg_engine) -> None:
    _store_a_window(pg_engine, "binding_and_ancestors_t1")
    with pytest.raises(RuntimeError, match="binding_and_ancestors_t1 or parity"):
        _migrate(pg_engine, "downgrade")


@pytest.mark.integration
def test_the_downgrade_restores_checks_that_admit_only_the_earlier_name(pg_engine) -> None:
    _store_a_window(pg_engine, "cafa")
    _migrate(pg_engine, "downgrade")
    with pytest.raises(DBAPIError, match="ck_evaluation_set_"):
        _store_a_window(pg_engine, "binding_and_ancestors_t1")
    _migrate(pg_engine, "upgrade")
    assert _store_a_window(pg_engine, "binding_and_ancestors_t1")
