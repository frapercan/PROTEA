"""The migration that drops four indexes of ``go_prediction`` no reader needs.

Two halves. Without a database: the migration pins its revision and names an
existing parent, renders the concurrent DDL it is meant to, rebuilds on a
downgrade exactly what the creating migrations declared, and the model no longer
declares what the migration drops.
Against Postgres (``--with-postgres``, CI): the round trip on a schema built from
the models. The downgrade builds the four indexes with the definitions the store
holds today, the upgrade drops them and keeps the other four, and a second
upgrade passes through.

As in ``test_window_roles_migration.py``, the live half applies THIS migration's
``upgrade`` and ``downgrade`` rather than walking the chain to head. It runs them
on a connection with no open transaction, because ``autocommit_block`` commits
the one it finds and a concurrent index statement cannot run inside one.
"""

from __future__ import annotations

import importlib.util
import io
import pathlib
import re
from types import ModuleType

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text

from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.go_prediction import GOPrediction

_VERSIONS = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"
_MIGRATION = _VERSIONS / "6765c9d7fdef_go_prediction_drops_four_indexes_no_reader_needs.py"

#: The four dropped indexes as ``pg_indexes.indexdef`` shows them on the store.
_DROPPED_DEFINITIONS = {
    "ix_go_prediction_prediction_set_id": (
        "CREATE INDEX ix_go_prediction_prediction_set_id ON public.go_prediction "
        "USING btree (prediction_set_id)"
    ),
    "ix_go_prediction_set_accession": (
        "CREATE INDEX ix_go_prediction_set_accession ON public.go_prediction "
        "USING btree (prediction_set_id, protein_accession)"
    ),
    "ix_go_prediction_sequence_rank": (
        "CREATE INDEX ix_go_prediction_sequence_rank ON public.go_prediction "
        "USING btree (prediction_set_id, sequence_rank) WHERE (sequence_rank IS NOT NULL)"
    ),
    "ix_go_prediction_jsonb_gin": (
        "CREATE INDEX ix_go_prediction_jsonb_gin ON public.go_prediction "
        "USING gin (predictions_jsonb)"
    ),
}

#: What stays: the primary key, the unique index and two single-column indexes.
_KEPT = {
    "go_prediction_pkey",
    "uq_go_prediction_set_protein_term",
    "ix_go_prediction_go_term_id",
    "ix_go_prediction_protein_accession",
}


def _module() -> ModuleType:
    """Loaded by path: ``alembic/`` is not a package and the library shadows the name."""
    spec = importlib.util.spec_from_file_location("_6765c9d7fdef", _MIGRATION)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _rendered(step: str) -> str:
    """The DDL ``step`` emits for Postgres, rendered offline: no database needed."""
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        getattr(_module(), step)()
    return buffer.getvalue()


# ------------------------------------------------------------ without a database


def test_the_module_pins_its_revision_and_names_an_existing_parent() -> None:
    module = _module()
    assert module.revision == "6765c9d7fdef"
    # The parent is not pinned by value: parallel changes are re-chained when
    # they merge. It has to name a revision that exists, and not this one.
    assert module.down_revision and module.down_revision != module.revision
    declared = {
        match
        for path in _VERSIONS.glob("*.py")
        for match in re.findall(
            r'^revision(?::\s*str)?\s*=\s*["\'](\w+)["\']', path.read_text(), re.M
        )
    }
    assert module.down_revision in declared


def test_the_upgrade_drops_exactly_the_four_concurrently_if_they_exist() -> None:
    ddl = _rendered("upgrade")
    dropped = re.findall(r"DROP INDEX CONCURRENTLY IF EXISTS (\w+)", ddl)
    assert sorted(dropped) == sorted(_DROPPED_DEFINITIONS)
    assert "CREATE" not in ddl
    for kept in _KEPT:
        assert kept not in ddl


def test_the_downgrade_rebuilds_the_four_as_their_creating_migrations_declared() -> None:
    ddl = " ".join(_rendered("downgrade").split())
    expected = (
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_go_prediction_jsonb_gin "
        "ON go_prediction USING gin (predictions_jsonb)",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_go_prediction_sequence_rank "
        "ON go_prediction (prediction_set_id, sequence_rank) WHERE sequence_rank IS NOT NULL",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_go_prediction_set_accession "
        "ON go_prediction (prediction_set_id, protein_accession)",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_go_prediction_prediction_set_id "
        "ON go_prediction (prediction_set_id)",
    )
    for statement in expected:
        assert statement in ddl, statement
    assert "DROP" not in ddl


def test_the_downgrade_definitions_match_the_creating_migrations() -> None:
    # Each rebuilt index is read back from the migration that first created it,
    # so a downgrade lands on the schema the chain had.
    sources = {
        "ix_go_prediction_prediction_set_id": "cdd8510858db_initial_schema.py",
        "ix_go_prediction_set_accession": "5fc2eb0f986d_add_composite_indexes_for_knn.py",
        "ix_go_prediction_sequence_rank": "e3c8b7a1f592_depth_is_counted_in_sequences.py",
        "ix_go_prediction_jsonb_gin": "ccc0494d22f5_t3_1_goprediction_predictions_jsonb.py",
    }
    for name, columns, options in _module().DROPPED_INDEXES:
        source = (_VERSIONS / sources[name]).read_text()
        assert name in source
        assert all(f"'{c}'" in source or f'"{c}"' in source for c in columns)
        if "postgresql_where" in options:
            assert 'sa.text("sequence_rank IS NOT NULL")' in source
        if "postgresql_using" in options:
            assert 'postgresql_using="gin"' in source


def test_the_model_no_longer_declares_what_the_migration_drops() -> None:
    table = GOPrediction.__table__
    declared = {index.name for index in table.indexes}
    assert declared.isdisjoint(_DROPPED_DEFINITIONS)
    assert {"ix_go_prediction_go_term_id", "ix_go_prediction_protein_accession"} <= declared
    unique = {
        constraint.name
        for constraint in table.constraints
        if constraint.name == "uq_go_prediction_set_protein_term"
    }
    assert unique == {"uq_go_prediction_set_protein_term"}
    assert table.c["prediction_set_id"].index is not True


# ------------------------------------------------------------ against Postgres


@pytest.fixture
def pg_engine(postgres_url: str):
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _apply(engine, step: str) -> None:
    """Run ``step`` of this migration on a connection with no open transaction."""
    with engine.connect() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(_module(), step)()


def _indexes(engine) -> dict[str, str]:
    with engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'go_prediction'"
            )
        ).all()
    return {name: definition for name, definition in rows}


@pytest.mark.integration
def test_the_round_trip_rebuilds_the_store_definitions_and_drops_them_again(pg_engine) -> None:
    before = _indexes(pg_engine)
    assert set(before) == _KEPT

    _apply(pg_engine, "downgrade")
    rebuilt = _indexes(pg_engine)
    assert set(rebuilt) == _KEPT | set(_DROPPED_DEFINITIONS)
    for name, definition in _DROPPED_DEFINITIONS.items():
        assert rebuilt[name] == definition

    _apply(pg_engine, "upgrade")
    assert _indexes(pg_engine) == before

    # A store that no longer has them passes through.
    _apply(pg_engine, "upgrade")
    assert _indexes(pg_engine) == before
