"""The migration that renames the window role test_spent to held_out_test (c6e2d4667a5e).

Two halves. Without a database: the migration follows a revision that exists,
installs the model's CHECK text and restores the one b71e2396e5c3 installed, the
two texts differ by the rename alone, and each direction takes its three steps in
the one order that works: drop the CHECK, rename the rows, create the other
CHECK. Against Postgres (``--with-postgres``, CI): a row stored as ``test_spent``
comes out of the upgrade as ``held_out_test`` and out of the downgrade as
``test_spent`` again, the other roles are left alone, and each CHECK refuses the
other spelling.

The live half applies THIS migration's ``upgrade`` and ``downgrade`` on a schema
built from the models, as the other migration tests do, rather than walking the
whole chain to head.
"""

from __future__ import annotations

import importlib.util
import io
import pathlib
import re
import uuid
from types import ModuleType

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation import evaluation_set as model
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

_VERSIONS = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"
_MIGRATION = _VERSIONS / "c6e2d4667a5e_the_window_role_test_spent_is_renamed_held_out_test.py"
#: The revision that installed the CHECK this one replaces.
_ROLES = _VERSIONS / "b71e2396e5c3_evaluation_set_window_roles_and_truth_rules.py"


def _module(path: pathlib.Path = _MIGRATION) -> ModuleType:
    """Loaded by path: ``alembic/`` is not a package and the library shadows the name."""
    spec = importlib.util.spec_from_file_location(f"_{path.name[:12]}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _rendered(step: str) -> str:
    """The SQL ``step`` emits for Postgres, rendered offline: no database needed."""
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        getattr(_module(), step)()
    return buffer.getvalue()


def _quoted(sql: str) -> list[str]:
    return re.findall(r"'([^']*)'", sql)


# ------------------------------------------------------------ without a database


def test_it_follows_a_revision_that_exists() -> None:
    module = _module()
    assert module.revision == "c6e2d4667a5e"
    declared = {
        match
        for path in _VERSIONS.glob("*.py")
        for match in re.findall(
            r"^revision(?::\s*str)?\s*=\s*[\"\'](\w+)[\"\']", path.read_text(), re.M
        )
    }
    assert module.down_revision in declared
    assert module.down_revision != module.revision


def test_it_installs_the_models_check_and_restores_the_one_before() -> None:
    module = _module()
    assert module.WINDOW_ROLE_CHECK == model.WINDOW_ROLE_CHECK
    assert module.PREVIOUS_WINDOW_ROLE_CHECK == _module(_ROLES).WINDOW_ROLE_CHECK


def test_the_two_checks_differ_by_the_rename_alone() -> None:
    module = _module()
    before = _quoted(module.PREVIOUS_WINDOW_ROLE_CHECK)
    after = _quoted(module.WINDOW_ROLE_CHECK)
    assert ["held_out_test" if role == "test_spent" else role for role in before] == after
    assert "test_spent" not in after


@pytest.mark.parametrize(
    ("step", "old", "new"),
    [("upgrade", "test_spent", "held_out_test"), ("downgrade", "held_out_test", "test_spent")],
)
def test_each_direction_renames_the_rows_between_the_two_checks(
    step: str, old: str, new: str
) -> None:
    sql = _rendered(step)
    drop = sql.index("DROP CONSTRAINT ck_evaluation_set_window_role")
    rename = sql.index(
        f"UPDATE evaluation_set SET window_role = '{new}' WHERE window_role = '{old}'"
    )
    create = sql.index("ADD CONSTRAINT ck_evaluation_set_window_role CHECK")
    assert drop < rename < create
    assert f"'{new}'" in sql[create:] and f"'{old}'" not in sql[create:]
    # The rename and nothing else: one UPDATE, and no column or other constraint.
    assert sql.count("UPDATE") == 1
    assert "ALTER COLUMN" not in sql
    assert "ck_evaluation_set_truth_rules" not in sql


# --------------------------------------------------------------- against Postgres


@pytest.fixture()
def pg_engine(postgres_url: str):
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _apply(engine, step: str) -> None:
    """Run this migration's ``step`` on the live database, in one transaction."""
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(_module(), step)()


def _window(engine, role: str) -> uuid.UUID:
    """One window holding ``role``, written as raw SQL over a corpus and a snapshot of its own.

    No other window shares its identity, so the CHECK in force is the only
    constraint that can refuse it.
    """
    with Session(engine, future=True) as session:
        snapshot = OntologySnapshot(
            obo_version=f"releases/{uuid.uuid4().hex[:8]}", obo_url="file:///dev/null"
        )
        session.add(snapshot)
        session.flush()
        corpus = AnnotationSet(source="goa", ontology_snapshot_id=snapshot.id)
        session.add(corpus)
        session.commit()
        snapshot_id, corpus_id = snapshot.id, corpus.id
    row_id = uuid.uuid4()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO evaluation_set (id, old_annotation_set_id, new_annotation_set_id, "
                "pivot_snapshot_id, old_native_snapshot_id, new_native_snapshot_id, stats, "
                "truth_profile, window_role) VALUES (:id, :corpus, :corpus, :snap, :snap, "
                ":snap, CAST('{}' AS jsonb), 'as_closed', :role)"
            ),
            {"id": row_id, "corpus": corpus_id, "snap": snapshot_id, "role": role},
        )
    return row_id


def _roles(engine, a: uuid.UUID, b: uuid.UUID) -> dict[uuid.UUID, str]:
    with engine.connect() as connection:
        rows = connection.execute(
            text("SELECT id, window_role FROM evaluation_set WHERE id IN (:a, :b)"),
            {"a": a, "b": b},
        ).all()
    return {row[0]: row[1] for row in rows}


def test_a_row_stored_as_test_spent_comes_out_held_out_test(pg_engine) -> None:
    _apply(pg_engine, "downgrade")
    retired = _window(pg_engine, "test_spent")
    other = _window(pg_engine, "validation")
    with pytest.raises(DBAPIError, match="ck_evaluation_set_window_role"):
        _window(pg_engine, "held_out_test")

    _apply(pg_engine, "upgrade")

    assert _roles(pg_engine, retired, other) == {retired: "held_out_test", other: "validation"}
    with pytest.raises(DBAPIError, match="ck_evaluation_set_window_role"):
        _window(pg_engine, "test_spent")


def test_the_downgrade_gives_each_row_its_old_spelling_back(pg_engine) -> None:
    held_out = _window(pg_engine, "held_out_test")
    other = _window(pg_engine, "training")

    _apply(pg_engine, "downgrade")
    assert _roles(pg_engine, held_out, other) == {held_out: "test_spent", other: "training"}

    _apply(pg_engine, "upgrade")
    assert _roles(pg_engine, held_out, other) == {held_out: "held_out_test", other: "training"}
