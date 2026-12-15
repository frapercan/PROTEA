"""The migration that gives every short name ADR-D58's limit (``6b1e4d8a2f57``).

It widens every ``short_name`` column and ``method.code`` from 64 characters to
:data:`protea.core.contracts.short_name.SHORT_NAME_MAX` and replaces the eight checks that
close a short name's length with the models' text, which changes the catalog only: no
statement reads or writes a row. Its downgrade refuses while a name is longer than 64
characters, and otherwise restores the columns and the checks the chain had.
"""

from __future__ import annotations

import re
import uuid
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import CheckConstraint, create_engine, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.short_name import SHORT_NAME_CHECK, SHORT_NAME_MAX
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.method.method import Method
from tests.helpers.short_name_widening import (
    CREATED_AT_THE_LIMIT,
    WIDENING_PATH,
    load_revision,
    widening_migration,
)

MIGRATION = widening_migration()
#: The migration that created each table with a short name, and with it the check at 64.
_CREATED_BY = {
    "cut_photo": "d4a7c2e9f310",
    "evidence_channel_table": "f0e6749f94cb",
    "lexicon_bank": "e7c4a9b2d5f1",
    "embedding_bank": "b8e3f1c6d2a4",
    "segment_families": "d1f5a8c3e7b2",
    "window_placement": "2ee1c12a5e0c",
    "homology_self_scores": "acfe472b787c",
    "homology_table": "c7d2e4f9a1b3",
}


class _Recorder:
    """Stands in for ``alembic.op`` and keeps what the upgrade would change."""

    def __init__(self) -> None:
        self.widths: dict[tuple[str, str], tuple[int, int]] = {}
        self.dropped: list[str] = []
        self.created: dict[str, tuple[str, str]] = {}

    def alter_column(self, table: str, column: str, **kw: Any) -> None:
        self.widths[(table, column)] = (kw["existing_type"].length, kw["type_"].length)

    def drop_constraint(self, name: str, _table: str, type_: str | None = None) -> None:
        assert type_ == "check"
        self.dropped.append(name)

    def create_check_constraint(self, name: str, table: str, condition: str) -> None:
        self.created[name] = (table, condition)


@pytest.fixture()
def recorded(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    recorder = _Recorder()
    monkeypatch.setattr(MIGRATION, "op", recorder)
    MIGRATION.upgrade()
    return recorder


def test_it_follows_the_head_it_was_written_on() -> None:
    assert (MIGRATION.revision, MIGRATION.down_revision) == ("6b1e4d8a2f57", "902c4837709b")


def test_it_installs_the_models_text_and_restores_the_one_the_chain_installed() -> None:
    assert MIGRATION.SHORT_NAME_CHECK == SHORT_NAME_CHECK
    assert MIGRATION.PREVIOUS_SHORT_NAME_CHECK == SHORT_NAME_CHECK.replace(
        f"<= {SHORT_NAME_MAX}", "<= 64"
    )
    for table, revision in _CREATED_BY.items():
        assert load_revision(revision).SHORT_NAME_CHECK == MIGRATION.PREVIOUS_SHORT_NAME_CHECK, (
            table
        )
    for table, revision in CREATED_AT_THE_LIMIT.items():
        assert load_revision(revision).SHORT_NAME_CHECK == MIGRATION.SHORT_NAME_CHECK, table


def test_it_widens_every_column_that_holds_a_short_name(recorded: _Recorder) -> None:
    held = {
        (table.name, "short_name")
        for table in Base.metadata.sorted_tables
        if "short_name" in table.columns and table.name not in CREATED_AT_THE_LIMIT
    }
    assert set(recorded.widths) == held | {("method", "code")}
    assert set(recorded.widths.values()) == {(64, SHORT_NAME_MAX)}


def test_it_replaces_every_check_that_closes_a_short_names_length(recorded: _Recorder) -> None:
    checks = {
        constraint.name: table.name
        for table in Base.metadata.sorted_tables
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
        and "length(short_name) <=" in str(constraint.sqltext)
        and table.name not in CREATED_AT_THE_LIMIT
    }
    assert set(checks) == {f"ck_{table}_short_name" for table in _CREATED_BY}
    assert sorted(recorded.dropped) == sorted(checks)
    assert recorded.created == {name: (table, SHORT_NAME_CHECK) for name, table in checks.items()}


def test_it_writes_no_row() -> None:
    source = WIDENING_PATH.read_text(encoding="utf-8")
    assert not re.search(r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM)\b", source, re.I)


# --------------------------------------------------------------- against Postgres


@pytest.fixture()
def pg_engine(postgres_url: str):
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _migrate(engine, step: str) -> None:
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(MIGRATION, step)()


def _catalog(engine) -> tuple[set[int], set[str]]:
    """The widths of the columns the migration alters, and the limits its checks state.

    A table created after the widening (``CREATED_AT_THE_LIMIT``) is none of them: in the
    chain its own downgrade drops it before the widening's downgrade runs.
    """
    with engine.connect() as connection:
        widths = connection.execute(
            text(
                "SELECT table_name, character_maximum_length FROM information_schema.columns "
                "WHERE table_schema = current_schema() AND (column_name = 'short_name' "
                "OR (table_name = 'method' AND column_name = 'code'))"
            )
        ).all()
        checks = connection.execute(
            text(
                "SELECT conrelid::regclass::text, pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE contype = 'c' AND conname LIKE 'ck_%_short_name' "
                "AND pg_get_constraintdef(oid) LIKE '%length(%short_name%) <=%'"
            )
        ).all()
        return (
            {width for table, width in widths if table not in CREATED_AT_THE_LIMIT},
            {
                re.sub(r".*<= (\d+).*", r"\1", check)
                for table, check in checks
                if table not in CREATED_AT_THE_LIMIT
            },
        )


def _store_a_method(engine, code: str) -> None:
    with Session(engine, future=True) as session:
        snapshot = OntologySnapshot(
            obo_version=f"releases/{uuid.uuid4().hex[:8]}", obo_url="file:///dev/null"
        )
        session.add(snapshot)
        session.flush()
        spec = MethodSpec(
            family=Family.EXPLAINABLE_UNITS,
            code=code,
            instance=InstanceCut(227, snapshot.id),
            recipe={},
            pins=(Pin("photo", "a" * 64),),
            runtime="native",
            explains=False,
        )
        session.add(Method.from_spec(spec))
        session.commit()


@pytest.mark.integration
def test_the_downgrade_restores_the_earlier_catalog_and_the_upgrade_widens_it(pg_engine) -> None:
    assert _catalog(pg_engine) == ({SHORT_NAME_MAX}, {str(SHORT_NAME_MAX)})
    _migrate(pg_engine, "downgrade")
    assert _catalog(pg_engine) == ({64}, {"64"})
    _migrate(pg_engine, "upgrade")
    assert _catalog(pg_engine) == ({SHORT_NAME_MAX}, {str(SHORT_NAME_MAX)})
    # The longest code the limit holds at a three-digit cut is stored.
    _store_a_method(pg_engine, "x" * (SHORT_NAME_MAX - 4))


@pytest.mark.integration
def test_the_downgrade_refuses_while_a_name_is_longer_than_the_earlier_limit(pg_engine) -> None:
    _store_a_method(pg_engine, "x" * 61)
    with pytest.raises(RuntimeError, match="longer than 64 characters"):
        _migrate(pg_engine, "downgrade")
    assert _catalog(pg_engine) == ({SHORT_NAME_MAX}, {str(SHORT_NAME_MAX)})
