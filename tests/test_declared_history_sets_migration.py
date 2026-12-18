"""The migrations of the declared history sets and of the places (fc9dbf3c9b3c, a3f6c8d20e71).

Without a database: each follows the head it was written on, installs every check the models
declare by the same text, creates its tables with the models' columns in their order, and
writes no row. The first adds the presence store's links and its snapshots' columns; the
second drops the three columns that place a snapshot on an axis and builds
``knowledge_presence_snapshot_axis`` in their place, so the columns and the check the first
installs are the models' only between the two. The live half, on Postgres, is
``tests/test_declared_history_sets_migration_pg.py``.
"""

from __future__ import annotations

import io
import re
from typing import Any

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import CheckConstraint

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.infrastructure.orm.base import Base
from tests.helpers.short_name_widening import load_revision

MIGRATION = load_revision("fc9dbf3c9b3c")
#: The revision that replaces the three place columns with a table of its own.
PLACES = load_revision("a3f6c8d20e71")


def _model_checks(table: str) -> dict[str, str]:
    return {
        str(c.name): str(c.sqltext)
        for c in Base.metadata.tables[table].constraints
        if isinstance(c, CheckConstraint)
    }


def _upgrade_sql(revision: Any = MIGRATION) -> str:
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        revision.upgrade()
    return buffer.getvalue()


def test_it_follows_the_head_it_was_written_on() -> None:
    assert (MIGRATION.revision, MIGRATION.down_revision) == ("fc9dbf3c9b3c", "9c3ef359ca60")


def test_it_installs_the_models_checks_by_the_same_text() -> None:
    counts = {
        "ontology_history_set": MIGRATION.ONTOLOGY_HISTORY_COUNTS_CHECK,
        "protein_facts_set": MIGRATION.PROTEIN_FACTS_COUNTS_CHECK,
        "observation_set": MIGRATION.OBSERVATION_COUNTS_CHECK,
    }
    for table, count in counts.items():
        digests = (
            MIGRATION.PROTEIN_FACTS_DIGESTS_CHECK
            if table == "protein_facts_set"
            else MIGRATION.STORE_DIGESTS_CHECK
        )
        assert _model_checks(table) == {
            f"ck_{table}_short_name": MIGRATION.SHORT_NAME_CHECK,
            f"ck_{table}_descriptions": MIGRATION.DESCRIPTIONS_CHECK,
            f"ck_{table}_digests": digests,
            f"ck_{table}_counts": count,
        }
    presence = _model_checks("knowledge_presence_set")
    assert presence["ck_knowledge_presence_set_history"] == MIGRATION.SET_HISTORY_CHECK
    snapshot = _model_checks("knowledge_presence_snapshot")
    assert snapshot["ck_knowledge_presence_snapshot_sides"] == MIGRATION.SNAPSHOT_SIDES_CHECK
    # The check that tied the three place columns null together went with them.
    assert "ck_knowledge_presence_snapshot_history" not in snapshot
    assert _model_checks("knowledge_presence_snapshot_axis") == {
        "ck_knowledge_presence_snapshot_axis": PLACES.SNAPSHOT_AXIS_CHECK
    }


def test_the_upgrade_creates_the_three_tables_with_the_models_columns() -> None:
    sql = _upgrade_sql()
    assert re.findall(r"CREATE TABLE (\w+)", sql) == list(MIGRATION.TABLES)
    for table in MIGRATION.TABLES:
        columns = [c.name for c in Base.metadata.tables[table].columns]
        statement = sql[sql.index(f"CREATE TABLE {table}") :].split(";")[0]
        assert re.findall(r"^\s+(\w+) ", statement, re.M)[: len(columns)] == columns


def test_the_upgrade_adds_the_presence_stores_links_and_writes_no_row() -> None:
    sql = _upgrade_sql()
    found = re.findall(r"ALTER TABLE (\w+) ADD COLUMN (\w+)", sql)
    assert found == [
        *(("knowledge_presence_set", c) for c in MIGRATION.SET_COLUMNS),
        *(("knowledge_presence_snapshot", c) for c in MIGRATION.SNAPSHOT_COLUMNS),
    ]
    # Only the columns the later revision keeps are the models' last ones; the three it
    # drops exist between the two revisions and nowhere else.
    kept = [name for name in MIGRATION.SNAPSHOT_COLUMNS if name not in PLACES.DROPPED]
    model = Base.metadata.tables["knowledge_presence_snapshot"]
    assert [c.name for c in model.columns][-len(kept) :] == kept
    assert not set(PLACES.DROPPED) & {c.name for c in model.columns}
    assert not re.search(r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM|SELECT)\b", sql)


def test_the_later_upgrade_builds_the_place_table_with_the_models_columns() -> None:
    sql = _upgrade_sql(PLACES)
    assert re.findall(r"CREATE TABLE (\w+)", sql) == ["knowledge_presence_snapshot_axis"]
    columns = [c.name for c in Base.metadata.tables["knowledge_presence_snapshot_axis"].columns]
    statement = sql[sql.index("CREATE TABLE knowledge_presence_snapshot_axis") :].split(";")[0]
    assert re.findall(r"^\s+(\w+) ", statement, re.M)[: len(columns)] == columns
    dropped = re.findall(r"ALTER TABLE (\w+) DROP COLUMN (\w+)", sql)
    assert dropped == [("knowledge_presence_snapshot", c) for c in PLACES.DROPPED]
    # It moves no row: the only read is the count that refuses if a place is stored.
    assert not re.search(r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM)\b", sql)
