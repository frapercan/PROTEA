"""The migration of the knowledge presence set and its snapshots (9c3ef359ca60), without a database.

It follows the head it was written on, installs every check the models declare by the same
text, and its upgrade creates the two tables and reads or writes no row. The live half, on
Postgres, is ``tests/test_knowledge_presence_set_migration_pg.py``.
"""

from __future__ import annotations

import io
import re

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import CheckConstraint

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.infrastructure.orm.base import Base
from tests.helpers.short_name_widening import load_revision

MIGRATION = load_revision("9c3ef359ca60")
TABLES = ("knowledge_presence_set", "knowledge_presence_snapshot")
#: What the next migration (fc9dbf3c9b3c, ADR-D75) adds to the two tables: this one is
#: held to the models less those.
LATER = load_revision("fc9dbf3c9b3c")
ADDED_CHECKS = {
    "ck_knowledge_presence_set_history",
    "ck_knowledge_presence_snapshot_sides",
    "ck_knowledge_presence_snapshot_history",
}
ADDED_COLUMNS = {*LATER.SET_COLUMNS, *LATER.SNAPSHOT_COLUMNS}


def _model_checks(table: str) -> dict[str, str]:
    return {
        str(c.name): str(c.sqltext)
        for c in Base.metadata.tables[table].constraints
        if isinstance(c, CheckConstraint) and c.name not in ADDED_CHECKS
    }


def test_it_follows_the_head_it_was_written_on() -> None:
    assert (MIGRATION.revision, MIGRATION.down_revision) == ("9c3ef359ca60", "6765c9d7fdef")


def test_it_installs_the_models_checks_by_the_same_text() -> None:
    assert _model_checks("knowledge_presence_set") == {
        "ck_knowledge_presence_set_short_name": MIGRATION.SHORT_NAME_CHECK,
        "ck_knowledge_presence_set_descriptions": MIGRATION.DESCRIPTIONS_CHECK,
        "ck_knowledge_presence_set_digests": MIGRATION.SET_DIGESTS_CHECK,
        "ck_knowledge_presence_set_rules": MIGRATION.SET_RULES_CHECK,
        "ck_knowledge_presence_set_counts": MIGRATION.SET_COUNTS_CHECK,
    }
    assert _model_checks("knowledge_presence_snapshot") == {
        "ck_knowledge_presence_snapshot_kinds": MIGRATION.SNAPSHOT_KINDS_CHECK,
        "ck_knowledge_presence_snapshot_digests": MIGRATION.SNAPSHOT_DIGESTS_CHECK,
        "ck_knowledge_presence_snapshot_counts": MIGRATION.SNAPSHOT_COUNTS_CHECK,
        "ck_knowledge_presence_snapshot_photo": MIGRATION.SNAPSHOT_PHOTO_CHECK,
    }


def test_the_upgrade_creates_the_two_tables_and_writes_no_row() -> None:
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        MIGRATION.upgrade()
    sql = buffer.getvalue()
    created = re.findall(r"CREATE TABLE (\w+)", sql)
    assert created == list(TABLES)
    for table in TABLES:
        columns = [
            c.name for c in Base.metadata.tables[table].columns if c.name not in ADDED_COLUMNS
        ]
        statement = sql[sql.index(f"CREATE TABLE {table}") :].split(";")[0]
        assert re.findall(r"^\s+(\w+) ", statement, re.M)[: len(columns)] == columns
    assert not re.search(r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM|SELECT)\b", sql)
