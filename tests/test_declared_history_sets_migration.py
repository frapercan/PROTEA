"""The migration of the ontology history, protein facts and observation sets (fc9dbf3c9b3c).

Without a database: it follows the head it was written on, installs every check the models
declare by the same text, creates the three tables with the models' columns in their order,
adds the presence store's links and its snapshots' columns, and writes no row. The live
half, on Postgres, is ``tests/test_declared_history_sets_migration_pg.py``.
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

MIGRATION = load_revision("fc9dbf3c9b3c")


def _model_checks(table: str) -> dict[str, str]:
    return {
        str(c.name): str(c.sqltext)
        for c in Base.metadata.tables[table].constraints
        if isinstance(c, CheckConstraint)
    }


def _upgrade_sql() -> str:
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        MIGRATION.upgrade()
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
    assert snapshot["ck_knowledge_presence_snapshot_history"] == MIGRATION.SNAPSHOT_HISTORY_CHECK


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
    model = Base.metadata.tables["knowledge_presence_snapshot"]
    assert [c.name for c in model.columns][-len(MIGRATION.SNAPSHOT_COLUMNS) :] == list(
        MIGRATION.SNAPSHOT_COLUMNS
    )
    assert not re.search(r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM|SELECT)\b", sql)
