"""The migration of the knowledge presence set and its snapshots (9c3ef359ca60), on Postgres.

The upgrade, applied to a schema built from the models without the two tables, builds the
tables the models declare once the next migration (fc9dbf3c9b3c, ADR-D75) has added what it
adds: the same columns, types, nullability and defaults, checks, foreign keys, unique
constraints and indexes. The downgrade refuses while a store is declared, drops both tables
otherwise, and the upgrade then builds them again.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Engine, create_engine, inspect, text
from sqlalchemy.orm import Session

from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
)
from tests.helpers.cut_photos import make_photo
from tests.helpers.short_name_widening import load_revision

pytestmark = pytest.mark.integration

MIGRATION = load_revision("9c3ef359ca60")
LATER = load_revision("fc9dbf3c9b3c")
#: The revision after it, which builds the place table and drops the three place columns:
#: the chain has to reach it, or the schema the models declare is not what is rebuilt.
NEWEST = load_revision("a3f6c8d20e71")
TABLES = ("knowledge_presence_set", "knowledge_presence_snapshot")
#: The table NEWEST builds, which depends on knowledge_presence_snapshot.
PLACES_TABLE = "knowledge_presence_snapshot_axis"


@pytest.fixture()
def pg_engine(postgres_url: str) -> Iterator[Engine]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _migrate(engine: Engine, step: str, migration: Any = MIGRATION) -> None:
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(migration, step)()


def _shape(engine: Engine, table: str) -> dict[str, Any]:
    """What Postgres says a table is, in a form two builds of it can be compared in."""
    seen = inspect(engine)
    return {
        "columns": [
            (c["name"], str(c["type"]), c["nullable"], c.get("default"))
            for c in seen.get_columns(table)
        ],
        "primary_key": seen.get_pk_constraint(table)["constrained_columns"],
        "checks": sorted((c["name"], c["sqltext"]) for c in seen.get_check_constraints(table)),
        "foreign_keys": sorted(
            (
                tuple(f["constrained_columns"]),
                f["referred_table"],
                tuple(f["referred_columns"]),
                f["options"].get("ondelete"),
            )
            for f in seen.get_foreign_keys(table)
        ),
        "uniques": sorted(
            (u["name"], tuple(u["column_names"])) for u in seen.get_unique_constraints(table)
        ),
        "indexes": sorted(
            (i["name"], tuple(i["column_names"]), i["unique"]) for i in seen.get_indexes(table)
        ),
    }


def _tables(engine: Engine) -> set[str]:
    return set(inspect(engine).get_table_names()) & set(TABLES)


def _declare_a_store(engine: Engine) -> None:
    """One store row of mark 211 and its one snapshot, the loaded photo of cut 211."""
    with Session(engine) as session:
        photo = make_photo(session, [], cut=211)
        store = KnowledgePresenceSet(
            mark_release=211,
            mark_cut_photo_id=photo.id,
            store_uri="file:///store/knowledge-presence/211/" + "a" * 64,
            store_sha256="b" * 64,
            manifest={},
            manifest_uri="file:///store/knowledge-presence/211/" + "a" * 64 + "/manifest.json",
            manifest_sha256="a" * 64,
            build_id="c" * 64,
            key_rule="accession_term_code_negation_assigner_electronic_kind",
            alias_sha256="d" * 64,
            member_rule="truth_only",
            snapshots=1,
            presence_keys=0,
            member_runs=0,
            short_name="knowledge-presence-211-1-snapshots-aaaaaaaaaaaa",
            description="A store of one snapshot.",
            builder_revision="0" * 40,
            builder_files_sha256={},
        )
        session.add(store)
        session.flush()
        session.add(
            KnowledgePresenceSnapshot(
                set_id=store.id,
                ordinal=0,
                release=211,
                goa_date=date(2022, 9, 16),
                kind="photo",
                member_kind="full",
                gaf_url="https://example.org/goa_uniprot_all.gaf.211.gz",
                gaf_sha256="e" * 64,
                photo_manifest_sha256=photo.manifest_sha256,
                go_release=date(2022, 9, 1),
                obo_sha256="f" * 64,
                uniprot_release="2022_03",
                uniprot_published=date(2022, 8, 3),
                uniprot_archive_sha256="1" * 64,
                uniprot_gap_days=44,
                go_gap_days=15,
                photo_rows=0,
                presence_keys=0,
                cut_photo_id=photo.id,
            )
        )
        session.commit()


def test_the_upgrade_builds_the_tables_the_models_declare(pg_engine: Engine) -> None:
    declared = {table: _shape(pg_engine, table) for table in TABLES}
    with pg_engine.begin() as connection:
        connection.execute(
            text(f"DROP TABLE {PLACES_TABLE}, {', '.join(LATER.TABLES)}, {', '.join(TABLES)}")
        )
    assert _tables(pg_engine) == set()
    _migrate(pg_engine, "upgrade")
    _migrate(pg_engine, "upgrade", LATER)
    _migrate(pg_engine, "upgrade", NEWEST)
    assert {table: _shape(pg_engine, table) for table in TABLES} == declared


def test_the_downgrade_refuses_while_a_store_is_declared(pg_engine: Engine) -> None:
    _declare_a_store(pg_engine)
    _migrate(pg_engine, "downgrade", NEWEST)
    _migrate(pg_engine, "downgrade", LATER)
    with pytest.raises(RuntimeError, match="1 knowledge presence stores are declared"):
        _migrate(pg_engine, "downgrade")
    assert _tables(pg_engine) == set(TABLES)
    with pg_engine.begin() as connection:
        connection.execute(text("DELETE FROM knowledge_presence_set"))
        remaining = connection.execute(text("SELECT count(*) FROM knowledge_presence_snapshot"))
        assert remaining.scalar_one() == 0
    _migrate(pg_engine, "downgrade")
    assert _tables(pg_engine) == set()
    _migrate(pg_engine, "upgrade")
    assert _tables(pg_engine) == set(TABLES)
    # Put the chain back, so the fixture's drop_all meets the schema it created.
    _migrate(pg_engine, "upgrade", LATER)
    _migrate(pg_engine, "upgrade", NEWEST)
