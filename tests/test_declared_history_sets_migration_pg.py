"""The migration of the ontology history, protein facts and observation sets (fc9dbf3c9b3c), live.

On Postgres: applied to a schema built from the models without what it adds, it builds the
three tables and the presence store's new columns as the models declare them (columns,
types, nullability and defaults, checks, foreign keys, unique constraints and indexes); a
row stored before it gets format 1. The downgrade refuses while a row of the three tables
or a presence snapshot of format 2 is stored, removes what the upgrade added otherwise, and
the upgrade then builds it again. The checks refuse a snapshot of format 2 without its
companion and a snapshot with half its links.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Engine, create_engine, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    OntologyHistorySet,
)
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
)
from tests.helpers.cut_photos import make_photo
from tests.helpers.short_name_widening import load_revision

pytestmark = pytest.mark.integration

MIGRATION = load_revision("fc9dbf3c9b3c")
PRESENCE = ("knowledge_presence_set", "knowledge_presence_snapshot")


@pytest.fixture()
def pg_engine(postgres_url: str) -> Iterator[Engine]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _migrate(engine: Engine, step: str) -> None:
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(MIGRATION, step)()


def _shape(engine: Engine, table: str) -> dict[str, Any]:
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


def _all(engine: Engine) -> dict[str, dict[str, Any]]:
    return {table: _shape(engine, table) for table in (*MIGRATION.TABLES, *PRESENCE)}


def _unmigrated(engine: Engine) -> None:
    """The schema as the earlier head left it: without the three tables and new columns."""
    with engine.begin() as connection:
        connection.execute(text(f"DROP TABLE {', '.join(MIGRATION.TABLES)} CASCADE"))
        for table, columns in (
            ("knowledge_presence_set", MIGRATION.SET_COLUMNS),
            ("knowledge_presence_snapshot", MIGRATION.SNAPSHOT_COLUMNS),
        ):
            for column in columns:
                connection.execute(text(f"ALTER TABLE {table} DROP COLUMN {column} CASCADE"))


def _store(session: Session, **snapshot: Any) -> KnowledgePresenceSnapshot:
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
    row = KnowledgePresenceSnapshot(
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
        **snapshot,
    )
    session.add(row)
    session.flush()
    return row


def test_the_upgrade_builds_what_the_models_declare(pg_engine: Engine) -> None:
    declared = _all(pg_engine)
    _unmigrated(pg_engine)
    assert not set(MIGRATION.TABLES) & set(inspect(pg_engine).get_table_names())
    _migrate(pg_engine, "upgrade")
    assert _all(pg_engine) == declared


def test_a_snapshot_stored_before_the_upgrade_is_of_format_one(pg_engine: Engine) -> None:
    with Session(pg_engine) as session:
        _store(session)
        session.commit()
    _migrate(pg_engine, "downgrade")
    _migrate(pg_engine, "upgrade")
    with pg_engine.begin() as connection:
        found = connection.execute(
            text("SELECT format, companion_sha256, go_ordinal FROM knowledge_presence_snapshot")
        ).one()
    assert tuple(found) == (1, None, None)


@pytest.mark.parametrize(
    "snapshot",
    [
        {"format": 2},
        {"format": 1, "companion_sha256": "2" * 64, "gaf_presence_sha256": "3" * 64},
        {
            "format": 2,
            "companion_sha256": "2" * 64,
            "gaf_presence_sha256": "3" * 64,
            "go_ordinal": 4,
        },
        {"format": 3},
    ],
)
def test_the_checks_refuse_a_snapshot_without_its_companion_or_half_linked(
    pg_engine: Engine, snapshot: dict[str, Any]
) -> None:
    with Session(pg_engine) as session, pytest.raises(IntegrityError):
        _store(session, **snapshot)


def test_the_downgrade_refuses_while_a_row_it_would_lose_is_stored(pg_engine: Engine) -> None:
    with Session(pg_engine) as session:
        _store(
            session,
            format=2,
            companion_sha256="2" * 64,
            gaf_presence_sha256="3" * 64,
            go_obo_sha256="4" * 64,
            go_ordinal=3,
            uniprot_ordinal=1,
        )
        session.commit()
    with pytest.raises(RuntimeError, match="knowledge_presence_snapshot of format 2"):
        _migrate(pg_engine, "downgrade")
    with pg_engine.begin() as connection:
        connection.execute(text("DELETE FROM knowledge_presence_set"))
    _migrate(pg_engine, "downgrade")
    names = set(inspect(pg_engine).get_table_names())
    assert not set(MIGRATION.TABLES) & names and set(PRESENCE) <= names
    _migrate(pg_engine, "upgrade")
    assert set(MIGRATION.TABLES) <= set(inspect(pg_engine).get_table_names())


def test_the_downgrade_refuses_while_a_declared_store_is_stored(pg_engine: Engine) -> None:
    with Session(pg_engine) as session:
        photo = make_photo(session, [], cut=211)
        session.add(
            OntologyHistorySet(
                mark_release=211,
                mark_cut_photo_id=photo.id,
                store_uri="file:///store/ontology-history/211/" + "a" * 64,
                store_sha256="b" * 64,
                manifest={},
                manifest_uri="file:///store/ontology-history/211/" + "a" * 64 + "/manifest.json",
                manifest_sha256="a" * 64,
                format=1,
                store_bytes=10,
                short_name="ontology-history-211-1-releases-aaaaaaaaaaaa",
                description="A store of one release.",
                builder_revision="0" * 40,
                builder_files_sha256={},
                go_releases=1,
                first_go_release=date(2022, 9, 1),
                last_go_release=date(2022, 9, 1),
                ontology_facts=0,
                ontology_events=0,
                mapping_facts=0,
                declared_tables_sha256={},
            )
        )
        session.commit()
    with pytest.raises(RuntimeError, match="ontology_history_set"):
        _migrate(pg_engine, "downgrade")
