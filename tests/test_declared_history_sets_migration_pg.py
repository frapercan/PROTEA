"""The migrations of the declared history sets and of the places, live (fc9dbf3c9b3c, a3f6c8d20e71).

On Postgres: applied in order to a schema built from the models without what they add, the
two revisions build the three declared set tables, the presence store's side columns and
``knowledge_presence_snapshot_axis`` as the models declare them (columns, types, nullability
and defaults, checks, foreign keys, unique constraints and indexes); a row stored before them
gets format 1 and no place. The three link columns the first revision adds and the second
drops exist only between them, which is why the chain is applied here as a chain.

Each downgrade refuses while a row it would lose is stored: the second while a place row is,
because three columns cannot hold more than one axis each; the first while a row of the three
tables or a presence snapshot of format 2 is. The checks refuse a snapshot of format 2
without its companion, and a place whose ordinal is negative or whose file is not a digest.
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
    KnowledgePresenceSnapshotAxis,
)
from tests.helpers.cut_photos import make_photo
from tests.helpers.short_name_widening import load_revision

pytestmark = pytest.mark.integration

#: The chain this test applies, oldest first.
MIGRATIONS = (load_revision("fc9dbf3c9b3c"), load_revision("a3f6c8d20e71"))
MIGRATION = MIGRATIONS[0]
#: The table the second revision builds, and the columns it drops again.
AXIS_TABLE = "knowledge_presence_snapshot_axis"
PRESENCE = ("knowledge_presence_set", "knowledge_presence_snapshot")
#: The columns of the first revision that outlive the second, which alone are dropped to
#: make the schema the head before the chain left.
KEPT_SNAPSHOT_COLUMNS = tuple(
    name for name in MIGRATION.SNAPSHOT_COLUMNS if name not in MIGRATIONS[1].DROPPED
)


@pytest.fixture()
def pg_engine(postgres_url: str) -> Iterator[Engine]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _migrate_one(engine: Engine, module: Any, step: str) -> None:
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            getattr(module, step)()


def _migrate(engine: Engine, step: str) -> None:
    """The chain, upgraded oldest first and downgraded newest first."""
    for module in MIGRATIONS if step == "upgrade" else tuple(reversed(MIGRATIONS)):
        _migrate_one(engine, module, step)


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
    return {table: _shape(engine, table) for table in (*MIGRATION.TABLES, AXIS_TABLE, *PRESENCE)}


def _unmigrated(engine: Engine) -> None:
    """The schema as the head before the chain left it: no set tables, no places, no sides."""
    with engine.begin() as connection:
        connection.execute(text(f"DROP TABLE {', '.join((*MIGRATION.TABLES, AXIS_TABLE))} CASCADE"))
        for table, columns in (
            ("knowledge_presence_set", MIGRATION.SET_COLUMNS),
            ("knowledge_presence_snapshot", KEPT_SNAPSHOT_COLUMNS),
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


def _place(session: Session, **fields: Any) -> KnowledgePresenceSnapshotAxis:
    """One snapshot of format 2 with one place on the ontology history axis."""
    snapshot = _store(session, format=2, companion_sha256="2" * 64, gaf_presence_sha256="3" * 64)
    row = KnowledgePresenceSnapshotAxis(
        **{
            "set_id": snapshot.set_id,
            "ordinal": snapshot.ordinal,
            "axis": "ontology_history",
            "axis_ordinal": 0,
            "placed_by_sha256": "4" * 64,
            **fields,
        }
    )
    session.add(row)
    session.flush()
    return row


def test_the_upgrade_builds_what_the_models_declare(pg_engine: Engine) -> None:
    declared = _all(pg_engine)
    _unmigrated(pg_engine)
    built = set(inspect(pg_engine).get_table_names())
    assert not (set(MIGRATION.TABLES) | {AXIS_TABLE}) & built
    _migrate(pg_engine, "upgrade")
    assert _all(pg_engine) == declared


def test_a_snapshot_stored_before_the_upgrade_is_of_format_one_and_unplaced(
    pg_engine: Engine,
) -> None:
    with Session(pg_engine) as session:
        _store(session)
        session.commit()
    _migrate(pg_engine, "downgrade")
    _migrate(pg_engine, "upgrade")
    with pg_engine.begin() as connection:
        found = connection.execute(
            text("SELECT format, companion_sha256 FROM knowledge_presence_snapshot")
        ).one()
        placed = connection.execute(text(f"SELECT count(*) FROM {AXIS_TABLE}")).scalar_one()
    assert tuple(found) == (1, None) and placed == 0


@pytest.mark.parametrize(
    "snapshot",
    [
        {"format": 2},
        {"format": 1, "companion_sha256": "2" * 64, "gaf_presence_sha256": "3" * 64},
        {"format": 3},
    ],
)
def test_the_checks_refuse_a_snapshot_without_its_companion(
    pg_engine: Engine, snapshot: dict[str, Any]
) -> None:
    with Session(pg_engine) as session, pytest.raises(IntegrityError):
        _store(session, **snapshot)


@pytest.mark.parametrize(
    "place", [{"axis_ordinal": -1}, {"placed_by_sha256": "short"}, {"axis_ordinal": -128}]
)
def test_the_check_refuses_a_place_with_no_ordinal_or_no_digest(
    pg_engine: Engine, place: dict[str, Any]
) -> None:
    with Session(pg_engine) as session, pytest.raises(IntegrityError):
        _place(session, **place)


def test_a_place_is_one_per_snapshot_and_axis_and_goes_with_its_snapshot(
    pg_engine: Engine,
) -> None:
    with Session(pg_engine) as session:
        row = _place(session)
        session.commit()
        set_id = row.set_id
    with Session(pg_engine) as session, pytest.raises(IntegrityError):
        session.add(
            KnowledgePresenceSnapshotAxis(
                set_id=set_id,
                ordinal=0,
                axis="ontology_history",
                axis_ordinal=7,
                placed_by_sha256="9" * 64,
            )
        )
        session.flush()
    with pg_engine.begin() as connection:
        connection.execute(text("DELETE FROM knowledge_presence_set"))
        left = connection.execute(text(f"SELECT count(*) FROM {AXIS_TABLE}")).scalar_one()
    assert left == 0


def test_the_upgrade_refuses_while_a_snapshot_carries_a_place_in_the_old_columns(
    pg_engine: Engine,
) -> None:
    """No row carries one today, so the guard is reached by putting one there by hand."""
    with Session(pg_engine) as session:
        _store(session)
        session.commit()
    _migrate_one(pg_engine, MIGRATIONS[1], "downgrade")
    with pg_engine.begin() as connection:
        changed = connection.execute(
            text(
                "UPDATE knowledge_presence_snapshot SET format = 2, "
                "companion_sha256 = :d, gaf_presence_sha256 = :d, go_obo_sha256 = :d, "
                "go_ordinal = 0, uniprot_ordinal = 0"
            ),
            {"d": "5" * 64},
        ).rowcount
    assert changed == 1
    with pytest.raises(RuntimeError, match="carry a place in the columns this revision drops"):
        _migrate_one(pg_engine, MIGRATIONS[1], "upgrade")


def test_the_downgrade_refuses_while_a_place_is_stored(pg_engine: Engine) -> None:
    with Session(pg_engine) as session:
        _place(session)
        session.commit()
    with pytest.raises(RuntimeError, match=f"rows of {AXIS_TABLE} are stored"):
        _migrate(pg_engine, "downgrade")
    # Each revision runs in a transaction of its own here, so the place's revision has not
    # gone back: the table is still there and the place is still in it.
    with pg_engine.begin() as connection:
        left = connection.execute(text(f"SELECT count(*) FROM {AXIS_TABLE}")).scalar_one()
        connection.execute(text(f"DELETE FROM {AXIS_TABLE}"))
    assert left == 1
    # The place gone, the first revision still refuses while the snapshot of format 2 is.
    with pytest.raises(RuntimeError, match="knowledge_presence_snapshot of format 2"):
        _migrate(pg_engine, "downgrade")
    with pg_engine.begin() as connection:
        connection.execute(text("DELETE FROM knowledge_presence_set"))
    with pg_engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            MIGRATIONS[1].upgrade()
    _migrate(pg_engine, "downgrade")
    names = set(inspect(pg_engine).get_table_names())
    assert not (set(MIGRATION.TABLES) | {AXIS_TABLE}) & names and set(PRESENCE) <= names
    _migrate(pg_engine, "upgrade")
    assert set(MIGRATION.TABLES) | {AXIS_TABLE} <= set(inspect(pg_engine).get_table_names())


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
