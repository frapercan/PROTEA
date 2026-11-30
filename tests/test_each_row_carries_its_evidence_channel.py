"""Each annotation row carries its evidence channel: the column, and the migration that adds it.

``protein_go_annotation.evidence_channel`` holds a row's channel at the cut of the
photo that loaded its set, written by ``_evidence_channel_store`` (a photo's load,
or the ``store_evidence_channels`` operation for the photos loaded before it). The
migration is schema only: three nullable columns and a check added NOT VALID, as
Alembic operations and no SQL text. Here its texts are held to the model's, and on
Postgres the revision upgrades over a photo loaded before it without touching a
row (every channel stays NULL, the check is not validated, no index is built),
downgrades and upgrades again.
"""

from __future__ import annotations

import ast
import importlib.util
import re
import time
import uuid
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.cut_photo.channels import CHANNELS
from protea.infrastructure.orm.models.annotation import evidence_channel as model
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.protein.protein import Protein
from tests.helpers.cut_photos import make_photo, member
from tests.test_donor_set_and_channels_on_postgres import _KEYS
from tests.test_method_tables import alembic_config, fresh_database  # noqa: F401

_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "alembic"
    / "versions"
    / "d45e334696f4_each_annotation_row_carries_its_evidence_channel.py"
)
#: The columns the revision adds, by table.
_ADDED = {
    "protein_go_annotation": {"evidence_channel"},
    "cut_photo": {"evidence_channels_stored_through", "evidence_channels_stored_at"},
}


def _migration() -> ModuleType:
    """Loaded by path: ``alembic/`` is not a package and the library shadows the name."""
    spec = importlib.util.spec_from_file_location("_d45e334696f4", _MIGRATION)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _squash(sql: str) -> str:
    return " ".join(sql.split())


class TestTheColumns:
    def test_the_check_admits_the_channels_the_code_declares(self) -> None:
        assert set(re.findall(r"'([a-z_]+)'", model.ANNOTATION_CHANNEL_CHECK)) == set(CHANNELS)
        assert model.CHANNEL_CHECK == model.ANNOTATION_CHANNEL_CHECK.removeprefix("evidence_")

    def test_the_model_declares_the_column_its_check_and_its_index(self) -> None:
        table = ProteinGOAnnotation.__table__
        column = table.c.evidence_channel
        assert column.nullable and column.type.length == 32 and column.server_default is None
        (index,) = (i for i in table.indexes if i.name == "ix_pga_set_evidence_channel")
        assert [c.name for c in index.columns] == ["annotation_set_id", "evidence_channel"]
        (check,) = (c for c in table.constraints if c.name == "ck_pga_evidence_channel")
        assert str(check.sqltext) == model.ANNOTATION_CHANNEL_CHECK

    def test_the_photo_declares_how_far_its_set_carries_them(self) -> None:
        columns = CutPhoto.__table__.c
        for name in _ADDED["cut_photo"]:
            assert columns[name].nullable and columns[name].server_default is None, name


class TestTheMigration:
    def test_it_follows_the_head_it_was_written_on(self) -> None:
        migration = _migration()
        assert (migration.revision, migration.down_revision) == ("d45e334696f4", "c6e2d4667a5e")

    def test_it_holds_the_models_check(self) -> None:
        migration = _migration()
        assert _squash(migration.ANNOTATION_CHANNEL_CHECK) == _squash(
            model.ANNOTATION_CHANNEL_CHECK
        )

    def test_it_runs_alembic_operations_only(self) -> None:
        """No SQL text and no data: what an auditor of the hop reads without stopping."""
        source = _MIGRATION.read_text(encoding="utf-8")
        tree = ast.parse(source)
        calls = [
            f"{node.func.value.id}.{node.func.attr}"
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
        ]
        operations = sorted({call for call in calls if call.startswith("op.")})
        assert operations == [
            "op.add_column",
            "op.create_check_constraint",
            "op.drop_column",
            "op.drop_constraint",
            "op.drop_index",
        ]
        assert not {"op.execute", "op.get_bind", "sa.text"} & set(calls)
        assert "postgresql_not_valid=True" in source
        code = source.split('"""', 2)[2]
        for statement in ("UPDATE ", "INSERT ", "DELETE ", "CREATE INDEX", "execute("):
            assert statement not in code, statement

    def test_it_names_what_the_models_declare(self) -> None:
        source = _MIGRATION.read_text(encoding="utf-8")
        for names in _ADDED.values():
            for name in names:
                assert f'"{name}"' in source, name
        for name in ("ck_pga_evidence_channel", "ix_pga_set_evidence_channel"):
            assert f'"{name}"' in source, name


# On Postgres ------------------------------------------------------------------------


def _photo_with_every_key(url: str) -> uuid.UUID:
    """A photo with a reviewed and an unreviewed member and a row of every key each."""
    engine = create_engine(url, future=True)
    with Session(engine, future=True) as session:
        photo = make_photo(session, [member("R1", "s"), member("U1", "n")])
        terms = [
            GOTerm(
                go_id=f"GO:9{i:06d}",
                aspect="F",
                ontology_snapshot_id=photo.ontology_snapshot_id,
            )
            for i in range(len(_KEYS))
        ]
        session.add_all(terms)
        session.add_all(Protein(accession=a, canonical_accession=a) for a in ("R1", "U1"))
        session.flush()
        session.execute(
            text(
                "INSERT INTO protein_go_annotation (annotation_set_id, protein_accession, "
                "go_term_id, evidence_code, db_reference, with_from) "
                "VALUES (:set, :accession, :term, :code, :reference, :with_from)"
            ),
            [
                {
                    "set": photo.annotation_set_id,
                    "accession": accession,
                    "term": term.id,
                    "code": code,
                    "reference": reference,
                    "with_from": with_from,
                }
                for accession in ("R1", "U1")
                for term, (code, reference, with_from) in zip(terms, _KEYS, strict=True)
            ],
        )
        session.commit()
        photo_id = photo.id
    engine.dispose()
    return photo_id


def _schema(url: str) -> dict[str, Any]:
    """The revision's columns, index and check as the database holds them, and the rows."""
    engine = create_engine(url, future=True)
    try:
        inspector = sa.inspect(engine)
        with engine.connect() as conn:
            check = conn.execute(
                text(
                    "SELECT convalidated FROM pg_constraint "
                    "WHERE conname = 'ck_pga_evidence_channel'"
                )
            ).scalar_one_or_none()
            rows = conn.execute(text("SELECT count(*) FROM protein_go_annotation")).scalar_one()
            stored = 0
            if "evidence_channel" in {
                c["name"] for c in inspector.get_columns("protein_go_annotation")
            }:
                stored = conn.execute(
                    text("SELECT count(evidence_channel) FROM protein_go_annotation")
                ).scalar_one()
        return {
            "annotation": {c["name"] for c in inspector.get_columns("protein_go_annotation")},
            "photo": {c["name"] for c in inspector.get_columns("cut_photo")},
            "indexes": {i["name"] for i in inspector.get_indexes("protein_go_annotation")},
            "check validated": check,
            "rows": rows,
            "rows with a channel": stored,
        }
    finally:
        engine.dispose()


@pytest.mark.integration
def test_the_revision_adds_the_schema_and_touches_no_row(
    alembic_config: Any,  # noqa: F811
    fresh_database: str,  # noqa: F811
) -> None:
    from alembic import command

    migration = _migration()
    # Written through the models, which name the revision's columns, then taken back to
    # the store as it was before the revision: the photo and its rows, no column.
    command.upgrade(alembic_config, migration.revision)
    _photo_with_every_key(fresh_database)
    command.downgrade(alembic_config, migration.down_revision)
    before = _schema(fresh_database)
    assert not _ADDED["cut_photo"] & before["photo"] and before["rows"] == 2 * len(_KEYS)

    started = time.monotonic()
    command.upgrade(alembic_config, migration.revision)
    upgraded_in = time.monotonic() - started

    schema = _schema(fresh_database)
    assert _ADDED["protein_go_annotation"] <= schema["annotation"]
    assert _ADDED["cut_photo"] <= schema["photo"]
    assert schema["check validated"] is False, "added NOT VALID: no row is scanned"
    assert "ix_pga_set_evidence_channel" not in schema["indexes"], "built by the operation"
    assert schema["rows"] == 2 * len(_KEYS) and schema["rows with a channel"] == 0
    assert upgraded_in < 30, "four statements on the catalog, no row read or written"

    command.downgrade(alembic_config, migration.down_revision)
    schema = _schema(fresh_database)
    assert not _ADDED["protein_go_annotation"] & schema["annotation"]
    assert not _ADDED["cut_photo"] & schema["photo"]
    assert schema["check validated"] is None

    command.upgrade(alembic_config, migration.revision)
    assert _schema(fresh_database)["check validated"] is False
