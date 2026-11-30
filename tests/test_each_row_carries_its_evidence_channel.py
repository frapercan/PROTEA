"""Each annotation row carries its evidence channel: the column, and the migration that adds it.

``protein_go_annotation.evidence_channel`` holds a row's channel at the cut of the
photo that loaded its set, written by ``_donor_admission.store_channels``. The
migration that adds it restates the code's statements and check, and backfills the
photos loaded before it; the texts are held to one here, and on Postgres the
revision upgrades over a photo loaded before it (every row takes the channel the
function gives it with the member's review state), downgrades and upgrades again.
"""

from __future__ import annotations

import importlib.util
import re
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
from protea.core.operations import _donor_admission as admission
from protea.infrastructure.orm.models.annotation import evidence_channel as model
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


def _migration() -> ModuleType:
    """Loaded by path: ``alembic/`` is not a package and the library shadows the name."""
    spec = importlib.util.spec_from_file_location("_d45e334696f4", _MIGRATION)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _squash(sql: str) -> str:
    return " ".join(sql.split())


class TestTheColumn:
    def test_the_check_admits_the_channels_the_code_declares(self) -> None:
        assert set(re.findall(r"'([a-z_]+)'", model.ANNOTATION_CHANNEL_CHECK)) == set(CHANNELS)
        assert model.CHANNEL_CHECK == model.ANNOTATION_CHANNEL_CHECK.removeprefix("evidence_")

    def test_the_model_declares_the_column_its_check_and_its_index(self) -> None:
        table = ProteinGOAnnotation.__table__
        column = table.c.evidence_channel
        assert column.nullable and column.type.length == 32
        (index,) = (i for i in table.indexes if i.name == "ix_pga_set_evidence_channel")
        assert [c.name for c in index.columns] == ["annotation_set_id", "evidence_channel"]
        (check,) = (c for c in table.constraints if c.name == "ck_pga_evidence_channel")
        assert str(check.sqltext) == model.ANNOTATION_CHANNEL_CHECK


class TestTheMigration:
    def test_it_follows_the_head_it_was_written_on(self) -> None:
        migration = _migration()
        assert (migration.revision, migration.down_revision) == ("d45e334696f4", "c6e2d4667a5e")

    def test_it_stores_the_channels_with_the_codes_statements(self) -> None:
        """One definition: the backfill is the statements a photo's load runs."""
        migration = _migration()
        assert [_squash(s) for s in migration.STORE_CHANNELS] == [
            _squash(s) for s in admission.STORE_CHANNELS
        ]
        assert _squash(migration.RAISE_WORK_MEM) == _squash(admission.RAISE_WORK_MEM)
        assert migration.WHOLE_SET_WORK_MEM == admission.WHOLE_SET_WORK_MEM
        assert _squash(migration.ANNOTATION_CHANNEL_CHECK) == _squash(
            model.ANNOTATION_CHANNEL_CHECK
        )

    def test_it_names_what_the_model_declares(self) -> None:
        source = _MIGRATION.read_text(encoding="utf-8")
        for name in ("evidence_channel", "ck_pga_evidence_channel", "ix_pga_set_evidence_channel"):
            assert f'"{name}"' in source, name


# On Postgres ------------------------------------------------------------------------


def _photo_loaded_before_the_column(url: str) -> uuid.UUID:
    """A photo with a reviewed and an unreviewed member, a row of every key each, and a
    row of a protein that is no member, written as the store held them before."""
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
        session.add_all(Protein(accession=a, canonical_accession=a) for a in ("R1", "U1", "X1"))
        session.flush()
        rows = [
            {"accession": accession, "term": term.id, "code": code, "reference": reference}
            | {"with_from": with_from}
            for accession in ("R1", "U1")
            for term, (code, reference, with_from) in zip(terms, _KEYS, strict=True)
        ]
        rows.append(
            {
                "accession": "X1",
                "term": terms[0].id,
                "code": "EXP",
                "reference": "PMID:7",
                "with_from": None,
            }
        )
        session.execute(
            text(
                "INSERT INTO protein_go_annotation (annotation_set_id, protein_accession, "
                "go_term_id, evidence_code, db_reference, with_from) "
                "VALUES (:set, :accession, :term, :code, :reference, :with_from)"
            ),
            [{"set": photo.annotation_set_id, **row} for row in rows],
        )
        session.commit()
        photo_id = photo.id
    engine.dispose()
    return photo_id


def _stored_and_computed(url: str, photo: uuid.UUID) -> list[tuple[Any, ...]]:
    engine = create_engine(url, future=True)
    try:
        with engine.connect() as conn:
            return [
                tuple(row)
                for row in conn.execute(
                    text(
                        "SELECT a.protein_accession, a.evidence_code, a.evidence_channel, "
                        "CASE WHEN m.accession IS NOT NULL THEN evidence_channel_of("
                        "p.channel_table_sha256, a.evidence_code, a.db_reference, a.with_from, "
                        "m.superset) END "
                        "FROM protein_go_annotation a JOIN cut_photo p "
                        "ON p.annotation_set_id = a.annotation_set_id "
                        "LEFT JOIN cut_photo_member m "
                        "ON m.photo_id = p.id AND m.accession = a.protein_accession "
                        "WHERE p.id = :photo ORDER BY a.id"
                    ),
                    {"photo": photo},
                )
            ]
    finally:
        engine.dispose()


def _schema(url: str) -> tuple[set[str], set[str], set[str]]:
    engine = create_engine(url, future=True)
    try:
        inspector = sa.inspect(engine)
        columns = {c["name"] for c in inspector.get_columns("protein_go_annotation")}
        indexes = {i["name"] for i in inspector.get_indexes("protein_go_annotation")}
        checks = {c["name"] for c in inspector.get_check_constraints("protein_go_annotation")}
        return columns, indexes, checks
    finally:
        engine.dispose()


@pytest.mark.integration
def test_the_revision_backfills_a_loaded_photo_and_downgrades(
    alembic_config: Any,  # noqa: F811
    fresh_database: str,  # noqa: F811
) -> None:
    from alembic import command

    migration = _migration()
    command.upgrade(alembic_config, migration.down_revision)
    assert "evidence_channel" not in _schema(fresh_database)[0]
    photo = _photo_loaded_before_the_column(fresh_database)

    command.upgrade(alembic_config, migration.revision)

    columns, indexes, checks = _schema(fresh_database)
    assert "evidence_channel" in columns
    assert "ix_pga_set_evidence_channel" in indexes
    assert "ck_pga_evidence_channel" in checks
    rows = _stored_and_computed(fresh_database, photo)
    assert len(rows) == 2 * len(_KEYS) + 1
    assert all(stored == computed for _a, _code, stored, computed in rows)
    assert {stored for a, _code, stored, _computed in rows if a == "X1"} == {None}
    assert {stored for _a, _code, stored, _computed in rows} - {None} == set(CHANNELS)

    command.downgrade(alembic_config, migration.down_revision)
    columns, indexes, checks = _schema(fresh_database)
    assert "evidence_channel" not in columns
    assert "ix_pga_set_evidence_channel" not in indexes
    assert "ck_pga_evidence_channel" not in checks

    command.upgrade(alembic_config, migration.revision)
    assert _stored_and_computed(fresh_database, photo) == rows
