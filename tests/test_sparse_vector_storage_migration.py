"""The migration that lets a vector be stored sparse (505c5f2ea47b), and the check it adds.

Two halves. Without a database: the migration follows the head it was written on, installs
the models' CHECK texts, adds the one-vector check NOT VALID before validating it, writes no
row, and stops with the extension's update named when the database's pgvector has no
``sparsevec``. Against Postgres (``--with-postgres``, CI): a downgrade and an upgrade keep
every dense bank's rows, bit for bit; the upgraded table refuses a row with both vectors or
with neither and keeps one with either; and the downgrade refuses while a configuration is
stored sparse.

The live half applies THIS migration's ``upgrade`` and ``downgrade`` on a schema built from
the models, as the other migration tests do, rather than walking the whole chain.
"""

from __future__ import annotations

import hashlib
import io
import re
import uuid
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from pgvector import HalfVector, SparseVector
from sqlalchemy import CheckConstraint, create_engine, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from tests.helpers.short_name_widening import VERSIONS, load_revision

MIGRATION = load_revision("505c5f2ea47b")
SOURCE = VERSIONS / "505c5f2ea47b_a_vector_can_be_stored_sparse.py"


def _model_check(table: str, name: str) -> str:
    (check,) = (
        c
        for c in Base.metadata.tables[table].constraints
        if isinstance(c, CheckConstraint) and c.name == name
    )
    return str(check.sqltext)


def _offline(step: str) -> str:
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        getattr(MIGRATION, step)()
    return buffer.getvalue()


# ------------------------------------------------------------ without a database


def test_it_follows_the_head_it_was_written_on() -> None:
    assert (MIGRATION.revision, MIGRATION.down_revision) == ("505c5f2ea47b", "c92e6c7507f4")
    later = [
        path.name
        for path in VERSIONS.glob("*.py")
        if re.search(r'down_revision[^=]*=\s*"505c5f2ea47b"', path.read_text())
    ]
    assert later == []


def test_it_installs_the_models_checks() -> None:
    assert MIGRATION.VECTOR_STORAGE_CHECK == _model_check(
        "embedding_config", "ck_embedding_config_vector_storage"
    )
    assert MIGRATION.ONE_VECTOR_CHECK == _model_check(
        "sequence_embedding", "ck_sequence_embedding_one_vector"
    )


def test_the_one_vector_check_is_added_not_valid_then_validated_and_no_row_is_written() -> None:
    sql = _offline("upgrade")
    added = sql.index("ADD COLUMN sparse_embedding SPARSEVEC")
    nullable = sql.index("ALTER COLUMN embedding DROP NOT NULL")
    check = re.search(
        r"ADD CONSTRAINT ck_sequence_embedding_one_vector CHECK \(.*\) NOT VALID", sql
    )
    assert check is not None
    validated = sql.index("VALIDATE CONSTRAINT ck_sequence_embedding_one_vector")
    assert added < nullable < check.start() < validated
    assert "ADD COLUMN vector_storage VARCHAR DEFAULT 'dense' NOT NULL" in sql
    assert not re.search(r"\b(UPDATE|INSERT|DELETE)\b", sql)
    assert not re.search(
        r"\b(UPDATE\s+\w+\s+SET|INSERT\s+INTO|DELETE\s+FROM)\b", SOURCE.read_text()
    )


class _Bind:
    """A database whose pgvector predates ``sparsevec``."""

    def __init__(self) -> None:
        self.answers = iter([False, "0.6.2"])

    def execute(self, _statement: Any) -> Any:
        answer = next(self.answers)
        return SimpleNamespace(scalar_one=lambda: answer, scalar_one_or_none=lambda: answer)


def test_the_upgrade_stops_before_any_change_without_sparsevec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    changed: list[str] = []
    stub = SimpleNamespace(
        get_context=lambda: SimpleNamespace(as_sql=False),
        get_bind=_Bind,
        add_column=lambda *a, **k: changed.append("add_column"),
        alter_column=lambda *a, **k: changed.append("alter_column"),
        create_check_constraint=lambda *a, **k: changed.append("check"),
        execute=lambda *a, **k: changed.append("execute"),
    )
    monkeypatch.setattr(MIGRATION, "op", stub)
    with pytest.raises(
        RuntimeError, match=r"pgvector is 0\.6\.2: run ALTER EXTENSION vector UPDATE"
    ):
        MIGRATION.upgrade()
    assert changed == []


# --------------------------------------------------------------- against Postgres


@pytest.fixture()
def pg_engine(postgres_url: str):
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _migrate(engine: Any, step: str) -> None:
    with engine.begin() as connection, Operations.context(MigrationContext.configure(connection)):
        getattr(MIGRATION, step)()


def _dense_banks(engine: Any) -> dict[tuple[str, str], list[float]]:
    """Two dense configurations, three sequences each; their rows, by (configuration, md5)."""
    rng = np.random.default_rng(7)
    written: dict[tuple[str, str], list[float]] = {}
    with Session(engine, future=True) as session:
        sequences = []
        for index in range(3):
            residues = "MKV" + "ACDEFGHIKLMNPQRSTVWY"[index] * (5 + index)
            row = Sequence(
                sequence=residues, sequence_hash=hashlib.md5(residues.encode()).hexdigest()
            )
            session.add(row)
            sequences.append(row)
        for dim, name in ((4, "dense-four"), (6, "dense-six")):
            config = EmbeddingConfig(model_name=name, model_backend="esm", layer_indices=[0])
            session.add(config)
            session.flush()
            for sequence in sequences:
                values = rng.standard_normal(dim).astype(np.float16)
                session.add(
                    SequenceEmbedding(
                        sequence_id=sequence.id,
                        embedding_config_id=config.id,
                        embedding=HalfVector(values),
                        embedding_dim=dim,
                    )
                )
                written[(name, sequence.sequence_hash)] = values.tolist()
        session.commit()
    return written


def _stored(engine: Any) -> dict[tuple[str, str], list[float]]:
    with engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT c.model_name, s.sequence_hash, e.embedding::text FROM sequence_embedding e "
                "JOIN embedding_config c ON c.id = e.embedding_config_id "
                "JOIN sequence s ON s.id = e.sequence_id"
            )
        ).all()
    # A half's text is the shortest decimal of its single-precision value: read back in half.
    return {
        (name, md5): np.array(vector.strip("[]").split(","), dtype=np.float64)
        .astype(np.float16)
        .tolist()
        for name, md5, vector in rows
    }


def _columns(engine: Any, table: str) -> dict[str, bool]:
    return {c["name"]: c["nullable"] for c in inspect(engine).get_columns(table)}


def _one_vector_check_is_valid(engine: Any) -> bool:
    with engine.connect() as connection:
        return bool(
            connection.execute(
                text(
                    "SELECT convalidated FROM pg_constraint "
                    "WHERE conname = 'ck_sequence_embedding_one_vector'"
                )
            ).scalar_one()
        )


@pytest.mark.integration
def test_a_round_trip_keeps_every_dense_banks_rows(pg_engine: Any) -> None:
    written = _dense_banks(pg_engine)
    _migrate(pg_engine, "downgrade")
    assert "sparse_embedding" not in _columns(pg_engine, "sequence_embedding")
    assert _columns(pg_engine, "sequence_embedding")["embedding"] is False
    assert "vector_storage" not in _columns(pg_engine, "embedding_config")
    assert _stored(pg_engine) == written

    _migrate(pg_engine, "upgrade")
    columns = _columns(pg_engine, "sequence_embedding")
    assert columns["embedding"] is True and columns["sparse_embedding"] is True
    assert _stored(pg_engine) == written
    assert _one_vector_check_is_valid(pg_engine)
    with pg_engine.connect() as connection:
        storage = connection.execute(text("SELECT DISTINCT vector_storage FROM embedding_config"))
        assert storage.scalars().all() == ["dense"]


def _row(engine: Any, **vectors: Any) -> None:
    with Session(engine, future=True) as session:
        sequence = session.execute(select(Sequence).limit(1)).scalar_one()
        config = EmbeddingConfig(
            model_name=f"row-{uuid.uuid4().hex[:8]}", model_backend="esm", layer_indices=[0]
        )
        session.add(config)
        session.flush()
        session.add(
            SequenceEmbedding(
                sequence_id=sequence.id, embedding_config_id=config.id, embedding_dim=8, **vectors
            )
        )
        session.commit()


@pytest.mark.integration
def test_a_row_holds_exactly_one_of_the_two_vectors(pg_engine: Any) -> None:
    _dense_banks(pg_engine)
    _migrate(pg_engine, "downgrade")
    _migrate(pg_engine, "upgrade")
    dense = HalfVector(np.ones(8, dtype=np.float16))
    sparse = SparseVector({1: 0.5, 6: 0.25}, 8)
    for both_or_neither in ({"embedding": dense, "sparse_embedding": sparse}, {}):
        with pytest.raises(IntegrityError, match="ck_sequence_embedding_one_vector"):
            _row(pg_engine, **both_or_neither)
    _row(pg_engine, embedding=dense)
    _row(pg_engine, sparse_embedding=sparse)
    _row(pg_engine, sparse_embedding=SparseVector({}, 8))
    with pg_engine.connect() as connection:
        held = connection.execute(
            text("SELECT sparse_embedding::text FROM sequence_embedding WHERE embedding IS NULL")
        )
        assert sorted(held.scalars().all()) == ["{2:0.5,7:0.25}/8", "{}/8"]


@pytest.mark.integration
def test_the_storage_is_a_closed_vocabulary(pg_engine: Any) -> None:
    with Session(pg_engine, future=True) as session:
        session.add(
            EmbeddingConfig(
                model_name="folded", model_backend="esm", layer_indices=[0], vector_storage="folded"
            )
        )
        with pytest.raises(IntegrityError, match="ck_embedding_config_vector_storage"):
            session.commit()


@pytest.mark.integration
def test_the_downgrade_refuses_while_a_configuration_is_stored_sparse(pg_engine: Any) -> None:
    with Session(pg_engine, future=True) as session:
        session.add(
            EmbeddingConfig(
                model_name="lexicon-theme-mass/" + "0" * 64,
                model_backend="lexicon-theme-mass",
                layer_indices=[0],
                vector_storage="sparse",
            )
        )
        session.commit()
    with pytest.raises(RuntimeError, match="1 embedding configurations store their vectors sparse"):
        _migrate(pg_engine, "downgrade")
    assert "sparse_embedding" in _columns(pg_engine, "sequence_embedding")
