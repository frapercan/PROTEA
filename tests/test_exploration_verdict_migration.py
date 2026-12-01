"""The migration that lets an exploration's verdict be below_effect (c92e6c7507f4).

Two halves. Without a database: the migration follows the head it was written on,
installs the model's CHECK text and restores the one b2f6c3d8e154 installed, the two
texts differ by ``below_effect`` alone, and the upgrade reads and writes no row.
Against Postgres (``--with-postgres``, CI): the upgrade's CHECK takes ``below_effect``
and the restored one refuses it, the downgrade refuses while a row holds it, and a
round trip leaves the other verdicts as they were.

The live half applies THIS migration's ``upgrade`` and ``downgrade`` on a schema built
from the models, as the other migration tests do, rather than walking the whole chain.
"""

from __future__ import annotations

import io
import re
import uuid

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import CheckConstraint, create_engine, text
from sqlalchemy.exc import DBAPIError

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core.explorations import VERDICTS
from protea.infrastructure.orm.base import Base
from tests.helpers.short_name_widening import VERSIONS, load_revision
from tests.helpers.windows import make_window

MIGRATION = load_revision("c92e6c7507f4")


def _model_check() -> str:
    (check,) = (
        c
        for c in Base.metadata.tables["exploration"].constraints
        if isinstance(c, CheckConstraint) and c.name == "ck_exploration_verdict"
    )
    return str(check.sqltext)


def _quoted(sql: str) -> list[str]:
    return re.findall(r"'([^']*)'", sql)


# ------------------------------------------------------------ without a database


def test_it_follows_the_head_it_was_written_on() -> None:
    assert (MIGRATION.revision, MIGRATION.down_revision) == ("c92e6c7507f4", "3c8f1a6d2b94")


def test_it_installs_the_models_check_and_restores_the_one_before() -> None:
    assert MIGRATION.VERDICT_CHECK == _model_check()
    created = load_revision("b2f6c3d8e154").CHECKS["exploration"]["ck_exploration_verdict"]
    assert MIGRATION.PREVIOUS_VERDICT_CHECK == created


def test_the_two_checks_differ_by_below_effect_alone() -> None:
    before = _quoted(MIGRATION.PREVIOUS_VERDICT_CHECK)
    after = _quoted(MIGRATION.VERDICT_CHECK)
    assert after == list(VERDICTS)
    assert [v for v in after if v != "below_effect"] == before


def test_the_upgrade_reads_and_writes_no_row() -> None:
    buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": buffer}
    )
    with Operations.context(context):
        MIGRATION.upgrade()
    sql = buffer.getvalue()
    assert sql.index("DROP CONSTRAINT ck_exploration_verdict") < sql.index(
        "ADD CONSTRAINT ck_exploration_verdict CHECK"
    )
    assert not re.search(r"\b(UPDATE|INSERT|DELETE|SELECT)\b", sql)
    source = (VERSIONS / "c92e6c7507f4_an_exploration_verdict_can_be_below_effect.py").read_text()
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


def _exploration(engine, verdict: str | None) -> uuid.UUID:
    """One reported exploration holding ``verdict``, on a window of its own."""
    from sqlalchemy.orm import Session

    with Session(engine, future=True) as session:
        window = make_window(session, snapshot_version=f"verdict-{uuid.uuid4().hex[:8]}")
        session.commit()
    row_id = uuid.uuid4()
    with engine.begin() as connection:
        number = connection.execute(
            text("SELECT coalesce(max(number), 0) + 1 FROM exploration")
        ).scalar_one()
        connection.execute(
            text(
                "INSERT INTO exploration (id, number, title, question, hypothesis, kind, state, "
                "evaluation_set_id, rules, rules_sha256, rules_frozen_at, rules_frozen_by, "
                "proposer, launcher, verdict) VALUES (:id, :number, 't', 'q', 'h', 'one_axis', "
                "'reported', :window, CAST('{}' AS jsonb), :sha, now(), 'key:server', "
                "'key:lab', 'key:server', :verdict)"
            ),
            {"id": row_id, "number": number, "window": window, "sha": "a" * 64, "verdict": verdict},
        )
    return row_id


def _verdicts(engine) -> dict[uuid.UUID, str | None]:
    with engine.connect() as connection:
        return dict(connection.execute(text("SELECT id, verdict FROM exploration")).all())


@pytest.mark.integration
def test_the_downgrade_restores_the_earlier_check_and_the_upgrade_takes_below_effect(
    pg_engine,
) -> None:
    kept = {_exploration(pg_engine, verdict): verdict for verdict in ("for", "underpowered", None)}
    _migrate(pg_engine, "downgrade")
    with pytest.raises(DBAPIError, match="ck_exploration_verdict"):
        _exploration(pg_engine, "below_effect")
    _migrate(pg_engine, "upgrade")
    below = _exploration(pg_engine, "below_effect")
    assert _verdicts(pg_engine) == {**kept, below: "below_effect"}
    with pytest.raises(DBAPIError, match="ck_exploration_verdict"):
        _exploration(pg_engine, "adopted")


@pytest.mark.integration
def test_the_downgrade_refuses_while_an_exploration_holds_below_effect(pg_engine) -> None:
    below = _exploration(pg_engine, "below_effect")
    with pytest.raises(RuntimeError, match="hold the verdict below_effect"):
        _migrate(pg_engine, "downgrade")
    assert _verdicts(pg_engine) == {below: "below_effect"}
    # The check still in force is the upgrade's: it takes the verdict again.
    _exploration(pg_engine, "below_effect")
