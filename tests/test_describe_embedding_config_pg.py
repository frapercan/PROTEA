"""A configuration's description corrected on Postgres: the correction and its audit row are one.

``PATCH /embeddings/configs/{config_id}`` writes its ``embedding_config_describe`` row with
:func:`~protea.api.auth.audit.record_audit_event`, in the transaction of the correction, so
the two are committed together or not at all (ADR-D37 and ADR-D58, notes of 2026-12-04).
The mocked router tests cannot show that; these run the route and the service against a real
engine, with authentication on and real credentials: a key, and a session's token minted as
a login mints it.
"""

from __future__ import annotations

import uuid

import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

import protea.infrastructure.orm.models  # noqa: F401 - import side effect: register tables
from protea.api.auth import generate_raw_key, hash_key, prefix_of
from protea.api.auth.audit import record_audit_event
from protea.api.routers.auth_user import _mint_session_jwt
from protea.api.routers.embeddings import router
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.api_key import ApiKey
from protea.infrastructure.orm.models.auth_audit import AuthAudit
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.user import User
from protea.infrastructure.session import session_scope
from protea.services.embeddings_service import (
    describe_embedding_config,
    validate_embedding_config_body,
)

pytestmark = pytest.mark.integration

_SECRET = "describe-embedding-config-test-secret-32"
_BEFORE = "Reads the organism of every protein."


@pytest.fixture()
def store(postgres_url: str, monkeypatch):
    """A fresh schema with one configuration, one operator key and one operator user."""
    monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "true")
    monkeypatch.setenv("PROTEA_JWT_SECRET", _SECRET)
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, future=True)
    raw = generate_raw_key()
    with session_scope(factory) as session:
        config = EmbeddingConfig(
            **validate_embedding_config_body(
                {
                    "model_name": "ElnaggarLab/ankh-base",
                    "model_backend": "ankh",
                    "layer_indices": [0],
                    "layer_agg": "mean",
                    "pooling": "mean",
                }
            )
        )
        config.description = _BEFORE
        config.display_name = "ankh-base-ranker"
        session.add(config)
        session.add(
            ApiKey(
                name="dev-operator", prefix=prefix_of(raw), key_hash=hash_key(raw), role="operator"
            )
        )
        user = User(
            email="operator@example.org",
            username="operator",
            password_hash="not-a-real-hash",
            role="operator",
            status="active",
        )
        session.add(user)
        session.flush()
        ids = {"config": config.id, "user": user.id, "raw_key": raw}
    app = FastAPI()
    app.state.session_factory = factory
    app.include_router(router)
    yield TestClient(app, raise_server_exceptions=True), factory, ids
    Base.metadata.drop_all(engine)
    engine.dispose()


def _stored(factory) -> tuple[str | None, list[AuthAudit]]:
    with session_scope(factory) as session:
        config = session.execute(sa.select(EmbeddingConfig)).scalar_one()
        rows = list(session.execute(sa.select(AuthAudit)).scalars())
        session.expunge_all()
        return config.description, rows


def test_a_key_corrects_the_description_and_its_row_names_the_key(store) -> None:
    client, factory, ids = store
    resp = client.patch(
        f"/embeddings/configs/{ids['config']}",
        json={"description": "Reads no organism feature."},
        headers={"X-Api-Key": ids["raw_key"]},
    )
    assert resp.status_code == 200, resp.text
    description, rows = _stored(factory)
    assert description == "Reads no organism feature."
    assert len(rows) == 1
    row = rows[0]
    assert row.event_type == "embedding_config_describe"
    assert row.actor_user_id is None
    assert row.details["embedding_config_id"] == str(ids["config"])
    assert row.details["credential"] == {
        "kind": "api_key",
        "name": "dev-operator",
        "prefix": prefix_of(ids["raw_key"]),
    }
    assert row.details["description"] == {"before": _BEFORE, "after": "Reads no organism feature."}


def test_a_session_corrects_the_description_and_its_row_names_the_user(store) -> None:
    client, factory, ids = store
    token = _mint_session_jwt(str(ids["user"]), "operator", "active", "jti-describe", _SECRET)
    resp = client.patch(
        f"/embeddings/configs/{ids['config']}",
        json={"description": "Reads no organism feature."},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200, resp.text
    _, rows = _stored(factory)
    assert [r.actor_user_id for r in rows] == [ids["user"]]
    assert rows[0].details["credential"] == {"kind": "session", "user_id": str(ids["user"])}


def test_the_display_name_is_never_rewritten(store) -> None:
    client, factory, ids = store
    resp = client.patch(
        f"/embeddings/configs/{ids['config']}",
        json={"display_name": "another-name"},
        headers={"X-Api-Key": ids["raw_key"]},
    )
    assert resp.status_code == 422
    with session_scope(factory) as session:
        assert session.get(EmbeddingConfig, ids["config"]).display_name == "ankh-base-ranker"
    assert _stored(factory)[1] == []


def test_a_row_that_cannot_be_written_undoes_the_correction(store) -> None:
    """An actor that is no user's id fails the row's foreign key, and the correction goes with it."""
    _, factory, ids = store
    with pytest.raises(IntegrityError), session_scope(factory) as session:
        _, change = describe_embedding_config(
            session, ids["config"], {"description": "Reads no organism feature."}
        )
        record_audit_event(
            session,
            "embedding_config_describe",
            actor_id=uuid.uuid4(),
            embedding_config_id=str(ids["config"]),
            description=change,
        )
    description, rows = _stored(factory)
    assert description == _BEFORE
    assert rows == []
