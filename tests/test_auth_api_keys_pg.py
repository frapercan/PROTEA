"""Postgres-backed integration tests for ``/auth/api-keys`` (T5.6a).

Exercises the full router against a real database engine via the
``--with-postgres`` fixture. Covers create / list / revoke and the
end-to-end behaviour of :func:`require_api_key` mounted on a protected
endpoint: missing key → 401, valid key → 200, revoked key → 401.
"""

from __future__ import annotations

import pytest
from fastapi import APIRouter, Depends, FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import protea.infrastructure.orm.models  # noqa: F401 — import-side-effect: register tables
from protea.api.auth import generate_raw_key, hash_key, prefix_of, require_api_key
from protea.api.roles import ROLE_ADMIN, ROLE_OPERATOR, ROLE_VIEWER, require_role
from protea.api.routers.auth_api_keys import router as auth_router
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.api_key import ApiKey


@pytest.fixture()
def app_client(postgres_url: str, monkeypatch):
    """Build a fresh schema + a FastAPI app wired to the live engine."""
    monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "true")

    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, future=True)

    app = FastAPI()
    app.state.session_factory = factory
    app.include_router(auth_router)

    # Protected endpoint to exercise the dependency end-to-end.
    protected = APIRouter()

    @protected.get("/protected", dependencies=[Depends(require_api_key)])
    def _protected():
        return {"ok": True}

    app.include_router(protected)

    client = TestClient(app, raise_server_exceptions=True)
    yield client, factory
    Base.metadata.drop_all(engine)


@pytest.mark.xfail(
    reason=(
        "AUTH.5 gated /auth/api-keys behind require_role('admin'); these "
        "T5.6a-era tests POST without a logged-in admin session. Follow-up "
        "slice will rewrite the fixture to mint an admin via bootstrap_admin "
        "and pass a signed session cookie. Endpoint logic itself is covered "
        "by tests/test_endpoint_gating_sweep.py."
    ),
    strict=False,
)
@pytest.mark.integration
class TestApiKeyLifecycle:
    def test_create_returns_raw_key_once(self, app_client):
        client, _ = app_client
        resp = client.post("/auth/api-keys", json={"name": "lab-runner"})
        assert resp.status_code == 201, resp.text
        body = resp.json()
        assert body["name"] == "lab-runner"
        assert len(body["prefix"]) == 8
        assert body["key"].startswith(body["prefix"])
        assert body["revoked_at"] is None

    def test_list_hides_revoked_by_default(self, app_client):
        client, _ = app_client
        # Mint two keys, revoke one.
        a = client.post("/auth/api-keys", json={"name": "alpha"}).json()
        b = client.post("/auth/api-keys", json={"name": "beta"}).json()
        client.delete(f"/auth/api-keys/{b['id']}")

        rows = client.get("/auth/api-keys").json()
        names = [r["name"] for r in rows]
        assert "alpha" in names
        assert "beta" not in names

        # include_revoked=true brings beta back.
        rows_all = client.get("/auth/api-keys?include_revoked=true").json()
        names_all = [r["name"] for r in rows_all]
        assert {"alpha", "beta"} <= set(names_all)
        # And the response never leaks the key.
        for r in rows_all:
            assert "key" not in r
            assert "key_hash" not in r
        assert a["id"] != b["id"]

    def test_revoke_is_idempotent(self, app_client):
        client, _ = app_client
        k = client.post("/auth/api-keys", json={"name": "double-revoke"}).json()
        r1 = client.delete(f"/auth/api-keys/{k['id']}")
        assert r1.status_code == 200
        assert r1.json()["revoked_at"] is not None
        # Second call returns the same shape, status 200.
        r2 = client.delete(f"/auth/api-keys/{k['id']}")
        assert r2.status_code == 200
        assert r2.json()["revoked_at"] == r1.json()["revoked_at"]

    def test_revoke_unknown_returns_404(self, app_client):
        client, _ = app_client
        resp = client.delete("/auth/api-keys/00000000-0000-0000-0000-000000000000")
        assert resp.status_code == 404


@pytest.mark.xfail(
    reason=(
        "Same root cause as TestApiKeyLifecycle: relies on creating an api "
        "key via the now-gated endpoint without an admin session. Will be "
        "rewritten alongside that fixture."
    ),
    strict=False,
)
@pytest.mark.integration
class TestProtectedEndpoint:
    def test_missing_key_returns_401(self, app_client):
        client, _ = app_client
        resp = client.get("/protected")
        assert resp.status_code == 401
        assert resp.headers["www-authenticate"] == "ApiKey"

    def test_valid_key_returns_200(self, app_client):
        client, _ = app_client
        k = client.post("/auth/api-keys", json={"name": "good"}).json()
        # Authorization header path.
        resp1 = client.get(
            "/protected", headers={"Authorization": f"ApiKey {k['key']}"}
        )
        assert resp1.status_code == 200, resp1.text
        # X-Api-Key header path also works.
        resp2 = client.get("/protected", headers={"X-Api-Key": k["key"]})
        assert resp2.status_code == 200

    def test_invalid_key_returns_401(self, app_client):
        client, _ = app_client
        resp = client.get("/protected", headers={"X-Api-Key": "not-a-real-key"})
        assert resp.status_code == 401

    def test_revoked_key_returns_401(self, app_client):
        client, _ = app_client
        k = client.post("/auth/api-keys", json={"name": "to-revoke"}).json()
        client.delete(f"/auth/api-keys/{k['id']}")
        resp = client.get("/protected", headers={"X-Api-Key": k["key"]})
        assert resp.status_code == 401

    def test_valid_key_updates_last_used_at(self, app_client):
        client, factory = app_client
        k = client.post("/auth/api-keys", json={"name": "ticked"}).json()
        client.get("/protected", headers={"X-Api-Key": k["key"]})

        # Background task ran by the time TestClient returns
        # (Starlette runs sync background tasks before yielding control
        # back to the caller).
        with factory() as session:
            row = (
                session.query(ApiKey).filter(ApiKey.prefix == k["prefix"]).one()
            )
            assert row.last_used_at is not None


# ---------------------------------------------------------------------------
# The role of a new key (found by the production session on 2026-11-30: the
# body had no ``role`` field, so every key was born viewer and could not
# launch jobs). Unlike the classes above, these authenticate: the database
# holds one key per role, written as the bootstrap writes its key.
# ---------------------------------------------------------------------------


def _store_key(factory: sessionmaker, *, name: str, role: str | None) -> str:
    """Write a key straight into the database and return its raw value."""
    raw = generate_raw_key()
    with factory() as session, session.begin():
        session.add(ApiKey(key_hash=hash_key(raw), prefix=prefix_of(raw), name=name, role=role))
    return raw


def _stored_roles(factory: sessionmaker) -> dict[str, str | None]:
    with factory() as session:
        return {row.name: row.role for row in session.query(ApiKey).all()}


@pytest.fixture()
def keyed_client(postgres_url: str, monkeypatch):
    """The router over a fresh schema holding one key per role, plus an operator-gated probe."""
    monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "true")

    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, future=True)

    app = FastAPI()
    app.state.session_factory = factory
    app.include_router(auth_router)
    probe = APIRouter()

    @probe.get("/operator-probe", dependencies=[Depends(require_role(ROLE_OPERATOR))])
    def _operator_probe():
        return {"ok": True}

    app.include_router(probe)

    keys = {
        role: _store_key(factory, name=f"{role}-key", role=role)
        for role in (ROLE_VIEWER, ROLE_OPERATOR, ROLE_ADMIN)
    }
    yield TestClient(app, raise_server_exceptions=True), factory, keys
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.mark.integration
class TestTheRoleOfANewKey:
    def test_an_admin_creates_an_operator_key_that_passes_an_operator_gate(self, keyed_client):
        client, factory, keys = keyed_client
        resp = client.post(
            "/auth/api-keys",
            json={"name": "lab-runner", "role": ROLE_OPERATOR},
            headers={"X-Api-Key": keys[ROLE_ADMIN]},
        )
        assert resp.status_code == 201, resp.text
        new_key = resp.json()
        assert new_key["role"] == ROLE_OPERATOR
        assert _stored_roles(factory)["lab-runner"] == ROLE_OPERATOR

        probe = client.get("/operator-probe", headers={"X-Api-Key": new_key["key"]})
        assert probe.status_code == 200, probe.text

    def test_a_key_created_without_a_role_is_a_viewer_and_stays_out(self, keyed_client):
        client, factory, keys = keyed_client
        resp = client.post(
            "/auth/api-keys",
            json={"name": "dashboard-reader"},
            headers={"X-Api-Key": keys[ROLE_ADMIN]},
        )
        assert resp.status_code == 201, resp.text
        assert resp.json()["role"] == ROLE_VIEWER
        assert _stored_roles(factory)["dashboard-reader"] == ROLE_VIEWER

        probe = client.get("/operator-probe", headers={"X-Api-Key": resp.json()["key"]})
        assert probe.status_code == 403

    @pytest.mark.parametrize(
        ("caller", "asked"),
        [(ROLE_OPERATOR, ROLE_ADMIN), (ROLE_OPERATOR, ROLE_OPERATOR), (ROLE_VIEWER, ROLE_OPERATOR)],
    )
    def test_an_escalation_is_refused_and_writes_no_key(self, keyed_client, caller, asked):
        client, factory, keys = keyed_client
        before = _stored_roles(factory)
        resp = client.post(
            "/auth/api-keys",
            json={"name": "escalation", "role": asked},
            headers={"X-Api-Key": keys[caller]},
        )
        assert resp.status_code == 403, resp.text
        assert _stored_roles(factory) == before

    def test_a_role_the_gate_does_not_rank_is_refused_and_writes_no_key(self, keyed_client):
        client, factory, keys = keyed_client
        before = _stored_roles(factory)
        resp = client.post(
            "/auth/api-keys",
            json={"name": "unknown-role", "role": "superuser"},
            headers={"X-Api-Key": keys[ROLE_ADMIN]},
        )
        assert resp.status_code == 422, resp.text
        assert _stored_roles(factory) == before

    def test_the_listing_reports_the_role_each_key_carries(self, keyed_client):
        client, factory, keys = keyed_client
        _store_key(factory, name="stored-before-roles", role=None)
        resp = client.get("/auth/api-keys", headers={"X-Api-Key": keys[ROLE_ADMIN]})
        assert resp.status_code == 200, resp.text
        assert {row["name"]: row["role"] for row in resp.json()} == {
            "viewer-key": ROLE_VIEWER,
            "operator-key": ROLE_OPERATOR,
            "admin-key": ROLE_ADMIN,
            "stored-before-roles": ROLE_VIEWER,
        }
