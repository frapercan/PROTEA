"""A new API key carries the role its creator gave it, within what the creator may grant.

Found by the production session on 2026-11-30: ``POST /auth/api-keys`` had no
``role`` field, so the role the admin page's dialog offered never reached the
server, and every key was born ``viewer`` and could not launch jobs, with no
word of why. The body now takes the role, :func:`protea.api.roles.may_grant`
bounds it (a role above viewer is granted by an admin only, and never above
the creator's own), and every response reports the role the gate reads.

These run without Postgres: the session is a mock that records what the route
adds. ``tests/test_auth_api_keys_pg.py`` runs the same rules on a real
database, where the new key then passes, or fails, a role gate.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, get_args
from unittest.mock import MagicMock, patch

import jwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from protea.api.bearer import BearerPrincipal
from protea.api.roles import _RANK, ROLE_ADMIN, ROLE_OPERATOR, ROLE_VIEWER, may_grant
from protea.api.routers import auth_api_keys
from protea.infrastructure.orm.models.api_key import ApiKey

_SECRET = "a-new-key-carries-the-role-it-was-given-secret"
_ALL_ROLES = (ROLE_VIEWER, ROLE_OPERATOR, ROLE_ADMIN)


def _bearer(role: str) -> dict[str, str]:
    """An ``Authorization`` header carrying a fresh JWT for ``role``."""
    now = int(time.time())
    claims = {"sub": "00000000-0000-0000-0000-0000000000aa", "iat": now, "exp": now + 300}
    token = jwt.encode({**claims, "role": role}, _SECRET, algorithm="HS256")
    return {"Authorization": f"Bearer {token}"}


@contextmanager
def _scope(session: MagicMock) -> Iterator[MagicMock]:
    yield session


@pytest.fixture()
def api(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[TestClient, MagicMock, FastAPI]]:
    """The api-keys router behind the real gate, over a session that records its writes."""
    monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "true")
    monkeypatch.setenv("PROTEA_JWT_SECRET", _SECRET)
    session = MagicMock()
    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.include_router(auth_api_keys.router)
    with patch.object(auth_api_keys, "session_scope", side_effect=lambda _factory: _scope(session)):
        yield TestClient(app), session, app


def _added_keys(session: MagicMock) -> list[ApiKey]:
    return [call.args[0] for call in session.add.call_args_list]


def _key_row(name: str, role: str | None) -> ApiKey:
    return ApiKey(id=uuid.uuid4(), key_hash="0" * 64, prefix="abcdefgh", name=name, role=role)


class TestMayGrant:
    def test_an_admin_grants_every_role(self) -> None:
        assert [may_grant(ROLE_ADMIN, role) for role in _ALL_ROLES] == [True, True, True]

    def test_an_operator_grants_viewer_only(self) -> None:
        assert [may_grant(ROLE_OPERATOR, role) for role in _ALL_ROLES] == [True, False, False]

    def test_a_viewer_grants_viewer_only(self) -> None:
        assert [may_grant(ROLE_VIEWER, role) for role in _ALL_ROLES] == [True, False, False]

    def test_a_grantor_role_the_gate_does_not_know_reads_as_viewer(self) -> None:
        assert may_grant("researcher", ROLE_VIEWER)
        assert not may_grant("researcher", ROLE_OPERATOR)
        assert not may_grant("superuser", ROLE_ADMIN)


class TestTheRequestBody:
    def test_offers_exactly_the_roles_the_gate_ranks(self) -> None:
        annotation = auth_api_keys.CreateApiKeyRequest.model_fields["role"].annotation
        assert set(get_args(annotation)) == set(_RANK)

    def test_defaults_to_viewer(self) -> None:
        assert auth_api_keys.CreateApiKeyRequest(name="x").role == ROLE_VIEWER


class TestCreateApiKey:
    @pytest.mark.parametrize("role", _ALL_ROLES)
    def test_an_admin_creates_a_key_with_the_role_it_asks_for(self, api: Any, role: str) -> None:
        client, session, _ = api
        resp = client.post(
            "/auth/api-keys", json={"name": "lab-runner", "role": role}, headers=_bearer(ROLE_ADMIN)
        )
        assert resp.status_code == 201, resp.text
        assert resp.json()["role"] == role
        assert [key.role for key in _added_keys(session)] == [role]

    def test_a_key_asked_for_without_a_role_is_born_viewer(self, api: Any) -> None:
        client, session, _ = api
        resp = client.post(
            "/auth/api-keys", json={"name": "lab-runner"}, headers=_bearer(ROLE_ADMIN)
        )
        assert resp.status_code == 201, resp.text
        assert resp.json()["role"] == ROLE_VIEWER
        assert [key.role for key in _added_keys(session)] == [ROLE_VIEWER]

    @pytest.mark.parametrize("role", ["superuser", "researcher", "Operator", "", None])
    def test_a_role_the_gate_does_not_rank_is_refused_and_writes_nothing(
        self, api: Any, role: str | None
    ) -> None:
        client, session, _ = api
        resp = client.post(
            "/auth/api-keys", json={"name": "lab-runner", "role": role}, headers=_bearer(ROLE_ADMIN)
        )
        assert resp.status_code == 422, resp.text
        session.add.assert_not_called()

    @pytest.mark.parametrize(
        ("caller", "asked"),
        [(ROLE_OPERATOR, ROLE_ADMIN), (ROLE_OPERATOR, ROLE_OPERATOR), (ROLE_VIEWER, ROLE_OPERATOR)],
    )
    def test_an_escalation_is_refused_and_writes_nothing(
        self, api: Any, caller: str, asked: str
    ) -> None:
        client, session, _ = api
        resp = client.post(
            "/auth/api-keys", json={"name": "lab-runner", "role": asked}, headers=_bearer(caller)
        )
        assert resp.status_code == 403, resp.text
        session.add.assert_not_called()

    @pytest.mark.parametrize(
        ("asked", "status"), [(ROLE_ADMIN, 403), (ROLE_OPERATOR, 403), (ROLE_VIEWER, 201)]
    )
    def test_the_route_bounds_the_role_by_its_creator_even_past_the_gate(
        self, api: Any, asked: str, status: int
    ) -> None:
        """Were the admin gate opened to operators, an operator could still mint viewers only."""
        client, session, app = api
        gate = get_args(auth_api_keys._AdminPrincipal)[1].dependency
        app.dependency_overrides[gate] = lambda: BearerPrincipal(
            sub="operator", claims={"role": ROLE_OPERATOR}
        )
        resp = client.post("/auth/api-keys", json={"name": "lab-runner", "role": asked})
        assert resp.status_code == status, resp.text
        if status == 403:
            assert f"cannot create a key with role '{asked}'" in resp.json()["detail"]
            session.add.assert_not_called()
        else:
            assert [key.role for key in _added_keys(session)] == [asked]


class TestTheResponsesReportTheRole:
    def test_the_listing_reports_the_role_the_gate_reads(self, api: Any) -> None:
        client, session, _ = api
        query = session.query.return_value.filter.return_value
        query.order_by.return_value.limit.return_value.all.return_value = [
            _key_row("runner", ROLE_OPERATOR),
            _key_row("stored-before-roles", None),
        ]
        resp = client.get("/auth/api-keys", headers=_bearer(ROLE_ADMIN))
        assert resp.status_code == 200, resp.text
        assert {row["name"]: row["role"] for row in resp.json()} == {
            "runner": ROLE_OPERATOR,
            "stored-before-roles": ROLE_VIEWER,
        }

    def test_the_revocation_reports_the_role(self, api: Any) -> None:
        client, session, _ = api
        row = _key_row("runner", ROLE_ADMIN)
        session.get.return_value = row
        resp = client.delete(f"/auth/api-keys/{row.id}", headers=_bearer(ROLE_ADMIN))
        assert resp.status_code == 200, resp.text
        assert resp.json()["role"] == ROLE_ADMIN
