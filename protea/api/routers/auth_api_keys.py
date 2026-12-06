"""``/auth/api-keys``: manage API keys (T5.6a first iteration).

Three endpoints:

* ``POST /auth/api-keys``: mint a new key with a role. Returns the raw
  value exactly once; later reads expose the prefix, the name and the
  role, never the secret.
* ``GET  /auth/api-keys``: list keys (prefix, name, role and state, no
  secret). Used by an operator dashboard.
* ``DELETE /auth/api-keys/{id}``: revoke a key (sets ``revoked_at``).
  Revocation is irreversible; deleting the row outright is out of
  scope for this iteration (audit trail).

All three are gated at ``require_role("admin")``. A new key carries the
role its creator gives it (``viewer`` when none is given), bounded by
:func:`protea.api.roles.may_grant`: a role above ``viewer`` is granted by
an admin only, and never above the creator's own role. The first
operator key of a database is minted outside this router, by
``scripts/bootstrap_operator_key.py`` (:mod:`protea.api.auth.bootstrap`),
and so is the one additional operator key of a second principal on an
instance with no admin (its ``--second-principal`` mode, ADR-D37's note of
2026-12-06).
"""

from __future__ import annotations

from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session, sessionmaker

from protea.api.auth import generate_raw_key, hash_key, prefix_of
from protea.api.bearer import BearerPrincipal
from protea.api.deps import get_session_factory
from protea.api.rate_limit import api_keys_limit, limiter
from protea.api.roles import (
    ROLE_ADMIN,
    ROLE_VIEWER,
    may_grant,
    normalise_role,
    require_role,
    role_of,
)
from protea.core.utils import utcnow
from protea.infrastructure.orm.models.api_key import ApiKey
from protea.infrastructure.session import session_scope

router = APIRouter(prefix="/auth/api-keys", tags=["auth"])

#: The caller of ``POST /auth/api-keys``, once the admin gate has let it through.
_AdminPrincipal = Annotated[
    ApiKey | BearerPrincipal | None,
    Depends(require_role(ROLE_ADMIN)),
]


class CreateApiKeyRequest(BaseModel):
    """Body for ``POST /auth/api-keys``.

    The caller chooses the human-readable label and the role the key
    carries; entropy is generated server-side so we never trust a
    client-supplied value.
    """

    model_config = {
        "extra": "forbid",
        "json_schema_extra": {
            "example": {"name": "lab-runner-2026-05", "role": "operator"},
        },
    }

    name: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description=(
            "Human-readable label shown in listings. Free-form (no "
            "validation beyond length); typically the service or "
            "operator the key belongs to."
        ),
    )
    role: Literal["viewer", "operator", "admin"] = Field(
        default=ROLE_VIEWER,
        description=(
            "Role the key carries: ``viewer`` (reads only, the default), "
            "``operator`` (dispatches jobs and runs maintenance) or "
            "``admin``. A role above viewer is granted by an admin only, "
            "and never above the creator's own role (403); any other "
            "value is refused (422)."
        ),
    )

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, v: str) -> str:
        if not isinstance(v, str) or not v.strip():
            raise ValueError("name must be a non-empty string")
        return v.strip()


def _to_summary(row: ApiKey) -> dict[str, Any]:
    """Serialise an ``ApiKey`` row for list / lookup responses.

    Never includes the hash or any value that could be used to
    impersonate the holder; only the prefix (for display), the role
    the gate reads (a row without one reads as ``viewer``) and the
    lifecycle timestamps.
    """
    return {
        "id": str(row.id),
        "prefix": row.prefix,
        "name": row.name,
        "role": normalise_role(row.role),
        "created_at": row.created_at.isoformat() if row.created_at else None,
        "revoked_at": row.revoked_at.isoformat() if row.revoked_at else None,
        "last_used_at": row.last_used_at.isoformat() if row.last_used_at else None,
    }


@router.post("", status_code=201, summary="Mint a new API key")
@limiter.limit(api_keys_limit)
def create_api_key(
    request: Request,
    response: Response,
    body: CreateApiKeyRequest,
    creator: _AdminPrincipal,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Create a fresh API key with the requested role and return its raw value **once**.

    Response shape::

        {
          "id": "<uuid>",
          "prefix": "abc12345",
          "name": "lab-runner-2026-05",
          "role": "operator",
          "key": "<the only chance to copy this>",
          "created_at": "..."
        }

    A role the creator may not grant (:func:`protea.api.roles.may_grant`)
    is refused with 403 and no key is written.

    The raw ``key`` field is the value the caller should store in their
    secret manager / CI. PROTEA stores only the sha256 hash + the
    8-char prefix; we cannot recover the value if it is lost (just mint
    another and revoke the misplaced one).
    """
    creator_role = role_of(creator)
    if not may_grant(creator_role, body.role):
        raise HTTPException(
            status_code=403,
            detail=(
                f"role '{creator_role}' cannot create a key with role '{body.role}': "
                "a role above viewer is granted by an admin only, and never above "
                "the creator's own"
            ),
        )
    raw = generate_raw_key()
    row = ApiKey(
        key_hash=hash_key(raw),
        prefix=prefix_of(raw),
        name=body.name,
        role=body.role,
    )
    with session_scope(factory) as session:
        session.add(row)
        session.flush()
        snapshot = _to_summary(row)

    return {**snapshot, "key": raw}


@router.get("", summary="List API keys", dependencies=[Depends(require_role(ROLE_ADMIN))])
def list_api_keys(
    include_revoked: bool = Query(
        default=False,
        description=(
            "When false (default), revoked keys are hidden from the "
            "listing. Set true to audit the full history."
        ),
    ),
    limit: int = Query(
        default=50,
        ge=1,
        le=500,
        description="Max rows per page; capped at 500.",
    ),
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> list[dict[str, Any]]:
    """Return registered API keys newest-first.

    The response never includes the secret: only the prefix, the name
    and the role the gate reads. Use this endpoint to confirm a key was
    created with the role it was given, or to look up the id of a key
    you want to revoke.
    """
    with session_scope(factory) as session:
        q = session.query(ApiKey)
        if not include_revoked:
            q = q.filter(ApiKey.revoked_at.is_(None))
        rows = q.order_by(ApiKey.created_at.desc()).limit(limit).all()
        return [_to_summary(r) for r in rows]


@router.delete(
    "/{key_id}", summary="Revoke an API key", dependencies=[Depends(require_role(ROLE_ADMIN))]
)
def revoke_api_key(
    key_id: UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """Mark an API key as revoked.

    Sets ``revoked_at`` to the current UTC timestamp. Subsequent uses
    of the key are rejected by :func:`require_api_key` with a 401.
    The row is preserved (not deleted) so the audit trail of
    historical access stays intact.
    """
    with session_scope(factory) as session:
        row = session.get(ApiKey, key_id)
        if row is None:
            raise HTTPException(status_code=404, detail="API key not found")
        if row.revoked_at is not None:
            return _to_summary(row)
        row.revoked_at = utcnow()
        session.flush()
        return _to_summary(row)
