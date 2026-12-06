"""Mint the first operator API key on a database that has none.

THE BOOTSTRAP PROBLEM. ``POST /auth/api-keys`` is gated by
``require_role("admin")``, so on an empty database nobody can call it, and
the bootstrap modes ADR-D37 describes for the first admin are not
implemented. A hand-written INSERT has to reproduce the hashing and the
prefix by hand, and leaves no audit row.

This module is that step, built from the same pieces the router uses:
:func:`protea.api.auth.generate_raw_key`, :func:`protea.api.auth.hash_key`,
:func:`protea.api.auth.prefix_of`, the :class:`ApiKey` row, the role names of
:mod:`protea.api.roles`, and :func:`protea.api.auth.audit.audit_event` with
the ``api_key_mint`` event ADR-D37 lists.

``mint_first_operator_key`` ONLY EVER MINTS THE FIRST ONE. It refuses while
any unrevoked key already carries ``operator`` or ``admin`` (read through
:func:`protea.api.roles.normalise_role`, exactly as the gate reads it), so it
cannot become a second door around the admin gate. A lost key is revoked
first (``revoked_at``), after which the bootstrap works again.

The raw key exists only in the returned value: the row holds its sha256 and
its 8-character prefix, and the audit row holds the prefix. The caller prints
it once (``scripts/bootstrap_operator_key.py``).

THE SECOND PRINCIPAL. An exploration is launched by a principal other than its
proposer (``protea.services.explorations_service.launch``), and a principal is
a key's name. An instance with one operator key and no admin cannot mint a
second one: :func:`mint_second_principal_key` is that one step, and only it.
It mints exactly one more operator key, under another name, while exactly one
unrevoked operator-capable key exists; it refuses on a database without its
first key and on one that already has a second. Its audit row carries the
reason it was minted and is part of the mint (``record_audit_event``): a mint
whose row cannot be written rolls back. ADR-D37 records the mode.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.api.auth import generate_raw_key, hash_key, prefix_of
from protea.api.auth.audit import audit_event, record_audit_event
from protea.api.roles import ROLE_ADMIN, ROLE_OPERATOR, normalise_role
from protea.infrastructure.orm.models.api_key import ApiKey

#: Roles that already open the bootstrap's door: an unrevoked key holding one
#: of them means the database is past its first operator key.
_OPERATOR_CAPABLE = frozenset({ROLE_OPERATOR, ROLE_ADMIN})

#: Matches the ``ApiKey.name`` column and the router's own bound.
_NAME_MAX = 255


class OperatorKeyExistsError(RuntimeError):
    """An unrevoked operator or admin key exists, so this is not the first."""


class SecondPrincipalRefusedError(RuntimeError):
    """The database has no first operator key, or already has a second principal."""


#: What the audit row of a second principal's mint names as its mode.
SECOND_PRINCIPAL_MODE = "second_principal"

#: A reason is free text on the audit row; this bounds it.
_REASON_MAX = 500


@dataclass(frozen=True)
class MintedKey:
    """The new key's identity, plus the raw value the caller shows once."""

    key_id: uuid.UUID
    prefix: str
    name: str
    role: str
    raw_key: str


def _clean_name(name: str) -> str:
    cleaned = name.strip() if isinstance(name, str) else ""
    if not cleaned:
        raise ValueError("the key needs a non-empty name")
    if len(cleaned) > _NAME_MAX:
        raise ValueError(f"the key name is longer than {_NAME_MAX} characters")
    return cleaned


def _clean_reason(reason: str) -> str:
    cleaned = reason.strip() if isinstance(reason, str) else ""
    if not cleaned:
        raise ValueError("a second principal is minted for a stated reason; it is empty")
    if len(cleaned) > _REASON_MAX:
        raise ValueError(f"the reason is longer than {_REASON_MAX} characters")
    return cleaned


def _lock_api_keys(session: Session) -> None:
    """Serialise two bootstraps on Postgres, so both cannot see "none" and mint.

    SHARE ROW EXCLUSIVE conflicts with itself and with the INSERT of any
    other writer, and not with the SELECTs the API runs to check keys. The
    lock ends with the transaction. Other dialects (unit tests) skip it.
    """
    if session.get_bind().dialect.name == "postgresql":
        session.execute(text("LOCK TABLE api_key IN SHARE ROW EXCLUSIVE MODE"))


def mint_first_operator_key(session: Session, *, name: str, source: str) -> MintedKey:
    """Insert the first operator API key and return it with its raw value.

    ``name`` is the label key listings show. ``source`` says what minted the
    key and is recorded on the audit row. Raises :class:`ValueError` for an
    unusable name and :class:`OperatorKeyExistsError` when an unrevoked
    operator or admin key exists. Nothing is committed here: the caller owns
    the transaction, and must show the raw key only after it commits.
    """
    label = _clean_name(name)
    _lock_api_keys(session)
    roles = session.scalars(select(ApiKey.role).where(ApiKey.revoked_at.is_(None))).all()
    if any(normalise_role(role) in _OPERATOR_CAPABLE for role in roles):
        raise OperatorKeyExistsError(
            "an unrevoked operator or admin API key already exists, so this "
            "database is past its first one; a lost key is revoked (revoked_at) "
            "before bootstrapping again"
        )

    raw = generate_raw_key()
    row = ApiKey(
        id=uuid.uuid4(),
        key_hash=hash_key(raw),
        prefix=prefix_of(raw),
        name=label,
        role=ROLE_OPERATOR,
    )
    session.add(row)
    session.flush()
    audit_event(
        session,
        "api_key_mint",
        key_id=str(row.id),
        prefix=row.prefix,
        name=label,
        role=ROLE_OPERATOR,
        source=source,
    )
    return MintedKey(key_id=row.id, prefix=row.prefix, name=label, role=ROLE_OPERATOR, raw_key=raw)


def _refuse_unless_one_principal(rows: Sequence[Any], label: str) -> None:
    """Exactly one unrevoked operator-capable key, and no unrevoked key named ``label``."""
    capable = [row for row in rows if normalise_role(row.role) in _OPERATOR_CAPABLE]
    if not capable:
        raise SecondPrincipalRefusedError(
            "no unrevoked operator or admin API key exists, so there is no first "
            "principal; the first key is minted by scripts/bootstrap_operator_key.py "
            "without --second-principal"
        )
    if len(capable) > 1:
        raise SecondPrincipalRefusedError(
            f"{len(capable)} unrevoked operator or admin API keys exist, so this "
            "database already has a second principal; an admin mints any further key"
        )
    if any((row.name or "").strip() == label for row in rows):
        raise SecondPrincipalRefusedError(
            f"an unrevoked key is already named {label!r}; a principal is a key's "
            "name, so the second one needs another"
        )


def mint_second_principal_key(
    session: Session, *, name: str, reason: str, source: str
) -> MintedKey:
    """Insert one more operator API key, under another name, and return it.

    Exactly one unrevoked key carrying ``operator`` or ``admin`` must exist: with
    none, the first is :func:`mint_first_operator_key`'s; with two or more, the
    instance already has its second principal (an admin mints any further key
    through ``POST /auth/api-keys``). ``name`` must not be the name of any
    unrevoked key, since the name is the principal. ``reason`` is recorded on the
    audit row with ``source`` and the mode. Raises :class:`ValueError` for an
    unusable name or reason and :class:`SecondPrincipalRefusedError` for the
    refusals. Nothing is committed here: the caller owns the transaction, and
    must hand the raw key out only after it commits.
    """
    label = _clean_name(name)
    why = _clean_reason(reason)
    _lock_api_keys(session)
    rows = session.execute(
        select(ApiKey.name, ApiKey.role).where(ApiKey.revoked_at.is_(None))
    ).all()
    _refuse_unless_one_principal(rows, label)

    raw = generate_raw_key()
    row = ApiKey(
        id=uuid.uuid4(),
        key_hash=hash_key(raw),
        prefix=prefix_of(raw),
        name=label,
        role=ROLE_OPERATOR,
    )
    session.add(row)
    session.flush()
    record_audit_event(
        session,
        "api_key_mint",
        key_id=str(row.id),
        prefix=row.prefix,
        name=label,
        role=ROLE_OPERATOR,
        source=source,
        mode=SECOND_PRINCIPAL_MODE,
        reason=why,
    )
    return MintedKey(key_id=row.id, prefix=row.prefix, name=label, role=ROLE_OPERATOR, raw_key=raw)


__all__ = [
    "SECOND_PRINCIPAL_MODE",
    "MintedKey",
    "OperatorKeyExistsError",
    "SecondPrincipalRefusedError",
    "mint_first_operator_key",
    "mint_second_principal_key",
]
