"""Create the first operator API key on a PROTEA database that has none, or,
with ``--second-principal``, the one additional operator key of a second principal.

Usage (the database URL comes from the environment, never from argv)::

    ( set -a; . ~/.secrets/protea-dev.env; set +a
      umask 077
      python scripts/bootstrap_operator_key.py --name dev-operator \\
          > ~/.secrets/protea-dev/operator-key )

The new key goes to stdout, once, and nothing else does. The target (with
its password masked), the key's id and prefix, and any refusal go to stderr,
none of them secret. The key is printed only after the transaction commits,
so a printed key always exists.

THE SECOND PRINCIPAL (``--second-principal``). An exploration is launched by
a principal other than its proposer, and an instance with one operator key and
no admin has no way to mint a second. This mode mints exactly one more
operator key, under another name, for a stated reason, and writes it to the
file ``--out`` names (created with mode 600, never overwritten); nothing goes
to stdout::

    ( set -a; . ~/.secrets/protea-dev.env; set +a
      python scripts/bootstrap_operator_key.py --second-principal --name dev-launcher \\
          --reason "launches the ladder's explorations (ADR-D37 note of 2026-12-06)" \\
          --out ~/.secrets/protea-dev/launcher-key )

It refuses on a database without its first operator key, on one that already
has a second principal (two or more unrevoked operator or admin keys), and
under a name an unrevoked key already carries. The file is created before the
transaction and filled only after the commit; on a refusal or a failed commit
it is removed.

Exit status: 0 minted; 1 refused (an unrevoked operator or admin key already
exists for the first key, no first key or a second principal already there for
the second, or the name or reason is unusable); 2 a usage error; 73
(EX_CANTCREAT) the ``--out`` file exists or cannot be created; 74 (EX_IOERR)
the key was minted but could not be written (revoke it and run again); 78
(EX_CONFIG) PROTEA_DB_URL is missing or unparseable.

THE URL IS READ FROM THE ENVIRONMENT AND NOWHERE ELSE. ``load_settings``
would also read ``.env`` and ``protea/config/system.yaml`` from whatever
checkout this runs in, and a tool that mints credentials must not take its
target from the tree it happens to be started in. There is deliberately no
option for the URL or for any secret: a command line is readable by every
local user in ``/proc``.

The logic lives in :mod:`protea.api.auth.bootstrap`; see it for what counts
as "first" and why.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

import protea.infrastructure.orm.models  # noqa: F401  (registers the tables the flush touches)
from protea.api.auth.bootstrap import (
    MintedKey,
    OperatorKeyExistsError,
    SecondPrincipalRefusedError,
    mint_first_operator_key,
    mint_second_principal_key,
)
from protea.infrastructure.session import build_session_factory, session_scope

_PROG = "bootstrap_operator_key"
_SOURCE = "scripts/bootstrap_operator_key.py"


def build_parser() -> argparse.ArgumentParser:
    """The command line. It carries a label and nothing secret, on purpose."""
    parser = argparse.ArgumentParser(
        prog=_PROG,
        description=(
            "Create the first operator API key on a database that has none, or with "
            "--second-principal the one additional operator key of a second principal. "
            "Reads PROTEA_DB_URL from the environment; prints the first key once on stdout "
            "and writes the second to --out (mode 600)."
        ),
    )
    parser.add_argument(
        "--name",
        required=True,
        help="Label shown in key listings (not a secret), e.g. dev-operator.",
    )
    parser.add_argument(
        "--second-principal",
        action="store_true",
        help=(
            "Mint the one additional operator key an instance with a single operator key "
            "needs for a second principal (an exploration's launcher); needs --reason and --out."
        ),
    )
    parser.add_argument(
        "--reason",
        help="Why the second principal is minted, recorded on the audit row (not a secret).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        help="The file the second principal's key is written to: created with mode 600.",
    )
    return parser


def _say(message: str) -> None:
    print(f"{_PROG}: {message}", file=sys.stderr)


def _create_key_file(path: Path) -> int | None:
    """Create ``path`` empty with mode 600, refusing an existing file; its descriptor."""
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        _say(f"REFUSING, {path} already exists; a key file is never overwritten")
        return None
    except OSError as exc:
        _say(f"REFUSING, {path} cannot be created: {exc.strerror}")
        return None
    os.fchmod(fd, 0o600)
    return fd


def _second_principal(args: argparse.Namespace, factory) -> int:  # noqa: ANN001
    """Mint the second principal's key into ``--out``, created before and filled after."""
    out = args.out.expanduser()
    fd = _create_key_file(out)
    if fd is None:
        return 73
    try:
        with session_scope(factory) as session:
            minted = mint_second_principal_key(
                session, name=args.name, reason=args.reason, source=_SOURCE
            )
    except (SecondPrincipalRefusedError, ValueError) as exc:
        os.close(fd)
        out.unlink()
        _say(f"REFUSING, {exc}")
        return 1
    except BaseException:
        os.close(fd)
        out.unlink()
        raise
    return _write_key(fd, out, minted)


def _write_key(fd: int, out: Path, minted: MintedKey) -> int:
    try:
        os.write(fd, (minted.raw_key + "\n").encode())
        os.fsync(fd)
    except OSError as exc:
        _say(
            f"the {minted.role} key {minted.prefix}... id={minted.key_id} was minted but could "
            f"not be written to {out} ({exc.strerror}); revoke it (revoked_at) and run again"
        )
        return 74
    finally:
        os.close(fd)
    _say(
        f"minted {minted.role} key {minted.prefix}... id={minted.key_id} name={minted.name!r} "
        f"as a second principal, written to {out} (mode 600)"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.second_principal and (not args.reason or args.out is None):
        parser.error("--second-principal needs --reason and --out")
    if not args.second_principal and (args.reason is not None or args.out is not None):
        parser.error("--reason and --out belong to --second-principal")

    db_url = os.environ.get("PROTEA_DB_URL", "").strip()
    if not db_url:
        _say("PROTEA_DB_URL is not set in the environment; refusing to guess a target")
        return 78
    try:
        # Earlier SQLAlchemy releases quote the whole URL, password included,
        # in this error, so the message is replaced rather than shown.
        target = make_url(db_url).render_as_string(hide_password=True)
    except (ArgumentError, ValueError):
        _say("PROTEA_DB_URL is not a database URL")
        return 78
    _say(f"target {target}")

    factory = build_session_factory(db_url)
    if args.second_principal:
        return _second_principal(args, factory)
    try:
        with session_scope(factory) as session:
            minted = mint_first_operator_key(session, name=args.name, source=_SOURCE)
    except (OperatorKeyExistsError, ValueError) as exc:
        _say(f"REFUSING, {exc}")
        return 1

    sys.stdout.write(minted.raw_key + "\n")
    sys.stdout.flush()
    _say(f"minted {minted.role} key {minted.prefix}... id={minted.key_id} name={minted.name!r}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
