from __future__ import annotations

import os
import subprocess
import uuid

import pytest

from tests.helpers.wait import wait_until

# ---------------------------------------------------------------------------
# Hypothesis profiles (F6.2)
# ---------------------------------------------------------------------------
# Property-based tests live under tests/property/. The profile picked here
# applies to every Hypothesis run in this pytest session.
#
#   default : interactive runs (small example count, randomized seed).
#   ci      : CI runs (derandomize=True, fixed seed, deadline disabled so
#             slow integration boxes do not flake on a Hypothesis timeout).
#
# The CI profile activates when either PROTEA_HYPOTHESIS_PROFILE=ci or the
# generic CI=true env var is set, so GitHub Actions and any local
# ``CI=1 pytest`` invocation get bit-stable property tests.
try:
    from hypothesis import HealthCheck, settings
except ImportError:  # pragma: no cover - hypothesis is a test-only dep
    settings = None  # type: ignore[assignment]

if settings is not None:
    settings.register_profile(
        "ci",
        max_examples=200,
        derandomize=True,
        deadline=None,
        print_blob=True,
        suppress_health_check=[HealthCheck.too_slow],
    )
    settings.register_profile(
        "dev",
        max_examples=50,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow],
    )
    _profile = os.getenv("PROTEA_HYPOTHESIS_PROFILE")
    if _profile is None and os.getenv("CI", "").lower() in {"1", "true", "yes"}:
        _profile = "ci"
    settings.load_profile(_profile or "dev")


def _run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def _docker_exists() -> bool:
    try:
        _run(["docker", "version"])
        return True
    except Exception:
        return False


def _wait_ready(container: str, user: str, db: str, timeout_s: int = 60) -> None:
    last_proc: subprocess.CompletedProcess[str] | None = None

    def _ready() -> bool:
        """Ready means the named database answers, not that a server does.

        The postgres entrypoint runs a temporary server on a unix socket
        while it initialises, and ``pg_isready`` says yes to that one. The
        requested database does not exist yet, so the caller's first
        statement fails with "database does not exist" and, further down,
        with a missing type from every table that needed an extension the
        caller never got to create. Asking the database itself removes the
        window.
        """
        nonlocal last_proc
        last_proc = subprocess.run(
            ["docker", "exec", container, "psql", "-U", user, "-d", db, "-c", "SELECT 1"],
            text=True,
            capture_output=True,
        )
        return last_proc.returncode == 0

    try:
        wait_until(
            _ready, timeout=float(timeout_s), interval=0.25, msg=f"psql -d {db} on {container}"
        )
    except AssertionError as err:
        logs = subprocess.run(["docker", "logs", container], text=True, capture_output=True)
        stdout = last_proc.stdout if last_proc else ""
        stderr = last_proc.stderr if last_proc else ""
        raise RuntimeError(
            f"Database {db!r} did not answer after {timeout_s}s.\n\npsql:\n{stdout}\n{stderr}"
            f"\n\nlogs:\n{logs.stdout}\n{logs.stderr}"
        ) from err


@pytest.fixture()
def noop_emit():
    """Shared no-op emit callback for operation tests."""
    return lambda *_args, **_kwargs: None


@pytest.fixture(autouse=True)
def _disable_authn_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """Disable the T5.6a API-key gate for the test session by default.

    Routes wired with ``require_api_key`` (``POST /jobs``, ``/datasets``,
    ``/reranker-models/import*``) would otherwise 401 every smoke-test.
    Tests that want to exercise the gate explicitly re-enable it with
    ``monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "true")``.

    Also sets the environment to "test" so that slowapi rate limits are
    effectively disabled (9999/hour) to avoid hitting quota walls during
    integration test setup and assertions.
    """
    monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "false")
    monkeypatch.setenv("PROTEA_ENVIRONMENT", "test")


@pytest.fixture(autouse=True)
def _no_disk_floor_for_knowledge_presence(monkeypatch: pytest.MonkeyPatch) -> None:
    """A knowledge presence store's put or fetch keeps the node's disk above a floor of
    100 GiB (decision B8 (b)); a test's stores are kilobytes in a temporary folder, so the
    floor would only measure the machine that runs the tests. The tests of the floor set it.
    """
    monkeypatch.setenv("PROTEA_KNOWLEDGE_PRESENCE_DISK_FLOOR_BYTES", "0")


@pytest.fixture(autouse=True)
def _reset_classifier_output_cache() -> None:
    """Clear the P2 process-level classifier-output memo between tests.

    The export classifier-output cache (``classifier_producer``) is
    process-level by design (one export run reuses a protein's output across
    snapshot pairs). Tests that mock the classifier and reuse the same
    accession must each start from an empty cache, so reset it per test.
    """
    from protea.core.classifier_producer import reset_classifier_output_cache

    reset_classifier_output_cache()


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--with-postgres",
        action="store_true",
        default=False,
        help="Start a temporary Postgres (pgvector) container for integration tests.",
    )


# Database names that are known dev/prod stores. The *_pg integration tests
# run ``Base.metadata.drop_all(); create_all()`` against whatever URL this
# fixture yields, so an externally-supplied DB pointed at any of these would
# silently wipe a real schema (the live DB has been wiped four times this way).
_PROTECTED_DB_NAMES = frozenset({"protea", "biodata"})

# The dev Postgres listens here. Refuse to run destructive integration tests
# against it unless the operator explicitly opts in.
_DEV_HOST_PORT = ("localhost", "5432")
_DEV_HOST_ALIASES = frozenset({"localhost", "127.0.0.1", "::1", ""})


@pytest.fixture(autouse=True)
def _no_live_broker(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """No test opens a connection to a real AMQP broker unless it is marked ``broker``.

    On the host that runs PROTEA, localhost:5672 IS the live broker, and a fresh checkout,
    with no ``system.yaml`` and no ``.env``, resolves its settings to it. On 2026-11-03 a unit
    test of ``compute_embeddings`` read the queue of the corpus pass that was running there
    (a passive declare, so only a read, but the next one could publish). The database has
    ``_guard_external_db``; the broker had nothing.

    Every ``pika.BlockingConnection`` raises ``AMQPConnectionError`` as an unreachable broker
    does, so code that handles a missing broker behaves as it would, and nothing leaves the
    process. A test that patches ``BlockingConnection`` itself still gets its mock.
    """
    if request.node.get_closest_marker("broker"):
        return
    import pika
    import pika.exceptions

    def _refuse(*_args: object, **_kwargs: object) -> None:
        raise pika.exceptions.AMQPConnectionError(
            "tests do not reach a real AMQP broker; mark the test @pytest.mark.broker if it must"
        )

    monkeypatch.setattr(pika, "BlockingConnection", _refuse)


def _guard_external_db(user: str, host: str, port: str, db: str) -> None:
    """Abort the session if an external DB looks like a real dev/prod store.

    The ``*_pg.py`` integration suite drops and recreates the schema, so a
    misconfigured ``PROTEA_PG_*`` env (e.g. inherited from a sourced ``.env``
    that points at the live Postgres) would destroy a real database. We
    default-deny: refuse when the DB name is a known prod/dev name, or when
    the target is the dev Postgres host:port, unless the operator sets the
    explicit opt-in sentinel ``PROTEA_ALLOW_DESTRUCTIVE_TESTS=1``.
    """
    if os.getenv("PROTEA_ALLOW_DESTRUCTIVE_TESTS") == "1":
        return

    reasons: list[str] = []
    if db.strip().lower() in _PROTECTED_DB_NAMES:
        reasons.append(f"database name {db!r} is a known dev/prod store")
    if host.strip().lower() in _DEV_HOST_ALIASES and port.strip() == _DEV_HOST_PORT[1]:
        reasons.append(
            f"target {host}:{port} is the dev Postgres ({_DEV_HOST_PORT[0]}:{_DEV_HOST_PORT[1]})"
        )

    if reasons:
        pytest.fail(
            "Refusing to run destructive integration tests against what looks "
            "like a real database: "
            + "; ".join(reasons)
            + f" (user={user!r}, db={db!r}, host={host!r}, port={port!r}). "
            "These tests run Base.metadata.drop_all()/create_all() and would "
            "wipe the schema. Point PROTEA_PG_* at a disposable Postgres, or "
            "set PROTEA_ALLOW_DESTRUCTIVE_TESTS=1 to override this guard.",
            pytrace=False,
        )


def _resolve_db_urls() -> list[str]:
    """Every database URL this process might actually connect to.

    The 2026-07-30 wipe went through the one path this function used to skip.
    It previously resolved ``load_settings().db_url`` ONLY when a tracked
    ``system.yaml`` existed, on the reasoning that "CI and agent worktrees
    without a system.yaml are not falsely flagged". But ``_DEFAULT_DB_URL`` is
    a real DSN, and on a developer box it is the live store: with no
    ``system.yaml`` and no ``PROTEA_DB_URL`` the guard resolved ZERO targets,
    passed, and the suite dropped the production schema. The exemption written
    to avoid false positives created the false negative that mattered.

    Resolve unconditionally. A disposable target is cheap to whitelist through
    ``PROTEA_ALLOW_DESTRUCTIVE_TESTS=1``; an unguarded live one is not.
    """
    from pathlib import Path

    urls: list[str] = []
    env_url = os.getenv("PROTEA_DB_URL")
    if env_url:
        urls.append(env_url)
    root = Path(__file__).resolve().parents[1]
    try:
        from protea.infrastructure.settings import load_settings

        urls.append(load_settings(root).db_url)
    except Exception:
        pass
    return urls


def _resolve_db_targets() -> list[tuple[str, str, str, str]]:
    """Best-effort (user, host, port, db) for every DB this process might hit."""
    from sqlalchemy.engine import make_url

    out: list[tuple[str, str, str, str]] = []
    for url in _resolve_db_urls():
        try:
            u = make_url(url)
            out.append((u.username or "", u.host or "", str(u.port or ""), u.database or ""))
        except Exception:
            continue
    return out


def _reachable(url: str) -> bool:
    """Can we open a connection to this target at all?

    Gate 2 judges by name, and a name is only worth judging when the thing it
    names exists. ``_populated_target`` already states the principle: a database
    we cannot reach is one we cannot destroy. Without this check the name gate
    fires on a DSN that resolves to nothing, which is what it did in CI, where
    the default test database name is also on the protected list and no server
    is listening.
    """
    try:
        from sqlalchemy import create_engine, text
    except Exception:
        return False
    try:
        engine = create_engine(url, connect_args={"connect_timeout": 3})
        with engine.connect() as conn:
            conn.execute(text("select 1"))
        return True
    except Exception:
        return False
    finally:
        try:
            engine.dispose()
        except Exception:
            pass


def _populated_target(url: str) -> str | None:
    """Ask the database whether it already holds a schema. Do not infer it.

    Every previous version of this guard decided "is this production?" from the
    DSN: the database NAME, the HOST, the PORT. Each of those is an identifier,
    and an identifier can be wrong, absent, or coincidentally innocent. Five
    wipes went through gaps in exactly that reasoning.

    This asks the only authority that cannot be mistaken about it: the server.
    A disposable test database is EMPTY before the suite runs, because the suite
    is what creates the schema. So a target that already has user tables is, by
    construction, not disposable, whatever it happens to be called.

    Returns a human-readable reason when the target is populated, else ``None``.
    Connection failures return ``None``: a database we cannot reach is one we
    cannot destroy.
    """
    try:
        from sqlalchemy import create_engine, text
    except Exception:
        return None
    engine = None
    try:
        engine = create_engine(url, connect_args={"connect_timeout": 3})
        with engine.connect() as conn:
            n_tables = conn.execute(
                text(
                    "select count(*) from information_schema.tables "
                    "where table_schema not in ('pg_catalog', 'information_schema')"
                )
            ).scalar_one()
            if not n_tables:
                return None
            stamped = conn.execute(
                text("select to_regclass('public.alembic_version') is not null")
            ).scalar_one()
        return (
            f"it already holds {n_tables} user table(s)"
            + (" and an alembic_version stamp" if stamped else "")
            + " — a disposable test database is empty before the suite runs, so "
            "this one is not disposable"
        )
    except Exception:
        return None
    finally:
        if engine is not None:
            try:
                engine.dispose()
            except Exception:
                pass


def pytest_sessionstart(session: pytest.Session) -> None:
    """Abort the whole session if it is configured against the live dev/prod DB.

    PROTEA's suite drops and recreates the schema; pointed at the live Postgres it
    wipes it (it has happened repeatedly). Default-deny: refuse when any resolved
    target is a protected DB name on the dev host:port, unless the operator opts in
    with ``PROTEA_ALLOW_DESTRUCTIVE_TESTS=1``.
    """
    if os.getenv("PROTEA_ALLOW_DESTRUCTIVE_TESTS") == "1":
        return

    # Gate 1, by content. Authoritative: it asks the server what is in there.
    for url in _resolve_db_urls():
        reason = _populated_target(url)
        if reason:
            from sqlalchemy.engine import make_url

            try:
                shown = make_url(url).render_as_string(hide_password=True)
            except Exception:
                shown = "<unparseable url>"
            raise pytest.UsageError(
                f"Refusing to start: {shown} is not safe to run against because "
                f"{reason}. PROTEA's suite calls Base.metadata.drop_all() and has "
                "wiped the live store five times. Point PROTEA_DB_URL at an empty "
                "Postgres (or use --with-postgres), or set "
                "PROTEA_ALLOW_DESTRUCTIVE_TESTS=1 to override."
            )

    # Gate 2, by name/host. Kept as a backstop for a live store that happens to
    # be empty right now, which gate 1 cannot see.
    #
    # Only for targets we can actually reach. A protected name pointing at
    # nothing is not a risk, and treating it as one blocks CI, where the
    # default test database is called BioData and is on the protected list
    # while no server is listening. Gate 1 already refuses anything reachable
    # that holds tables, so this narrow case is all that is left: reachable,
    # empty, and named like production.
    reachable = {url for url in _resolve_db_urls() if _reachable(url)}
    if not reachable:
        return
    for user, host, port, db in _resolve_db_targets():
        live = (
            db.strip().lower() in _PROTECTED_DB_NAMES
            and host.strip().lower() in _DEV_HOST_ALIASES
            and port.strip() in ("", "5432")
        )
        if live:
            raise pytest.UsageError(
                "Refusing to start: the configured database "
                f"({user}@{host}:{port}/{db}) is the live dev/prod store. PROTEA's "
                "tests can DROP/recreate the schema and have wiped it this way. Point "
                "protea/config/system.yaml or PROTEA_DB_URL at a disposable Postgres "
                "(or use --with-postgres), or set PROTEA_ALLOW_DESTRUCTIVE_TESTS=1."
            )


# The Postgres the stack runs, by the reference docker-compose.yml pins: tag AND
# digest, because a tag can be repointed under a restart. The integration workflow
# runs the same reference as its service container, and
# tests/test_ci_services_match_the_stack.py fails when the three disagree.
_DEFAULT_PG_IMAGE = (
    "pgvector/pgvector:pg18@sha256:1d50c689b0a6511b9ea0a15615281c81a59fd04a08eb35057ec8646fb3a2118a"
)


@pytest.fixture(scope="session")
def postgres_url(pytestconfig: pytest.Config) -> str:
    if not pytestconfig.getoption("--with-postgres"):
        pytest.skip(
            "Pass --with-postgres to run integration tests with a temporary Postgres container."
        )

    user = os.getenv("PROTEA_PG_USER", "usuario")
    password = os.getenv("PROTEA_PG_PASSWORD", "clave")
    db = os.getenv("PROTEA_PG_DB", "BioData")
    host_port = os.getenv("PROTEA_PG_PORT")

    # If all connection params are provided via env vars, assume an external DB
    # is already running (e.g. a GitHub Actions service container) and skip Docker.
    external_db = all(
        [
            os.getenv("PROTEA_PG_USER"),
            os.getenv("PROTEA_PG_PASSWORD"),
            os.getenv("PROTEA_PG_DB"),
            host_port,
        ]
    )

    if external_db:
        _guard_external_db(user=user, host="localhost", port=str(host_port), db=db)
        url = f"postgresql+psycopg://{user}:{password}@localhost:{host_port}/{db}"
        yield url
        return

    if not _docker_exists():
        pytest.skip("Docker is not available; cannot start Postgres container.")

    # Must track the engine the stack actually runs, not the one it used to.
    # This said pg16 while docker-compose.yml moved to pg18 on 2026-09-14, and
    # the gap is not cosmetic: the 18+ images changed where they keep data
    # (a major-version subdirectory under /var/lib/postgresql, so that
    # `pg_upgrade --link` never crosses a mount boundary), which crash-looped
    # the real stack on first start. A suite pinned to pg16 would have stayed
    # green through exactly that failure, because it never runs the engine that
    # broke. Testing an older engine than production does not lower risk; it
    # moves the risk to where nothing is watching.
    image = os.getenv("PROTEA_PG_IMAGE", _DEFAULT_PG_IMAGE)
    if host_port is None:
        host_port = str(55000 + (uuid.uuid4().int % 1000))

    container = f"protea-pgtest-{uuid.uuid4().hex[:8]}"

    _run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            container,
            "-e",
            f"POSTGRES_USER={user}",
            "-e",
            f"POSTGRES_PASSWORD={password}",
            "-e",
            f"POSTGRES_DB={db}",
            "-p",
            f"{host_port}:5432",
            image,
        ]
    )

    try:
        _wait_ready(container, user, db, timeout_s=int(os.getenv("PROTEA_PG_TIMEOUT", "60")))

        # Not silent. Without the extension every table carrying a vector or
        # halfvec column fails to create, and the suite then reports
        # ``type "halfvec" does not exist`` from somewhere forty lines away
        # while the actual cause scrolled past unread.
        created = subprocess.run(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                user,
                "-d",
                db,
                "-c",
                "CREATE EXTENSION IF NOT EXISTS vector;",
            ],
            text=True,
            capture_output=True,
        )
        if created.returncode != 0:
            pytest.fail(
                "could not create the pgvector extension in the test container, "
                "so every vector column would fail to create and the failure "
                f"would surface as a missing type: {created.stderr.strip()}"
            )

        url = f"postgresql+psycopg://{user}:{password}@localhost:{host_port}/{db}"
        yield url

    finally:
        subprocess.run(["docker", "rm", "-f", container], text=True, capture_output=True)
