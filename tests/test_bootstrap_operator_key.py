"""The first operator API key on a database that has none, and its second principal.

``POST /auth/api-keys`` is admin-gated and mints keys without a role, so an
empty database could only get its first operator credential from a
hand-written INSERT. These tests pin the bootstrap that replaces it: it builds
the key with the router's own helpers, the role gate reads it as an operator,
it refuses once an operator-capable key exists, and the command line prints
the key once on stdout and takes nothing secret on argv.

The session is a mock: the logic under test is which rows are added and which
are refused, not what Postgres does with them.
"""

from __future__ import annotations

import os
import stat
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from protea.api.auth import hash_key, prefix_of  # noqa: E402
from protea.api.auth.bootstrap import (  # noqa: E402
    SECOND_PRINCIPAL_MODE,
    OperatorKeyExistsError,
    SecondPrincipalRefusedError,
    mint_first_operator_key,
    mint_second_principal_key,
)
from protea.api.roles import ROLE_OPERATOR, role_of  # noqa: E402
from protea.infrastructure.orm.models.api_key import ApiKey  # noqa: E402
from protea.infrastructure.orm.models.auth_audit import AuthAudit  # noqa: E402
from scripts import bootstrap_operator_key as cli  # noqa: E402

_DB_PASSWORD = "s3cr3t-db-password"
_DB_URL = f"postgresql+psycopg://protea_dev:{_DB_PASSWORD}@127.0.0.1:26432/protea_dev"


def _session(existing_roles=(), dialect: str = "sqlite") -> MagicMock:
    """A session whose unrevoked keys carry ``existing_roles``."""
    session = MagicMock()
    session.scalars.return_value.all.return_value = list(existing_roles)
    session.get_bind.return_value.dialect.name = dialect
    return session


def _added(session: MagicMock, cls: type) -> list:
    return [c.args[0] for c in session.add.call_args_list if isinstance(c.args[0], cls)]


class TestMintFirstOperatorKey:
    def test_the_key_is_stored_hashed_and_the_gate_reads_it_as_operator(self):
        session = _session()
        minted = mint_first_operator_key(session, name="  dev-operator ", source="test")

        (row,) = _added(session, ApiKey)
        assert row.key_hash == hash_key(minted.raw_key)
        assert row.prefix == prefix_of(minted.raw_key) == minted.prefix
        assert row.name == minted.name == "dev-operator"
        assert row.role == minted.role == ROLE_OPERATOR
        assert row.id == minted.key_id
        # The same function the role gate calls on a request.
        assert role_of(row) == ROLE_OPERATOR
        assert minted.raw_key not in (row.key_hash, row.prefix, row.name)

    def test_the_mint_is_audited_without_the_key(self):
        session = _session()
        minted = mint_first_operator_key(session, name="dev-operator", source="test-source")

        (audit,) = _added(session, AuthAudit)
        assert audit.event_type == "api_key_mint"
        assert audit.details == {
            "key_id": str(minted.key_id),
            "prefix": minted.prefix,
            "name": "dev-operator",
            "role": ROLE_OPERATOR,
            "source": "test-source",
        }
        assert minted.raw_key not in repr(audit.details)

    @pytest.mark.parametrize("existing", ["operator", "admin", " Operator ", "ADMIN"])
    def test_an_operator_capable_key_means_this_is_not_the_first(self, existing):
        session = _session(existing_roles=["viewer", existing])
        with pytest.raises(OperatorKeyExistsError):
            mint_first_operator_key(session, name="dev-operator", source="test")
        session.add.assert_not_called()

    def test_viewer_and_role_less_keys_do_not_count(self):
        # A NULL role and an unknown string both read as viewer at the gate.
        session = _session(existing_roles=[None, "viewer", "superuser"])
        mint_first_operator_key(session, name="dev-operator", source="test")
        assert len(_added(session, ApiKey)) == 1

    def test_only_unrevoked_keys_are_counted(self):
        session = _session()
        mint_first_operator_key(session, name="dev-operator", source="test")
        statement = str(session.scalars.call_args.args[0])
        assert "api_key.revoked_at IS NULL" in statement

    @pytest.mark.parametrize("name", ["", "   ", "x" * 256])
    def test_an_unusable_name_is_refused_before_anything_is_written(self, name):
        session = _session()
        with pytest.raises(ValueError):
            mint_first_operator_key(session, name=name, source="test")
        session.add.assert_not_called()
        session.execute.assert_not_called()

    def test_postgres_locks_the_table_so_two_bootstraps_cannot_both_mint(self):
        session = _session(dialect="postgresql")
        mint_first_operator_key(session, name="dev-operator", source="test")
        lock = str(session.execute.call_args_list[0].args[0])
        assert lock == "LOCK TABLE api_key IN SHARE ROW EXCLUSIVE MODE"

    def test_other_dialects_take_no_lock(self):
        session = _session(dialect="sqlite")
        mint_first_operator_key(session, name="dev-operator", source="test")
        session.execute.assert_not_called()


class TestCommandLine:
    @pytest.fixture()
    def session(self, monkeypatch: pytest.MonkeyPatch) -> MagicMock:
        """A mocked session behind the CLI's session factory, and the dev URL."""
        session = _session()
        monkeypatch.setattr(cli, "build_session_factory", lambda _url: lambda: session)
        monkeypatch.setenv("PROTEA_DB_URL", _DB_URL)
        return session

    def test_no_option_can_carry_a_secret(self):
        options = {o for action in cli.build_parser()._actions for o in action.option_strings}
        assert options == {"-h", "--help", "--name", "--second-principal", "--reason", "--out"}

    def test_the_key_is_printed_once_on_stdout_and_nowhere_else(self, session, capsys):
        assert cli.main(["--name", "dev-operator"]) == 0
        out, err = capsys.readouterr()

        raw = out.removesuffix("\n")
        assert out == raw + "\n" and "\n" not in raw
        (row,) = _added(session, ApiKey)
        assert hash_key(raw) == row.key_hash
        session.commit.assert_called_once()
        assert raw not in err
        assert _DB_PASSWORD not in err
        assert "127.0.0.1:26432/protea_dev" in err
        assert row.prefix in err

    def test_nothing_is_printed_when_the_commit_fails(self, session, capsys):
        session.commit.side_effect = RuntimeError("commit failed")
        with pytest.raises(RuntimeError):
            cli.main(["--name", "dev-operator"])
        out, _err = capsys.readouterr()
        assert out == ""

    def test_an_existing_operator_key_is_a_refusal_with_nothing_printed(self, session, capsys):
        session.scalars.return_value.all.return_value = ["operator"]
        assert cli.main(["--name", "dev-operator"]) == 1
        out, err = capsys.readouterr()
        assert out == ""
        assert "REFUSING" in err
        session.commit.assert_not_called()
        session.rollback.assert_called_once()

    def test_without_a_url_in_the_environment_it_refuses_to_guess(self, monkeypatch, capsys):
        monkeypatch.delenv("PROTEA_DB_URL", raising=False)
        factory = MagicMock()
        monkeypatch.setattr(cli, "build_session_factory", factory)
        assert cli.main(["--name", "dev-operator"]) == 78
        out, _err = capsys.readouterr()
        assert out == ""
        factory.assert_not_called()

    def test_an_unparseable_url_is_refused_without_echoing_it(self, monkeypatch, capsys):
        monkeypatch.setenv("PROTEA_DB_URL", f"postgresql+psycopg://u:{_DB_PASSWORD}@h:port/db")
        factory = MagicMock()
        monkeypatch.setattr(cli, "build_session_factory", factory)
        assert cli.main(["--name", "dev-operator"]) == 78
        out, err = capsys.readouterr()
        assert out == ""
        assert _DB_PASSWORD not in err
        factory.assert_not_called()


# The second principal ------------------------------------------------------------------------

_REASON = "launches the ladder's explorations"


def _keys_session(keys=(), dialect: str = "sqlite") -> MagicMock:
    """A session whose unrevoked keys are ``keys``, (name, role) pairs."""
    session = MagicMock()
    session.execute.return_value.all.return_value = [
        SimpleNamespace(name=name, role=role) for name, role in keys
    ]
    session.get_bind.return_value.dialect.name = dialect
    return session


class TestMintSecondPrincipalKey:
    def test_one_more_operator_key_under_another_name(self):
        session = _keys_session([("dev-operator", "operator"), ("reader", "viewer")])
        minted = mint_second_principal_key(
            session, name=" dev-launcher ", reason=_REASON, source="test"
        )
        (row,) = _added(session, ApiKey)
        assert row.name == minted.name == "dev-launcher"
        assert row.role == ROLE_OPERATOR
        assert role_of(row) == ROLE_OPERATOR
        assert row.key_hash == hash_key(minted.raw_key)
        assert row.prefix == prefix_of(minted.raw_key)

    def test_the_audit_row_carries_the_reason_and_the_mode_without_the_key(self):
        session = _keys_session([("dev-operator", "operator")])
        minted = mint_second_principal_key(
            session, name="dev-launcher", reason=f"  {_REASON} ", source="test-source"
        )
        (audit,) = _added(session, AuthAudit)
        assert audit.event_type == "api_key_mint"
        assert audit.details == {
            "key_id": str(minted.key_id),
            "prefix": minted.prefix,
            "name": "dev-launcher",
            "role": ROLE_OPERATOR,
            "source": "test-source",
            "mode": SECOND_PRINCIPAL_MODE,
            "reason": _REASON,
        }
        assert minted.raw_key not in repr(audit.details)

    def test_a_failed_audit_row_fails_the_mint(self, monkeypatch):
        from protea.api.auth import bootstrap

        def boom(*_args, **_kwargs):
            raise RuntimeError("audit write failed")

        monkeypatch.setattr(bootstrap, "record_audit_event", boom)
        session = _keys_session([("dev-operator", "operator")])
        with pytest.raises(RuntimeError, match="audit write failed"):
            mint_second_principal_key(session, name="dev-launcher", reason=_REASON, source="t")

    @pytest.mark.parametrize("keys", [[], [("reader", "viewer"), ("old", None)]])
    def test_without_a_first_operator_key_it_refuses(self, keys):
        session = _keys_session(keys)
        with pytest.raises(SecondPrincipalRefusedError, match="no first"):
            mint_second_principal_key(session, name="dev-launcher", reason=_REASON, source="t")
        session.add.assert_not_called()

    @pytest.mark.parametrize("second", [("dev-launcher", "operator"), ("someone", " ADMIN ")])
    def test_with_a_second_principal_already_there_it_refuses(self, second):
        session = _keys_session([("dev-operator", "operator"), second])
        with pytest.raises(SecondPrincipalRefusedError, match="already has a second principal"):
            mint_second_principal_key(session, name="dev-launcher-2", reason=_REASON, source="t")
        session.add.assert_not_called()

    @pytest.mark.parametrize("taken", ["dev-operator", "reader"])
    def test_a_name_an_unrevoked_key_carries_is_refused(self, taken):
        session = _keys_session([("dev-operator", "operator"), ("reader", "viewer")])
        with pytest.raises(SecondPrincipalRefusedError, match="already named"):
            mint_second_principal_key(session, name=taken, reason=_REASON, source="t")
        session.add.assert_not_called()

    def test_only_unrevoked_keys_are_counted(self):
        session = _keys_session([("dev-operator", "operator")])
        mint_second_principal_key(session, name="dev-launcher", reason=_REASON, source="t")
        statement = str(session.execute.call_args.args[0])
        assert "api_key.revoked_at IS NULL" in statement

    @pytest.mark.parametrize("reason", ["", "   ", "x" * 501])
    def test_an_unusable_reason_is_refused_before_anything_is_read(self, reason):
        session = _keys_session([("dev-operator", "operator")])
        with pytest.raises(ValueError):
            mint_second_principal_key(session, name="dev-launcher", reason=reason, source="t")
        session.execute.assert_not_called()
        session.add.assert_not_called()

    def test_postgres_locks_the_table_first(self):
        session = _keys_session([("dev-operator", "operator")], dialect="postgresql")
        mint_second_principal_key(session, name="dev-launcher", reason=_REASON, source="t")
        lock = str(session.execute.call_args_list[0].args[0])
        assert lock == "LOCK TABLE api_key IN SHARE ROW EXCLUSIVE MODE"


class TestSecondPrincipalCommandLine:
    @pytest.fixture()
    def session(self, monkeypatch: pytest.MonkeyPatch) -> MagicMock:
        session = _keys_session([("dev-operator", "operator")])
        monkeypatch.setattr(cli, "build_session_factory", lambda _url: lambda: session)
        monkeypatch.setenv("PROTEA_DB_URL", _DB_URL)
        return session

    @staticmethod
    def _argv(out: Path) -> list[str]:
        return [
            "--second-principal",
            "--name",
            "dev-launcher",
            "--reason",
            _REASON,
            "--out",
            str(out),
        ]

    def test_the_key_is_written_once_with_mode_600_and_never_printed(
        self, session, tmp_path, capsys
    ):
        out = tmp_path / "launcher-key"
        old = os.umask(0)
        try:
            assert cli.main(self._argv(out)) == 0
        finally:
            os.umask(old)
        printed, err = capsys.readouterr()
        assert printed == ""
        assert stat.S_IMODE(out.stat().st_mode) == 0o600
        raw = out.read_text().removesuffix("\n")
        (row,) = _added(session, ApiKey)
        assert hash_key(raw) == row.key_hash
        assert raw not in err
        assert _DB_PASSWORD not in err
        assert row.prefix in err
        session.commit.assert_called_once()

    def test_an_existing_file_is_never_overwritten_and_nothing_is_minted(
        self, session, tmp_path, capsys
    ):
        out = tmp_path / "launcher-key"
        out.write_text("kept\n")
        assert cli.main(self._argv(out)) == 73
        assert out.read_text() == "kept\n"
        session.add.assert_not_called()
        assert "REFUSING" in capsys.readouterr().err

    def test_a_refusal_leaves_no_file(self, session, tmp_path, capsys):
        session.execute.return_value.all.return_value = [
            SimpleNamespace(name="dev-operator", role="operator"),
            SimpleNamespace(name="dev-launcher", role="operator"),
        ]
        out = tmp_path / "launcher-key"
        assert cli.main(self._argv(out)) == 1
        assert not out.exists()
        printed, err = capsys.readouterr()
        assert printed == ""
        assert "REFUSING" in err
        session.commit.assert_not_called()

    def test_a_failed_commit_leaves_no_file(self, session, tmp_path):
        session.commit.side_effect = RuntimeError("commit failed")
        out = tmp_path / "launcher-key"
        with pytest.raises(RuntimeError):
            cli.main(self._argv(out))
        assert not out.exists()

    @pytest.mark.parametrize(
        "argv",
        [
            ["--second-principal", "--name", "dev-launcher", "--out", "x"],
            ["--second-principal", "--name", "dev-launcher", "--reason", "r"],
            ["--name", "dev-operator", "--reason", "r"],
            ["--name", "dev-operator", "--out", "x"],
        ],
    )
    def test_the_two_modes_take_their_own_options(self, argv, monkeypatch):
        monkeypatch.setenv("PROTEA_DB_URL", _DB_URL)
        factory = MagicMock()
        monkeypatch.setattr(cli, "build_session_factory", factory)
        with pytest.raises(SystemExit) as exit_info:
            cli.main(argv)
        assert exit_info.value.code == 2
        factory.assert_not_called()
