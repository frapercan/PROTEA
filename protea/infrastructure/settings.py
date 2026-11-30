"""Runtime settings loader for PROTEA (T-OPS.6).

Backs the historical ``Settings`` frozen dataclass with a
``pydantic-settings`` ``BaseSettings`` pipeline. The public surface
(``Settings`` + ``load_settings(project_root, *, env_prefix=...)``)
stays byte-identical so the dozens of call sites and the
``tests/test_settings.py`` suite keep working without edits.

Source priority (highest first)
-------------------------------
1. process environment (``PROTEA_*`` by default)
2. ``.env`` file at the project root (read by python-dotenv)
3. ``protea/config/system.yaml`` (flattened from nested YAML keys)
4. built-in defaults (declared on the model)

The YAML loader is a custom :class:`PydanticBaseSettingsSource` so we
can keep the historical nested YAML shape (``database.url``,
``storage.minio.endpoint``) while exposing flat field names to the
rest of the codebase.

Deprecation warnings
--------------------
Two backward-compat affordances emit :class:`DeprecationWarning`:

* legacy unprefixed env aliases (``DATABASE_URL``, ``AMQP_URL``) are
  honoured but flagged so deployment manifests migrate to the
  ``PROTEA_*`` prefix at their own pace
* callers passing ``env_prefix`` other than ``PROTEA_`` get a warning;
  pydantic-settings handles the prefix natively, but the override path
  is undocumented and only kept for one or two legacy scripts
"""

from __future__ import annotations

import json
import os
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from pydantic import Field, field_validator
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

_DEFAULT_ALLOWED_ORIGINS: tuple[str, ...] = (
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "https://protea.ngrok.app",
)

_DEFAULT_DB_URL = "postgresql+psycopg://usuario:clave@localhost:5432/BioData"
_DEFAULT_AMQP_URL = "amqp://guest:guest@localhost:5672/"
_DEFAULT_ARTIFACTS_DIR = "storage/evaluation_artifacts"
_DEFAULT_STORAGE_BACKEND = "local"
_DEFAULT_MINIO_BUCKET = "protea"
# The names a process that declares PROTEA_ENVIRONMENT=dev must find in its
# own URLs before it starts (protea.infrastructure.environment_check).
_DEFAULT_DEV_DATABASE_NAME = "protea_dev"
_DEFAULT_DEV_AMQP_VHOST = "protea-dev"

# Legacy env aliases (no PROTEA_ prefix) honoured for one deprecation
# cycle. Keys are the modern PROTEA_* names, values are the legacy ones
# that callers might still set. Populated in :func:`_apply_legacy_env_aliases`
# at load time.
_LEGACY_ENV_ALIASES: dict[str, str] = {
    "PROTEA_DB_URL": "DATABASE_URL",
    "PROTEA_AMQP_URL": "AMQP_URL",
}


@dataclass(frozen=True)
class Settings:
    """Immutable view of resolved runtime settings.

    Kept as a frozen dataclass (not a pydantic ``BaseModel``) so the
    historical attribute access patterns and ``MagicMock`` test doubles
    keep working unchanged. Constructed by :func:`load_settings` from a
    private :class:`_ProteaBaseSettings` after path-resolution + tuple
    coercion.
    """

    db_url: str
    amqp_url: str
    artifacts_dir: Path
    storage_backend: str = "local"
    storage_root: Path | None = None
    minio_endpoint: str | None = None
    minio_bucket: str = "protea"
    minio_access_key: str | None = None
    minio_secret_key: str | None = None
    minio_secure: bool = False
    allowed_origins: tuple[str, ...] = _DEFAULT_ALLOWED_ORIGINS
    # Optional absolute path to the Anc2Vec npz artefact. When set, the
    # ``protea.core.anc2vec_embeddings`` shim uses this path instead of
    # its repo-relative fallback. See the deployment runbook for the
    # full resolution chain (env > artifact store > repo fallback).
    anc2vec_path: str | None = None
    # FARM-AUTH.6: anonymous quick-annotate calls per IP hash per UTC day.
    # Override with env var PROTEA_ANON_QUOTA_PER_DAY. Default is set
    # effectively-unlimited on purpose: the public PROTEA instance is meant
    # to be freely usable (open research demo), so the anon gate is a soft
    # backstop against pathological abuse, not a real throttle.
    anon_quota_per_day: int = 1_000_000_000
    # FARM-AUTH.7: per-user daily quota limits keyed by operation name.
    # Override via PROTEA_USER_QUOTA_JSON='{"predict": 50}' (JSON string).
    user_quota_per_day: dict[str, int] = field(
        default_factory=lambda: {
            "predict": 100,
            "export_research_dataset": 5,
            "evaluate_prediction_set": 20,
        }
    )

    # SMTP settings for optional email-driven auth flows (FARM-AUTH.11).
    # All fields are optional; SMTP features are disabled when
    # ``smtp_enabled`` is False (the default). Set PROTEA_SMTP_ENABLED=true
    # and supply the remaining PROTEA_SMTP_* vars to activate magic-link
    # login and password-reset flows.
    smtp_enabled: bool = False
    smtp_host: str | None = None
    smtp_port: int = 587
    smtp_user: str | None = None
    smtp_password: str | None = None
    smtp_from_addr: str | None = None

    # Whether the API keeps its cached aggregates warm (PROTEA_API_PREWARM_ENABLED).
    # True, the default, starts one task per aggregate that computes it at start
    # and again before each time to live runs out, for as long as the process
    # runs. False starts no such task: each aggregate is computed when a request
    # reads it. See protea.api.app._build_lifespan.
    api_prewarm_enabled: bool = True

    # The environment this process declares (PROTEA_ENVIRONMENT). Only "dev"
    # changes startup: the API and every worker then refuse to start unless
    # the database and the AMQP vhost in their URLs carry the two dev names
    # below (PROTEA_DEV_DATABASE_NAME, PROTEA_DEV_AMQP_VHOST). Unset, or any
    # other value, starts exactly as before. See
    # protea.infrastructure.environment_check.
    environment: str | None = None
    dev_database_name: str = _DEFAULT_DEV_DATABASE_NAME
    dev_amqp_vhost: str = _DEFAULT_DEV_AMQP_VHOST


class _YamlConfigSource(PydanticBaseSettingsSource):
    """Pydantic-settings source that reads ``protea/config/system.yaml``.

    Flattens the nested YAML shape (kept for human readability) into
    the flat field names on :class:`_ProteaBaseSettings`. Missing files
    yield no values so the env / dotenv / defaults chain still drives
    the result.
    """

    def __init__(self, settings_cls: type[BaseSettings], project_root: Path) -> None:
        super().__init__(settings_cls)
        self._project_root = project_root
        self._data: dict[str, Any] | None = None

    def _load(self) -> dict[str, Any]:
        if self._data is not None:
            return self._data
        path = self._project_root / "protea" / "config" / "system.yaml"
        if not path.exists():
            self._data = {}
            return self._data
        with path.open("r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}

        flat: dict[str, Any] = {}
        db = raw.get("database") or {}
        if "url" in db:
            flat["db_url"] = db["url"]
        queue = raw.get("queue") or {}
        if "amqp_url" in queue:
            flat["amqp_url"] = queue["amqp_url"]
        storage = raw.get("storage") or {}
        if "artifacts_dir" in storage:
            flat["artifacts_dir"] = storage["artifacts_dir"]
        if "backend" in storage:
            flat["storage_backend"] = storage["backend"]
        if "root" in storage:
            flat["storage_root"] = storage["root"]
        minio = storage.get("minio") or {}
        if "endpoint" in minio:
            flat["minio_endpoint"] = minio["endpoint"]
        if "bucket" in minio:
            flat["minio_bucket"] = minio["bucket"]
        if "access_key" in minio:
            flat["minio_access_key"] = minio["access_key"]
        if "secret_key" in minio:
            flat["minio_secret_key"] = minio["secret_key"]
        if "secure" in minio:
            flat["minio_secure"] = minio["secure"]
        cors = raw.get("cors") or {}
        if "allowed_origins" in cors:
            flat["allowed_origins"] = cors["allowed_origins"]
        anc2vec = raw.get("anc2vec") or {}
        if "path" in anc2vec:
            flat["anc2vec_path"] = anc2vec["path"]

        self._data = flat
        return self._data

    def get_field_value(
        self, field: Any, field_name: str
    ) -> tuple[Any, str, bool]:
        data = self._load()
        if field_name in data:
            return data[field_name], field_name, False
        return None, field_name, False

    def __call__(self) -> dict[str, Any]:
        return dict(self._load())


def _normalise_storage_backend(value: Any) -> Any:
    if isinstance(value, str):
        return value.lower()
    return value


def _normalise_allowed_origins(value: Any) -> Any:
    """Accept list, tuple, or comma-separated string; emit a list of stripped
    non-empty strings or ``None``."""
    if value is None:
        return None
    if isinstance(value, str):
        return [p.strip() for p in value.split(",") if p.strip()]
    if isinstance(value, (list, tuple)):
        return [str(o).strip() for o in value if str(o).strip()]
    return value


def _make_settings_cls(env_prefix: str, env_file: Path | None) -> type[BaseSettings]:
    """Build a ``BaseSettings`` subclass parameterised by ``env_prefix``.

    The class is constructed at call time because :class:`SettingsConfigDict`
    bakes ``env_prefix`` and ``env_file`` into the class, not the instance.
    ``env_file`` is the absolute path to the project's ``.env`` so the loader
    is independent of the process CWD.
    """

    class _ProteaBaseSettings(BaseSettings):
        model_config = SettingsConfigDict(
            env_prefix=env_prefix,
            env_file=str(env_file) if env_file is not None else None,
            env_file_encoding="utf-8",
            extra="ignore",
            case_sensitive=False,
        )

        db_url: str = _DEFAULT_DB_URL
        amqp_url: str = _DEFAULT_AMQP_URL
        artifacts_dir: str = _DEFAULT_ARTIFACTS_DIR
        storage_backend: str = _DEFAULT_STORAGE_BACKEND
        storage_root: str | None = None
        minio_endpoint: str | None = None
        minio_bucket: str = _DEFAULT_MINIO_BUCKET
        minio_access_key: str | None = None
        minio_secret_key: str | None = None
        minio_secure: bool = False
        anc2vec_path: str | None = None
        anon_quota_per_day: int = 1_000_000_000
        # FARM-AUTH.7: JSON string override for per-user daily quota limits.
        user_quota_json: str | None = None
        smtp_enabled: bool = False
        smtp_host: str | None = None
        smtp_port: int = 587
        smtp_user: str | None = None
        smtp_password: str | None = None
        smtp_from_addr: str | None = None
        api_prewarm_enabled: bool = True
        allowed_origins: list[str] | None = Field(default=None)
        environment: str | None = None
        dev_database_name: str = _DEFAULT_DEV_DATABASE_NAME
        dev_amqp_vhost: str = _DEFAULT_DEV_AMQP_VHOST

        _v_backend = field_validator("storage_backend", mode="before")(
            classmethod(lambda cls, v: _normalise_storage_backend(v))
        )
        _v_origins = field_validator("allowed_origins", mode="before")(
            classmethod(lambda cls, v: _normalise_allowed_origins(v))
        )

    return _ProteaBaseSettings


def _resolve_path(raw: str | None, project_root: Path) -> Path | None:
    if raw is None or raw == "":
        return None
    p = Path(raw)
    if not p.is_absolute():
        p = project_root / p
    return p


def _apply_legacy_env_aliases(env_prefix: str) -> None:
    """Promote unprefixed legacy env vars into the ``PROTEA_*`` namespace.

    Emits a :class:`DeprecationWarning` per match so deploy manifests
    migrate to the canonical names. No-op when the modern name is
    already set so callers can override safely.
    """
    if env_prefix != "PROTEA_":
        # Custom prefixes opt out of the legacy alias path; they are
        # internal-only and the alias map is keyed on PROTEA_*.
        return
    for modern, legacy in _LEGACY_ENV_ALIASES.items():
        if modern in os.environ:
            continue
        if legacy in os.environ:
            warnings.warn(
                f"env var {legacy!r} is deprecated; set {modern!r} instead",
                DeprecationWarning,
                stacklevel=3,
            )
            os.environ[modern] = os.environ[legacy]


def _build_raw_settings(project_root: Path, env_prefix: str) -> Any:
    """Construct the ``BaseSettings`` instance with the source hierarchy
    bound to ``project_root``.

    Split out of :func:`load_settings` so the orchestrator stays under
    the method-LOC budget; the inner subclass is needed to close over
    ``yaml_source`` since ``settings_customise_sources`` is a classmethod.
    """
    env_file = project_root / ".env"
    settings_cls = _make_settings_cls(env_prefix, env_file if env_file.exists() else None)
    yaml_source = _YamlConfigSource(settings_cls, project_root)

    class _ProteaSettingsWithYaml(settings_cls):  # type: ignore[valid-type, misc]
        @classmethod
        def settings_customise_sources(
            cls,
            settings_cls_inner: type[BaseSettings],
            init_settings: PydanticBaseSettingsSource,
            env_settings: PydanticBaseSettingsSource,
            dotenv_settings: PydanticBaseSettingsSource,
            file_secret_settings: PydanticBaseSettingsSource,
        ) -> tuple[PydanticBaseSettingsSource, ...]:
            # Highest priority first: env > .env > yaml > defaults.
            return (
                env_settings,
                dotenv_settings,
                yaml_source,
                file_secret_settings,
                init_settings,
            )

    return _ProteaSettingsWithYaml()


def _materialise(raw: Any, project_root: Path) -> Settings:
    """Convert the raw ``BaseSettings`` into the frozen ``Settings`` dataclass.

    Handles the two post-validation steps that pydantic does not do for
    us: path resolution against ``project_root`` and the CORS allowlist
    default fallback (``None`` from the model means "no source supplied
    a value", which we translate into the built-in default tuple).
    """
    artifacts_dir = _resolve_path(raw.artifacts_dir, project_root)
    assert artifacts_dir is not None  # default is non-empty, so never None
    storage_root = _resolve_path(raw.storage_root, project_root)
    allowed = (
        _DEFAULT_ALLOWED_ORIGINS
        if raw.allowed_origins is None
        else tuple(raw.allowed_origins)
    )
    # FARM-AUTH.7: merge PROTEA_USER_QUOTA_JSON on top of defaults.
    _quota_defaults: dict[str, int] = {
        "predict": 100,
        "export_research_dataset": 5,
        "evaluate_prediction_set": 20,
    }
    if raw.user_quota_json:
        try:
            _quota_defaults.update(
                {k: int(v) for k, v in json.loads(raw.user_quota_json).items()}
            )
        except (ValueError, TypeError):
            pass  # malformed JSON: keep built-in defaults

    return Settings(
        db_url=raw.db_url,
        amqp_url=raw.amqp_url,
        artifacts_dir=artifacts_dir,
        storage_backend=raw.storage_backend,
        storage_root=storage_root,
        minio_endpoint=raw.minio_endpoint,
        minio_bucket=raw.minio_bucket,
        minio_access_key=raw.minio_access_key,
        minio_secret_key=raw.minio_secret_key,
        minio_secure=raw.minio_secure,
        allowed_origins=allowed,
        anc2vec_path=raw.anc2vec_path,
        anon_quota_per_day=raw.anon_quota_per_day,
        user_quota_per_day=_quota_defaults,
        smtp_enabled=raw.smtp_enabled,
        smtp_host=raw.smtp_host,
        smtp_port=raw.smtp_port,
        smtp_user=raw.smtp_user,
        smtp_password=raw.smtp_password,
        smtp_from_addr=raw.smtp_from_addr,
        api_prewarm_enabled=raw.api_prewarm_enabled,
        environment=raw.environment,
        dev_database_name=raw.dev_database_name,
        dev_amqp_vhost=raw.dev_amqp_vhost,
    )


def load_settings(project_root: Path, *, env_prefix: str = "PROTEA_") -> Settings:
    """Resolve runtime settings via env > ``.env`` > ``system.yaml`` > defaults.

    See the module docstring for the full env-var contract and the
    deprecation matrix. ``env_prefix`` defaults to ``"PROTEA_"``; passing
    anything else emits a :class:`DeprecationWarning`.
    """
    if env_prefix != "PROTEA_":
        warnings.warn(
            f"non-default env_prefix={env_prefix!r} is deprecated; "
            "the PROTEA_ prefix is now enforced by pydantic-settings",
            DeprecationWarning,
            stacklevel=2,
        )
    _apply_legacy_env_aliases(env_prefix)
    return _materialise(_build_raw_settings(project_root, env_prefix), project_root)
