"""A store the cluster built, verified, delivered and declared as a set (ADR-D75).

The ontology history, protein facts and observation stores are file stages named by their
manifest's sha256 (ADR-D60), like the knowledge presence store, and their loaders share
one flow, which refuses before anything is written unless:

- the folder is the store the payload names: its manifest hashes to the folder's name and
  to the payload's sha256, and every file the kind declares is there and hashes as the
  manifest records (:func:`protea.core.knowledge_presence.manifest.verify_folder`), every
  declared table the store copied included;
- the store is of the kind and of a format this revision reads, and complete;
- nothing is after the mark: the mark is at or before the platform's
  (:data:`protea.core.marks.MARK_RELEASE`), and the kind's own checks hold (:class:`StoreKind`);
- the store is the deploy's (invariant 28): the builder files the manifest records are
  exactly the running revision's closure of the kind's builder, both ways, byte for byte;
- the mark's photo is loaded (the row's foreign key), with the kind's checks against the
  database.

Then the delivery (decision B8 (b)): every file the artifact store does not already hold
with the same bytes is put under ``<prefix>/<mark>/<manifest sha256>/``, after a disk check
that refuses it when the copies would leave less than the declared floor free on a disk
(:func:`refuse_bytes_below_the_disk_floor`). Then one row. The same manifest again is a no-op.

A reader opens a declared store through :func:`opened_declared_store`: from its folder for a
``file://`` URI, or from a verified local copy fetched once for an ``s3://`` one, and checks
it against its row and the running code again.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.knowledge_presence.manifest import (
    MANIFEST,
    StoreUnverified,
    builder_files,
    builder_files_disagreements,
    verify_folder,
)
from protea.core.marks import MARK_RELEASE
from protea.core.method_write import artifact_store
from protea.core.operations._knowledge_presence_local_copy import (
    KnowledgePresenceRefused,
    delivery_landings,
    fetch_into,
    refuse_bytes_below_the_disk_floor,
    store_cache_root,
)
from protea.core.operations.load_knowledge_presence import (
    NAMED_DISAGREEMENTS,
    store_content_sha256,
)
from protea.core.source_guards import SourceGuardError
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    DeclaredStoreColumns,
)
from protea.infrastructure.storage import ArtifactStore, stored_sha256

#: The running revision: the folder whose builder files a store must match.
DEPLOYED_ROOT = Path(__file__).resolve().parents[3]


class DeclaredStoreRefused(SourceGuardError):
    """A store the loader will not declare, or a reader will not open, with the reason."""


class LoadDeclaredStorePayload(ProteaPayload, frozen=True):
    """Where the store's folder is and what its manifest hashes to; the rest is read there."""

    store_dir: str
    manifest_sha256: str

    @field_validator("manifest_sha256", mode="before")
    @classmethod
    def digest_must_be_hex64(cls, v: Any) -> str:
        text = str(v).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("manifest_sha256 must be 64 hexadecimal characters")
        return text


@dataclass(frozen=True)
class VerifiedStore:
    """A store folder whose files, kind, mark and builder were checked."""

    folder: Path
    manifest_sha256: str
    manifest: dict[str, Any]

    @property
    def mark(self) -> int:
        return int(self.manifest["mark"])


def _no_check(_: VerifiedStore, __: Path) -> None:
    return None


def _no_database_check(_: Session, __: VerifiedStore, ___: CutPhoto) -> None:
    return None


@dataclass(frozen=True)
class StoreKind:
    """What one kind of store is: where it lives, its files, its builder and its checks.

    ``check`` refuses what only the folder and the running revision's files (its root) can
    show; ``check_database`` what the declared rows and the loaded photos show, the mark's
    photo given (both raise :class:`DeclaredStoreRefused`).
    """

    prefix: str
    noun: str
    formats: tuple[int, ...]
    files: tuple[str, ...]
    entry_point: str
    job: str
    check: Callable[[VerifiedStore, Path], None] = field(default=_no_check)
    check_database: Callable[[Session, VerifiedStore, CutPhoto], None] = field(
        default=_no_database_check
    )


def _is_digest(value: Any) -> bool:
    text = str(value or "")
    return len(text) == 64 and all(c in "0123456789abcdef" for c in text)


def refuse_another_builder(kind: StoreKind, manifest: Mapping[str, Any], root: Path) -> None:
    """Invariant 28: the recorded builder files are the running revision's, both ways."""
    entry = kind.entry_point.replace(".", "/")
    running = builder_files(root, entry_point=kind.entry_point, job=kind.job)
    if not ((root / f"{entry}.py").is_file() or (root / entry / "__init__.py").is_file()):
        raise DeclaredStoreRefused(
            f"this revision has no builder of {kind.noun}s ({kind.entry_point}): a store built "
            "by other code is rebuilt at the deploy revision, never loaded"
        )
    disagreements = builder_files_disagreements(manifest, root)
    recorded = manifest.get("builder_files") or {}
    disagreements += [
        f"{name}: in the deployed builder, not recorded by the store"
        for name in sorted(set(running) - set(recorded))
    ]
    if disagreements:
        named = "; ".join(disagreements[:NAMED_DISAGREEMENTS])
        raise DeclaredStoreRefused(
            f"the {kind.noun} was built by other code than this revision's (invariant 28): "
            f"{len(disagreements)} builder files disagree ({named}). Rebuild it at this "
            "revision."
        )


def verify_store(
    kind: StoreKind, folder: Path, manifest_sha256: str, deployed_root: Path | None = None
) -> VerifiedStore:
    """The store in ``folder``, refused unless every check of the module docstring holds.

    Reads no database: what it checks is the folder, its records and the running code,
    whose files are those under ``deployed_root`` (by default :data:`DEPLOYED_ROOT`).
    """
    try:
        manifest = verify_folder(Path(folder), manifest_sha256, kind.files)
    except (StoreUnverified, OSError) as error:
        raise DeclaredStoreRefused(str(error)) from error
    if manifest.get("store") != kind.prefix:
        raise DeclaredStoreRefused(
            f"the manifest is of {manifest.get('store')!r}; this loader reads {kind.noun}s "
            f"({kind.prefix!r})"
        )
    if manifest.get("format") not in kind.formats or isinstance(manifest.get("format"), bool):
        raise DeclaredStoreRefused(
            f"the {kind.noun} is of format {manifest.get('format')!r}; this revision reads "
            f"{list(kind.formats)}"
        )
    if manifest.get("status") != "complete":
        raise DeclaredStoreRefused(
            f"the {kind.noun} is {manifest.get('status')!r}: {manifest.get('refusals')}"
        )
    mark = manifest.get("mark")
    if not isinstance(mark, int) or isinstance(mark, bool) or not 0 < mark <= MARK_RELEASE:
        raise DeclaredStoreRefused(
            f"the {kind.noun}'s mark {mark!r} is not a release at or before the platform's "
            f"mark {MARK_RELEASE}"
        )
    verified = VerifiedStore(Path(folder), manifest_sha256, manifest)
    root = deployed_root or DEPLOYED_ROOT
    kind.check(verified, root)
    refuse_another_builder(kind, manifest, root)
    return verified


def refuse_a_delivery(size: int, landings: list[tuple[Path, int]]) -> None:
    """The disk check before a delivery (B8 (b)), refused as a declared store's refusal."""
    try:
        refuse_bytes_below_the_disk_floor(size, landings)
    except KnowledgePresenceRefused as error:
        raise DeclaredStoreRefused(str(error)) from error


def mark_photo(session: Session, kind: StoreKind, verified: VerifiedStore) -> CutPhoto:
    """The loaded photo of the store's mark; refused when none is loaded."""
    photo = session.execute(
        select(CutPhoto).where(CutPhoto.cut_release == verified.mark)
    ).scalar_one_or_none()
    if photo is None:
        raise DeclaredStoreRefused(
            f"the {kind.noun}'s mark is {verified.mark}, and no photo of cut {verified.mark} is "
            "loaded: a store's mark is one of the loaded photos"
        )
    return photo


def store_keys(kind: StoreKind, mark: int, manifest_sha256: str) -> dict[str, str]:
    """Each file of a store, the manifest last, with its key in the artifact store."""
    prefix = f"{kind.prefix}/{int(mark)}/{manifest_sha256}"
    return {name: f"{prefix}/{name}" for name in (*kind.files, MANIFEST)}


def deliver(
    kind: StoreKind, store: ArtifactStore, verified: VerifiedStore
) -> tuple[str, str, list[str]]:
    """Put what the artifact store lacks, the disk floor checked first (B8 (b)).

    Returns the folder's URI, the manifest's URI and the keys an unfinished earlier put
    had left with other bytes, put again (no row declares the manifest yet, so other bytes
    under its keys can only be a truncated copy).
    """
    recorded = {**verified.manifest["files"], MANIFEST: verified.manifest_sha256}
    keys = store_keys(kind, verified.mark, verified.manifest_sha256)
    puts, replaced = [], []
    for name, key in keys.items():
        held = stored_sha256(store, key)
        if held == recorded[name]:
            continue
        puts.append((name, key))
        if held is not None:
            replaced.append(key)
    if puts:
        size = sum((verified.folder / name).stat().st_size for name, _ in puts)
        refuse_a_delivery(size, delivery_landings(store, store_cache_root()))
    for name, key in puts:
        store.put(key, verified.folder / name)
    folder_uri = str(store.url(f"{kind.prefix}/{verified.mark}/{verified.manifest_sha256}"))
    return folder_uri, str(store.url(keys[MANIFEST])), replaced


def common_columns(
    verified: VerifiedStore, photo: CutPhoto, uris: tuple[str, str], names: tuple[str, str]
) -> dict[str, Any]:
    """The columns every declared store's row has; ``names`` are ADR-D58's descriptors."""
    manifest = verified.manifest
    return {
        "id": uuid.uuid4(),
        "mark_release": verified.mark,
        "mark_cut_photo_id": photo.id,
        "store_uri": uris[0],
        "store_sha256": store_content_sha256(manifest["files"]),
        "manifest": manifest,
        "manifest_uri": uris[1],
        "manifest_sha256": verified.manifest_sha256,
        "format": int(manifest["format"]),
        "store_bytes": sum(
            (verified.folder / name).stat().st_size for name in (*manifest["files"], MANIFEST)
        ),
        "short_name": names[0],
        "description": names[1],
        "code_revision": code_revision(),
        "builder_revision": str(manifest["revision"]),
        "builder_files_sha256": dict(manifest["builder_files"]),
        "builder_job_id": str(manifest.get("job_id") or "") or None,
    }


@dataclass(frozen=True)
class Declaration:
    """How one operation declares a verified store: its kind, its row and its events."""

    operation: str
    kind: StoreKind
    model: type[DeclaredStoreColumns]
    row: Callable[[Session, VerifiedStore, CutPhoto, tuple[str, str]], DeclaredStoreColumns]


def load_declared_store(
    session: Session, payload: dict[str, Any], emit: EmitFn, declaration: Declaration
) -> OperationResult:
    """Verify, deliver and declare the store a payload names; a no-op when it is declared."""
    p = LoadDeclaredStorePayload.model_validate(contract_payload(payload))
    model, kind = declaration.model, declaration.kind
    existing = session.execute(
        select(model).where(model.manifest_sha256 == p.manifest_sha256)
    ).scalar_one_or_none()
    if existing is not None:
        emit(
            f"{declaration.operation}.already_loaded",
            None,
            {"short_name": existing.short_name},
            "info",
        )
        result = {"set_id": str(existing.id), "short_name": existing.short_name, "skipped": True}
        return OperationResult(result=result)
    # Every refusal comes before the first write: the folder, the code and the database.
    verified = verify_store(kind, Path(p.store_dir), p.manifest_sha256)
    photo = mark_photo(session, kind, verified)
    kind.check_database(session, verified, photo)
    store_uri, manifest_uri, replaced = deliver(kind, artifact_store(), verified)
    row = declaration.row(session, verified, photo, (store_uri, manifest_uri))
    row.job_id = job_id_from_payload(payload)
    same_content = list(
        session.execute(
            select(model.short_name)
            .where(model.store_sha256 == row.store_sha256)
            .order_by(model.short_name)
        ).scalars()
    )
    session.add(row)
    session.flush()
    result = {
        "set_id": str(row.id),
        "short_name": row.short_name,
        "mark_release": row.mark_release,
        "store_uri": store_uri,
        "manifest_uri": manifest_uri,
        "replaced": replaced,
        "same_content_as": same_content,
    }
    emit(f"{declaration.operation}.done", None, result, "info")
    return OperationResult(result=result)


def _local_folder(kind: StoreKind, row: DeclaredStoreColumns) -> Path:
    """The folder a declared store is opened from: its own, or a verified local copy.

    A copy is fetched from the platform's artifact store into the local store cache
    (``PROTEA_KNOWLEDGE_PRESENCE_STORE_CACHE``), after a disk check against the floor.
    """
    parsed = urlparse(row.store_uri)
    if parsed.scheme == "file":
        return Path(unquote(parsed.path))
    mark, sha256 = int(row.mark_release), str(row.manifest_sha256)
    base = row.store_uri.rstrip("/")
    if parsed.scheme != "s3" or not _is_digest(sha256):
        raise DeclaredStoreRefused(
            f"the {kind.noun}'s folder is at {row.store_uri!r}; a reader opens a file:// "
            "folder or fetches an s3:// one named by its manifest's sha256"
        )
    if not base.endswith(f"/{kind.prefix}/{mark}/{sha256}"):
        raise DeclaredStoreRefused(
            f"the {kind.noun}'s folder is at {row.store_uri}, not at {kind.prefix}/{mark}/{sha256}"
        )
    folder = store_cache_root() / kind.prefix / str(mark) / sha256
    if folder.is_dir():
        return folder
    refuse_a_delivery(int(row.store_bytes), [(folder.parent, 1)])
    return fetch_into(
        folder,
        base,
        store_keys(kind, mark, sha256),
        artifact_store(),
        lambda staged: verify_folder(staged, sha256, kind.files),
    )


def opened_declared_store[SetRow: DeclaredStoreColumns](
    session: Session,
    kind: StoreKind,
    model: type[SetRow],
    set_id: uuid.UUID | str,
    *,
    deployed_root: Path | None = None,
) -> tuple[SetRow, VerifiedStore]:
    """A declared store, opened and verified against its row and the running code."""
    row = session.get(model, uuid.UUID(str(set_id)))
    if row is None:
        raise DeclaredStoreRefused(f"no {kind.noun} is declared with the id {set_id}")
    folder = _local_folder(kind, row)
    verified = verify_store(kind, folder, row.manifest_sha256, deployed_root)
    if store_content_sha256(verified.manifest["files"]) != row.store_sha256:
        raise DeclaredStoreRefused(
            f"the content files of {row.short_name} do not make the digest its row records"
        )
    return row, verified


__all__ = [
    "DEPLOYED_ROOT",
    "Declaration",
    "DeclaredStoreRefused",
    "LoadDeclaredStorePayload",
    "StoreKind",
    "VerifiedStore",
    "common_columns",
    "deliver",
    "load_declared_store",
    "mark_photo",
    "opened_declared_store",
    "refuse_a_delivery",
    "refuse_another_builder",
    "store_keys",
    "verify_store",
]
