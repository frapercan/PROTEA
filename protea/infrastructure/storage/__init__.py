"""Artifact storage abstraction.

An :class:`ArtifactStore` is the single write/read surface for large blobs
produced by PROTEA (exported datasets, reranker models, etc.) — separate
from the filesystem-based ``artifacts_dir`` used by the evaluation pipeline.

Two backends are provided:

* :class:`~protea.infrastructure.storage.local.LocalFsArtifactStore` — a
  plain directory on disk. Default, always available.
* :class:`~protea.infrastructure.storage.minio_store.MinioArtifactStore` —
  S3-compatible object storage (self-hosted). Requires the ``minio``
  extra (``pip install 'protea[storage]'``).

Choose a backend through :func:`get_artifact_store` which reads
``PROTEA_STORAGE_BACKEND`` / ``settings.storage_backend``.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import Protocol, runtime_checkable


@runtime_checkable
class ArtifactStore(Protocol):
    """Minimal blob store interface.

    Keys are forward-slash separated strings (``foo/bar/baz.txt``). URIs
    returned by :meth:`put` / :meth:`url` are backend-specific
    (``file:///…`` for local, ``s3://bucket/key`` for MinIO) and should be
    persisted as-is in the database so consumers can resolve them without
    knowing the backend.
    """

    def put(self, key: str, src: Path | bytes) -> str:
        """Store ``src`` under ``key`` and return its URI."""
        ...

    def get(self, key: str) -> bytes:
        """Fetch raw bytes stored at ``key``.

        Takes a key OR a URI this store returned from :meth:`put` / :meth:`url`,
        so the docstring's promise above -- that a persisted URI resolves
        without knowing the backend -- is true of the call and not only of the
        sentence. A URI from a DIFFERENT backend or bucket is refused rather
        than read as a key. The same holds for :meth:`exists` and
        :meth:`delete`.
        """
        ...

    def iter_chunks(self, key: str, chunk_size: int = 8 << 20) -> Iterator[bytes]:
        """The bytes at ``key`` (or at a URI this store returned), in chunks.

        For objects too large to hold whole: a cut's homology hits are about
        2.5 GB, and the worker that reads them is capped at 8.
        """
        ...

    def url(self, key: str) -> str:
        """Return the URI for ``key`` without performing I/O."""
        ...

    def exists(self, key: str) -> bool:
        """Whether ``key`` is present in the store."""
        ...

    def delete(self, key: str) -> bool:
        """Remove ``key`` from the store. Returns ``True`` if an object was
        deleted, ``False`` if the key did not exist. Idempotent."""
        ...


def stored_sha256(store: ArtifactStore, key: str) -> str | None:
    """The sha256 of what the store holds under ``key``, or None when it holds nothing."""
    if not store.exists(key):
        return None
    digest = hashlib.sha256()
    for chunk in store.iter_chunks(key):
        digest.update(chunk)
    return digest.hexdigest()


from .factory import get_artifact_store  # noqa: E402
from .local import LocalFsArtifactStore  # noqa: E402

__all__ = ["ArtifactStore", "LocalFsArtifactStore", "get_artifact_store", "stored_sha256"]
