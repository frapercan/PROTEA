"""The local copy of a knowledge presence store held on a remote artifact store.

The readers of a declared store open a folder
(:func:`protea.core.operations.load_knowledge_presence.opened_store`). A store that
``load_knowledge_presence`` put on a remote artifact store (``s3://`` on MinIO) is fetched once
into a cache folder named by its mark and manifest sha256, verified before it takes that name,
and verified again on every open. This module holds the fetch and the cache; the loader checks
the row and names the files.
"""

from __future__ import annotations

import os
import shutil
import time
import uuid
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

#: Where a reader keeps the local copy of a store held remotely: one folder per store,
#: ``<root>/<mark>/<manifest sha256>``, verified each time it is opened.
STORE_CACHE_ENV = "PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR"
STORE_CACHE_DEFAULT = Path(__file__).resolve().parents[3] / "data" / "knowledge_presence_cache"
#: A fetch's staging folder (``.fetching-*``) left by a process killed before its cleanup is
#: removed by the next fetch into the same mark once it is this old.
STALE_FETCH_SECONDS = 24 * 3600


def store_cache_root() -> Path:
    """The folder that keeps local copies of remote stores.

    Read from ``PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR``.
    """
    return Path(os.environ.get(STORE_CACHE_ENV) or STORE_CACHE_DEFAULT)


def remove_stale_fetches(parent: Path, now: float | None = None) -> list[Path]:
    """Remove the staging folders of fetches killed before their cleanup; return them.

    Only ``.fetching-*`` folders older than :data:`STALE_FETCH_SECONDS` are removed: a live
    fetch of a store takes seconds, so a younger one may still be writing.
    """
    cutoff = (time.time() if now is None else now) - STALE_FETCH_SECONDS
    removed = []
    for path in sorted(parent.glob(".fetching-*")):
        try:
            stale = path.stat().st_mtime < cutoff
        except OSError:
            continue
        if stale:
            shutil.rmtree(path, ignore_errors=True)
            removed.append(path)
    return removed


def fetch_into(
    folder: Path,
    base_uri: str,
    names: Iterable[str],
    source: Any,
    verify: Callable[[Path], object],
) -> Path:
    """Fetch the files ``names`` under ``base_uri`` into ``folder``; return it.

    Each file is streamed from ``source.iter_chunks(f"{base_uri}/{name}")`` into a staging
    folder of the same name, synced, and the staged folder is passed to ``verify``, which
    raises when it is not the store it claims to be. Only then is it renamed to ``folder``, so
    only a verified copy ever takes that name and a fetch cut short or refused leaves nothing
    there. A reader that loses the race to another one opens the folder the other landed.
    """
    if folder.is_dir():
        return folder
    parent = folder.parent
    parent.mkdir(parents=True, exist_ok=True)
    remove_stale_fetches(parent)
    staging = parent / f".fetching-{folder.name}-{uuid.uuid4().hex[:12]}"
    staged = staging / folder.name
    staged.mkdir(parents=True)
    try:
        for name in names:
            with (staged / name).open("wb") as out:
                for chunk in source.iter_chunks(f"{base_uri}/{name}"):
                    out.write(chunk)
                out.flush()
                os.fsync(out.fileno())
        verify(staged)
        try:
            staged.rename(folder)
        except OSError:
            if not folder.is_dir():  # another reader's fetch did not land it either
                raise
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return folder


__all__ = [
    "STALE_FETCH_SECONDS",
    "STORE_CACHE_DEFAULT",
    "STORE_CACHE_ENV",
    "fetch_into",
    "remove_stale_fetches",
    "store_cache_root",
]
