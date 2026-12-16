"""The local copy of a knowledge presence store held on a remote artifact store.

The readers of a declared store open a folder
(:func:`protea.core.operations.load_knowledge_presence.opened_store`). A store that
``load_knowledge_presence`` put on a remote artifact store (``s3://`` on MinIO) is fetched once
into a cache folder named by its mark and manifest sha256, verified before it takes that name,
and verified again on every open. This module holds the fetch and the cache; the loader checks
the row and names the files.

Every delivery of a store to a node keeps the node's disk above a declared floor (decision
B8 (b): a disk check before each delivery). Before a put or a fetch writes a byte, the store's
bytes as its manifest records them, times the copies that land on each disk, are refused when
they would leave less than the floor free (:func:`refuse_below_the_disk_floor`): a put counts
the artifact store's copy and the cache copy of the first read, on one disk when they share
it; a fetch counts its own copy.
"""

from __future__ import annotations

import os
import shutil
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from protea.core.source_guards import SourceGuardError

#: Where a reader keeps the local copy of a store held remotely: one folder per store,
#: ``<root>/<mark>/<manifest sha256>``, verified each time it is opened.
STORE_CACHE_ENV = "PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR"
STORE_CACHE_DEFAULT = Path(__file__).resolve().parents[3] / "data" / "knowledge_presence_cache"
#: A fetch's staging folder (``.fetching-*``) left by a process killed before its cleanup is
#: removed by the next fetch into the same mark once it is this old.
STALE_FETCH_SECONDS = 24 * 3600
#: The free bytes a delivery leaves on each disk it writes to: 100 GiB, the ladder's own floor,
#: unless ``PROTEA_KNOWLEDGE_PRESENCE_DISK_FLOOR_BYTES`` declares another for the node.
DISK_FLOOR_ENV = "PROTEA_KNOWLEDGE_PRESENCE_DISK_FLOOR_BYTES"
DISK_FLOOR_DEFAULT = 100 * 2**30


class KnowledgePresenceRefused(SourceGuardError):
    """A knowledge presence store the loader will not write, with the reason."""


def disk_floor() -> int:
    """The declared floor in bytes (:data:`DISK_FLOOR_ENV`, else :data:`DISK_FLOOR_DEFAULT`)."""
    return int(os.environ.get(DISK_FLOOR_ENV) or DISK_FLOOR_DEFAULT)


def store_bytes(manifest: Mapping[str, Any]) -> int:
    """The bytes of a store's content files, as its manifest's ``file_sizes`` records them."""
    return sum(int(entry["bytes"]) for entry in manifest.get("file_sizes", {}).values())


def _nearest_existing(path: Path) -> Path:
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


def delivery_landings(store: Any, cache_root: Path) -> list[tuple[Path, int]]:
    """Where a put lands the store, with the copies: the artifact store (a local one on its
    own disk; a remote one, MinIO on the node, counted on the cache's disk) and the cache copy
    the first read fetches."""
    root = getattr(store, "root", None)
    if isinstance(root, Path):
        return [(root, 1), (cache_root, 1)]
    return [(cache_root, 2)]


def refuse_below_the_disk_floor(
    manifest: Mapping[str, Any], landings: Sequence[tuple[Path, int]]
) -> None:
    """Refuse a delivery whose copies (``landings``: where each lands, and how many) would
    leave a disk with less than the floor free; copies on one disk add up."""
    refuse_bytes_below_the_disk_floor(store_bytes(manifest), landings)


def refuse_bytes_below_the_disk_floor(size: int, landings: Sequence[tuple[Path, int]]) -> None:
    """:func:`refuse_below_the_disk_floor` for a store of ``size`` bytes, as read on disk."""
    disks: dict[int, tuple[Path, int]] = {}
    for path, copies in landings:
        place = _nearest_existing(path)
        held = disks.get(place.stat().st_dev, (place, 0))
        disks[place.stat().st_dev] = (held[0], held[1] + copies)
    floor = disk_floor()
    for place, copies in disks.values():
        left = shutil.disk_usage(place).free - copies * size
        if left < floor:
            raise KnowledgePresenceRefused(
                f"{copies} copies of the store ({copies * size:,} B) would leave {left:,} B "
                f"free on the disk of {place}, under the floor of {floor:,} B (decision B8 (b))"
            )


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
    "DISK_FLOOR_DEFAULT",
    "DISK_FLOOR_ENV",
    "STALE_FETCH_SECONDS",
    "STORE_CACHE_DEFAULT",
    "STORE_CACHE_ENV",
    "KnowledgePresenceRefused",
    "delivery_landings",
    "disk_floor",
    "fetch_into",
    "refuse_below_the_disk_floor",
    "refuse_bytes_below_the_disk_floor",
    "remove_stale_fetches",
    "store_bytes",
    "store_cache_root",
]
