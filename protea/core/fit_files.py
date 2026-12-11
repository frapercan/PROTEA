"""What a cluster stage's files share: read only as they are named, written once, record last.

A file stage on the cluster (``deploy/cluster/``) reads a copy of files the platform wrote,
named by a manifest, and writes a folder of files with a record, which the platform reads
back only as that record names them. The trees over the sources
(:mod:`protea.core.reranker_sources.files`) and the calibration fits
(:mod:`protea.core.calibration_files`) share these pieces:

- :class:`FilesRefused`: a folder that is not the export or the fit it is taken for;
- :func:`sha256_of`: a file's sha256, read in blocks;
- :func:`plain`: a value as its JSON reads back, so a record compares with what code computes;
- :func:`read_named`: a manifest or a record, read only when it hashes to the sha256 it is
  named by and says it is complete;
- :func:`entry_of` and :func:`verified_paths`: a file's sha256 and bytes as a record names
  them, and the files a record names, each checked against them in blocks, so a file of
  gigabytes is never held whole;
- :func:`write_record_last`: a folder's record, written once, after every file it names.

Standard library only, so every stage's environment has it.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

#: Bytes read at a time when a file is hashed.
_BLOCK = 1 << 22


class FilesRefused(ValueError):
    """A folder that is not the export or the fit it is taken for: nothing is read from it."""


def sha256_of(path: Path) -> str:
    """The sha256 of a file, read in blocks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(_BLOCK), b""):
            digest.update(block)
    return digest.hexdigest()


def plain(value: Any) -> Any:
    """``value`` as its JSON reads back, so a record compares with what the code computes."""
    return json.loads(json.dumps(value))


def read_named(path: Path, sha256: str, what: str) -> dict[str, Any]:
    """The JSON document at ``path``, refused unless it hashes to ``sha256`` and is complete.

    ``what`` names the document in a refusal (``the export's manifest``, ``the fit's
    record``).
    """
    if not path.is_file():
        raise FilesRefused(f"{path.parent} holds no {what} ({path.name})")
    body = path.read_bytes()
    found = hashlib.sha256(body).hexdigest()
    if found != sha256:
        raise FilesRefused(f"{what} hashes to {found[:12]}, not {sha256[:12]}")
    try:
        document = json.loads(body)
    except ValueError as error:
        raise FilesRefused(f"{what} in {path.parent} does not parse: {error}") from error
    status = document.get("status") if isinstance(document, dict) else None
    if status != "complete":
        raise FilesRefused(f"{what} in {path.parent} is not complete: {status!r}")
    return document


def entry_of(path: Path) -> dict[str, Any]:
    """A file as a record names it: its sha256 and its bytes."""
    return {"sha256": sha256_of(path), "bytes": path.stat().st_size}


def verified_paths(folder: Path, files: Mapping[str, Mapping[str, Any]]) -> dict[str, Path]:
    """The files ``files`` names in ``folder`` (a relative path to its sha256 and bytes), each
    refused unless it is there with those bytes and that sha256."""
    found: dict[str, Path] = {}
    for name, entry in files.items():
        path = folder / name
        if not path.is_file():
            raise FilesRefused(f"{folder} lacks {name}")
        if path.stat().st_size != entry["bytes"] or sha256_of(path) != entry["sha256"]:
            raise FilesRefused(f"{name} in {folder} is not the file its record names")
        found[name] = path
    return found


def write_record_last(path: Path, record: Mapping[str, Any]) -> None:
    """A folder's record as sorted, indented JSON, written after the files it names.

    Refused when the folder already holds one: a folder is written once. The record is
    written beside its place and moved there, so a reader never finds half of one.
    """
    if path.exists():
        raise FilesRefused(
            f"{path.parent} already holds a record ({path.name}): a folder is written once"
        )
    partial = path.with_name(f"{path.name}.partial")
    partial.write_text(json.dumps(record, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    partial.replace(path)


__all__ = [
    "FilesRefused",
    "entry_of",
    "plain",
    "read_named",
    "sha256_of",
    "verified_paths",
    "write_record_last",
]
