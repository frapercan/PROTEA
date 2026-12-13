"""The manifest of a build of GO term codes, ``term-codes.json``, and its verification.

The cluster stage writes one file per opening cut's snapshot and source
(:func:`file_name`), then the manifest that lists them: each file's sha256 and size and
what it states (its source, cut, snapshot, live terms, dimensions and zero vectors), with
the bound the build kept (``not_after``, the instance's cut date: no ontology or text dated
after it was read), the code revision and the status. ``load_term_codes`` reads the
manifest by the sha256 the payload names and refuses it unless it is complete and every
file it lists is whole and states what the manifest says. A pilot's record (status
``measurement``) is never loaded.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from protea.core.term_codes.codes import (
    TERM_CODE_SOURCES,
    TermCodes,
    TermCodesRefused,
    read_term_codes,
)

__all__ = [
    "ENTRY_KEYS",
    "MANIFEST_FILE",
    "MANIFEST_FORMAT",
    "VerifiedFile",
    "file_name",
    "manifest_document",
    "manifest_entry",
    "read_manifest",
    "verified_files",
]

MANIFEST_FILE = "term-codes.json"
MANIFEST_FORMAT = 1
#: What an entry of the manifest states about its file.
ENTRY_KEYS: tuple[str, ...] = (
    "file",
    "sha256",
    "bytes",
    "term_code_source",
    "cut_release",
    "obo_version",
    "archived_obo_sha256",
    "live_terms",
    "dimension",
    "input_dimension",
    "zero_vector_count",
    "code_revision",
)


def file_name(term_code_source: str, cut_release: int) -> str:
    """``<source>-<cut>.npz``, the source's underscores written as hyphens."""
    if term_code_source not in TERM_CODE_SOURCES:
        raise TermCodesRefused(f"unknown term_code_source {term_code_source!r}")
    return f"{term_code_source.replace('_', '-')}-{int(cut_release)}.npz"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _stated(codes: TermCodes) -> dict[str, Any]:
    """What a file's document states, as a manifest entry names it."""
    document = codes.document
    return {
        "term_code_source": codes.source,
        "cut_release": codes.cut_release,
        "obo_version": document["obo_version"],
        "archived_obo_sha256": document["archived_obo_sha256"],
        "live_terms": document["live_terms"],
        "dimension": codes.dimension,
        "input_dimension": codes.whitening.input_dimension,
        "zero_vector_count": document["zero_vector_count"],
        "code_revision": document["code_revision"],
    }


def manifest_entry(path: Path, codes: TermCodes) -> dict[str, Any]:
    """A file's entry: its digest and size, and what its document states."""
    data = path.read_bytes()
    return {"file": path.name, "sha256": _sha256(data), "bytes": len(data), **_stated(codes)}


def manifest_document(
    entries: Sequence[dict[str, Any]], context: dict[str, Any], status: str = "complete"
) -> dict[str, Any]:
    """The manifest of ``entries``, refused when two files share a source and a cut.

    ``context`` names the build: its ``code_revision``, ``not_after``, ``environment`` and
    inputs (the archived OBOs, the full ``go.obo`` files, the encoder).
    """
    seen = [(e["term_code_source"], e["cut_release"]) for e in entries]
    if len(set(seen)) != len(seen) or not entries:
        raise TermCodesRefused(f"a manifest lists one file per source and cut: {sorted(seen)}")
    files = sorted(entries, key=lambda e: (e["cut_release"], e["term_code_source"]))
    return {**context, "format_version": MANIFEST_FORMAT, "status": status, "files": files}


def read_manifest(directory: Path, expected_sha256: str) -> dict[str, Any]:
    """The manifest of a build's folder, refused unless it hashes as named and is complete."""
    path = directory / MANIFEST_FILE
    if not path.is_file():
        raise TermCodesRefused(f"{path} is missing")
    data = path.read_bytes()
    if _sha256(data) != expected_sha256:
        raise TermCodesRefused(f"{path} hashes to {_sha256(data)}, not to {expected_sha256}")
    document: dict[str, Any] = json.loads(data.decode("utf-8"))
    if document.get("format_version") != MANIFEST_FORMAT:
        raise TermCodesRefused(f"a term-codes manifest of format {document.get('format_version')}")
    if document.get("status") != "complete":
        raise TermCodesRefused(f"the manifest's status is {document.get('status')!r}, not complete")
    files = document.get("files")
    if not isinstance(files, list) or not files:
        raise TermCodesRefused("the manifest lists no file")
    for entry in files:
        missing = [key for key in ENTRY_KEYS if key not in entry]
        if missing:
            raise TermCodesRefused(f"an entry of the manifest lacks {missing}")
    manifest_document(files, {})
    return document


@dataclass(frozen=True)
class VerifiedFile:
    """A file the manifest lists, whole, with its codes."""

    entry: dict[str, Any]
    path: Path
    codes: TermCodes


def verified_files(directory: Path, document: dict[str, Any]) -> list[VerifiedFile]:
    """Each file the manifest lists: it hashes and weighs as listed, and states its entry."""
    verified = []
    for entry in document["files"]:
        path = directory / str(entry["file"])
        if path.name != entry["file"] or not path.is_file():
            raise TermCodesRefused(f"{entry['file']} is not a file of {directory}")
        data = path.read_bytes()
        if _sha256(data) != entry["sha256"] or len(data) != entry["bytes"]:
            raise TermCodesRefused(f"{path.name} does not hash or weigh as the manifest lists")
        codes = read_term_codes(data)
        stated = _stated(codes)
        differing = sorted(key for key in stated if stated[key] != entry[key])
        if differing:
            raise TermCodesRefused(f"{path.name} states another {differing} than the manifest")
        if path.name != file_name(codes.source, codes.cut_release):
            raise TermCodesRefused(
                f"{path.name} holds the codes of {codes.source} at {codes.cut_release}"
            )
        verified.append(VerifiedFile(entry, path, codes))
    return verified
