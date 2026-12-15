"""The ontology history store's manifest, its folder and what a reader checks first.

The store lives in a file stage ``ontology-history/<mark>/<manifest sha256>/``, like the
knowledge presence store, never loaded into the database (addendum 2.1). The manifest
records the sources with their sha256, the counts per release and kind, the events per
step and kind, the dating record of every file, the text bursts and the named bulk events,
the code revision and the job; every content file and every declared table copied into the
folder is recorded with its sha256, and a folder whose files do not hash as recorded is
refused (:func:`verify_folder`).

**The store is the deploy's (invariant 28).** The manifest records the sha256 of every
builder file: the files of :data:`BUILDER_ENTRY_POINT`'s import closure inside
``protea/`` and the cluster job that ran it.

Standard library only.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any, Final

from protea.core.knowledge_presence.manifest import (
    StoreUnverified,
    canonical_json,
    file_sha256,
    write_manifest,
)
from protea.core.ontology_history.declared import TABLES
from protea.core.ontology_history.tables import SCHEMAS

BUILDER_ENTRY_POINT: Final[str] = "protea.core.ontology_history.build"
BUILDER_JOB: Final[str] = "deploy/cluster/ontology_history.sh"
#: Where the builder code ships the declared tables, relative to the code directory.
DECLARED_FOLDER: Final[str] = "deploy/cluster/declared_tables/ontology_history"
MANIFEST: Final[str] = "manifest.json"
STORE: Final[str] = "ontology-history"
FORMAT: Final[int] = 1
#: Every file of a store folder recorded with its sha256: the content and declared tables.
STORE_FILES: Final[tuple[str, ...]] = tuple(sorted((*SCHEMAS, *TABLES)))


def _module_path(code_dir: Path, module: str) -> Path | None:
    for candidate in (
        code_dir / (module.replace(".", "/") + ".py"),
        code_dir / module.replace(".", "/") / "__init__.py",
    ):
        if candidate.is_file():
            return candidate
    return None


def _imports(path: Path) -> list[str]:
    """Every ``protea`` module a file imports, read from its source."""
    found: list[str] = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            if node.module == "protea" or node.module.startswith("protea."):
                found.append(node.module)
                found.extend(f"{node.module}.{alias.name}" for alias in node.names)
        elif isinstance(node, ast.Import):
            found.extend(a.name for a in node.names if a.name.split(".")[0] == "protea")
    return found


def builder_files(code_dir: Path) -> dict[str, str]:
    """The sha256 of every file of the builder's import closure under ``code_dir``, and its job."""
    todo, seen, files = [BUILDER_ENTRY_POINT], set(), {}
    while todo:
        module = todo.pop()
        if module in seen:
            continue
        seen.add(module)
        parts = module.split(".")
        todo.extend(".".join(parts[:index]) for index in range(1, len(parts)))
        path = _module_path(code_dir, module)
        if path is None:
            continue
        files[str(path.relative_to(code_dir))] = file_sha256(path)
        todo.extend(_imports(path))
    job = code_dir / BUILDER_JOB
    if job.is_file():
        files[BUILDER_JOB] = file_sha256(job)
    return dict(sorted(files.items()))


def store_sha256s(folder: Path) -> dict[str, str]:
    """The sha256 of every file a store folder records."""
    return {name: file_sha256(folder / name) for name in STORE_FILES}


def verify_folder(folder: Path, expected_sha256: str | None = None) -> dict[str, Any]:
    """The manifest of a store folder, refused unless the folder is what it says it is."""
    path = folder / MANIFEST
    if not path.is_file():
        raise StoreUnverified(f"{folder} holds no {MANIFEST}")
    digest = file_sha256(path)
    if digest != folder.name:
        raise StoreUnverified(f"{path} hashes to {digest}, the folder is named {folder.name}")
    if expected_sha256 is not None and digest != expected_sha256:
        raise StoreUnverified(f"{folder} is store {digest}, not {expected_sha256}")
    manifest: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    recorded = manifest.get("files", {})
    if sorted(recorded) != sorted(STORE_FILES):
        raise StoreUnverified(f"{path} records files {sorted(recorded)}, not {list(STORE_FILES)}")
    for name, sha in recorded.items():
        if file_sha256(folder / name) != sha:
            raise StoreUnverified(f"{folder / name} does not hash as its manifest records")
    return manifest


__all__ = [
    "BUILDER_ENTRY_POINT",
    "BUILDER_JOB",
    "DECLARED_FOLDER",
    "FORMAT",
    "MANIFEST",
    "STORE",
    "STORE_FILES",
    "StoreUnverified",
    "builder_files",
    "canonical_json",
    "store_sha256s",
    "verify_folder",
    "write_manifest",
]
