"""The store's manifest, its folder and what a reader checks before it trusts one.

**Keyed by its inputs (invariant 4).** The build id is the sha256 of the sources' sha256s,
the parameters and the code revision. The store's folder is
``knowledge-presence/<mark>/<manifest sha256>/``, like every file stage of ADR-D60: a
rebuild from the same inputs writes byte-identical content files, and a folder whose files
do not hash as its manifest records is refused (:func:`verify_folder`).

**The store is the deploy's (invariant 28).** The manifest records the sha256 of every
builder file: the files of the store builder's import closure inside ``protea/`` and the
cluster job that ran it, read from the code directory the job ran from. A loader compares
them with the deployed revision's files (:func:`builder_files_disagreements`) and refuses
a store built by other code.

Standard library only.
"""

from __future__ import annotations

import ast
import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final

#: The entry point whose import closure is the builder, and the job that runs it.
BUILDER_ENTRY_POINT: Final[str] = "protea.core.knowledge_presence.build"
BUILDER_JOB: Final[str] = "deploy/cluster/knowledge_presence.sh"
#: The manifest's file name and the store's format: 1 the keys alone, 2 the keys and their
#: side tables (ontology and annotation history, section 4.4). The key is the same in both.
MANIFEST: Final[str] = "manifest.json"
FORMAT: Final[int] = 1
FORMATS: Final[tuple[int, ...]] = (1, 2)
#: The content files of a store of format 1, each recorded with its sha256.
CONTENT_FILES: Final[tuple[str, ...]] = (
    "keys.parquet",
    "members.parquet",
    "snapshots.parquet",
    "support.parquet",
    "reference_fanout.parquet",
)
#: The files a store of format 2 adds (:mod:`.side_tables`): keyed by the annotation key,
#: by accession, by the object of a row of another database, by the applied mapping, the
#: census per snapshot, and the place of each snapshot on each declared history axis
#: (:mod:`.history_links`), which is written empty when the list declares no axis, so that
#: an unlinked store says so in a file rather than by the absence of one.
SIDE_FILES: Final[tuple[str, ...]] = (
    "relations.parquet",
    "relation_defaults.parquet",
    "with_from.parquet",
    "references.parquet",
    "interacting_taxa.parquet",
    "extensions.parquet",
    "extension_sets.parquet",
    "isoforms.parquet",
    "entries.parquet",
    "gaf_presence.parquet",
    "other_objects.parquet",
    "applied_mappings.parquet",
    "applied_mapping_counts.parquet",
    "census.parquet",
    "snapshot_axes.parquet",
)
#: The content files of each format.
FORMAT_FILES: Final[dict[int, tuple[str, ...]]] = {
    1: CONTENT_FILES,
    2: (*CONTENT_FILES, *SIDE_FILES),
}


class StoreUnverified(ValueError):
    """A store folder whose manifest or files are not what it records."""


def content_files_of(form: Any) -> tuple[str, ...]:
    """The content files of a store of format ``form``; any other format is refused."""
    if isinstance(form, bool) or form not in FORMAT_FILES:
        raise StoreUnverified(f"the store is of format {form!r}; this revision reads {FORMATS}")
    return FORMAT_FILES[form]


def file_sha256(path: Path) -> str:
    """The sha256 of a file, read in blocks."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def canonical_json(record: Mapping[str, Any]) -> bytes:
    """The bytes a record is written and hashed as: sorted keys, two-space indent, a newline."""
    return (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")


def build_id(sources: list[dict[str, Any]], parameters: Mapping[str, Any], revision: str) -> str:
    """The sha256 of the sources' sha256s, the parameters and the code revision."""
    blob = json.dumps(
        {"sources": sources, "parameters": dict(parameters), "revision": revision}, sort_keys=True
    ).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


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


def builder_files(
    code_dir: Path, *, entry_point: str = BUILDER_ENTRY_POINT, job: str = BUILDER_JOB
) -> dict[str, str]:
    """The sha256 of every file of the builder's import closure under ``code_dir``, and of its job.

    The builder is this store's unless ``entry_point`` and ``job`` name another one (the
    protein facts store records its own the same way).
    """
    todo, seen, files = [entry_point], set(), {}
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
    if (code_dir / job).is_file():
        files[job] = file_sha256(code_dir / job)
    return dict(sorted(files.items()))


def builder_files_disagreements(manifest: Mapping[str, Any], deployed_root: Path) -> list[str]:
    """Each recorded builder file the deployed revision lacks or holds with another sha256."""
    found = []
    for name, recorded in sorted(manifest.get("builder_files", {}).items()):
        path = deployed_root / name
        if not path.is_file():
            found.append(f"{name}: missing from the deployed revision")
        elif file_sha256(path) != recorded:
            found.append(f"{name}: the deployed file differs from the builder's")
    if not manifest.get("builder_files"):
        found.append("the store records no builder file")
    return found


def write_manifest(folder: Path, manifest: Mapping[str, Any]) -> str:
    """Write ``manifest.json`` into ``folder`` and return its sha256, the store's name."""
    blob = canonical_json(manifest)
    (folder / MANIFEST).write_bytes(blob)
    return hashlib.sha256(blob).hexdigest()


def content_sha256s(folder: Path, content_files: tuple[str, ...] = CONTENT_FILES) -> dict[str, str]:
    return {name: file_sha256(folder / name) for name in content_files}


def verify_folder(
    folder: Path,
    expected_sha256: str | None = None,
    content_files: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """The manifest of a store folder, refused unless the folder is what it says it is.

    The manifest must hash to the folder's name (and to ``expected_sha256`` when given),
    and every content file must hash as the manifest records. ``content_files`` are this
    store's, those of the format its manifest records, unless another store of the same
    layout names its own.
    """
    path = folder / MANIFEST
    if not path.is_file():
        raise StoreUnverified(f"{folder} holds no {MANIFEST}")
    digest = file_sha256(path)
    if digest != folder.name:
        raise StoreUnverified(f"{path} hashes to {digest}, the folder is named {folder.name}")
    if expected_sha256 is not None and digest != expected_sha256:
        raise StoreUnverified(f"{folder} is store {digest}, not {expected_sha256}")
    manifest: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if content_files is None:
        content_files = content_files_of(manifest.get("format"))
    recorded = manifest.get("files", {})
    if sorted(recorded) != sorted(content_files):
        raise StoreUnverified(
            f"{path} records files {sorted(recorded)}, not {sorted(content_files)}"
        )
    for name, sha in recorded.items():
        if file_sha256(folder / name) != sha:
            raise StoreUnverified(f"{folder / name} does not hash as its manifest records")
    return manifest


__all__ = [
    "BUILDER_ENTRY_POINT",
    "BUILDER_JOB",
    "CONTENT_FILES",
    "FORMAT",
    "FORMATS",
    "FORMAT_FILES",
    "MANIFEST",
    "SIDE_FILES",
    "StoreUnverified",
    "build_id",
    "builder_files",
    "builder_files_disagreements",
    "canonical_json",
    "content_files_of",
    "content_sha256s",
    "file_sha256",
    "verify_folder",
    "write_manifest",
]
