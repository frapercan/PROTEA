"""A method's bundle: its inputs manifest, its files, its root sha256 and its compartment.

THE INPUTS MANIFEST. ``build`` reads one folder: ``manifest.json`` and, beside it, one
file per input at the path the manifest gives it. The manifest names the method's code,
the instance the bundle belongs to (a release and its ontology snapshot) and each input
by its path in the bundle, its sha256, its size and its references: the platform rows
it was computed from (``cut_photo:<uuid>``, ``annotation_set:<uuid>``,
``evaluation_set:<uuid>``, ``model_weights:<uuid>``), which the platform's leakage guard
dates before anything is fetched, or locators that date nothing. A file in the folder
that the manifest does not list is refused, and so is an input the method does not
declare (:mod:`protea.core.method_runtime.methods`).

THE BUNDLE. ``build`` copies each input to its path, checks the copy's sha256 and size,
and writes three files of its own: ``inputs.json``, the inputs manifest as read, in the
one spelling ``write_record`` gives a record; ``SHA256SUMS``, one line per file in the
form ``sha256sum`` prints (the sha256, two spaces, the path), sorted; and
``MANIFEST.json``, the record of the build: the contract version, the method's code and
family, every file with its sha256 and size, the bundle's root sha256, the inputs
manifest's sha256, the revision seal and the environment the build ran in.

THE ROOT. ``bundle_sha256`` is the sha256 of the sorted lines, that is, of
``SHA256SUMS`` itself, so ``sha256sum SHA256SUMS`` computes it and ``sha256sum -c
SHA256SUMS`` checks every file with standard tools. The lines cover the inputs and
``inputs.json``, so the root names the bytes together with what they were built from,
and the same inputs give the same root whatever order they were listed in.
``MANIFEST.json`` stays outside the root: the revision and the host it records would
otherwise make the same bytes two bundles.

THE COMPARTMENT. A bundle is stored under ``methods/<family>/<code>/bundle/<bundle
sha256>/`` and holds there only its own files. The compartment is named by the bundle,
not by a method id: a method's id derives from its pins, among them this bundle's, so
the bundle cannot be named by it, and one compartment can serve several methods of one
code. Rows point in; nothing inside points out.

Every hash is :func:`protea.core.file_stage.file_sha256` and every record is written by
:func:`protea.core.file_stage.write_record`, the helpers the cluster's banks share.
Standard library only, but for the optional torch the environment asks about the card.
"""

from __future__ import annotations

import re
import shutil
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from protea.core.file_stage import environment, file_sha256, read_record, write_record
from protea.core.method_runtime.contract import (
    CONTRACT_VERSION,
    RUNTIME_PACKAGES,
    BundleRefused,
    revision_seal,
)

if TYPE_CHECKING:
    # A declaration's predict path reads its bundle's files by the names this module
    # gives them, so the declarations import this module, never the other way round.
    from protea.core.method_runtime.methods import MethodDeclaration

#: The inputs manifest's name in the folder ``build`` reads.
INPUTS_MANIFEST = "manifest.json"
#: The bundle's own files beside its inputs.
INPUTS_FILE = "inputs.json"
LINES_FILE = "SHA256SUMS"
MANIFEST_FILE = "MANIFEST.json"
#: Names an input may not take at the top of the bundle or of the inputs folder.
RESERVED: frozenset[str] = frozenset({INPUTS_MANIFEST, INPUTS_FILE, LINES_FILE, MANIFEST_FILE})

#: One segment of a path inside a bundle: no leading dot, nothing a shell or
#: ``sha256sum`` would read twice (no space, no backslash, no newline).
_SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_PATH_MAX = 200
_SHA256 = re.compile(r"[0-9a-f]{64}")
#: A family or a method code, as a store key carries it.
_SLUG = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")


def checked_path(value: object) -> str:
    """An input's path inside the bundle: relative, slash-separated, plain segments."""
    if not isinstance(value, str) or not 0 < len(value) <= _PATH_MAX:
        raise BundleRefused(f"the input path {value!r} is not a string of 1 to {_PATH_MAX} chars")
    segments = value.split("/")
    if not all(_SEGMENT.fullmatch(s) for s in segments):
        raise BundleRefused(
            f"the input path {value!r} must be relative, separated by '/', each part made of "
            "letters, digits, '.', '_' and '-' and not starting with a dot"
        )
    if segments[0] in RESERVED:
        raise BundleRefused(f"the input path {value!r} is a name the bundle keeps for itself")
    return value


def checked_sha256(value: object, what: str) -> str:
    if not isinstance(value, str) or not _SHA256.fullmatch(value):
        raise BundleRefused(f"{what} {value!r} is not a sha256 in lowercase hexadecimal")
    return value


def checked_reference(value: object) -> str:
    """A reference: a platform row (``<table>:<uuid>``) or a locator, without whitespace."""
    if not isinstance(value, str) or not value or any(c.isspace() for c in value):
        raise BundleRefused(f"the reference {value!r} is not a non-empty string without spaces")
    return value


def _count(value: object, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise BundleRefused(f"{what} {value!r} is not a count")
    return value


@dataclass(frozen=True)
class BundleInput:
    """One input of a bundle: its path in the bundle, its sha256, its size, its references."""

    path: str
    sha256: str
    size: int
    refs: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        checked_path(self.path)
        checked_sha256(self.sha256, f"the sha256 of {self.path}")
        _count(self.size, f"the size of {self.path}")
        refs = tuple(checked_reference(r) for r in self.refs)
        if len(set(refs)) != len(refs):
            raise BundleRefused(f"{self.path} names a reference more than once: {refs}")
        object.__setattr__(self, "refs", tuple(sorted(refs)))

    def document(self) -> dict[str, Any]:
        refs = list(self.refs)
        return {"path": self.path, "sha256": self.sha256, "size": self.size, "refs": refs}


@dataclass(frozen=True)
class InputsManifest:
    """What a bundle is built from: the method, its instance and its inputs."""

    method: str
    release: int
    ontology_snapshot_id: str
    inputs: tuple[BundleInput, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.method, str) or not _SLUG.fullmatch(self.method):
            raise BundleRefused(f"the method code {self.method!r} is not a lowercase slug")
        if isinstance(self.release, bool) or not isinstance(self.release, int):
            raise BundleRefused(f"the instance release {self.release!r} is not an integer")
        if self.release <= 0 or not self.ontology_snapshot_id:
            raise BundleRefused("the instance needs a positive release and an ontology snapshot")
        inputs = tuple(sorted(self.inputs, key=lambda i: i.path))
        if not inputs:
            raise BundleRefused("a bundle is built from at least one input")
        paths = [i.path for i in inputs]
        if len(set(paths)) != len(paths):
            raise BundleRefused(f"an input path is listed twice: {paths}")
        object.__setattr__(self, "inputs", inputs)

    def document(self) -> dict[str, Any]:
        return {
            "contract_version": CONTRACT_VERSION,
            "method": self.method,
            "instance": {
                "release": self.release,
                "ontology_snapshot_id": self.ontology_snapshot_id,
            },
            "inputs": [i.document() for i in self.inputs],
        }

    @classmethod
    def from_document(cls, document: object) -> InputsManifest:
        """The manifest a document spells, refused unless it is of this contract version."""
        if not isinstance(document, Mapping):
            raise BundleRefused("an inputs manifest is a JSON object")
        if document.get("contract_version") != CONTRACT_VERSION:
            raise BundleRefused(
                f"the inputs manifest is of contract version "
                f"{document.get('contract_version')!r}; this runtime reads {CONTRACT_VERSION}"
            )
        instance = document.get("instance")
        listed = document.get("inputs")
        if not isinstance(instance, Mapping) or not isinstance(listed, list):
            raise BundleRefused("an inputs manifest names its instance and lists its inputs")
        method, release = document.get("method"), instance.get("release")
        if not isinstance(method, str) or isinstance(release, bool) or not isinstance(release, int):
            raise BundleRefused("an inputs manifest names a method code and an integer release")
        return cls(
            method=method,
            release=release,
            ontology_snapshot_id=str(instance.get("ontology_snapshot_id") or ""),
            inputs=tuple(_input_of(item) for item in listed),
        )


def _input_of(item: object) -> BundleInput:
    """One input as an inputs manifest spells it."""
    if not isinstance(item, Mapping) or not {"path", "sha256", "size"} <= set(item):
        raise BundleRefused(f"an input lists its path, sha256 and size: {item!r}")
    refs = item.get("refs", [])
    if not isinstance(refs, list):
        raise BundleRefused(f"the references of {item.get('path')!r} are not a list")
    return BundleInput(item["path"], item["sha256"], item["size"], tuple(refs))


def write_inputs_manifest(folder: Path, manifest: InputsManifest) -> Path:
    """Write ``manifest.json`` into the inputs folder; returns its path."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / INPUTS_MANIFEST
    write_record(path, manifest.document())
    return path


def read_inputs_manifest(path: Path) -> InputsManifest:
    try:
        document = read_record(path)
    except (OSError, ValueError) as exc:
        raise BundleRefused(f"the inputs manifest {path} cannot be read: {exc}") from exc
    return InputsManifest.from_document(document)


def manifest_lines(files: Mapping[str, str]) -> list[str]:
    """One ``sha256sum`` line per file (``<sha256>  <path>``), sorted: the root's bytes."""
    return sorted(f"{sha256}  {path}\n" for path, sha256 in files.items())


def compartment(family: str, code: str, bundle_sha256: str) -> str:
    """The store prefix a bundle lives under: ``methods/<family>/<code>/bundle/<sha256>``."""
    for value, what in ((family, "family"), (code, "method code")):
        if not _SLUG.fullmatch(value):
            raise BundleRefused(f"the {what} {value!r} cannot name a compartment")
    checked_sha256(bundle_sha256, "the bundle sha256")
    return f"methods/{family}/{code}/bundle/{bundle_sha256}"


def _files_under(folder: Path) -> set[str]:
    """Every file under ``folder``, as a relative path; a link or a special file is refused."""
    found: set[str] = set()
    for path in folder.rglob("*"):
        relative = path.relative_to(folder).as_posix()
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise BundleRefused(f"{relative} in {folder} is a link or a special file")
        if path.is_file():
            found.add(relative)
    return found


def _refuse_unlisted(folder: Path, listed: set[str], what: str) -> None:
    on_disk = _files_under(folder)
    extra, missing = sorted(on_disk - listed), sorted(listed - on_disk)
    if extra or missing:
        raise BundleRefused(
            f"{what} {folder} does not hold exactly the files it lists: not listed {extra[:10]}, "
            f"missing {missing[:10]}"
        )


def _refuse_undeclared(manifest: InputsManifest, declared: MethodDeclaration) -> None:
    if manifest.method != declared.code:
        raise BundleRefused(
            f"the inputs manifest is for {manifest.method!r}, and the build was asked for "
            f"{declared.code!r}"
        )
    given = {i.path for i in manifest.inputs}
    wanted = {i.path for i in declared.inputs}
    if given != wanted:
        raise BundleRefused(
            f"{declared.code} holds exactly {sorted(wanted)}; the inputs are {sorted(given)}"
        )


def _copy_checked(source: Path, target: Path, item: BundleInput) -> None:
    """Copy an input into the bundle and check what landed there against the manifest."""
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    size, sha256 = target.stat().st_size, file_sha256(target)
    if (size, sha256) != (item.size, item.sha256):
        raise BundleRefused(
            f"{item.path} has {size} bytes and sha256 {sha256}; the manifest lists "
            f"{item.size} bytes and {item.sha256}"
        )


def build_bundle(inputs_manifest: Path, out: Path, declared: MethodDeclaration) -> dict[str, Any]:
    """Build the bundle of ``declared`` from the inputs folder into ``out``; returns its record.

    Packages and never fits: each input is copied and checked, and the three files of
    the module docstring are written. ``out`` must be missing or empty, and is removed
    again when the build is refused, so no half bundle is left behind.
    """
    manifest = read_inputs_manifest(inputs_manifest)
    _refuse_undeclared(manifest, declared)
    folder = inputs_manifest.parent
    listed = {i.path for i in manifest.inputs} | {inputs_manifest.name}
    _refuse_unlisted(folder, listed, "the inputs folder")
    if out.exists() and any(out.iterdir()):
        raise BundleRefused(f"{out} is not empty; a bundle is built into an empty folder")
    out.mkdir(parents=True, exist_ok=True)
    try:
        return _write_bundle(manifest, folder, out, declared)
    except BaseException:
        shutil.rmtree(out, ignore_errors=True)
        raise


def _write_bundle(
    manifest: InputsManifest, folder: Path, out: Path, declared: MethodDeclaration
) -> dict[str, Any]:
    for item in manifest.inputs:
        _copy_checked(folder / item.path, out / item.path, item)
    write_record(out / INPUTS_FILE, manifest.document())
    files = {i.path: (i.sha256, i.size) for i in manifest.inputs}
    files[INPUTS_FILE] = (file_sha256(out / INPUTS_FILE), (out / INPUTS_FILE).stat().st_size)
    lines = out / LINES_FILE
    lines.write_bytes("".join(manifest_lines({p: s for p, (s, _) in files.items()})).encode())
    record = {
        "contract_version": CONTRACT_VERSION,
        "method": {"code": declared.code, "family": declared.family},
        "files": [{"path": p, "sha256": s, "size": n} for p, (s, n) in sorted(files.items())],
        "bundle_sha256": file_sha256(lines),
        "inputs_manifest_sha256": files[INPUTS_FILE][0],
        "revision_seal": revision_seal(),
        "environment": environment("cpu", RUNTIME_PACKAGES),
    }
    write_record(out / MANIFEST_FILE, record)
    return record


class VerifiedBundle(NamedTuple):
    """A bundle checked against its manifest: the record, and the inputs it was built from."""

    record: dict[str, Any]
    inputs: InputsManifest


def _listed_files(record: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    files = record.get("files")
    if not isinstance(files, list) or not all(isinstance(f, Mapping) for f in files):
        raise BundleRefused("MANIFEST.json lists no files")
    listed = {str(f.get("path")): f for f in files}
    for path in listed:
        if path != INPUTS_FILE:
            checked_path(path)
    if INPUTS_FILE not in listed:
        raise BundleRefused(f"MANIFEST.json does not list {INPUTS_FILE}")
    return listed


def _refuse_changed(folder: Path, listed: Mapping[str, Mapping[str, Any]]) -> None:
    for path, entry in sorted(listed.items()):
        target = folder / path
        size, sha256 = target.stat().st_size, file_sha256(target)
        if (size, sha256) != (entry.get("size"), entry.get("sha256")):
            raise BundleRefused(
                f"{path} has {size} bytes and sha256 {sha256}; MANIFEST.json lists "
                f"{entry.get('size')} bytes and {entry.get('sha256')}"
            )


def verify_bundle(folder: Path) -> VerifiedBundle:
    """Check a bundle against its own record before anything reads it.

    Refused unless ``MANIFEST.json`` is of this contract version, the folder holds
    exactly the files it lists (and ``SHA256SUMS``), every file has the size and sha256
    listed, ``SHA256SUMS`` holds the lines of those files and hashes to the root, and
    ``inputs.json`` is the inputs manifest the record names, listing the same inputs.
    """
    try:
        record = read_record(folder / MANIFEST_FILE)
    except (OSError, ValueError) as exc:
        raise BundleRefused(f"{folder} holds no readable {MANIFEST_FILE}: {exc}") from exc
    if record.get("contract_version") != CONTRACT_VERSION:
        raise BundleRefused(
            f"the bundle is of contract version {record.get('contract_version')!r}; this "
            f"runtime reads {CONTRACT_VERSION}"
        )
    listed = _listed_files(record)
    _refuse_unlisted(folder, set(listed) | {MANIFEST_FILE, LINES_FILE}, "the bundle")
    _refuse_changed(folder, listed)
    lines = "".join(manifest_lines({p: str(e.get("sha256")) for p, e in listed.items()}))
    if (folder / LINES_FILE).read_bytes() != lines.encode():
        raise BundleRefused(f"{LINES_FILE} does not hold the lines of the files listed")
    if file_sha256(folder / LINES_FILE) != record.get("bundle_sha256"):
        raise BundleRefused(f"{LINES_FILE} does not hash to the bundle sha256 the record names")
    if listed[INPUTS_FILE].get("sha256") != record.get("inputs_manifest_sha256"):
        raise BundleRefused(f"{INPUTS_FILE} is not the inputs manifest the record names")
    inputs = read_inputs_manifest(folder / INPUTS_FILE)
    built_from = {i.path: i.sha256 for i in inputs.inputs}
    content = {p: e.get("sha256") for p, e in listed.items() if p != INPUTS_FILE}
    method = record.get("method")
    if (
        built_from != content
        or not isinstance(method, Mapping)
        or (method.get("code") != inputs.method)
    ):
        raise BundleRefused(f"{INPUTS_FILE} does not list the bundle's method and files")
    return VerifiedBundle(record, inputs)


__all__ = [
    "INPUTS_FILE",
    "INPUTS_MANIFEST",
    "LINES_FILE",
    "MANIFEST_FILE",
    "RESERVED",
    "BundleInput",
    "InputsManifest",
    "VerifiedBundle",
    "build_bundle",
    "checked_path",
    "checked_reference",
    "checked_sha256",
    "compartment",
    "manifest_lines",
    "read_inputs_manifest",
    "verify_bundle",
    "write_inputs_manifest",
]
