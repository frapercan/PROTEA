"""A method's bundle (ADR-D70): its manifest, its root sha256, its files and its compartment.

Pure: no database and no store. A toy method with two declared inputs, one under a
folder, is packaged from an inputs folder the tests write, and the bundle is read back:

- the root is the sha256 of the sorted ``sha256sum`` lines, which ``SHA256SUMS`` holds,
  and the same inputs give it whatever order they are listed in or however their
  manifest is spelled;
- the root names what the bundle was built from: other references or another
  instance give another root, and ``MANIFEST.json`` (revision, host) stays outside it;
- a bundle holds exactly its declared files: an undeclared, a missing or an unlisted
  file is refused, and so is an input that is not what its manifest says;
- a bundle is verified against its record before anything reads it;
- a compartment is named by the family, the code and the root.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from protea.core.contracts.method import Family
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.method_runtime import bundle as mb
from protea.core.method_runtime.contract import CONTRACT_VERSION, BundleRefused, revision_seal
from protea.core.method_runtime.methods import DECLARED, DeclaredInput, MethodDeclaration
from protea.core.operation_spec import RESOURCES

TOY = MethodDeclaration(
    code="toy-two-files-container",
    family="explainable-units",
    explains=False,
    device="cpu",
    inputs=(DeclaredInput("tables/counts.parquet", "a table"), DeclaredInput("weights.npz", "")),
)
FILES = {"tables/counts.parquet": b"counted terms\n", "weights.npz": b"\x00\x01weights"}
SNAPSHOT = "5c1a2b3c-0000-4000-8000-000000000211"


def _item(path: str, blob: bytes, refs: tuple[str, ...] = ()) -> mb.BundleInput:
    return mb.BundleInput(path, hashlib.sha256(blob).hexdigest(), len(blob), refs)


def _inputs(
    folder: Path,
    files: dict[str, bytes] = FILES,
    refs: tuple[str, ...] = ("cut_photo:4f2c6f0e-8a5b-4b0e-9a3e-2d6f1c0b7a11",),
    release: int = 211,
    method: str = TOY.code,
) -> Path:
    """An inputs folder holding ``files`` and their manifest; returns the manifest's path."""
    for path, blob in files.items():
        (folder / path).parent.mkdir(parents=True, exist_ok=True)
        (folder / path).write_bytes(blob)
    items = tuple(_item(path, blob, refs) for path, blob in files.items())
    return mb.write_inputs_manifest(folder, mb.InputsManifest(method, release, SNAPSHOT, items))


def _build(tmp_path: Path, name: str = "bundle", **kw: object) -> tuple[dict, Path]:
    out = tmp_path / name
    record = mb.build_bundle(_inputs(tmp_path / f"{name}-inputs", **kw), out, TOY)  # type: ignore[arg-type]
    return record, out


def test_the_root_is_the_sha256_of_the_sorted_lines(tmp_path: Path) -> None:
    record, out = _build(tmp_path)
    files = {f["path"]: f for f in record["files"]}
    assert set(files) == {"tables/counts.parquet", "weights.npz", "inputs.json"}
    for path, entry in files.items():
        assert entry == {
            "path": path,
            "sha256": file_sha256(out / path),
            "size": (out / path).stat().st_size,
        }
    lines = sorted(f"{e['sha256']}  {p}\n" for p, e in files.items())
    assert (out / "SHA256SUMS").read_text() == "".join(lines)
    root = hashlib.sha256("".join(lines).encode()).hexdigest()
    assert record["bundle_sha256"] == root == file_sha256(out / "SHA256SUMS")
    assert record["inputs_manifest_sha256"] == file_sha256(out / "inputs.json")
    assert read_record(out / "MANIFEST.json") == record
    assert record["contract_version"] == CONTRACT_VERSION
    assert record["method"] == {"code": TOY.code, "family": "explainable-units"}
    assert set(record["revision_seal"]) == {"code_revision", "sibling_revisions"}
    assert {"software", "card", "host"} <= set(record["environment"])
    assert sorted(p.name for p in out.iterdir()) == [
        "MANIFEST.json",
        "SHA256SUMS",
        "inputs.json",
        "tables",
        "weights.npz",
    ]


def test_standard_tools_check_a_bundle(tmp_path: Path) -> None:
    record, out = _build(tmp_path)
    if shutil.which("sha256sum") is None:
        pytest.skip("no sha256sum on this machine")
    checked = subprocess.run(
        ["sha256sum", "-c", "SHA256SUMS"], cwd=out, capture_output=True, text=True, check=False
    )
    assert checked.returncode == 0, checked.stdout + checked.stderr
    root = subprocess.run(
        ["sha256sum", "SHA256SUMS"], cwd=out, capture_output=True, text=True, check=True
    )
    assert root.stdout.split()[0] == record["bundle_sha256"]


def test_the_root_does_not_depend_on_the_order_or_spelling_of_the_manifest(
    tmp_path: Path,
) -> None:
    first, _ = _build(tmp_path, "first")
    folder = tmp_path / "second-inputs"
    manifest = _inputs(folder)
    document = read_record(manifest)
    document["inputs"].reverse()
    manifest.write_text(json.dumps(document, separators=(",", ":")))
    second = mb.build_bundle(manifest, tmp_path / "second", TOY)
    assert second["bundle_sha256"] == first["bundle_sha256"]
    assert second["inputs_manifest_sha256"] == first["inputs_manifest_sha256"]


def test_the_root_names_what_the_bundle_was_built_from(tmp_path: Path) -> None:
    base, _ = _build(tmp_path, "base")
    other_refs, _ = _build(
        tmp_path, "refs", refs=("annotation_set:4f2c6f0e-8a5b-4b0e-9a3e-000000000194",)
    )
    other_cut, _ = _build(tmp_path, "cut", release=194)
    roots = {base["bundle_sha256"], other_refs["bundle_sha256"], other_cut["bundle_sha256"]}
    assert len(roots) == 3
    # The same content files, and only inputs.json differs.
    content = {f["path"]: f["sha256"] for f in base["files"] if f["path"] != "inputs.json"}
    assert content == {
        f["path"]: f["sha256"] for f in other_refs["files"] if f["path"] != "inputs.json"
    }


def test_the_manifest_stays_outside_the_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, _ = _build(tmp_path, "first")
    monkeypatch.setattr(
        mb, "revision_seal", lambda: {"code_revision": "f" * 40, "sibling_revisions": {}}
    )
    second, out = _build(tmp_path, "second")
    assert second["revision_seal"] != first["revision_seal"]
    assert second["bundle_sha256"] == first["bundle_sha256"]
    assert "MANIFEST.json" not in (out / "SHA256SUMS").read_text()


@pytest.mark.parametrize(
    ("files", "complaint"),
    [
        ({**FILES, "extra.bin": b"x"}, "holds exactly"),
        ({"weights.npz": FILES["weights.npz"]}, "holds exactly"),
    ],
)
def test_a_bundle_holds_exactly_the_files_its_method_declares(
    tmp_path: Path, files: dict[str, bytes], complaint: str
) -> None:
    with pytest.raises(BundleRefused, match=complaint):
        mb.build_bundle(_inputs(tmp_path / "inputs", files=files), tmp_path / "out", TOY)
    assert not (tmp_path / "out").exists()


def test_a_file_the_manifest_does_not_list_is_refused(tmp_path: Path) -> None:
    manifest = _inputs(tmp_path / "inputs")
    (tmp_path / "inputs" / "tables" / "stray.txt").write_text("not listed")
    with pytest.raises(BundleRefused, match="does not hold exactly the files it lists"):
        mb.build_bundle(manifest, tmp_path / "out", TOY)


def test_a_manifest_for_another_method_is_refused(tmp_path: Path) -> None:
    manifest = _inputs(tmp_path / "inputs", method="another-method-container")
    with pytest.raises(BundleRefused, match="is for 'another-method-container'"):
        mb.build_bundle(manifest, tmp_path / "out", TOY)


def test_an_input_that_is_not_what_its_manifest_says_is_refused(tmp_path: Path) -> None:
    manifest = _inputs(tmp_path / "inputs")
    (tmp_path / "inputs" / "weights.npz").write_bytes(b"other bytes")
    with pytest.raises(BundleRefused, match="weights.npz has"):
        mb.build_bundle(manifest, tmp_path / "out", TOY)
    assert not (tmp_path / "out").exists(), "a refused build leaves no half bundle"


def test_a_bundle_is_built_into_an_empty_folder(tmp_path: Path) -> None:
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / "old.txt").write_text("left over")
    with pytest.raises(BundleRefused, match="is not empty"):
        mb.build_bundle(_inputs(tmp_path / "inputs"), tmp_path / "out", TOY)


@pytest.mark.parametrize(
    "path",
    [
        "../escape.bin",
        "/absolute.bin",
        ".hidden",
        "a//b",
        "a b",
        "back\\slash",
        "MANIFEST.json",
        "SHA256SUMS",
        "inputs.json",
        "manifest.json",
        "",
        "x" * 201,
    ],
)
def test_an_input_path_is_relative_and_plain(path: str) -> None:
    with pytest.raises(BundleRefused):
        mb.checked_path(path)


@pytest.mark.parametrize("path", ["term-frequency.parquet", "tables/counts_1.v2.parquet"])
def test_a_plain_path_is_taken(path: str) -> None:
    assert mb.checked_path(path) == path


def test_the_inputs_manifest_reads_back_as_written(tmp_path: Path) -> None:
    items = (
        _item("weights.npz", b"w", ("model_weights:1", "cut_photo:2")),
        _item("tables/counts.parquet", b"c"),
    )
    manifest = mb.InputsManifest(TOY.code, 211, SNAPSHOT, items)
    path = mb.write_inputs_manifest(tmp_path, manifest)
    again = mb.read_inputs_manifest(path)
    assert again == manifest
    assert [i.path for i in again.inputs] == ["tables/counts.parquet", "weights.npz"]
    assert again.inputs[1].refs == ("cut_photo:2", "model_weights:1")


@pytest.mark.parametrize(
    ("change", "complaint"),
    [
        (lambda d: d.update(contract_version=CONTRACT_VERSION + 1), "contract version"),
        (lambda d: d["inputs"].append(dict(d["inputs"][0])), "listed twice"),
        (lambda d: d["inputs"][0].update(refs="cut_photo:1"), "not a list"),
        (lambda d: d["inputs"][0].update(refs=["a", "a"]), "more than once"),
        (lambda d: d["inputs"][0].pop("sha256"), "lists its path, sha256 and size"),
        (lambda d: d["inputs"][0].update(size=True), "not a count"),
        (lambda d: d["instance"].update(release=0), "positive release"),
        (lambda d: d.update(inputs=[]), "at least one input"),
    ],
)
def test_a_malformed_inputs_manifest_is_refused(tmp_path: Path, change, complaint: str) -> None:
    manifest = _inputs(tmp_path)
    document = read_record(manifest)
    change(document)
    write_record(manifest, document)
    with pytest.raises(BundleRefused, match=complaint):
        mb.read_inputs_manifest(manifest)


def _tamper_file(out: Path) -> None:
    (out / "weights.npz").write_bytes(b"changed")


def _add_file(out: Path) -> None:
    (out / "added.bin").write_bytes(b"added")


def _drop_file(out: Path) -> None:
    (out / "tables" / "counts.parquet").unlink()


def _edit_lines(out: Path) -> None:
    (out / "SHA256SUMS").write_text((out / "SHA256SUMS").read_text() + "\n")


def _other_version(out: Path) -> None:
    record = read_record(out / "MANIFEST.json")
    write_record(out / "MANIFEST.json", {**record, "contract_version": 99})


def _other_root(out: Path) -> None:
    record = read_record(out / "MANIFEST.json")
    write_record(out / "MANIFEST.json", {**record, "bundle_sha256": "0" * 64})


def _link_file(out: Path) -> None:
    (out / "link.bin").symlink_to(out / "weights.npz")


@pytest.mark.parametrize(
    ("tamper", "complaint"),
    [
        (_tamper_file, "weights.npz has"),
        (_add_file, "not listed \\['added.bin'\\]"),
        (_drop_file, "missing \\['tables/counts.parquet'\\]"),
        (_edit_lines, "does not hold the lines"),
        (_other_version, "contract version 99"),
        (_other_root, "does not hash to the bundle sha256"),
        (_link_file, "a link or a special file"),
    ],
)
def test_a_bundle_that_changed_is_refused_before_it_is_read(
    tmp_path: Path, tamper, complaint: str
) -> None:
    _, out = _build(tmp_path)
    assert mb.verify_bundle(out).record["bundle_sha256"]
    tamper(out)
    with pytest.raises(BundleRefused, match=complaint):
        mb.verify_bundle(out)


def test_a_verified_bundle_names_its_instance_and_inputs(tmp_path: Path) -> None:
    record, out = _build(tmp_path)
    verified = mb.verify_bundle(out)
    assert verified.record == record
    assert (verified.inputs.method, verified.inputs.release) == (TOY.code, 211)
    assert [i.path for i in verified.inputs.inputs] == ["tables/counts.parquet", "weights.npz"]


def test_a_compartment_is_named_by_the_family_the_code_and_the_root() -> None:
    root = "ab" * 32
    assert mb.compartment(
        "explainable-units", "term-frequency-direct-reviewed-experimental-container", root
    ) == (
        f"methods/explainable-units/term-frequency-direct-reviewed-experimental-container/bundle/{root}"
    )
    with pytest.raises(BundleRefused, match="cannot name a compartment"):
        mb.compartment("../world-model", "code", root)
    with pytest.raises(BundleRefused, match="cannot name a compartment"):
        mb.compartment("world-model", "Code", root)
    with pytest.raises(BundleRefused, match="not a sha256"):
        mb.compartment("world-model", "code", "ab")


def test_every_declared_method_can_be_built_and_named() -> None:
    assert DECLARED, "the runtime declares at least rung 0"
    for code, declared in DECLARED.items():
        assert declared.code == code and code.endswith("-container")
        assert Family(declared.family)
        assert len(f"{code}-211") <= SHORT_NAME_MAX, (
            "the method's short name holds its code and cut"
        )
        assert declared.device in RESOURCES
        for item in declared.inputs:
            assert mb.checked_path(item.path) == item.path and item.about


def test_the_revision_seal_names_the_code_and_its_siblings() -> None:
    seal = revision_seal()
    assert set(seal) == {"code_revision", "sibling_revisions"}
    assert isinstance(seal["code_revision"], str) and isinstance(seal["sibling_revisions"], dict)
