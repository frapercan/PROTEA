"""PROTEA holds one copy of the semantic model, pinned to a release tag, and one reader of it.

The copy (``protea/core/semantic_model/concepts.json``) and its pin record
(``pin.json``) are written by ``scripts/sync_semantic_model.py`` from a tag of the
model's repository. These tests check the copy offline (every vendored file hashes
to its pin, the tag names the version the concepts declare), what the reader makes
of it, that nothing at run time imports it, and the script itself against a
repository built here with a tag of its own, so no test needs the network.
"""

from __future__ import annotations

import ast
import hashlib
import importlib.util
import json
import subprocess
from pathlib import Path
from types import ModuleType

import pytest

from protea.core import semantic_model
from protea.core.semantic_model import CONCEPT_ID, copy_problems, load, read_pin

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "sync_semantic_model.py"
PACKAGE = ROOT / "protea" / "core" / "semantic_model"


class TestTheCopy:
    def test_the_copy_hashes_to_its_pin_and_declares_the_tag_s_version(self) -> None:
        assert copy_problems() == []

    def test_the_pin_names_the_model_its_tag_and_the_commit_the_tag_named(self) -> None:
        pin = read_pin()
        assert pin.model == "frapercan/protein-function-prediction-semantic-model"
        assert pin.tag == f"v{pin.version}"
        assert len(pin.commit) == 40
        (vendored,) = pin.files
        assert (vendored.path, vendored.source) == ("concepts.json", "data/concepts.yaml")
        assert len(vendored.source_sha256) == 64

    def test_the_reader_holds_every_card_once_with_a_valid_identifier(self) -> None:
        model = load()
        document = json.loads((PACKAGE / "concepts.json").read_text(encoding="utf-8"))
        assert model.version == read_pin().version
        assert list(model.concepts) == [card["id"] for card in document["concepts"]]
        assert all(CONCEPT_ID.fullmatch(concept_id) for concept_id in model.concepts)

    def test_the_rungs_are_the_cards_with_a_ladder_order_in_that_order(self) -> None:
        rungs = load().rungs()
        orders = [rung.ladder_order for rung in rungs]
        assert rungs and orders == sorted(orders) and len(set(orders)) == len(orders)
        families = set(load().family_values())
        assert all(rung.method_family in families | {None} for rung in rungs)

    def test_a_tampered_copy_is_found(self, tmp_path: Path) -> None:
        for name in ("concepts.json", "pin.json"):
            (tmp_path / name).write_bytes((PACKAGE / name).read_bytes())
        assert copy_problems(tmp_path / "pin.json") == []
        concepts = tmp_path / "concepts.json"
        concepts.write_bytes(concepts.read_bytes().replace(b'"accepted"', b'"candidate"', 1))
        assert copy_problems(tmp_path / "pin.json") == [
            "concepts.json does not hash to the sha256 of the pin record"
        ]


#: The one platform module that reads the copy: the read routes that serve it (Q30).
READ_ROUTES = {"protea/api/routers/components.py"}


def test_only_the_read_routes_import_the_model() -> None:
    """The model is read by checks, the docs, tests and the routes that serve it; no
    operation, worker, service or other route imports it."""
    importers = []
    for path in (ROOT / "protea").rglob("*.py"):
        if PACKAGE in path.parents:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = []
            if isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module, *(f"{node.module}.{a.name}" for a in node.names)]
            elif isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            if any(name.startswith("protea.core.semantic_model") for name in names):
                importers.append(path.relative_to(ROOT).as_posix())
    assert set(importers) == READ_ROUTES


# The script, against a repository of our own --------------------------------------------------


@pytest.fixture(scope="module")
def sync() -> ModuleType:
    spec = importlib.util.spec_from_file_location("sync_semantic_model", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_CONCEPTS = """\
id: protein_function_prediction_semantic_model
title: Semantic model of protein function prediction
version: {version}
concepts:
- id: go_term
  status: accepted
  label_en: GO term
  label_es: término GO
  candidate_names:
  - GO term
  canonical_name: GO term
  top_category: data
  definition_en: >-
    A class of the Gene Ontology.
"""


def _git(*args: str, cwd: Path) -> str:
    done = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True)
    return done.stdout.strip()


@pytest.fixture
def repository(tmp_path: Path) -> tuple[Path, str]:
    """A model repository with a tag v9.9.9 over concepts of version 9.9.9."""
    repo = tmp_path / "model"
    (repo / "data").mkdir(parents=True)
    (repo / "data" / "concepts.yaml").write_text(
        _CONCEPTS.format(version="9.9.9"), encoding="utf-8"
    )
    _git("init", "-q", cwd=repo)
    _git("add", "-A", cwd=repo)
    identity = ["-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid"]
    _git(*identity, "commit", "-q", "-m", "concepts", cwd=repo)
    _git("tag", "v9.9.9", cwd=repo)
    return repo, _git("rev-parse", "HEAD", cwd=repo)


class TestTheScript:
    def test_a_tag_is_vendored_with_its_commit_and_both_sha256(
        self, sync: ModuleType, repository: tuple[Path, str], tmp_path: Path
    ) -> None:
        repo, commit = repository
        folder = tmp_path / "copy"
        folder.mkdir()
        sync.refresh("v9.9.9", commit, str(repo), folder)
        pin = read_pin(folder / "pin.json")
        assert (pin.tag, pin.commit, pin.version) == ("v9.9.9", commit, "9.9.9")
        source = (repo / "data" / "concepts.yaml").read_bytes()
        assert pin.files[0].source_sha256 == hashlib.sha256(source).hexdigest()
        assert json.loads((folder / "concepts.json").read_text())["concepts"][0]["id"] == "go_term"
        assert copy_problems(folder / "pin.json") == []

    def test_the_same_tag_gives_the_same_bytes(
        self, sync: ModuleType, repository: tuple[Path, str], tmp_path: Path
    ) -> None:
        repo, _ = repository
        copies = []
        for name in ("first", "second"):
            folder = tmp_path / name
            folder.mkdir()
            sync.refresh("v9.9.9", None, str(repo), folder)
            copies.append(
                (folder / "concepts.json").read_bytes() + (folder / "pin.json").read_bytes()
            )
        assert copies[0] == copies[1]

    def test_a_tag_that_names_another_commit_writes_nothing(
        self, sync: ModuleType, repository: tuple[Path, str], tmp_path: Path
    ) -> None:
        repo, _ = repository
        with pytest.raises(SystemExit, match="not the commit given"):
            sync.refresh("v9.9.9", "0" * 40, str(repo), tmp_path)
        assert not (tmp_path / "pin.json").exists()

    def test_a_tag_over_concepts_of_another_version_writes_nothing(
        self, sync: ModuleType, repository: tuple[Path, str], tmp_path: Path
    ) -> None:
        repo, _ = repository
        _git("tag", "v9.9.10", cwd=repo)
        with pytest.raises(SystemExit, match="holds the concepts of version 9.9.9"):
            sync.refresh("v9.9.10", None, str(repo), tmp_path)
        assert not (tmp_path / "pin.json").exists()

    def test_the_offline_check_is_the_reader_s(self, sync: ModuleType) -> None:
        assert sync.check(semantic_model.HERE, remote=False) == []
