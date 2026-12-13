"""``load_term_codes`` on Postgres: a build of the thirty-term fixture registered, then read.

A photo of cut 211 whose ontology snapshot is the fixture's release (its ``data-version``,
the archived OBO's sha256 and its live GO terms); the cluster stage's build, with the text
encoder replaced by a deterministic stand-in; the loader registers one row per source, the
two read from the ontology under ``term_ontology_vectors`` and the text under
``term_text_vectors``, with no annotation set, and a reader finds each by its cut and source.
Every refusal leaves the registry as it was.
"""

from __future__ import annotations

import hashlib
import re
import shutil
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from sqlalchemy import create_engine, delete, func, select
from sqlalchemy.orm import Session

from protea.core.file_stage import write_record
from protea.core.operations import load_term_codes as load
from protea.core.term_codes import build, term_code_matrix
from protea.core.term_codes.codes import (
    TermCodes,
    TermCodesRefused,
    read_term_codes,
    term_codes_bytes,
)
from protea.core.term_codes.manifest import MANIFEST_FILE, manifest_document, manifest_entry
from protea.core.term_codes.text import snapshot_term_texts
from protea.core.term_codes.whitening import fit_parity_whitening
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers.cut_photos import make_photo
from tests.test_term_codes_build import FULL, _basic, _fake_vector

ARCHIVED = _basic(FULL)


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LocalFsArtifactStore:
    built = LocalFsArtifactStore(tmp_path / "store")
    monkeypatch.setattr(load, "artifact_store", lambda: built)
    monkeypatch.setattr(
        build,
        "encode_texts",
        lambda texts, *_a, **_k: (np.stack([_fake_vector(t) for t in texts]), 0),
    )
    monkeypatch.setattr(build, "refuse_another_encoder", lambda _dir: None)
    monkeypatch.setattr(build, "token_lengths", lambda texts, _dir: [1] * len(texts))
    return built


def _cut(pg: Session) -> OntologySnapshot:
    """Cut 211's photo, its snapshot the fixture's release with the fixture's terms."""
    photo = make_photo(pg, [], cut=211)
    photo.cut_date = date(2022, 9, 16)
    snapshot = pg.get(OntologySnapshot, photo.ontology_snapshot_id)
    snapshot.obo_version = "releases/2022-07-01"
    snapshot.obo_sha256 = hashlib.sha256(ARCHIVED.encode("utf-8")).hexdigest()
    pg.add_all(
        GOTerm(go_id=t.go_id, name=t.name, aspect=t.aspect, ontology_snapshot_id=snapshot.id)
        for t in snapshot_term_texts(ARCHIVED)
    )
    pg.add(
        GOTerm(go_id="GO:0000199", aspect="P", is_obsolete=True, ontology_snapshot_id=snapshot.id)
    )
    pg.flush()
    return snapshot


def _built(root: Path, revision: str = "0123456789abcdef") -> tuple[Path, str]:
    """A whole build of cut 211 under ``root``: its folder and its manifest's sha256."""
    for name, text in (("archived/211.obo", ARCHIVED), ("full/2022-07-01/go.obo", FULL)):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text, encoding="utf-8")
    (root / "model").mkdir(exist_ok=True)
    args = ["--mode", "all", "--revision", revision, "--not-after", "2022-09-16"]
    args += ["--archived-obo-dir", str(root / "archived"), "--full-obo-dir", str(root / "full")]
    args += ["--model-dir", str(root / "model"), "--out", str(root / "out"), "--device", "cpu"]
    assert build.main(args) == 0
    manifest = root / "out" / MANIFEST_FILE
    return root / "out", hashlib.sha256(manifest.read_bytes()).hexdigest()


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def _load(pg: Session, folder: Path, digest: str) -> dict[str, Any]:
    payload = {"term_codes_dir": str(folder), "manifest_sha256": digest}
    return load.LoadTermCodesOperation().execute(pg, payload, emit=_quiet).result


def _rows(pg: Session) -> int:
    return int(pg.scalar(select(func.count()).select_from(ModelWeights)) or 0)


def test_a_build_is_registered_once_one_row_per_source(
    pg: Session, store: LocalFsArtifactStore, tmp_path: Path
) -> None:
    snapshot = _cut(pg)
    folder, digest = _built(tmp_path / "build")
    result = _load(pg, folder, digest)
    kinds = {r["term_code_source"]: r["kind"] for r in result["registered"]}
    assert kinds == {
        "ontology": "term_ontology_vectors",
        "typed_relation_profile": "term_ontology_vectors",
        "text": "term_text_vectors",
    }
    rows = pg.scalars(select(ModelWeights)).all()
    assert {r.name for r in rows} == {
        "term-codes-ontology-211",
        "term-codes-typed-relation-profile-211",
        "term-codes-text-211",
    }
    for row in rows:
        assert row.trained_on_annotation_set_id is None
        assert row.meta["ontology_snapshot_id"] == str(snapshot.id)
        assert row.meta["term_codes_record"]["sha256"] == digest
        assert row.meta["whitening"]["rule"] == "signal_subspace"
        assert row.meta["dimension"] == row.meta["whitening"]["kept_dimension"]
    assert store.exists(f"term-codes/{digest}/{MANIFEST_FILE}")
    again = _load(pg, folder, digest)
    assert again["registered"] == [] and len(again["already_loaded"]) == 3
    assert _rows(pg) == 3


def test_a_reader_finds_one_row_per_cut_and_source_and_reads_its_codes(
    pg: Session, store: LocalFsArtifactStore, tmp_path: Path
) -> None:
    _cut(pg)
    folder, digest = _built(tmp_path / "build")
    _load(pg, folder, digest)
    row = load.term_codes_weights_of_cut(pg, cut_release=211, term_code_source="ontology")
    found, codes = load.registered_term_codes(pg, store, row.id)
    assert found.id == row.id and codes.source == "ontology" and codes.cut_release == 211
    axis = sorted(codes.go_ids, reverse=True)
    matrix = term_code_matrix(codes, axis)
    assert matrix.covered.all() and matrix.dimension == row.meta["dimension"]
    with pytest.raises(TermCodesRefused, match="0 weights rows"):
        load.term_codes_weights_of_cut(pg, cut_release=194, term_code_source="ontology")


def test_another_build_of_the_same_cut_and_source_is_refused(
    pg: Session, store: LocalFsArtifactStore, tmp_path: Path
) -> None:
    _cut(pg)
    folder, digest = _built(tmp_path / "first")
    _load(pg, folder, digest)
    other, other_digest = _built(tmp_path / "second", revision="fedcba9876543210")
    with pytest.raises(TermCodesRefused, match="already registered"):
        _load(pg, other, other_digest)


@pytest.mark.parametrize(
    ("change", "said"),
    [
        ("another-release", "is of releases/2022-07-01; cut 211's snapshot is releases/2022-06-01"),
        ("another-archive", "was built from an OBO hashing to"),
        ("a-term-less", "holds 1 GO ids the snapshot does not hold live and lacks 0"),
        # The cut before the release: the GO guard refuses, at the first file.
        (
            "released-after-the-cut",
            "the GO release releases/2022-07-01 was published on 2022-07-01, after the cut it "
            "serves (2022-06-01)",
        ),
        # The cut after the release and before the encoder: only the encoder guard refuses.
        (
            "encoder-after-the-cut",
            "the text encoder was released on 2022-07-11T21:01:04Z, after the instance's cut "
            "(2022-07-05)",
        ),
        ("no-photo", "no photo of cut 211 is loaded"),
    ],
)
def test_a_build_that_is_not_the_cuts_snapshot_is_refused(
    change: str, said: str, pg: Session, store: LocalFsArtifactStore, tmp_path: Path
) -> None:
    snapshot = _cut(pg)
    folder, digest = _built(tmp_path / "build")
    photo = pg.scalars(select(CutPhoto)).one()
    if change == "another-release":
        snapshot.obo_version = "releases/2022-06-01"
    elif change == "another-archive":
        snapshot.obo_sha256 = "0" * 64
    elif change == "a-term-less":
        pg.execute(delete(GOTerm).where(GOTerm.go_id == "GO:0000305"))
    elif change == "released-after-the-cut":
        photo.cut_date = date(2022, 6, 1)
    elif change == "encoder-after-the-cut":
        photo.cut_date = date(2022, 7, 5)
    else:
        photo.cut_release = 210
    pg.flush()
    with pytest.raises(TermCodesRefused, match=re.escape(said)):
        _load(pg, folder, digest)
    assert _rows(pg) == 0


def _manifest_over(folder: Path, revision: str) -> str:
    """A manifest written by hand over the folder's files, naming ``revision``: what a build
    that skipped its own checks, or an edited folder, would leave. Returns its sha256."""
    entries = [
        manifest_entry(path, read_term_codes(path))
        for path in sorted(folder.glob("*.npz"))
        if path.name != build.TEXT_CACHE
    ]
    write_record(folder / MANIFEST_FILE, manifest_document(entries, {"code_revision": revision}))
    return hashlib.sha256((folder / MANIFEST_FILE).read_bytes()).hexdigest()


def test_a_file_of_another_revision_than_its_manifest_is_refused(
    pg: Session, store: LocalFsArtifactStore, tmp_path: Path
) -> None:
    """The reviewer's case: the text built at revision A, the rest and the manifest at B."""
    _cut(pg)
    first, second = "a" * 16, "b" * 16
    folder, _ = _built(tmp_path / "at-b", revision=second)
    older, _ = _built(tmp_path / "at-a", revision=first)
    shutil.copyfile(older / "text-211.npz", folder / "text-211.npz")
    digest = _manifest_over(folder, second)
    said = f"text-211.npz was built at {first}; its manifest names the revision {second}"
    with pytest.raises(TermCodesRefused, match=re.escape(said)):
        _load(pg, folder, digest)
    assert _rows(pg) == 0


def test_a_file_whitened_by_the_parity_rule_is_refused(
    pg: Session, store: LocalFsArtifactStore, tmp_path: Path
) -> None:
    _cut(pg)
    folder, _ = _built(tmp_path / "build")
    path = folder / "typed-relation-profile-211.npz"
    codes = read_term_codes(path)
    parity = fit_parity_whitening(codes.vectors)
    document = {**codes.document, "whitening": parity.record}
    path.write_bytes(term_codes_bytes(TermCodes(document, codes.go_ids, codes.vectors, parity)))
    digest = _manifest_over(folder, "0123456789abcdef")
    with pytest.raises(TermCodesRefused, match="is whitened by the rule 'parity'"):
        _load(pg, folder, digest)
    assert _rows(pg) == 0
