"""The cluster stage's build of GO term codes, its refusals and its manifest, offline.

The thirty-term fixture plays an opening cut's snapshot twice: as the archived OBO the
platform keeps (``<cut>.obo``, go-basic's relations only) and as the full ``go.obo`` of its
release. The text encoder is replaced by a deterministic stand-in (its pinned files cannot
be in a test); everything else runs as on the cluster.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import date
from pathlib import Path

import numpy as np
import pytest

from protea.core.term_codes import build
from protea.core.term_codes.codes import TermCodesRefused, read_term_codes
from protea.core.term_codes.manifest import (
    MANIFEST_FILE,
    file_name,
    read_manifest,
    verified_files,
)

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "term_codes" / "thirty_terms.obo"
FULL = FIXTURE.read_text(encoding="utf-8")
NOT_AFTER = "2022-09-16"
#: go-basic keeps is_a, part_of and the regulates inside an aspect.
_BASIC_DROPS = re.compile(
    r"^relationship: (has_part|occurs_in|happens_during|ends_during) .*\n", re.M
)


def _basic(full: str) -> str:
    return _BASIC_DROPS.sub("", full)


def _fake_vector(text: str) -> np.ndarray:
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    return np.frombuffer(digest, dtype=np.uint8)[:16].astype(np.float32) / 255.0


@pytest.fixture()
def encoder(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The encoder replaced by a stand-in; the list counts the texts it was asked for."""
    asked: list[int] = []

    def encode(texts, _model_dir, _device="cpu", **_kw):
        asked.append(len(texts))
        if not texts:
            return np.zeros((0, 16), dtype=np.float32), 0
        return np.stack([_fake_vector(t) for t in texts]), 0

    monkeypatch.setattr(build, "encode_texts", encode)
    monkeypatch.setattr(build, "refuse_another_encoder", lambda _model_dir: None)
    monkeypatch.setattr(build, "token_lengths", lambda texts, _dir: [len(t.split()) for t in texts])
    return asked


def _inputs(root: Path, archived: dict[int, str], full: dict[str, str]) -> list[str]:
    """The stage's folders: archived OBOs by cut, full go.obo files by release folder."""
    for name in ("archived", "full", "model", "out"):
        (root / name).mkdir(exist_ok=True)
    for cut, text in archived.items():
        (root / "archived" / f"{cut}.obo").write_text(text, encoding="utf-8")
    for folder, text in full.items():
        (root / "full" / folder).mkdir()
        (root / "full" / folder / "go.obo").write_text(text, encoding="utf-8")
    return [
        "--archived-obo-dir", str(root / "archived"),
        "--full-obo-dir", str(root / "full"),
        "--model-dir", str(root / "model"),
        "--out", str(root / "out"),
        "--not-after", NOT_AFTER,
        "--device", "cpu",
    ]  # fmt: skip


def _run(mode: str, args: list[str], revision: str = "0123456789abcdef") -> int:
    return build.main(["--mode", mode, "--revision", revision, *args])


@pytest.fixture()
def stage(tmp_path: Path) -> list[str]:
    return _inputs(tmp_path, {211: _basic(FULL)}, {"2022-07-01": FULL})


def test_a_whole_build_writes_one_file_per_source_and_a_manifest_that_verifies(
    stage: list[str], tmp_path: Path, encoder: list[int], capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run("all", stage) == 0
    out = tmp_path / "out"
    digest = re.search(r"sha256 ([0-9a-f]{64})", capsys.readouterr().out).group(1)
    document = read_manifest(out, digest)
    assert document["not_after"] == NOT_AFTER and document["status"] == "complete"
    files = verified_files(out, document)
    assert [f.path.name for f in files] == [
        "ontology-211.npz",
        "text-211.npz",
        "typed-relation-profile-211.npz",
    ]
    archived = hashlib.sha256((tmp_path / "archived" / "211.obo").read_bytes()).hexdigest()
    for file in files:
        codes = file.codes
        assert codes.cut_release == 211 and codes.document["obo_version"] == "releases/2022-07-01"
        assert codes.document["archived_obo_sha256"] == archived
        assert codes.document["live_terms"] == 30 and codes.document["zero_vector_count"] == 0
        assert codes.go_ids == tuple(sorted(codes.go_ids)) and len(codes.go_ids) == 30
        assert 0 < codes.dimension <= codes.whitening.input_dimension
    by_source = {f.codes.source: f.codes.document["construction"] for f in files}
    assert by_source["ontology"]["best_epoch"] >= 1
    assert by_source["ontology"]["full_obo"]["data_version"] == "releases/2022-07-01"
    assert by_source["typed_relation_profile"]["rank"] == 29
    assert by_source["text"]["encoder"]["revision"].startswith("bd44305f")
    assert encoder == [30]


def test_a_rerun_keeps_what_the_same_build_wrote(
    stage: list[str], tmp_path: Path, encoder: list[int]
) -> None:
    assert _run("typed_relation_profile", stage) == 0
    assert _run("text", stage) == 0
    path = tmp_path / "out" / file_name("typed_relation_profile", 211)
    before = path.read_bytes()
    assert _run("typed_relation_profile", stage) == 0
    assert _run("text", stage) == 0
    assert path.read_bytes() == before
    assert encoder == [30]  # the second text run found every file written


def test_a_file_of_another_build_is_refused(
    stage: list[str], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run("typed_relation_profile", stage) == 0
    assert _run("typed_relation_profile", stage, revision="fedcba9876543210") == 2
    assert "the file of another build" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("archived", "full", "said"),
    [
        (
            {211: _basic(FULL).replace("releases/2022-07-01", "releases/2022-11-03")},
            {},
            "after the instance's cut 2022-09-16",
        ),
        ({211: _basic(FULL)}, {"2022-06-01": FULL.replace("2022-07-01", "2022-06-01")}, "0 full"),
        (
            {211: _basic(FULL)},
            {"2022-07-01": FULL.replace("is_obsolete: true\n", "")},
            "adds 1",
        ),
        (
            {211: _basic(FULL)},
            {"2022-07-01": FULL, "2022-11-03": FULL.replace("2022-07-01", "2022-11-03")},
            "after the instance's cut",
        ),
        ({211: "format-version: 1.2\n\n[Term]\nid: GO:0000001\n"}, {}, "no data-version"),
    ],
    ids=["archived-after-cut", "no-full-release", "live-terms", "full-after-cut", "no-version"],
)
def test_the_go_refusals(
    archived: dict[int, str],
    full: dict[str, str],
    said: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    args = _inputs(tmp_path, archived, full)
    assert _run("ontology", args) == 2
    assert said in capsys.readouterr().out
    assert not any((tmp_path / "out").iterdir())


def test_an_archived_obo_is_named_by_its_cut(tmp_path: Path) -> None:
    args = _inputs(tmp_path, {}, {})
    (tmp_path / "archived" / "go-basic.obo").write_text(_basic(FULL), encoding="utf-8")
    assert _run("ontology", args) == 2


def test_the_manifest_is_refused_unless_whole_and_complete(
    stage: list[str], tmp_path: Path, encoder: list[int]
) -> None:
    assert _run("typed_relation_profile", stage) == 0
    assert _run("text", stage) == 0
    snapshots = build.archived_snapshots(tmp_path / "archived", date.fromisoformat(NOT_AFTER))
    settings = build.Build(
        tmp_path / "archived",
        tmp_path / "full",
        tmp_path / "model",
        tmp_path / "out",
        "0123456789abcdef",
        date.fromisoformat(NOT_AFTER),
        "cpu",
    )
    out = tmp_path / "out"
    digest = build.build_manifest(settings, snapshots)
    with pytest.raises(TermCodesRefused, match="hashes to"):
        read_manifest(out, "0" * 64)
    document = json.loads((out / MANIFEST_FILE).read_text(encoding="utf-8"))
    tampered = out / file_name("text", 211)
    tampered.write_bytes(tampered.read_bytes() + b"\0")
    with pytest.raises(TermCodesRefused, match="does not hash or weigh"):
        verified_files(out, read_manifest(out, digest))
    document["status"] = "measurement"
    blob = json.dumps(document).encode("utf-8")
    (out / MANIFEST_FILE).write_bytes(blob)
    with pytest.raises(TermCodesRefused, match="not complete"):
        read_manifest(out, hashlib.sha256(blob).hexdigest())


def test_the_manifest_lists_only_the_files_of_its_own_build(
    stage: list[str], tmp_path: Path, encoder: list[int], capsys: pytest.CaptureFixture[str]
) -> None:
    """The reviewer's case: the text built at revision A, the typed profile and the
    manifest at B. The manifest refuses the text file, as a resumed build would."""
    assert _run("text", stage, revision="a" * 16) == 0
    assert _run("typed_relation_profile", stage, revision="b" * 16) == 0
    capsys.readouterr()
    assert _run("manifest", stage, revision="b" * 16) == 2
    assert "text-211.npz is the file of another build" in capsys.readouterr().out
    assert not (tmp_path / "out" / MANIFEST_FILE).exists()


def test_a_build_on_a_card_runs_deterministic_algorithms(monkeypatch: pytest.MonkeyPatch) -> None:
    torch = pytest.importorskip("torch")
    monkeypatch.delenv("CUBLAS_WORKSPACE_CONFIG", raising=False)
    before = (
        torch.are_deterministic_algorithms_enabled(),
        torch.is_deterministic_algorithms_warn_only_enabled(),
    )
    try:
        build.deterministic_on_a_card()
        assert torch.are_deterministic_algorithms_enabled()
        assert torch.is_deterministic_algorithms_warn_only_enabled()
        assert os.environ["CUBLAS_WORKSPACE_CONFIG"] == ":4096:8"
    finally:
        torch.use_deterministic_algorithms(before[0], warn_only=before[1])


def test_the_manifest_lists_a_source_for_every_cut_or_not_at_all(
    tmp_path: Path, encoder: list[int], capsys: pytest.CaptureFixture[str]
) -> None:
    older = _basic(FULL).replace("releases/2022-07-01", "releases/2019-11-02")
    args = _inputs(
        tmp_path,
        {194: older, 211: _basic(FULL)},
        {
            "2019-11-01": FULL.replace("releases/2022-07-01", "releases/2019-11-02"),
            "2022-07-01": FULL,
        },
    )
    assert _run("typed_relation_profile", args) == 0
    (tmp_path / "out" / file_name("typed_relation_profile", 194)).unlink()
    assert _run("manifest", args) == 2
    assert "of the cuts [211]; the archived snapshots are [194, 211]" in capsys.readouterr().out
    assert not (tmp_path / "out" / MANIFEST_FILE).exists()
    assert _run("typed_relation_profile", args) == 0
    assert _run("manifest", args) == 0


def test_the_pilot_measures_and_writes_the_fixture_texts(
    stage: list[str], tmp_path: Path, encoder: list[int]
) -> None:
    assert _run("sample", stage) == 0
    folder = tmp_path / "out" / build.SAMPLE_DIR
    record = json.loads((folder / build.SAMPLE_RECORD).read_text(encoding="utf-8"))
    assert record["status"] == "measurement" and record["cut_release"] == 211
    assert set(record["projected_seconds"]) == {"text", "ontology", "typed_relation_profile"}
    with np.load(folder / "fixture-text-vectors.npz", allow_pickle=False) as fixture:
        assert fixture["vectors"].shape[0] == 10
    assert not list((tmp_path / "out").glob("*.npz"))


def test_a_written_file_reads_back(stage: list[str], tmp_path: Path) -> None:
    assert _run("ontology", stage) == 0
    codes = read_term_codes(tmp_path / "out" / "ontology-211.npz")
    assert codes.source == "ontology" and codes.whitening.record["rule"] == "signal_subspace"
    construction = codes.document["construction"]
    assert construction["settings"]["epochs"] == 100
    # on the CPU nothing sets torch's deterministic algorithms, and nothing is reported
    assert construction["nondeterministic_operations"] == []
    assert construction["deterministic_algorithms"] is False
