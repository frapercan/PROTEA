"""The method runtime image's entry point, run in-process: describe, build and predict.

``python -m protea.core.method_runtime`` is the image's entry point (ADR-D70). Its
``main`` is called here as the image calls it, on files under ``tmp_path``, without the
image: the verbs import nothing a database or a card needs.

- ``describe`` lists the declared codes, documents one method, and adds a bundle's
  identity once the bundle is verified;
- ``build`` packages an inputs folder, and two builds of one folder give one root;
- ``predict`` verifies the bundle before it reads a query, refuses a method with no
  predict path, and, with a toy predict path, writes the platform form: a TSV under
  its header and the record of the run beside it (the declared methods' own predict
  paths are ``tests/test_method_runtime_predict_paths.py``'s);
- the module runs as ``python -m``.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType

import pytest

from protea.core.file_stage import file_sha256, read_record
from protea.core.method_runtime import methods, verbs
from protea.core.method_runtime.bundle import BundleInput, InputsManifest, write_inputs_manifest
from protea.core.method_runtime.contract import CONTRACT_VERSION, PREDICTION_COLUMNS

ROOT = Path(__file__).resolve().parents[1]
CODE = "term-frequency-direct-reviewed-experimental-container"
TABLE = b"a count table\n"
SNAPSHOT = "5c1a2b3c-0000-4000-8000-000000000211"


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, dict | None, str]:
    code = verbs.main(list(argv))
    out, err = capsys.readouterr()
    return code, (json.loads(out) if code == 0 else None), err


def _inputs(folder: Path) -> Path:
    folder.mkdir(parents=True)
    (folder / "term-frequency.parquet").write_bytes(TABLE)
    item = BundleInput(
        "term-frequency.parquet",
        hashlib.sha256(TABLE).hexdigest(),
        len(TABLE),
        ("cut_photo:4f2c6f0e-8a5b-4b0e-9a3e-2d6f1c0b7a11",),
    )
    return write_inputs_manifest(folder, InputsManifest(CODE, 211, SNAPSHOT, (item,)))


@pytest.fixture()
def bundle(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Path:
    code, record, _ = _run(
        capsys, "build", "--method", CODE, "--inputs", str(_inputs(tmp_path / "in")),
        "--out", str(tmp_path / "bundle"),
    )  # fmt: skip
    assert code == 0 and record is not None
    return tmp_path / "bundle"


def _queries(path: Path) -> Path:
    path.write_text(">sp|P11111|FIRST_HUMAN some protein\nMKV\nLLA\n>Q22222\nmaa\n")
    return path


def test_describe_lists_what_the_runtime_declares(capsys: pytest.CaptureFixture[str]) -> None:
    code, document, _ = _run(capsys, "describe")
    assert code == 0 and document is not None
    assert document["contract_version"] == CONTRACT_VERSION
    assert document["methods"] == sorted(methods.DECLARED)
    assert set(document["revision_seal"]) == {"code_revision", "sibling_revisions"}


def test_describe_documents_one_method(capsys: pytest.CaptureFixture[str]) -> None:
    code, document, _ = _run(capsys, "describe", "--method", CODE)
    assert code == 0 and document is not None
    assert document["method"] == {
        "code": CODE,
        "family": "explainable-units",
        "runtime": "container",
        "explains": False,
    }
    assert [i["path"] for i in document["inputs"]] == ["term-frequency.parquet"]
    assert document["resources"] == {"device": "cpu", "memory_gb": 4}
    assert document["determinism"] == "same-bytes"
    assert document["output"] == {
        "columns": list(PREDICTION_COLUMNS),
        "score_significant_digits": 9,
    }
    assert "bundle" not in document


def test_describe_refuses_a_code_the_runtime_does_not_declare(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, _, err = _run(capsys, "describe", "--method", "no-such-method")
    assert code == 1
    assert "describe: refused: this revision's runtime declares no method" in err


def test_describe_adds_a_verified_bundle(bundle: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, document, _ = _run(capsys, "describe", "--bundle", str(bundle))
    assert code == 0 and document is not None
    record = read_record(bundle / "MANIFEST.json")
    assert document["method"]["code"] == CODE
    assert document["bundle"]["bundle_sha256"] == record["bundle_sha256"]
    assert document["bundle"]["instance"] == {"release": 211, "ontology_snapshot_id": SNAPSHOT}
    assert document["bundle"]["files"] == record["files"]
    other = "term-frequency-propagated-experimental-container"
    code, _, err = _run(capsys, "describe", "--method", other, "--bundle", str(bundle))
    assert code == 1 and f"not for '{other}'" in err


def test_two_builds_of_one_folder_give_one_root(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest = _inputs(tmp_path / "in")
    roots = []
    for name in ("first", "second"):
        code, record, _ = _run(
            capsys, "build", "--method", CODE, "--inputs", str(manifest),
            "--out", str(tmp_path / name),
        )  # fmt: skip
        assert code == 0 and record is not None
        roots.append(record["bundle_sha256"])
    assert roots[0] == roots[1] == file_sha256(tmp_path / "first" / "SHA256SUMS")


def test_build_refuses_a_method_the_manifest_is_not_for(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, err = _run(
        capsys, "build", "--method", "term-frequency-propagated-experimental-container",
        "--inputs", str(_inputs(tmp_path / "in")), "--out", str(tmp_path / "out"),
    )  # fmt: skip
    assert code == 1 and "build: refused: the inputs manifest is for" in err


def test_predict_refuses_a_method_with_no_predict_path(
    bundle: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    declared = {**methods.DECLARED, CODE: replace(methods.DECLARED[CODE], predict=None)}
    monkeypatch.setattr(methods, "DECLARED", MappingProxyType(declared))
    code, _, err = _run(
        capsys, "predict", "--bundle", str(bundle),
        "--query_file", str(_queries(tmp_path / "q.fasta")), "--output", str(tmp_path / "p.tsv"),
    )  # fmt: skip
    assert (
        code == 1
        and "no predict path for term-frequency-direct-reviewed-experimental-container" in err
    )
    assert not (tmp_path / "p.tsv").exists()


def _toy(bundle: Path, queries: Mapping[str, str]) -> Iterator[tuple[str, str, str, float]]:
    """Every query gets two terms: a score from its length and a constant."""
    assert (bundle / "term-frequency.parquet").read_bytes() == TABLE
    for accession, sequence in queries.items():
        yield accession, "GO:0003674", "F", 1 / len(sequence)
        yield accession, "GO:0005575", "C", 0.5


@pytest.fixture()
def with_toy_predict(monkeypatch: pytest.MonkeyPatch) -> None:
    declared = {**methods.DECLARED, CODE: replace(methods.DECLARED[CODE], predict=_toy)}
    monkeypatch.setattr(methods, "DECLARED", MappingProxyType(declared))


@pytest.mark.usefixtures("with_toy_predict")
def test_predict_writes_the_platform_form_and_its_record(
    bundle: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    queries = _queries(tmp_path / "q.fasta")
    method_id = "0b4f2a6e-1c2d-5e3f-8a9b-0c1d2e3f4a5b"
    code, record, _ = _run(
        capsys, "predict", "--bundle", str(bundle), "--query_file", str(queries),
        "--output", str(tmp_path / "out" / "predictions.tsv"), "--method_id", method_id,
    )  # fmt: skip
    assert code == 0 and record is not None
    tsv = tmp_path / "out" / "predictions.tsv"
    assert tsv.read_text().splitlines() == [
        "protein\tgo_id\taspect\tscore",
        "P11111\tGO:0003674\tF\t0.166666667",
        "P11111\tGO:0005575\tC\t0.5",
        "Q22222\tGO:0003674\tF\t0.333333333",
        "Q22222\tGO:0005575\tC\t0.5",
    ]
    assert read_record(tmp_path / "out" / "predictions.json") == record
    assert record == {
        "contract_version": CONTRACT_VERSION,
        "name": CODE,
        "cut": 211,
        "method_id": method_id,
        "bundle_sha256": read_record(bundle / "MANIFEST.json")["bundle_sha256"],
        "query_file": [str(queries), file_sha256(queries)],
        "predictions": {"sha256": file_sha256(tsv), "rows": 4},
        "queries": {"read": 2, "with_rows": 2},
        "revision_seal": record["revision_seal"],
    }


@pytest.mark.usefixtures("with_toy_predict")
def test_predict_verifies_the_bundle_before_it_reads_a_query(
    bundle: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (bundle / "term-frequency.parquet").write_bytes(b"changed")
    code, _, err = _run(
        capsys, "predict", "--bundle", str(bundle), "--query_file", str(tmp_path / "absent"),
        "--output", str(tmp_path / "p.tsv"),
    )  # fmt: skip
    assert code == 1 and "term-frequency.parquet has" in err


@pytest.mark.parametrize(
    ("row", "complaint"),
    [
        (("P99999", "GO:0003674", "F", 0.5), "which no query names"),
        (("P11111", "GO:0003674", "X", 0.5), "the aspect 'X'"),
        (("P11111", "GO:0003674", "F", 1.5), "the score 1.5"),
        (("P11111", "GO:0003674", "F", float("nan")), "the score nan"),
    ],
)
def test_predict_refuses_a_row_that_answers_no_query_with_a_score(
    bundle: Path, tmp_path: Path, row: tuple, complaint: str
) -> None:
    def wrong(_bundle: Path, _queries: Mapping[str, str]) -> Iterator[tuple]:
        yield row

    with pytest.raises(ValueError, match=complaint):
        verbs.predict(bundle, _queries(tmp_path / "q.fasta"), tmp_path / "p.tsv", predictor=wrong)


def test_the_query_file_is_read_in_order(tmp_path: Path) -> None:
    queries = verbs.read_queries(_queries(tmp_path / "q.fasta"))
    assert queries == {"P11111": "MKVLLA", "Q22222": "MAA"}
    (tmp_path / "twice.fasta").write_text(">A\nM\n>A\nK\n")
    with pytest.raises(ValueError, match="twice or not at all"):
        verbs.read_queries(tmp_path / "twice.fasta")


def test_the_entry_point_runs_as_a_module() -> None:
    done = subprocess.run(
        [sys.executable, "-m", "protea.core.method_runtime", "describe"],
        cwd=ROOT,
        env={"PYTHONPATH": str(ROOT), "PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout)["methods"] == sorted(methods.DECLARED)
    usage = subprocess.run(
        [sys.executable, "-m", "protea.core.method_runtime", "fit"],
        cwd=ROOT,
        env={"PYTHONPATH": str(ROOT), "PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert usage.returncode == 2
