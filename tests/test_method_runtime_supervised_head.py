"""Rung 10 through the image: a supervised head's predict path over its bundle (ADR-D70).

The bundle holds the weights the cluster stage wrote (here, on a tiny synthetic training
set, :mod:`tests.helpers.supervised_heads`), the stored vectors of the sequences it reads,
and ``embedding.json``, which names the backend those vectors come from. A query is read by
its sequence and scored by the native apply's own function, so the predict path's rows are
the native rows; a sequence the bundle does not hold is embedded by the backend the bundle
names when the image holds it, and otherwise receives no row, with a warning.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest
import torch

from protea.core.heads import train
from protea.core.heads.apply import Head, floor_rows
from protea.core.heads.files import MODELS_FILE, read_models
from protea.core.method_runtime import supervised_head
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import DECLARED, image_declaration
from tests.helpers import supervised_heads as world


@pytest.fixture
def bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A logistic head's bundle: its weights, every member's vector and the backend."""
    monkeypatch.setenv("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    before = torch.are_deterministic_algorithms_enabled()
    data = world.synthetic()
    bank, training = world.write_inputs(tmp_path, data)
    out = tmp_path / "head"
    arguments = ["--training", str(training), "--bank", str(bank), "--out", str(out)]
    arguments += ["--kind", "per_term_logistic", "--revision", "0" * 40, "--device", "cpu"]
    assert train.main(arguments) == 0
    torch.use_deterministic_algorithms(before)
    folder = tmp_path / "bundle"
    folder.mkdir()
    (folder / MODELS_FILE).write_bytes((out / MODELS_FILE).read_bytes())
    supervised_head.write_vectors(
        folder / supervised_head.VECTORS_FILE, data.vectors, world.DIMENSION
    )
    supervised_head.write_embedding(
        folder / supervised_head.EMBEDDING_FILE,
        {
            "embedding_config_id": world.CONFIG_ID,
            "recipe": world.RECIPE,
            "dimension": world.DIMENSION,
            "embedding_transform": None,
            "bank": {"id": "bank", "short_name": "bank", "manifest_sha256": "0" * 64},
        },
    )
    return folder


def _queries(count: int = 60) -> dict[str, str]:
    return {f"P{i:05d}": world.sequence_of(i) for i in range(count)}


def test_both_heads_are_declared_as_the_native_applies_they_reproduce() -> None:
    for kind, native in (
        ("per_term_logistic", "per-term-logistic"),
        ("multilayer_perceptron", "multilayer-perceptron"),
    ):
        declared = DECLARED[f"{native}-container"]
        assert declared.reproduces == native
        assert declared.family == "embedding-reranker"
        assert declared.applies_weights == "supervised_head"
        assert tuple(i.path for i in declared.inputs) == supervised_head.FILES
        assert image_declaration(native, None) is declared
        assert supervised_head.CODES[kind] == declared.code


def test_the_predict_path_writes_the_native_rows(bundle: Path) -> None:
    queries = _queries()
    rows = list(supervised_head.predict(bundle, queries))
    data = world.synthetic()
    head = Head.of(read_models(bundle / MODELS_FILE))
    md5_of = {a: m for a, m, _ in data.members}
    accessions = list(queries)
    native = list(
        floor_rows(head, accessions, np.stack([data.vectors[md5_of[a]] for a in accessions]))
    )
    assert rows == [(a, g, aspect, s) for a, g, aspect, s, _ in native]
    assert {a for a, _, _, _ in rows} <= set(queries)


def test_a_query_is_read_by_its_sequence_whatever_its_accession(bundle: Path) -> None:
    # A visitor's accession for a member's sequence: the full model scores it.
    rows = list(supervised_head.predict(bundle, {"VISITOR": world.sequence_of(3)}))
    head = Head.of(read_models(bundle / MODELS_FILE))
    data = world.synthetic()
    vector = data.vectors[next(m for a, m, _ in data.members if a == "P00003")]
    expected = [r[:4] for r in floor_rows(head, ["VISITOR"], vector[None, :])]
    assert rows == expected and rows


def test_a_sequence_the_bundle_lacks_gets_no_row_when_the_backend_is_absent(
    bundle: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HF_HUB_OFFLINE", "1")
    rows = list(supervised_head.predict(bundle, {"NEW1": "MKVLAAGIVG", "P00001": ""}))
    assert rows == []
    error = capsys.readouterr().err
    assert "1 queries are not in the bundle" in error
    assert "no-such-backend" in error and "receive no row" in error


def test_the_backend_embeds_a_sequence_the_bundle_lacks(
    bundle: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[list[str]] = []

    def embedded(document: dict, sequences: list[str]) -> np.ndarray:
        calls.append(list(sequences))
        return np.ones((len(sequences), int(document["dimension"])), dtype=np.float16)

    monkeypatch.setattr(supervised_head, "embedded_live", embedded)
    rows = list(supervised_head.predict(bundle, {"NEW1": "MKVLAAGIVG"}))
    assert calls == [["MKVLAAGIVG"]]
    head = Head.of(read_models(bundle / MODELS_FILE))
    ones = np.ones((1, world.DIMENSION), dtype=np.float16)
    assert rows == [r[:4] for r in floor_rows(head, ["NEW1"], ones)]


def _rewrite_embedding(bundle: Path, **change: object) -> None:
    path = bundle / supervised_head.EMBEDDING_FILE
    document = {**json.loads(path.read_text()), **change}
    path.write_text(json.dumps(document))


@pytest.mark.parametrize(
    ("change", "said"),
    [
        pytest.param(
            {"recipe": {**world.RECIPE, "pooling": "cls"}}, "derives configuration", id="recipe"
        ),
        pytest.param({"embedding_transform": "whiten"}, "raw vectors", id="transform"),
        pytest.param({"dimension": 8}, "values wide", id="width"),
        pytest.param(
            {"embedding_config_id": "00000000-0000-0000-0000-000000000000"},
            "derives configuration",
            id="configuration",
        ),
    ],
)
def test_a_bundle_whose_backend_is_not_its_heads_is_refused(
    bundle: Path, change: dict, said: str
) -> None:
    _rewrite_embedding(bundle, **change)
    with pytest.raises(BundleRefused, match=said):
        list(supervised_head.predict(bundle, _queries(3)))
