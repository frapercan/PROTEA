"""Every reader of the dense column that a configuration stored sparse can reach refuses it by name (ADR-D72).

A configuration whose ``vector_storage`` is ``sparse`` holds its vectors in
``sequence_embedding.sparse_embedding``, and its rows hold no ``embedding``. The predict path
searches it by its exact cosine; every other reader of dense vectors refuses it before it reads
a row, naming itself and the configuration, rather than read NULLs or a column of another shape
(:mod:`protea.core.vector_storage` lists them). Each reader runs here against a store that holds
one configuration stored sparse and fails on any read but the configuration's, so a reader that
read a row first would fail otherwise than by the refusal.
"""

from __future__ import annotations

import importlib.util
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from protea.core import vector_storage
from protea.core.vector_storage import SparseVectorsRefused

ROOT = Path(__file__).resolve().parent.parent
CONFIG = uuid.UUID("5a1e0000-0000-0000-0000-000000000072")
NAME = "lexicon-theme-mass/" + "0" * 64


class _SparseStore:
    """A session (or connection) holding one configuration stored sparse; any other read fails."""

    def __init__(self, storage: str = "sparse") -> None:
        self.storage = storage

    def get(self, _model: Any, key: Any) -> Any:
        return SimpleNamespace(
            id=key, model_name=NAME, model_backend="lexicon-theme-mass", vector_storage=self.storage
        )

    def execute(self, statement: Any, *_args: Any, **_kwargs: Any) -> Any:
        said = str(statement)
        if "embedding_config.vector_storage" in said:
            return SimpleNamespace(one_or_none=lambda: (self.storage, NAME))
        raise AssertionError(f"a row was read before the refusal: {said[:120]}")

    def connection(self) -> Any:
        raise AssertionError("a raw connection was taken before the refusal")

    def query(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a query was built before the refusal")


def _refused(reader: str, call: Any, refusal: type[Exception] = SparseVectorsRefused) -> None:
    with pytest.raises(refusal) as refused:
        call()
    said = str(refused.value)
    assert said.startswith(f"{reader} reads dense vectors"), said
    assert str(CONFIG) in said and NAME in said and "sparse_embedding" in said


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def test_the_guard_passes_a_dense_configuration_and_one_the_store_lacks() -> None:
    vector_storage.refuse_sparse_configuration(_SparseStore("dense"), CONFIG, "a reader")
    vector_storage.refuse_sparse(SimpleNamespace(vector_storage="dense"), "a reader")
    vector_storage.refuse_sparse(None, "a reader")
    lacking = SimpleNamespace(execute=lambda *_a, **_k: SimpleNamespace(one_or_none=lambda: None))
    vector_storage.refuse_sparse_configuration(lacking, CONFIG, "a reader")
    assert vector_storage.is_sparse(_SparseStore().get(None, CONFIG))


def test_a_banks_manifest_says_where_its_vectors_are() -> None:
    """The readers of a bank's shards on disk refuse from its manifest, with the same message."""
    from protea.core.embedding_bank.vector_storage import refuse_sparse_bank, vector_storage_of

    dense = {"config_id": str(CONFIG), "recipe": {"model_name": NAME}}
    assert vector_storage_of(dense) == "dense"
    refuse_sparse_bank(dense, "a reader")
    refuse_sparse_bank({**dense, "vector_storage": "dense"}, "a reader")
    with pytest.raises(SparseVectorsRefused) as refused:
        refuse_sparse_bank({**dense, "vector_storage": "sparse"}, "a reader")
    said = str(refused.value)
    assert said == vector_storage.refusal_message("a reader", CONFIG, NAME)


def test_the_embedding_space_statistics() -> None:
    from protea.core.operations.compute_embedding_space_statistics import (
        EmbeddingSpaceStatisticsRefused,
        resolve_inputs,
    )

    payload = SimpleNamespace(config_id=CONFIG, photo_id=uuid.uuid4())
    _refused(
        "compute_embedding_space_statistics",
        lambda: resolve_inputs(_SparseStore(), payload),
        EmbeddingSpaceStatisticsRefused,
    )


def test_a_gate_bundle() -> None:
    from protea.core.operations.export_gate_bundle import ExportGateBundleOperation

    payload = {
        "embedding_config_id": str(CONFIG),
        "annotation_set_id": str(uuid.uuid4()),
        "queries": ["P00001"],
    }
    _refused(
        "export_gate_bundle",
        lambda: ExportGateBundleOperation().execute(_SparseStore(), payload, emit=_quiet),
    )


def test_a_methods_bundle_inputs() -> None:
    from protea.core.operations.export_bundle_inputs import BundleRefused, embedded

    _refused(
        "export_bundle_inputs", lambda: embedded(_SparseStore(), CONFIG, {"0" * 32}), BundleRefused
    )


def test_a_supervised_heads_vectors() -> None:
    from protea.core.operations._supervised_head_records import (
        SupervisedHeadRefused,
        stored_vectors,
    )

    _refused(
        "a supervised head's vectors (export_head_training_set, apply_supervised_head)",
        lambda: stored_vectors(_SparseStore(), CONFIG, ["0" * 32]),
        SupervisedHeadRefused,
    )


def test_the_research_dataset_dumps() -> None:
    from protea.core._training_dump_loaders import _count_embeddings_with_dim

    _refused(
        "the research dataset dumps (export_research_dataset, export_minijobs)",
        lambda: _count_embeddings_with_dim(_SparseStore(), CONFIG),
    )


def test_a_learned_encoders_source() -> None:
    from protea.core.operations.apply_learned_encoder import ApplyLearnedEncoderOperation

    payload = {"source_embedding_config_id": str(CONFIG), "encoder_artifact_path": "/absent.pt"}
    _refused(
        "apply_learned_encoder",
        lambda: ApplyLearnedEncoderOperation().execute(_SparseStore(), payload, emit=_quiet),
    )


def test_the_classifiers_features() -> None:
    from protea.core.classifier_producer import _load_one_plm

    _refused(
        "the classifier's features (classifier_producer, two_tower)",
        lambda: _load_one_plm(_SparseStore(), str(CONFIG), ["P00001"]),
    )


def test_the_protst_text_transfer() -> None:
    from protea.core.operations.predict_go_terms._protst_text import apply_protst_text

    _refused(
        "the ProtST text transfer (apply_protst_text)",
        lambda: apply_protst_text(
            _SparseStore(),
            [{"protein_accession": "P00001", "go_term_id": 1}],
            uuid.uuid4(),
            protst_config_id=CONFIG,
        ),
    )


def test_the_frozen_bundle_export_script() -> None:
    (path,) = (ROOT / "scripts").glob("export_*_bundle.py")
    spec = importlib.util.spec_from_file_location("frozen_bundle_export", path)
    assert spec is not None and spec.loader is not None
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)

    _refused(
        f"the frozen bundle export (scripts/{path.name})",
        lambda: script._export_reference_embeddings(_SparseStore(), CONFIG, ROOT / "absent"),
    )


def test_the_writer_of_the_dense_column() -> None:
    from protea.core.operations._embedding_pass_group import load_pass_group

    _refused("compute_embeddings", lambda: load_pass_group(_SparseStore(), [str(CONFIG)]))
