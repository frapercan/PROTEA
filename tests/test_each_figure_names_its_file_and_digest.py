"""Each figure on a window page names the file it was read from and that file's digest.

An evaluation recorded the keys of the files it wrote and nothing about their
bytes, so a figure on the window page could be traced to its result, its job and
the code that ran, but not checked against the file it came from. The evaluator
now records the sha256 of every file as it uploads it; one route serves a single
recorded file with that digest in a header (tests/test_annotations_router.py,
``TestDownloadOneEvaluationArtifact``), and the window page names the file and
the digest behind each cell.

What a figure still could not name was the ontology that propagated its terms
and the accretion table that weighted its ``f_micro_w``: both are verified by
digest while they are resolved, and that check left no trace in the result. They
are recorded under ``artifacts.verified_inputs`` since 2026-12-26.
"""

from __future__ import annotations

import hashlib
import uuid
from pathlib import Path
from typing import Any

from protea.core.operations._evaluate_prediction_set_helpers import (
    artifacts_record,
    eval_artifact_key,
    verified_inputs_record,
)
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.core.operations.evaluate_prediction_set import EvaluatePredictionSetOperation


class _Store:
    """Keeps what was put, as bytes, under its key."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, src: Path | bytes) -> str:
        self.objects[key] = src.read_bytes() if isinstance(src, Path) else src
        return key

    def exists(self, key: str) -> bool:
        return key in self.objects


def _quiet(*_a: Any, **_k: Any) -> None:
    return None


def _written(root: Path) -> None:
    (root / "PK").mkdir(parents=True)
    (root / "PK" / "evaluation_best_f_micro_w.tsv").write_text("ns\tf_micro_w\nBPO\t0.0981\n")
    (root / "PK" / "per_protein_grid.parquet").write_bytes(b"PAR1 not really")
    (root / "terms_of_interest.txt").write_text("GO:0008150\n")


class TestTheEvaluatorRecordsWhatItWrote:
    def test_each_key_carries_the_sha256_of_the_bytes_uploaded_under_it(
        self, tmp_path: Path
    ) -> None:
        _written(tmp_path)
        store, result_id = _Store(), uuid.uuid4()

        uploaded = EvaluatePredictionSetOperation._upload_artifacts(
            store, result_id, tmp_path, _quiet
        )

        shared = {entry["key"]: entry["sha256"] for entry in uploaded.shared_inputs.values()}
        assert set(uploaded.owned) | set(shared) == set(store.objects)
        assert eval_artifact_key(result_id, "PK/evaluation_best_f_micro_w.tsv") in uploaded.owned
        for key, digest in {**uploaded.owned, **shared}.items():
            assert digest == hashlib.sha256(store.objects[key]).hexdigest()

    def test_the_record_keeps_the_keys_its_readers_walk(self, tmp_path: Path) -> None:
        _written(tmp_path)
        uploaded = EvaluatePredictionSetOperation._upload_artifacts(
            _Store(), uuid.uuid4(), tmp_path, _quiet
        )

        record = artifacts_record(uploaded.owned, uploaded.shared_inputs)

        assert record["keys"] == list(uploaded.owned)
        assert record["sha256"] == uploaded.owned
        # The window's terms of interest are the window's: recorded apart and never
        # under the result's prefix, so deleting the result cannot delete them.
        assert list(record["shared_inputs"]) == ["terms_of_interest.txt"]
        assert not [key for key in record["keys"] if key.endswith("terms_of_interest.txt")]


class TestTheResultNamesWhatPropagatedAndWeightedIt:
    """The ontology and the accretion table, by the identity their bytes were checked against."""

    @staticmethod
    def _snapshot() -> OntologySnapshot:
        return OntologySnapshot(
            id=uuid.UUID("649847ed-d200-4502-b796-17231e0f692f"),
            obo_version="releases/2019-11-02",
            obo_uri="ontology/go-2019-11-02.obo.gz",
            obo_sha256="f6" + "a" * 62,
        )

    @staticmethod
    def _ia_set() -> InformationAccretionSet:
        return InformationAccretionSet(
            id=uuid.UUID("dce2138a-f5ec-4fc9-b51b-541f0c7c8068"),
            artifact_uri="information-accretion/dce2138a.tsv",
            content_sha256="c7" + "b" * 62,
        )

    def test_both_are_named_with_the_digest_their_bytes_were_verified_against(self) -> None:
        record = verified_inputs_record(self._snapshot(), self._ia_set())

        assert record["go.obo"]["sha256"] == "f6" + "a" * 62
        assert record["go.obo"]["ontology_snapshot_id"] == "649847ed-d200-4502-b796-17231e0f692f"
        assert record["go.obo"]["obo_version"] == "releases/2019-11-02"
        assert record["ia.tsv"]["sha256"] == "c7" + "b" * 62
        assert (
            record["ia.tsv"]["information_accretion_set_id"]
            == "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
        )

    def test_an_input_nothing_pinned_is_absent_rather_than_guessed(self) -> None:
        # A snapshot loaded before ADR-D47 has no archived OBO, and an IA passed
        # as a path has no row: the run read bytes nothing recorded a digest for,
        # and the honest record of that is silence, not an invented identity.
        unarchived = OntologySnapshot(
            id=uuid.uuid4(), obo_version="releases/2016-10-29", obo_uri=None, obo_sha256=None
        )

        assert verified_inputs_record(unarchived, None) == {}
        assert verified_inputs_record(self._snapshot(), None) == {
            "go.obo": verified_inputs_record(self._snapshot(), None)["go.obo"]
        }

    def test_they_are_not_in_the_keys_a_deletion_walks(self, tmp_path: Path) -> None:
        # Deleting a result must never delete the ontology or the accretion table:
        # every other result on the window reads the same bytes.
        _written(tmp_path)
        uploaded = EvaluatePredictionSetOperation._upload_artifacts(
            _Store(), uuid.uuid4(), tmp_path, _quiet
        )

        record = artifacts_record(
            uploaded.owned,
            uploaded.shared_inputs,
            {},
            verified_inputs_record(self._snapshot(), self._ia_set()),
        )

        assert set(record["verified_inputs"]) == {"go.obo", "ia.tsv"}
        assert not [key for key in record["keys"] if "go.obo" in key or "ia.tsv" in key]
