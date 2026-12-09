"""The apply of the trees over the sources: its pure parts.

The trees read the same matrix from an export's window file, through the trainer's
parquet sequence, as from the apply's columns; the stack is read in the export's
declared order; a reading without truth keeps every row whose term has an aspect; the
full model is read only when it was fitted on this revision's columns; each column's
coverage is its share of rows with a value; and the trees' fit is a candidate of the
pick on the fitting windows, its one output read as its image.
"""

from __future__ import annotations

import hashlib
import math
import types

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from protea_contracts import compute_feature_schema_sha

from protea.core.calibration.maximum import CombinationRows, SourceMatrix
from protea.core.operations._calibration_fit import FitCodes
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import ChoiceCandidate
from protea.core.operations._maximum_rows import CodedSideBySide
from protea.core.operations._reranker_source_rows import (
    AppliedCandidates,
    WindowCandidates,
    aspect_rows,
    with_aspect,
)
from protea.core.operations.apply_reranker_over_sources import (
    ApplyRerankerOverSourcesPayload,
    column_coverage,
    feature_matrix,
    full_booster,
    stack_of,
)
from protea.core.operations.export_reranker_dataset_from_sources import window_table
from protea.core.operations.pick_on_fitting_windows import IMAGE_KINDS, image_entry
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS, SOURCE_FEATURE_FAMILIES
from protea.core.reranker_sources.features import (
    BANDS,
    ROUTES,
    DonorColumns,
    HomologyColumns,
    SourceRows,
    SubSource,
    source_features,
)
from protea.core.reranker_sources.trainer import ParquetFeatureSequence, predict_in_batches

NAN = math.nan
WINDOW = "25beb57a-1400-4533-8b87-6c31cb8f071e"
VOTE = SubSource("homology_vote_truth", "homology_vote", "truth")
NEIGHBOUR = SubSource("nearest_neighbour_phylogenetic", "neighbor", "phylogenetic")
PRIOR = SubSource("prior_truth", "term_frequency", "truth")
STACK = (VOTE, NEIGHBOUR, PRIOR)


def _window() -> tuple[dict[str, np.ndarray], dict[str, np.ndarray]]:
    """Five candidates of two proteins, their keys and their source columns."""
    keys = {
        "accessions": np.array(["P1", "P1", "P1", "P2", "P2"], dtype=object),
        "aspects": np.array(["P", "P", "F", "P", "P"], dtype=object),
        "terms": np.array(["GO:1", "GO:2", "GO:3", "GO:1", "GO:4"], dtype=object),
        "cells": np.array(["NK:BPO", "NK:BPO", "NK:MFO", "LK:BPO", "LK:BPO"], dtype=object),
    }
    rows = SourceRows(
        sub_sources=STACK,
        calibrated=np.array(
            [[0.7, 0.4, 0.1], [0.0, 0.3, 0.2], [0.6, 0.0, 0.05], [0.2, 0.0, 0.3], [0.0, 0.5, 0.0]]
        ),
        proposed=np.array(
            [
                [True, True, True],
                [False, True, True],
                [True, False, True],
                [True, False, True],
                [False, True, False],
            ]
        ),
        raw=np.array(
            [
                [0.9, 0.5, 0.01],
                [NAN, 0.4, 0.02],
                [0.8, NAN, 0.003],
                [0.3, NAN, 0.04],
                [NAN, 0.6, NAN],
            ]
        ),
        placement_band=np.array([BANDS.index("60-90")] * 3 + [BANDS.index("none")] * 2),
        information_accretion=np.array([1.5, 0.0, 3.2, 1.5, 0.7]),
        homology={
            VOTE.label: HomologyColumns(
                identity_local=np.array([0.55, NAN, 1.0, 0.31, NAN]),
                identity_global=np.array([0.5, NAN, 1.0, 0.3, NAN]),
                bits=np.array([200.0, NAN, 650.0, 90.0, NAN]),
                evalue=np.array([1e-50, NAN, 0.0, 1e-8, NAN]),
                twin=np.array([0.0, 0.0, 1.0, 0.0, 0.0]),
                total_weight=np.array([12.0, NAN, 30.0, 4.0, NAN]),
                hits_carrying=np.array([3.0, NAN, 5.0, 1.0, NAN]),
            )
        },
        donors={
            VOTE.label: DonorColumns(
                route=np.array([ROUTES.index("experimental"), -1, ROUTES.index("reviewed"), 0, -1]),
                band=np.array([BANDS.index("30-60"), -1, BANDS.index(">90"), 0, -1]),
            ),
            NEIGHBOUR.label: DonorColumns(
                route=np.array([0, 0, -1, -1, ROUTES.index("uniref_neighbour")]),
                band=np.array([BANDS.index("<=30"), 0, -1, -1, BANDS.index("none")]),
            ),
        },
    )
    return keys, source_features(rows)


def _coded(size: int) -> CodedSideBySide:
    """Rows as an apply holds them; only their number is read here."""
    labels = tuple(s.label for s in STACK)
    return CodedSideBySide(
        proteins=np.zeros(size, np.int32),
        terms=np.arange(size, dtype=np.int32),
        aspects=np.zeros(size, np.int8),
        rows=CombinationRows(
            matrix=SourceMatrix(labels, np.zeros((size, 3)), np.ones((size, 3), bool)),
            cells=np.array(["NK:BPO"] * size, dtype=object),
            aspects=np.array(["BPO"] * size, dtype=object),
            idbar=np.zeros(size),
            best_evalue=np.full(size, np.inf),
        ),
    )


class TestTheExportedAndTheAppliedColumns:
    def test_the_trees_read_the_same_matrix_from_a_window_file_as_from_the_apply(
        self, tmp_path
    ) -> None:
        keys, features = _window()
        size = keys["terms"].size
        exported = WindowCandidates(
            window=WINDOW,
            labels=np.zeros(size, np.int8),
            fitting=np.zeros(size, bool),
            folds=np.zeros(size, np.int8),
            features=features,
            **keys,
        )
        table, _ = window_table(exported, 0)
        path = tmp_path / f"window-{WINDOW}.parquet"
        pq.write_table(table, path, row_group_size=2)
        read = ParquetFeatureSequence([path], SOURCE_FEATURE_COLUMNS).rows(np.arange(size))
        applied = AppliedCandidates(
            rows=_coded(size),
            accessions=keys["accessions"],
            terms=keys["terms"],
            features=features,
            inputs={},
        )
        matrix = feature_matrix(applied)
        assert matrix.shape == (size, len(SOURCE_FEATURE_COLUMNS))
        assert np.array_equal(read, matrix, equal_nan=True)
        coverage = column_coverage(matrix)
        assert coverage["calibrated_homology_vote"] == 1.0
        assert coverage["raw_homology_vote"] == 0.6
        assert coverage["calibrated_own_annotations"] == 0.0

    def test_an_empty_window_reads_an_empty_matrix_and_no_coverage(self) -> None:
        empty = AppliedCandidates(
            rows=_coded(0),
            accessions=np.zeros(0, dtype=object),
            terms=np.zeros(0, dtype=object),
            features={c: np.zeros(0) for c in SOURCE_FEATURE_COLUMNS},
            inputs={},
        )
        matrix = feature_matrix(empty)
        assert matrix.shape == (0, len(SOURCE_FEATURE_COLUMNS))
        assert set(column_coverage(matrix).values()) == {0.0}


class TestTheStackTheExportRead:
    def test_it_is_read_in_the_declared_order_with_each_entry(self) -> None:
        entries = [
            {"label": s.label, "source": s.source, "channel": s.channel, "kind": kind}
            for s, kind in zip(STACK, ("homology_vote", "nearest_neighbour", "prior"), strict=True)
        ]
        stack, by_label = stack_of({"recipe": {"stack": entries}})
        assert stack == STACK
        assert by_label[NEIGHBOUR.label]["kind"] == "nearest_neighbour"

    def test_weights_without_a_stack_are_refused(self) -> None:
        with pytest.raises(CalibrationRefused, match="record no stack"):
            stack_of({"recipe": {}})


class TestAReadingWithoutTruth:
    def test_it_keeps_every_row_whose_term_has_an_aspect(self) -> None:
        side = types.SimpleNamespace(aspect_of={"GO:1": "P", "GO:2": "F", "GO:3": "C"})
        codes = FitCodes()
        table = pa.table(
            {
                "protein_accession": ["P1", "P1", "P2", "P2"],
                "go_id": ["GO:1", "GO:9", "GO:2", "GO:3"],
                "score": [0.5, 0.4, 0.3, 0.2],
            }
        )
        proteins, terms, scores = aspect_rows(codes, side)(table)  # type: ignore[arg-type]
        assert [codes.proteins.values[p] for p in proteins] == ["P1", "P2", "P2"]
        assert [codes.terms.values[t] for t in terms] == ["GO:1", "GO:2", "GO:3"]
        assert scores.tolist() == [0.5, 0.3, 0.2]
        assert with_aspect(codes, side, np.zeros(0, np.int32)).size == 0  # type: ignore[arg-type]


class _Store:
    """A store of bytes by key, as the calibration store reads them."""

    def __init__(self) -> None:
        self.blobs: dict[str, bytes] = {}

    def put(self, key: str, body: bytes) -> str:
        self.blobs[key] = body
        return key

    def get(self, key: str) -> bytes:
        return self.blobs[key]


def _booster(names: list[str]) -> lgb.Booster:
    rng = np.random.default_rng(7)
    matrix = rng.random((200, len(names)))
    labels = (matrix[:, 0] > 0.5).astype(float)
    params = {"objective": "binary", "verbosity": -1, "num_threads": 1, "seed": 1}
    return lgb.train(params, lgb.Dataset(matrix, labels, feature_name=names), num_boost_round=3)


def _stored(store: _Store, booster: lgb.Booster, schema: str) -> dict:
    body = booster.model_to_string().encode()
    sha = hashlib.sha256(body).hexdigest()
    key = store.put(f"model-weights/reranker_over_sources/booster-{sha}.txt", body)
    return {
        "boosters": {"full": {"uri": key, "sha256": sha}},
        "run": {"features": {"feature_schema_sha": schema}},
    }


class TestTheFullModel:
    SCHEMA = compute_feature_schema_sha(list(SOURCE_FEATURE_FAMILIES))

    def test_it_is_read_from_the_store_and_scores_the_columns_in_order(self) -> None:
        store = _Store()
        fitted = _booster(list(SOURCE_FEATURE_COLUMNS))
        booster = full_booster(store, _stored(store, fitted, self.SCHEMA))
        matrix = np.random.default_rng(3).random((50, len(SOURCE_FEATURE_COLUMNS)))
        assert np.array_equal(predict_in_batches(booster, matrix), fitted.predict(matrix))

    def test_a_model_of_another_schema_or_other_columns_is_refused(self) -> None:
        store = _Store()
        fitted = _booster(list(SOURCE_FEATURE_COLUMNS))
        with pytest.raises(CalibrationRefused, match="feature schema"):
            full_booster(store, _stored(store, fitted, "0" * 64))
        shuffled = _booster(list(reversed(SOURCE_FEATURE_COLUMNS)))
        with pytest.raises(CalibrationRefused, match="in order"):
            full_booster(store, _stored(store, shuffled, self.SCHEMA))


class TestThePayload:
    def test_it_names_the_windows_information_accretion_set(self) -> None:
        body = {
            "calibration_weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438",
            "evaluation_set_id": WINDOW,
            "inputs": {VOTE.label: "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"},
        }
        with pytest.raises(ValueError, match="information_accretion_set_id"):
            ApplyRerankerOverSourcesPayload.model_validate(body)
        payload = ApplyRerankerOverSourcesPayload.model_validate(
            {**body, "information_accretion_set_id": "d5094129-a02c-4e2d-a15d-43904ae40d46"}
        )
        assert payload.fitting_window_check is False


class TestThePickOnTheFittingWindows:
    def test_the_trees_image_is_their_one_output(self) -> None:
        assert "reranker_over_sources" in IMAGE_KINDS
        document = {"kind": "reranker_over_sources", "cells": {"NK:BPO": {}}, "recipe": {}}
        candidate = ChoiceCandidate.model_validate(
            {"label": "lambdarank", "weights_id": "6ab4cbfd-711d-432f-be6c-2ad1738cd438"}
        )
        entry, label = image_entry(document, candidate)
        assert entry["cells"] == {"NK:BPO": {}} and label is None
