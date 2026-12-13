"""The export and the fit of the trees over the sources: their pure parts.

The codes of the categorical columns, the cell maps fitted out of fold, the stack's
sub-sources and the sources they feed, an export's window file, the fit's payload and
the run record the reranker registry imports without protea-reranker-lab.
"""

from __future__ import annotations

import importlib
import sys
import types

import numpy as np
import pytest
from protea_contracts import compute_feature_schema_sha

from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import SourceDeclaration
from protea.core.operations._reranker_source_rows import (
    DECLARED_KINDS,
    KIND_SOURCES,
    WindowCandidates,
    stack_sub_sources,
)
from protea.core.operations.export_reranker_dataset_from_sources import (
    KEY_COLUMNS,
    ExportRerankerDatasetPayload,
    window_table,
)
from protea.core.operations.fit_reranker_over_sources import (
    FitRerankerOverSourcesPayload,
    run_record,
)
from protea.core.reranker_sources.cells import POOLED, cell_maps_out_of_fold, fit_cell_maps
from protea.core.reranker_sources.columns import (
    SOURCE_CATEGORICAL_COLUMNS,
    SOURCE_FEATURE_COLUMNS,
    SOURCE_FEATURE_FAMILIES,
    declared_absent_source_fields,
)
from protea.core.reranker_sources.encoding import (
    CATEGORY_VALUES,
    UnknownCategory,
    as_floats,
    category_record,
    coded,
)

WINDOWS = ("b11eb87a-8343-4821-8c7c-c096813849fe", "f770d954-6f0e-410f-9588-99b4bd060cfb")
SET = "abe9ddb0-f33d-42fb-8c4c-2f4ab42a6977"


def _declaration(label: str, kind: str, channel: str | None = "truth") -> SourceDeclaration:
    return SourceDeclaration.model_validate(
        {
            "label": label,
            "kind": kind,
            "channel": channel,
            "fit_inputs": {"out_of_fold_weights_id": SET, "label_in_weights": label},
        }
    )


class TestTheCategoricalCodes:
    def test_each_categorical_column_has_its_declared_values(self) -> None:
        assert tuple(CATEGORY_VALUES) == SOURCE_CATEGORICAL_COLUMNS
        assert CATEGORY_VALUES["donor_route"][-1] == "no_donor"
        assert CATEGORY_VALUES["channel_own_annotations"][-1] == "recipe_channels"
        assert category_record()["donor_identity_band"] == list(
            CATEGORY_VALUES["donor_identity_band"]
        )

    def test_a_value_reads_its_position_and_none_reads_nan(self) -> None:
        values = np.array(["reviewed", None, "no_donor"], dtype=object)
        found = coded("donor_route", values)
        routes = CATEGORY_VALUES["donor_route"]
        assert found[0] == routes.index("reviewed") and found[2] == routes.index("no_donor")
        assert np.isnan(found[1])

    def test_an_unknown_value_is_refused(self) -> None:
        with pytest.raises(UnknownCategory, match="donor_route holds 'elsewhere'"):
            coded("donor_route", np.array(["elsewhere"], dtype=object))

    def test_every_column_reads_as_floats_in_the_schema_order(self) -> None:
        absent = {c: np.array([v, v]) for c, v in declared_absent_source_fields().items()}
        floats = as_floats(absent)
        assert list(floats) == list(SOURCE_FEATURE_COLUMNS)
        assert all(np.isnan(v).all() and v.dtype == np.float64 for v in floats.values())


class TestTheCellMaps:
    def _rows(self, seed: int = 0) -> dict[str, np.ndarray]:
        rng = np.random.default_rng(seed)
        size = 2000
        scores = rng.normal(size=size)
        return {
            "scores": scores,
            "labels": (scores + rng.normal(scale=1.0, size=size) > 1.0).astype(np.float64),
            "cells": np.array(["nk-mf", "pk-bp"], dtype=object)[rng.integers(0, 2, size)],
            "folds": rng.integers(0, 5, size),
            "fitting": rng.random(size) > 0.1,
        }

    def test_a_score_maps_into_a_probability_per_cell(self) -> None:
        rows = self._rows()
        maps = fit_cell_maps(rows["scores"], rows["labels"], rows["cells"])
        assert set(maps.maps) == {"nk-mf", "pk-bp", POOLED}
        mapped = maps(rows["scores"], rows["cells"])
        assert np.all((mapped >= 0) & (mapped <= 1))
        unseen = maps(np.array([0.3]), np.array(["lk-cc"], dtype=object))
        assert unseen[0] == maps.maps[POOLED](np.array([0.3]))[0]

    def test_a_folds_labels_do_not_move_its_mapped_scores(self) -> None:
        rows = self._rows()
        flipped = np.where(rows["folds"] == 2, 1.0 - rows["labels"], rows["labels"])
        args = (rows["cells"], rows["folds"], rows["fitting"], 5)
        _, before = cell_maps_out_of_fold(rows["scores"], rows["labels"], *args)
        _, after = cell_maps_out_of_fold(rows["scores"], flipped, *args)
        fold = rows["folds"] == 2
        assert np.array_equal(before[fold], after[fold])
        assert not np.array_equal(before[~fold], after[~fold])


class TestTheStackAndTheSourcesItFeeds:
    def test_each_kind_feeds_its_first_source_by_default(self) -> None:
        declared = [
            _declaration("own", "own_annotations", "recipe_channels"),
            _declaration("vote", "homology_vote"),
            _declaration("near", "nearest_neighbour", "curated"),
            _declaration("prior", "prior"),
        ]
        stack = stack_sub_sources(declared, {})
        assert [(s.label, s.source, s.channel) for s in stack] == [
            ("own", "own_annotations", "recipe_channels"),
            ("vote", "homology_vote", "truth"),
            ("near", "neighbor", "curated"),
            ("prior", "term_frequency", "truth"),
        ]

    def test_a_named_source_is_read_and_a_head_must_name_one(self) -> None:
        assert DECLARED_KINDS == {"supervised_head", "world_model"}
        head = _declaration("head", "supervised_head")
        with pytest.raises(CalibrationRefused, match="names no source it feeds"):
            stack_sub_sources([head], {})
        stack = stack_sub_sources([head], {"head": "head_multilayer_perceptron"})
        assert stack[0].source == "head_multilayer_perceptron"

    def test_a_world_model_sub_source_feeds_no_source_of_the_contract_yet(self) -> None:
        world = _declaration("world", "world_model")
        with pytest.raises(CalibrationRefused, match="names no source it feeds"):
            stack_sub_sources([world], {})
        with pytest.raises(CalibrationRefused, match="cannot feed"):
            stack_sub_sources([world], {"world": "head_multilayer_perceptron"})

    def test_a_source_the_kind_cannot_feed_and_an_unknown_label_are_refused(self) -> None:
        vote = _declaration("vote", "homology_vote")
        with pytest.raises(CalibrationRefused, match="cannot feed 'neighbor'"):
            stack_sub_sources([vote], {"vote": "neighbor"})
        with pytest.raises(CalibrationRefused, match="no sub-source has"):
            stack_sub_sources([vote], {"absent": "neighbor"})

    def test_every_kind_feeds_sources_of_the_contract(self) -> None:
        sources = {
            c.removeprefix("calibrated_")
            for c in SOURCE_FEATURE_COLUMNS
            if c.startswith("calibrated_")
        }
        assert {s for kinds in KIND_SOURCES.values() for s in kinds} <= sources

    def test_the_export_reads_its_stack_as_a_calibrated_maximum(self) -> None:
        payload = ExportRerankerDatasetPayload.model_validate(
            {
                "name": "stack",
                "fitting_windows": list(WINDOWS),
                "sub_sources": [
                    _declaration("vote", "homology_vote").model_dump(exclude_none=True)
                ],
                "folds": {"count": 5, "seed": "ladder-folds-1"},
                "information_accretion_set_ids": {w: SET for w in WINDOWS},
                "feature_sources": {"vote": "homology_vote"},
            }
        )
        stack = payload.stack()
        assert stack.rule == "calibrated_maximum"
        assert [s.label for s in stack.sub_sources] == ["vote"]


class TestAWindowFile:
    def test_its_groups_run_per_protein_and_aspect_and_its_columns_are_floats(self) -> None:
        absent = declared_absent_source_fields()
        size = 5
        found = WindowCandidates(
            window=WINDOWS[0],
            accessions=np.array(["P1", "P1", "P1", "P2", "P2"], dtype=object),
            aspects=np.array(["bpo", "bpo", "mfo", "bpo", "bpo"], dtype=object),
            terms=np.array(["GO:1", "GO:2", "GO:3", "GO:1", "GO:4"], dtype=object),
            cells=np.array(["nk-bpo"] * size, dtype=object),
            labels=np.array([1, 0, 0, 0, 1], dtype=np.int8),
            fitting=np.array([True, True, False, True, True]),
            folds=np.array([3, 3, 3, 1, 1], dtype=np.int8),
            features={c: np.array([v] * size) for c, v in absent.items()},
        )
        table, groups = window_table(found, 10)
        assert groups == 3
        assert table.column_names == [*KEY_COLUMNS, *SOURCE_FEATURE_COLUMNS]
        assert table["group"].to_pylist() == [10, 10, 11, 12, 12]
        assert table["donor_route"].type == "double"


class TestTheFitsPayloadAndItsRunRecord:
    PREFIX = "reranker-over-sources/211/" + "a" * 64

    def test_the_dataset_is_an_exports_prefix(self) -> None:
        payload = FitRerankerOverSourcesPayload.model_validate(
            {"name": "trees", "dataset": self.PREFIX + "/", "objective": "lambdarank"}
        )
        assert payload.dataset == self.PREFIX
        with pytest.raises(ValueError, match="export's prefix"):
            FitRerankerOverSourcesPayload.model_validate(
                {"name": "trees", "dataset": "head-training/211/abc", "objective": "binary"}
            )

    def test_the_registry_imports_its_sha_without_the_laboratory(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fitted = types.SimpleNamespace(
            describe=lambda c: {"leaves": 15, "minimum_leaf": 20, "rounds": 7},
            nested=types.SimpleNamespace(full_choice=None),
            record=lambda: {"feature_importance": {"maximum_calibrated": 1.0}},
        )
        payload = FitRerankerOverSourcesPayload.model_validate(
            {"name": "trees", "dataset": self.PREFIX, "objective": "binary"}
        )
        manifest = {"name": "stack", "instance": {"ontology_snapshot_id": SET}}
        run = run_record(payload, manifest, fitted, 12)  # type: ignore[arg-type]
        families = list(SOURCE_FEATURE_FAMILIES)
        assert run["features"]["feature_schema_sha"] == compute_feature_schema_sha(families)
        monkeypatch.setitem(sys.modules, "protea_reranker_lab", None)
        router = importlib.reload(importlib.import_module("protea.api.routers.reranker_models"))
        assert router._compute_feature_schema_sha(run) == run["features"]["feature_schema_sha"]
