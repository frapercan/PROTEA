"""The nested trees over the sources: both objectives, nested folds, streamed or in memory.

The inner losses are checked against LightGBM's own metrics, the nesting by flipping the
labels of one fold (its out-of-fold scores and its choice must not move), and the
streamed trainer (the columns read from parquet files one row group at a time) against
the same fit read from an array.
"""

from __future__ import annotations

from pathlib import Path

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.own_annotation_ranker.fit import log_loss
from protea.core.reranker_sources.trainer import (
    GRID,
    NDCG_DEPTH,
    OBJECTIVES,
    GridPoint,
    ParquetFeatureSequence,
    TreeRows,
    TreeSearch,
    fit_steps,
    fit_trees,
    held_groups,
    one_minus_ndcg,
    parameters,
)

NAMES = ("signal", "second", "noise", "code")
SMALL_GRID = (GridPoint(4, 5), GridPoint(8, 10))


def _columns(seed: int = 0, proteins: int = 150, candidates: int = 8) -> dict[str, np.ndarray]:
    """Two aspects per protein, ``candidates`` rows per (protein, aspect), folds by protein."""
    rng = np.random.default_rng(seed)
    groups = np.repeat(np.arange(proteins * 2), candidates)
    protein = groups // 2
    size = groups.size
    features = rng.normal(size=(size, len(NAMES)))
    features[:, 3] = rng.integers(0, 3, size)
    signal = features[:, 0] + 0.5 * features[:, 1] + 0.3 * (features[:, 3] == 2)
    labels = (signal + rng.normal(scale=0.6, size=size) > 1.0).astype(np.float64)
    return {
        "features": features,
        "labels": labels,
        "folds": protein % 5,
        "groups": groups,
        "fitting": rng.random(size) > 0.1,
    }


def _rows(columns: dict[str, np.ndarray], features: object = None) -> TreeRows:
    return TreeRows(
        features=columns["features"] if features is None else features,
        labels=columns["labels"],
        folds=columns["folds"],
        groups=columns["groups"],
        fitting=columns["fitting"],
        feature_names=NAMES,
        categorical=("code",),
    )


def _fit(rows: TreeRows, objective: str):
    return fit_trees(rows, objective, 5, TreeSearch(SMALL_GRID, 5, 40))


class TestTheDeclaredTrainer:
    def test_the_grid_is_leaves_by_minimum_leaf_in_order(self) -> None:
        assert [(p.leaves, p.minimum_leaf) for p in GRID] == [
            (15, 20),
            (15, 100),
            (31, 20),
            (31, 100),
            (63, 20),
            (63, 100),
        ]

    def test_each_objective_adds_its_parameters(self) -> None:
        assert OBJECTIVES == ("binary", "lambdarank")
        assert parameters("binary")["objective"] == "binary"
        ranked = parameters("lambdarank")
        assert ranked["label_gain"] == [0, 1]
        assert ranked["lambdarank_truncation_level"] == NDCG_DEPTH == 30
        assert parameters("binary")["learning_rate"] == 0.05
        point = GRID[-1].parameters("binary")
        assert (point["num_leaves"], point["min_data_in_leaf"]) == (63, 100)

    def test_an_unknown_objective_is_refused(self) -> None:
        with pytest.raises(ValueError, match="unknown objective"):
            parameters("multiclass")
        with pytest.raises(ValueError, match="unknown objective"):
            fit_trees(_rows(_columns()), "regression", 5, TreeSearch(SMALL_GRID))


class TestTheInnerLossesAreLightGBMsOwn:
    def _held(self) -> tuple[dict[str, np.ndarray], np.ndarray, dict[str, np.ndarray]]:
        columns = _columns(seed=3)
        train = columns["folds"] != 0
        held = ~train
        return columns, train, {k: v[held] for k, v in columns.items()}

    def test_one_minus_ndcg_is_lightgbms_ndcg_at_the_depth(self) -> None:
        columns, train, held = self._held()
        params = {**parameters("lambdarank"), "metric": "ndcg", "eval_at": [NDCG_DEPTH]}
        sizes = lambda g: np.unique(g, return_counts=True)[1]  # noqa: E731
        train_set = lgb.Dataset(
            columns["features"][train],
            columns["labels"][train],
            group=sizes(columns["groups"][train]),
        )
        valid = lgb.Dataset(
            held["features"], held["labels"], group=sizes(held["groups"]), reference=train_set
        )
        booster = lgb.train(
            {**params, "num_leaves": 4},
            train_set,
            15,
            valid_sets=[valid],
            keep_training_booster=True,
        )
        lightgbm_ndcg = booster.eval_valid()[0][2]
        mine = one_minus_ndcg(
            held_groups(held["labels"], held["groups"]), booster.predict(held["features"])
        )
        assert 1.0 - mine == pytest.approx(lightgbm_ndcg, abs=1e-12)

    def test_log_loss_is_lightgbms_binary_log_loss(self) -> None:
        columns, train, held = self._held()
        params = {**parameters("binary"), "metric": "binary_logloss", "num_leaves": 4}
        train_set = lgb.Dataset(columns["features"][train], columns["labels"][train])
        valid = lgb.Dataset(held["features"], held["labels"], reference=train_set)
        booster = lgb.train(params, train_set, 15, valid_sets=[valid], keep_training_booster=True)
        assert log_loss(held["labels"], booster.predict(held["features"])) == pytest.approx(
            booster.eval_valid()[0][2], rel=1e-12
        )

    def test_a_group_without_a_positive_reads_one_and_ties_keep_row_order(self) -> None:
        held = held_groups(np.array([0.0, 1.0, 0.0, 0.0]), np.array([7, 7, 9, 9]))
        assert held.groups == 2
        # The tied positive keeps its place, second: DCG 1/log2(3) against an ideal 1.
        loss = one_minus_ndcg(held, np.array([0.5, 0.5, 0.9, 0.1]))
        assert loss == pytest.approx(1.0 - (1.0 / np.log2(3.0) + 1.0) / 2.0, abs=1e-15)


@pytest.mark.parametrize("objective", OBJECTIVES)
class TestTheNestedFit:
    def test_every_row_is_scored_out_of_fold_and_recorded(self, objective: str) -> None:
        rows = _rows(_columns())
        fitted = _fit(rows, objective)
        assert fitted.out_of_fold.shape == (rows.size,)
        assert np.all(np.isfinite(fitted.out_of_fold))
        if objective == "binary":
            assert np.all((fitted.out_of_fold > 0) & (fitted.out_of_fold < 1))
        record = fitted.record()
        assert record["objective"] == objective
        assert record["grid"] == [p.document() for p in SMALL_GRID]
        # The search the fit made, not the platform's: a patience of 5, at most 40 rounds.
        assert (record["patience"], record["maximum_rounds"]) == (5, 40)
        assert [f["fold"] for f in record["outer_folds"]] == [0, 1, 2, 3, 4]
        assert record["full"]["rows"] == int(rows.fitting.sum())
        assert set(record["inner_curves"]) == {"0", "1"}
        assert len(record["inner_curves"]["0"]) == 5  # one curve per outer fold
        assert set(record["feature_importance"]) == set(NAMES)

    def test_the_fit_reports_each_curve_and_each_fold_and_moves_nothing(
        self, objective: str
    ) -> None:
        rows = _rows(_columns())
        reported: list[tuple[str, dict]] = []
        fitted = fit_trees(
            rows,
            objective,
            5,
            TreeSearch(SMALL_GRID, 5, 40),
            progress=lambda name, fields: reported.append((name, fields)),
        )
        steps = fit_steps(SMALL_GRID, 5)
        assert steps == len(SMALL_GRID) + 5 + 1
        assert [name for name, _ in reported] == ["curve"] * len(SMALL_GRID) + ["fold"] * 5
        assert [fields["step"] for _, fields in reported] == list(range(1, steps))
        assert all(fields["steps"] == steps for _, fields in reported)
        for point, (_, fields) in enumerate(reported[: len(SMALL_GRID)]):
            assert fields["point"] == point
            assert fields["rounds"] == fitted.curves[point].shape[1]
            assert {k: fields[k] for k in ("leaves", "minimum_leaf")} == (
                SMALL_GRID[point].document()
            )
        folds = zip(fitted.nested.fold_fits, reported[len(SMALL_GRID) :], strict=True)
        for fit, (_, fields) in folds:
            assert fields["fold"] == fit.fold
            assert fields["training_rows"] == fit.training_rows
            assert {k: fields[k] for k in ("leaves", "minimum_leaf", "rounds")} == (
                fitted.describe(fit.choice)
            )
        silent = _fit(rows, objective)
        assert np.array_equal(fitted.out_of_fold, silent.out_of_fold)
        assert fitted.full.model_to_string() == silent.full.model_to_string()

    def test_a_refit_gives_the_same_scores_and_model(self, objective: str) -> None:
        first, second = _fit(_rows(_columns()), objective), _fit(_rows(_columns()), objective)
        assert np.array_equal(first.out_of_fold, second.out_of_fold)
        assert first.full.model_to_string() == second.full.model_to_string()

    def test_a_folds_labels_move_neither_its_scores_nor_its_choice(self, objective: str) -> None:
        columns = _columns()
        flipped = dict(
            columns,
            labels=np.where(columns["folds"] == 0, 1.0 - columns["labels"], columns["labels"]),
        )
        before, after = _fit(_rows(columns), objective), _fit(_rows(flipped), objective)
        fold = columns["folds"] == 0
        assert np.array_equal(before.out_of_fold[fold], after.out_of_fold[fold])
        assert before.nested.fold_fits[0].choice == after.nested.fold_fits[0].choice
        assert not np.array_equal(before.out_of_fold[~fold], after.out_of_fold[~fold])


class TestTheStreamedTrainer:
    def _files(self, tmp_path: Path, columns: dict[str, np.ndarray]) -> list[Path]:
        """The columns in two files, split at a group's edge, in row groups of 100 rows."""
        split = int(np.flatnonzero(columns["groups"] == 150)[0])
        paths = []
        for at, (start, stop) in enumerate(((0, split), (split, columns["labels"].size))):
            table = pa.table({n: columns["features"][start:stop, i] for i, n in enumerate(NAMES)})
            path = tmp_path / f"part-{at}.parquet"
            pq.write_table(table, path, row_group_size=100)
            paths.append(path)
        return paths

    def test_the_sequence_reads_the_files_as_one_matrix(self, tmp_path: Path) -> None:
        columns = _columns()
        matrix = columns["features"]
        sequence = ParquetFeatureSequence(self._files(tmp_path, columns), NAMES)
        assert len(sequence) == matrix.shape[0]
        assert np.array_equal(sequence[95:2305], matrix[95:2305])
        picked = np.array([2399, 0, 1250, 101, 1250, 7])
        assert np.array_equal(sequence[picked], matrix[picked])
        assert np.array_equal(sequence[-1], matrix[-1])
        with pytest.raises(IndexError):
            sequence[np.array([matrix.shape[0]])]
        with pytest.raises(ValueError, match="at least one"):
            ParquetFeatureSequence([], NAMES)

    @pytest.mark.parametrize("objective", OBJECTIVES)
    def test_the_streamed_fit_is_the_fit_in_memory(self, tmp_path: Path, objective: str) -> None:
        columns = _columns()
        sequence = ParquetFeatureSequence(self._files(tmp_path, columns), NAMES)
        streamed, in_memory = (
            _fit(_rows(columns, sequence), objective),
            _fit(_rows(columns), objective),
        )
        assert np.array_equal(streamed.out_of_fold, in_memory.out_of_fold)
        assert streamed.full.model_to_string() == in_memory.full.model_to_string()


class TestRowsThatCannotBeFittedAreRefused:
    def test_a_fold_without_a_fitting_row(self) -> None:
        columns = _columns()
        columns["fitting"] = columns["fitting"] & (columns["folds"] != 2)
        with pytest.raises(ValueError, match=r"folds \[2\] hold no fitting row"):
            fit_trees(_rows(columns), "binary", 5, TreeSearch(SMALL_GRID))

    def test_a_group_split_in_two_runs(self) -> None:
        columns = _columns()
        columns["groups"] = columns["groups"].copy()
        columns["groups"][-1] = 0
        columns["folds"] = columns["folds"].copy()
        columns["folds"][-1] = 0
        with pytest.raises(ValueError, match="not contiguous"):
            _rows(columns)

    def test_a_group_across_two_folds(self) -> None:
        columns = _columns()
        columns["folds"] = columns["folds"].copy()
        columns["folds"][1] = (columns["folds"][1] + 1) % 5
        with pytest.raises(ValueError, match="more than one fold"):
            _rows(columns)

    def test_a_column_without_a_value_per_row(self) -> None:
        columns = _columns()
        columns["labels"] = columns["labels"][:-1]
        with pytest.raises(ValueError, match="labels holds no value per row"):
            _rows(columns)

    def test_a_categorical_column_outside_the_columns(self) -> None:
        columns = _columns()
        with pytest.raises(ValueError, match="categorical column"):
            TreeRows(
                features=columns["features"],
                labels=columns["labels"],
                folds=columns["folds"],
                groups=columns["groups"],
                fitting=columns["fitting"],
                feature_names=NAMES,
                categorical=("absent",),
            )
