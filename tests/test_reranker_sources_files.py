"""The trees over the sources as files: a fit written by the cluster stage and read back,
an export read from a folder, and the checks that hold a fit to the export it names.

A fit is read back exactly as it was written: every model text, curve, choice and
out-of-fold score, so the record the platform's document copies is the fit's own. The
cluster entry fits a synthetic export with the platform's code, and the platform holds that
fit to the export: a fit of another export, objective, search, LightGBM, rows, folds or
scores is refused, and so is a folder whose files are not the ones its record names. The
search is a small one here, put in place of the platform's where the code reads it.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from protea.core.code_revision import dependency_revisions
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations.fit_reranker_over_sources import (
    FitRerankerOverSourcesPayload,
    trees_of,
)
from protea.core.own_annotation_ranker.fit import Candidate
from protea.core.reranker_sources import files, train
from protea.core.reranker_sources.columns import (
    SOURCE_CATEGORICAL_COLUMNS,
    SOURCE_FEATURE_COLUMNS,
)
from protea.core.reranker_sources.encoding import category_record
from protea.core.reranker_sources.files import (
    FITTED_RECORD,
    KEY_COLUMNS,
    MANIFEST,
    FilesRefused,
    export_paths,
    held_to_the_export,
    read_export_manifest,
    read_fitted,
    tree_rows,
    write_fitted,
)
from protea.core.reranker_sources.trainer import (
    SEARCH,
    GridPoint,
    TreeFit,
    TreeRows,
    TreeSearch,
    fit_trees,
)

NAMES = ("signal", "second", "noise", "code")
SMALL = TreeSearch((GridPoint(4, 5), GridPoint(8, 10)), 5, 40)
OBJECTIVES = ("binary", "lambdarank")
FOLD_ASSIGNMENT = {"count": 5, "seed": 7, "digest": "d" * 64}
PROVENANCE = {
    "export": {"manifest_sha256": "a" * 64, "fold_assignment": FOLD_ASSIGNMENT},
    "revision": "test",
    "environment": {"lightgbm": lgb.__version__},
    "seconds": 1.0,
}


@pytest.fixture
def small_search(monkeypatch: pytest.MonkeyPatch) -> TreeSearch:
    """The small search in place of the platform's, where the stage and the checks read it."""
    monkeypatch.setattr(files, "SEARCH", SMALL)
    monkeypatch.setattr(train, "SEARCH", SMALL)
    return SMALL


def _rows(seed: int = 0, proteins: int = 150, candidates: int = 8) -> TreeRows:
    """Two aspects per protein, ``candidates`` rows per (protein, aspect), folds by protein."""
    rng = np.random.default_rng(seed)
    groups = np.repeat(np.arange(proteins * 2), candidates)
    features = rng.normal(size=(groups.size, len(NAMES)))
    features[:, 3] = rng.integers(0, 3, groups.size)
    signal = features[:, 0] + 0.5 * features[:, 1] + 0.3 * (features[:, 3] == 2)
    labels = (signal + rng.normal(scale=0.6, size=groups.size) > 1.0).astype(np.float64)
    return TreeRows(
        features=features,
        labels=labels,
        folds=(groups // 2) % 5,
        groups=groups,
        fitting=rng.random(groups.size) > 0.1,
        feature_names=NAMES,
        categorical=("code",),
    )


def _written(fitted: TreeFit, folder: Path) -> str:
    write_fitted(fitted, folder, PROVENANCE)
    return hashlib.sha256((folder / FITTED_RECORD).read_bytes()).hexdigest()


def _texts(fitted: TreeFit) -> list[str]:
    nested = fitted.nested
    return [fit.model.model_to_string() for fit in nested.fold_fits] + [
        nested.full_model.model_to_string()
    ]


def _selection(fitted: TreeFit) -> tuple[Any, ...]:
    nested = fitted.nested
    folds = tuple(
        (f.fold, f.choice, f.training_folds, f.training_rows, f.curve, f.rescale, f.candidates)
        for f in nested.fold_fits
    )
    return (
        folds,
        nested.full_choice,
        nested.full_rows,
        nested.pooled_curve,
        nested.full_rescale,
        nested.candidates,
        nested.full_candidates,
        fitted.search,
    )


@pytest.mark.parametrize("objective", OBJECTIVES)
def test_a_fit_is_read_back_as_it_was_written(objective: str, tmp_path: Path) -> None:
    rows = _rows()
    fitted = fit_trees(rows, objective, 5, SMALL)
    back, record = read_fitted(tmp_path, _written(fitted, tmp_path))
    assert back.record() == fitted.record()
    assert _texts(back) == _texts(fitted)
    assert _selection(back) == _selection(fitted)
    assert np.array_equal(back.out_of_fold, fitted.out_of_fold, equal_nan=True)
    assert all(np.array_equal(back.curves[p], fitted.curves[p]) for p in fitted.curves)
    features = np.asarray(rows.features)
    assert np.array_equal(back.full.predict(features), fitted.full.predict(features))
    assert record["search"] == files.search_document(SMALL)
    assert record["rows"] == rows.size


def test_a_folder_is_written_once(tmp_path: Path) -> None:
    fitted = fit_trees(_rows(), "binary", 5, SMALL)
    _written(fitted, tmp_path)
    with pytest.raises(FilesRefused, match="written once"):
        write_fitted(fitted, tmp_path, PROVENANCE)


def test_a_folder_whose_files_are_not_its_records_is_refused(tmp_path: Path) -> None:
    sha = _written(fit_trees(_rows(), "binary", 5, SMALL), tmp_path)
    with pytest.raises(FilesRefused, match="hashes to"):
        read_fitted(tmp_path, "0" * 64)
    scores = tmp_path / "out-of-fold.npy"
    body = bytearray(scores.read_bytes())
    body[-1] ^= 1
    scores.write_bytes(bytes(body))
    with pytest.raises(FilesRefused, match="out-of-fold.npy .* is not the file its record"):
        read_fitted(tmp_path, sha)
    body[-1] ^= 1
    scores.write_bytes(bytes(body))
    (tmp_path / "models" / "full.txt").unlink()
    with pytest.raises(FilesRefused, match="lacks models/full.txt"):
        read_fitted(tmp_path, sha)


@pytest.fixture
def held(tmp_path: Path, small_search: TreeSearch) -> tuple[TreeFit, dict[str, Any], TreeRows]:
    """A binary fit read back from its folder, its record and the rows it was fitted on."""
    rows = _rows()
    fitted = fit_trees(rows, "binary", 5, small_search)
    back, record = read_fitted(tmp_path, _written(fitted, tmp_path))
    return back, record, rows


EXPORT = {"manifest_sha256": "a" * 64, "objective": "binary", "fold_assignment": FOLD_ASSIGNMENT}


def test_a_fit_holds_to_its_export(held: tuple[TreeFit, dict[str, Any], TreeRows]) -> None:
    fitted, record, rows = held
    checked = held_to_the_export(fitted, record, rows, EXPORT)
    per_fold = [min(files.REPRODUCED_ROWS, int(np.sum(rows.folds == f))) for f in range(5)]
    assert checked == {"reproduced_rows": sum(per_fold), "largest_gap": 0.0}


def _scores_off(gap: float) -> Any:
    def changed(fitted: TreeFit) -> TreeFit:
        return dataclasses.replace(fitted, out_of_fold=fitted.out_of_fold + gap)

    return changed


def _first_fold(fitted: TreeFit, **changes: Any) -> TreeFit:
    """``fitted`` with its first outer fold's fit changed."""
    nested = fitted.nested
    first, *rest = nested.fold_fits
    fits = (dataclasses.replace(first, **changes), *rest)
    return dataclasses.replace(fitted, nested=dataclasses.replace(nested, fold_fits=fits))


def _another_point(fitted: TreeFit) -> TreeFit:
    choice = fitted.nested.fold_fits[0].choice
    return _first_fold(fitted, choice=Candidate(1 - choice.point, choice.rounds))


def _other_rounds(fitted: TreeFit) -> TreeFit:
    choice = fitted.nested.fold_fits[0].choice
    return _first_fold(fitted, choice=Candidate(choice.point, choice.rounds + 1))


def _another_training_fold(fitted: TreeFit) -> TreeFit:
    first = fitted.nested.fold_fits[0]
    return _first_fold(fitted, training_folds=first.training_folds[:-1])


def _a_missing_score(fitted: TreeFit) -> TreeFit:
    scores = fitted.out_of_fold.copy()
    scores[0] = np.nan
    return dataclasses.replace(fitted, out_of_fold=scores)


def _other_fitting_rows(rows: TreeRows) -> TreeRows:
    fitting = np.asarray(rows.fitting).copy()
    fitting[np.flatnonzero(fitting)[0]] = False
    return dataclasses.replace(rows, fitting=fitting)


@pytest.mark.parametrize(
    ("change", "match"),
    [
        pytest.param({"export": {"manifest_sha256": "b" * 64}}, "manifest_sha256", id="export"),
        pytest.param({"export": {"objective": "lambdarank"}}, "objective", id="objective"),
        pytest.param(
            {"export": {"fold_assignment": {**FOLD_ASSIGNMENT, "digest": "e" * 64}}},
            "fold_assignment",
            id="fold-assignment",
        ),
        pytest.param({"record": {"folds": {"count": 4}}}, "folds", id="fold-count"),
        # A record of an objective this code does not fit is refused, not raised.
        pytest.param({"record": {"objective": "regression"}}, "objective", id="unknown-objective"),
        pytest.param({"record": {"environment": "unnamed"}}, "record \\(", id="no-environment"),
        pytest.param({"record": {"search": {"patience": 6}}}, "search", id="search"),
        pytest.param({"record": {"parameters": {"num_threads": 4}}}, "parameters", id="params"),
        pytest.param({"record": {"environment": {"lightgbm": "0.1"}}}, "lightgbm", id="lgbm"),
        pytest.param({"record": {"rows": 1}}, "rows", id="rows"),
        pytest.param({"rows": _other_fitting_rows}, "trained on other rows", id="fitting"),
        pytest.param({"fit": _a_missing_score}, "not the rows the folds hold", id="missing"),
        pytest.param({"fit": _scores_off(1e-6)}, "not its models'", id="scores"),
        pytest.param({"fit": _scores_off(1e-8)}, "not its models'", id="scores-near"),
        pytest.param({"fit": _another_training_fold}, "outer folds", id="training-folds"),
        pytest.param({"fit": _another_point}, "num_leaves", id="grid-point"),
        pytest.param({"fit": _other_rounds}, "num_iterations", id="rounds"),
    ],
)
def test_a_fit_that_is_not_the_exports_is_refused(
    change: dict[str, Any], match: str, held: tuple[TreeFit, dict[str, Any], TreeRows]
) -> None:
    fitted, record, rows = held
    record = json.loads(json.dumps(record))
    for key, value in change.get("record", {}).items():
        record[key] = {**record[key], **value} if isinstance(value, dict) else value
    export = {**EXPORT, **change.get("export", {})}
    rows = change["rows"](rows) if "rows" in change else rows
    fitted = change["fit"](fitted) if "fit" in change else fitted
    with pytest.raises(FilesRefused, match=match):
        held_to_the_export(fitted, record, rows, export)


def test_scores_within_the_tolerance_hold(held: tuple[TreeFit, dict[str, Any], TreeRows]) -> None:
    fitted, record, rows = held
    checked = held_to_the_export(_scores_off(1e-10)(fitted), record, rows, EXPORT)
    assert 0.0 < checked["largest_gap"] <= files.REPRODUCED_TOLERANCE


def test_a_sibling_package_at_another_commit_is_refused(
    held: tuple[TreeFit, dict[str, Any], TreeRows], monkeypatch: pytest.MonkeyPatch
) -> None:
    """protea-contracts gives the columns and the categories: a fit made with another commit
    of it is refused when both environments name their commit, and holds when they agree or
    when only one side names a package."""
    fitted, record, rows = held
    monkeypatch.setattr(files, "dependency_revisions", lambda: {"protea-contracts": "a" * 40})
    for siblings, holds in (
        ({"protea-contracts": "a" * 40}, True),
        ({"protea-method": "b" * 40}, True),
        ({"protea-contracts": "b" * 40}, False),
    ):
        named = {**record, "environment": {**record["environment"], "sibling_revisions": siblings}}
        if holds:
            held_to_the_export(fitted, named, rows, EXPORT)
        else:
            with pytest.raises(FilesRefused, match="protea-contracts"):
                held_to_the_export(fitted, named, rows, EXPORT)


def test_models_over_other_categorical_columns_are_refused(
    tmp_path: Path, small_search: TreeSearch
) -> None:
    """The record cannot say which columns the trees split as categories: the models do."""
    rows = _rows()
    plain = fit_trees(dataclasses.replace(rows, categorical=()), "binary", 5, small_search)
    fitted, record = read_fitted(tmp_path, _written(plain, tmp_path))
    with pytest.raises(FilesRefused, match="categorical_feature"):
        held_to_the_export(fitted, record, rows, EXPORT)


def _rewritten(folder: Path, record: dict[str, Any]) -> str:
    body = json.dumps(record, indent=1, sort_keys=True).encode()
    (folder / FITTED_RECORD).write_bytes(body)
    return hashlib.sha256(body).hexdigest()


def test_a_folder_that_does_not_read_as_a_fits_is_refused(tmp_path: Path) -> None:
    """A record that hashes as named but lacks a key, or names a file that does not parse,
    is refused rather than raised."""
    _written(fit_trees(_rows(), "binary", 5, SMALL), tmp_path)
    record = json.loads((tmp_path / FITTED_RECORD).read_text())
    without = {k: v for k, v in record.items() if k != "outer_folds"}
    with pytest.raises(FilesRefused, match="does not read as a fit's"):
        read_fitted(tmp_path, _rewritten(tmp_path, without))
    garbage = b"not a model\n"
    (tmp_path / "models" / "full.txt").write_bytes(garbage)
    entry = {"sha256": hashlib.sha256(garbage).hexdigest(), "bytes": len(garbage)}
    named = {**record, "files": {**record["files"], "models/full.txt": entry}}
    with pytest.raises(FilesRefused, match="does not read as a fit's"):
        read_fitted(tmp_path, _rewritten(tmp_path, named))


def test_the_platforms_search_is_what_a_fit_is_held_to(
    held: tuple[TreeFit, dict[str, Any], TreeRows], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(files, "SEARCH", SEARCH)
    fitted, record, rows = held
    with pytest.raises(FilesRefused, match="search"):
        held_to_the_export(fitted, record, rows, EXPORT)


# ---------------------------------------------------------------- an export in a folder


def _window(seed: int, first_group: int, proteins: int = 60, candidates: int = 6) -> pa.Table:
    """One window's rows: two aspects per protein, folds by protein, the source columns."""
    rng = np.random.default_rng(seed)
    local = np.repeat(np.arange(proteins * 2), candidates)
    size = local.size
    columns: dict[str, Any] = {
        "window": [f"window-{seed}"] * size,
        "accession": [f"P{seed}{p:04d}" for p in local // 2],
        "aspect": np.where(local % 2 == 0, "BPO", "MFO").tolist(),
        "go_id": [f"GO:{i:07d}" for i in rng.integers(0, 500, size)],
        "cell": ["LK-BPO"] * size,
        "fitting": (rng.random(size) > 0.1).tolist(),
        "label": np.zeros(size, dtype=np.int8),
        "fold": ((local // 2) % 5).astype(np.int64),
        "group": (local + first_group).astype(np.int64),
    }
    for name in SOURCE_FEATURE_COLUMNS:
        if name in SOURCE_CATEGORICAL_COLUMNS:
            columns[name] = rng.integers(0, 3, size).astype(np.float64)
        else:
            columns[name] = rng.normal(size=size)
    signal = columns[SOURCE_FEATURE_COLUMNS[0]] + 0.5 * columns[SOURCE_FEATURE_COLUMNS[1]]
    columns["label"] = (signal + rng.normal(scale=0.6, size=size) > 1.0).astype(np.int8)
    assert list(columns)[: len(KEY_COLUMNS)] == list(KEY_COLUMNS)
    return pa.table(columns)


def _export(folder: Path, **manifest_changes: Any) -> str:
    """Two windows' files and their manifest in ``folder``; the manifest's sha256."""
    folder.mkdir(parents=True, exist_ok=True)
    entries = {}
    for seed, first in ((1, 0), (2, 120)):
        path = folder / f"window-{seed}.parquet"
        pq.write_table(_window(seed, first), path, row_group_size=200)
        entries[path.name] = {"sha256": files.sha256_of(path), "first_group": first}
    manifest = {
        "status": "complete",
        "feature_columns": list(SOURCE_FEATURE_COLUMNS),
        "category_values": category_record(),
        "files": entries,
        "fold_assignment": FOLD_ASSIGNMENT,
        "fitting_windows": ["window-1", "window-2"],
        **manifest_changes,
    }
    body = json.dumps(manifest, sort_keys=True).encode()
    (folder / MANIFEST).write_bytes(body)
    return hashlib.sha256(body).hexdigest()


def _stage(export: Path, sha: str, out: Path, objective: str = "binary") -> int:
    arguments = ["--export", str(export), "--manifest-sha256", sha, "--objective", objective]
    return train.run([*arguments, "--out", str(out), "--revision", "test"])


@pytest.mark.parametrize("objective", OBJECTIVES)
def test_the_cluster_stage_fits_an_export_the_platform_then_holds_it_to(
    objective: str, tmp_path: Path, small_search: TreeSearch
) -> None:
    sha = _export(tmp_path / "export")
    assert _stage(tmp_path / "export", sha, tmp_path / "fit", objective) == 0
    record_sha = hashlib.sha256((tmp_path / "fit" / FITTED_RECORD).read_bytes()).hexdigest()
    fitted, record = read_fitted(tmp_path / "fit", record_sha)
    manifest = read_export_manifest(tmp_path / "export", sha)
    rows, _ = tree_rows(export_paths(tmp_path / "export", manifest))
    export = {"manifest_sha256": sha, "objective": objective, "fold_assignment": FOLD_ASSIGNMENT}
    checked = held_to_the_export(fitted, record, rows, export)
    assert checked["largest_gap"] == 0.0 and checked["reproduced_rows"] > 0
    assert record["environment"]["sibling_revisions"] == dependency_revisions()
    assert record["export"] == {
        "manifest_sha256": sha,
        "fold_assignment": FOLD_ASSIGNMENT,
        "fitting_windows": ["window-1", "window-2"],
    }
    assert record["revision"] == "test" and record["seconds"] >= 0
    # The stage's fit is the platform's: the same rows give the same trees.
    here = fit_trees(rows, objective, 5, small_search)
    assert fitted.record() == here.record()
    assert _texts(fitted) == _texts(here)


def test_the_stage_reads_only_the_keys_the_trees_read(tmp_path: Path) -> None:
    sha = _export(tmp_path / "export")
    paths = export_paths(tmp_path / "export", read_export_manifest(tmp_path / "export", sha))
    every, keys = tree_rows(paths)
    lean, read = tree_rows(paths, files.TREES_READ)
    assert keys.column_names == list(KEY_COLUMNS) and read.column_names == list(files.TREES_READ)
    for name in ("labels", "folds", "groups", "fitting"):
        assert np.array_equal(getattr(lean, name), getattr(every, name))
    with pytest.raises(ValueError, match="the trees read"):
        tree_rows(paths, ("label", "fold"))


@pytest.mark.parametrize(
    ("case", "said"),
    [
        pytest.param("another sha", "hashes to", id="manifest-sha"),
        pytest.param("incomplete", "not complete", id="incomplete"),
        pytest.param("other columns", "other source columns", id="columns"),
        pytest.param("other categories", "other categorical columns", id="categories"),
        pytest.param("a changed window", "not the one its manifest names", id="window"),
        pytest.param("a written fit", "already holds a fit's record", id="written"),
    ],
)
def test_the_cluster_stage_refuses_an_export_it_cannot_read(
    case: str, said: str, tmp_path: Path, small_search: TreeSearch, capsys: Any
) -> None:
    export, out = tmp_path / "export", tmp_path / "fit"
    changes: dict[str, Any] = {
        "incomplete": {"status": "writing"},
        "other columns": {"feature_columns": list(SOURCE_FEATURE_COLUMNS[::-1])},
        "other categories": {
            "category_values": dict(list(category_record().items())[1:]),
        },
    }.get(case, {})
    sha = _export(export, **changes)
    if case == "another sha":
        sha = "f" * 64
    if case == "a changed window":
        pq.write_table(_window(3, 0), export / "window-1.parquet")
    if case == "a written fit":
        out.mkdir()
        (out / FITTED_RECORD).write_text("{}\n")
    assert _stage(export, sha, out) == 2
    assert said in capsys.readouterr().out
    assert not (out / "models").exists()


# ---------------------------------------------------------------- the operation's payload

PREFIX = "reranker-over-sources/227/" + "c" * 64


def _payload(**fields: Any) -> FitRerankerOverSourcesPayload:
    base = {"name": "trees", "dataset": PREFIX, "objective": "binary"}
    return FitRerankerOverSourcesPayload.model_validate({**base, **fields})


def test_the_payload_names_a_cluster_fit_by_its_folder_and_its_records_sha256() -> None:
    assert _payload().trees_dir is None and _payload().record_sha256 is None
    named = _payload(trees_dir="/fits/binary", record_sha256="AB" * 32)
    assert (named.trees_dir, named.record_sha256) == ("/fits/binary", "ab" * 32)
    with pytest.raises(ValidationError, match="come together"):
        _payload(trees_dir="/fits/binary")
    with pytest.raises(ValidationError, match="come together"):
        _payload(record_sha256="ab" * 32)
    with pytest.raises(ValidationError, match="64 hexadecimal"):
        _payload(trees_dir="/fits/binary", record_sha256="xy" * 32)


def test_the_operation_holds_a_cluster_fit_to_its_payload_and_its_export(
    tmp_path: Path, small_search: TreeSearch
) -> None:
    """The operation reads a cluster fit as the export of its payload's prefix, with the
    export's fold assignment and the payload's objective: a fit of another objective, of
    another export or of another assignment is refused."""
    export, folder = tmp_path / "export", tmp_path / "fit"
    sha = _export(export)
    assert _stage(export, sha, folder) == 0
    record_sha = hashlib.sha256((folder / FITTED_RECORD).read_bytes()).hexdigest()
    rows, _ = tree_rows(export_paths(export, read_export_manifest(export, sha)))
    events: list[str] = []

    def emit(event: str, _message: Any = None, _fields: Any = None, _level: Any = None) -> None:
        events.append(event)

    cluster = {"trees_dir": str(folder), "record_sha256": record_sha}
    named = _payload(dataset=f"reranker-over-sources/227/{sha}", **cluster)
    fitted, run = trees_of(named, rows, FOLD_ASSIGNMENT, emit)
    assert run is not None and (run["record_sha256"], run["largest_gap"]) == (record_sha, 0.0)
    assert events == ["fit_reranker_over_sources.cluster_fit"]
    for payload, folds, match in (
        (
            _payload(dataset=named.dataset, objective="lambdarank", **cluster),
            FOLD_ASSIGNMENT,
            "objective",
        ),
        (_payload(**cluster), FOLD_ASSIGNMENT, "manifest_sha256"),
        (named, {**FOLD_ASSIGNMENT, "digest": "e" * 64}, "fold_assignment"),
    ):
        with pytest.raises(CalibrationRefused, match=match):
            trees_of(payload, rows, folds, emit)
    assert events == ["fit_reranker_over_sources.cluster_fit"]
