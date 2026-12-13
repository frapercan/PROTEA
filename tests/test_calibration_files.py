"""The calibration fits through files: what a cluster stage fits is the fit made in memory.

On synthetic inputs, without the database: an export written as the platform writes it
(:mod:`protea.core.calibration_files.inputs`), fitted by the stage's entry point
(:mod:`protea.core.calibration_files.stage`) and read back
(:mod:`protea.core.calibration_files.fits`), gives a regime calibration source, a
calibrated maximum (every rule) and a stratum mixture whose documents, records and
out-of-fold scores are the in-memory fit's, to the bit (serialised as a content digest
serialises them). The stage refuses an export that is not the one named, that holds a
window ending after cut 211, or a folder that already holds a fit, writing nothing; a fit
read back is refused when its record or a file is not the one named, when it is of another
export or another numpy or scipy, when its stage ran other code than the platform's checkout
(a file of its import closure differs, and is named), when its export holds truth past cut
211, when its models trained on other rows, when its stored scores are not its models' in
any window or do not number the frame's rows, or when the model it serves (a source's full
maps, the full combination, the mixture's table) was not fitted on its rows. A file written
in batches of rows is the file written at once, to the byte, and a window is cut into
batches of whole proteins by their bytes. A payload names one way through the stage, and an
export, its fit and its read name one fit; the stage imports no database, store or backend.
"""

from __future__ import annotations

import copy
import dataclasses
import hashlib
import json
import shutil
import subprocess
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow as pa
import pytest

from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.calibration.maximum import (
    RULES,
    CombinationRows,
    SourceMatrix,
    combination_records,
    fit_out_of_fold,
    subset_rows,
)
from protea.core.calibration.regime import SourceFrame, fit_source
from protea.core.calibration_files import fits, inputs, served, stage
from protea.core.fit_files import (
    FilesRefused,
    code_sha256,
    entry_of,
    sha256_of,
    write_record_last,
)
from protea.core.operating_point import canonical_document
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import FitRegimeCalibrationPayload
from protea.core.operations._calibration_stage import read_cluster_fit
from protea.core.operations._window_batches import protein_batches
from protea.core.stratum_mixture.fit import MixtureInputs, fit_mixture
from protea.core.stratum_mixture.table import CATEGORIES, IDENTITY_BANDS, LENGTH_BANDS

ROOT = Path(__file__).resolve().parents[1]
COUNT = 5
#: Two windows of the export, closing at the fitting cuts.
WINDOWS = [{"id": "w1", "start": 177, "end": 205}, {"id": "w2", "start": 194, "end": 211}]
PLATFORM = {"numpy": np.__version__, "scipy": __import__("scipy").__version__}


def _manifest(kind: str, options: dict[str, Any], units: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "status": "complete",
        "kind": kind,
        "name": "toy",
        "payload_digest": "d" * 64,
        "windows": WINDOWS,
        "fold_assignment": {"seed": "toy", "count": COUNT, "digest": "f" * 64},
        "options": options,
        "units": units,
    }


def _same_bytes(read: Any, made: Any) -> bool:
    """Whether a document read back is serialised, as a content digest serialises it, to the
    bytes of the one made in memory."""
    return canonical_document({"x": read}) == canonical_document({"x": made})


def _expected(manifest: dict[str, Any]) -> dict[str, Any]:
    return {
        key: manifest[key]
        for key in ("kind", "payload_digest", "windows", "fold_assignment", "options")
    }


def _fitted(export: Path, manifest: dict[str, Any], out: Path) -> tuple[fits.ClusterFit, str]:
    """The export fitted by the stage's entry point and read back as the platform reads it."""
    sha = inputs.write_manifest(export / inputs.MANIFEST, manifest)
    code = stage.main(
        ["--export", str(export), "--manifest-sha256", sha, "--out", str(out), "--revision", "r"]
    )
    assert code == 0
    record_sha = hashlib.sha256((out / fits.RECORD).read_bytes()).hexdigest()
    fit = fits.read_fit(out, record_sha)
    fits.held_to_the_export(fit, _expected(manifest), PLATFORM)
    return fit, record_sha


def _rewritten(out: Path, change: Callable[[dict[str, Any]], None]) -> str:
    """The record changed by ``change`` and written again, and its new sha256."""
    path = out / fits.RECORD
    record = json.loads(path.read_text())
    change(record)
    path.unlink()
    write_record_last(path, record)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _resealed(out: Path, name: str) -> str:
    """The record rewritten to name a file changed after the fit, and its new sha256."""
    return _rewritten(out, lambda record: record["files"].update({name: entry_of(out / name)}))


def _moved(values: list[float]) -> None:
    """A map's last level moved within its neighbours, so the map still reads as one."""
    values[-1] = values[-1] * 0.9 if len(values) == 1 else (values[-1] + values[-2]) / 2


# ------------------------------------------------------------------ a regime calibration


def _frame(seed: int = 3, n: int = 6000) -> tuple[SourceFrame, list[tuple[int, int]]]:
    rng = np.random.default_rng(seed)
    bands = (">90", "60-90", "30-60")
    keys = tuple(StratumKey("NK", "BPO", "ours", "truth", "experimental", b) for b in bands)
    proteins = rng.integers(0, 400, n) * 7 + 3
    scores = rng.random(n)
    labels = rng.random(n) < scores * 0.8
    frame = SourceFrame(
        label="ours",
        keys=keys,
        key_index=rng.integers(0, len(bands), n).astype(np.uint8),
        scores=scores,
        folds=(proteins % COUNT).astype(np.uint8),
        fitting=rng.random(n) < 0.9,
        labels=labels,
        proteins=proteins.astype(np.uint32),
    )
    return frame, [(0, n // 2), (n // 2, n)]


def _regime_export(
    folder: Path, frame: SourceFrame, spans: list[tuple[int, int]], keep: bool
) -> dict[str, Any]:
    folder.mkdir(parents=True, exist_ok=True)
    table = inputs.regime_table(frame)
    sha = inputs.write_table(table, folder / "source-0.parquet")
    unit = {
        "label": frame.label,
        "file": "source-0.parquet",
        "rows": int(frame.key_index.shape[0]),
        "sha256": sha,
        "keys": [key.text() for key in frame.keys],
        "windows": [
            {"window": w["id"], "start": a, "stop": b}
            for w, (a, b) in zip(WINDOWS, spans, strict=True)
        ],
    }
    options = {"count": COUNT, "keep_raw_order_within_blocks": keep}
    return _manifest(inputs.REGIME_CALIBRATION, options, [unit])


@pytest.mark.parametrize("keep", [False, True], ids=["plain", "keeping-the-raw-order"])
def test_a_source_fitted_through_files_is_the_fit_made_in_memory(
    keep: bool, tmp_path: Path
) -> None:
    frame, spans = _frame()
    manifest = _regime_export(tmp_path / "export", frame, spans, keep)
    fit, _ = _fitted(tmp_path / "export", manifest, tmp_path / "out")
    source = fits.regime_source_fit(fit, 0)
    checked = fits.regime_held(source, frame, COUNT, spans)
    assert checked["reproduced_rows"] > 0
    assert checked["largest_gap"] == 0.0

    assert served.regime_full_held(source, frame) <= fits.REPRODUCED_TOLERANCE

    here = fit_source(frame, COUNT, keep_raw_order_within_blocks=keep)
    assert _same_bytes(source.full.document(), here.full.document())
    assert _same_bytes(source.record, here.record)
    for start, stop in spans:
        mine, mapped = here.scores_of(start, stop)
        found, taken = source.scores_of(start, stop)
        assert found.tobytes() == mine.tobytes()
        assert taken == mapped


def test_proteins_are_numbered_alike_under_any_vocabulary() -> None:
    codes = np.array([7, 3, 7, 9, 3, 1, 9])
    other = np.array([100, 5, 100, 0, 5, 42, 0])
    assert inputs.first_appearance(codes).tolist() == [0, 1, 0, 2, 1, 3, 2]
    assert inputs.first_appearance(other).tolist() == inputs.first_appearance(codes).tolist()


def test_a_source_read_back_is_refused_when_its_models_or_rows_are_not_its_own(
    tmp_path: Path,
) -> None:
    frame, spans = _frame()
    manifest = _regime_export(tmp_path / "export", frame, spans, False)
    fit, _ = _fitted(tmp_path / "export", manifest, tmp_path / "out")
    source = fits.regime_source_fit(fit, 0)

    # Another frame's rows: the models trained on rows the folds do not give.
    fewer = SourceFrame(**{**frame.__dict__, "fitting": frame.fitting & (frame.scores > 0.01)})
    with pytest.raises(FilesRefused, match="trained on other rows"):
        fits.regime_held(source, fewer, COUNT, spans)

    # A stored score changed, the record resealed to name the changed file.
    name = f"{fits.source_folder(0)}/{fits.OUT_OF_FOLD}"
    values = np.load(tmp_path / "out" / name)
    values[0] = 1.0 - values[0]
    np.save(tmp_path / "out" / name, values)
    with pytest.raises(FilesRefused, match="is not the file its record names"):
        fits.read_fit(
            tmp_path / "out",
            hashlib.sha256((tmp_path / "out" / fits.RECORD).read_bytes()).hexdigest(),
        )
    resealed = fits.read_fit(tmp_path / "out", _resealed(tmp_path / "out", name))
    with pytest.raises(FilesRefused, match="not its models'"):
        fits.regime_held(fits.regime_source_fit(resealed, 0), frame, COUNT, spans)


def test_a_source_read_back_is_held_in_every_window_and_on_every_row(tmp_path: Path) -> None:
    frame, spans = _frame()
    manifest = _regime_export(tmp_path / "export", frame, spans, False)
    out = tmp_path / "out"
    _fitted(tmp_path / "export", manifest, out)
    name = f"{fits.source_folder(0)}/{fits.OUT_OF_FOLD}"
    values = np.load(out / name)

    # The second window's first row of fold 0 changed: a sample of the whole source's first
    # rows of each fold never reaches the second window, a sample within each window does.
    start, stop = spans[1]
    row = start + int(np.flatnonzero(frame.folds[start:stop] == 0)[0])
    changed = values.copy()
    changed[row] = 1.0 - changed[row]
    np.save(out / name, changed)
    read = fits.read_fit(out, _resealed(out, name))
    with pytest.raises(FilesRefused, match=f"fold 0 on rows {start} to {stop}"):
        fits.regime_held(fits.regime_source_fit(read, 0), frame, COUNT, spans)

    # One score short of the frame's rows: the fit scored other rows.
    np.save(out / name, values[:-1])
    short = fits.read_fit(out, _resealed(out, name))
    with pytest.raises(FilesRefused, match="out-of-fold scores for a frame of 6000 rows"):
        fits.regime_held(fits.regime_source_fit(short, 0), frame, COUNT, spans)


@pytest.mark.parametrize("keep", [False, True], ids=["plain", "keeping-the-raw-order"])
def test_the_maps_a_source_serves_are_held_to_its_fitting_rows(keep: bool, tmp_path: Path) -> None:
    frame, spans = _frame(n=3000)
    manifest = _regime_export(tmp_path / "export", frame, spans, keep)
    fit, _ = _fitted(tmp_path / "export", manifest, tmp_path / "out")
    source = fits.regime_source_fit(fit, 0)
    assert served.regime_full_held(source, frame) <= fits.REPRODUCED_TOLERANCE

    # A level moved in the maps it serves and in its record alike: not its rows' mean.
    body, record = copy.deepcopy(source.full.document()), copy.deepcopy(source.record)
    _moved(body["maps"][0]["values"])
    record["after"][0]["map"] = body["maps"][0]
    moved = dataclasses.replace(source, full=type(source.full)(body), record=record)
    with pytest.raises(FilesRefused, match="levels are not its rows' label means"):
        served.regime_full_held(moved, frame)
    # The maps it serves are not its record's.
    other = dataclasses.replace(source, full=type(source.full)(body))
    with pytest.raises(FilesRefused, match="record's maps are not the maps it serves"):
        served.regime_full_held(other, frame)
    # Fewer fitting rows than the maps were fitted on: some block holds none of them.
    fewer = SourceFrame(**{**frame.__dict__, "fitting": frame.fitting & (frame.scores > 0.5)})
    with pytest.raises(FilesRefused, match="fitted on other rows"):
        served.regime_full_held(source, fewer)


def test_a_fit_is_read_only_under_the_code_its_stage_ran(tmp_path: Path) -> None:
    frame, spans = _frame(n=600)
    manifest = _regime_export(tmp_path / "export", frame, spans, False)
    out = tmp_path / "out"
    fit, _ = _fitted(tmp_path / "export", manifest, out)
    closure = fit.record["code_closure"]
    merging = "protea/core/calibration/merging.py"
    assert {merging, "protea/core/calibration_files/stage.py"} <= set(closure["files"])
    assert closure["sha256"] == code_sha256(closure["files"])
    assert fit.run()["code_closure_sha256"] == closure["sha256"]
    blas = fit.record["environment"]["numpy_blas"]
    assert blas == stage.numpy_blas() and blas["name"] and blas["version"]
    fits.code_held(fit, ROOT)

    # The platform's checkout after the run: merging.py edited, every other file the same.
    checkout = tmp_path / "checkout"
    for name in closure["files"]:
        (checkout / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, checkout / name)
    edited = checkout / merging
    edited.write_text(edited.read_text(encoding="utf-8") + "# edited\n", encoding="utf-8")
    with pytest.raises(FilesRefused, match=r"merging\.py differs from the stage's"):
        fits.code_held(fit, checkout)

    # The platform's read: a stage that loaded another merging.py is refused, by name.
    def other_merging(record: dict[str, Any]) -> None:
        files = record["code_closure"]["files"]
        files[merging] = "0" * 64
        record["code_closure"]["sha256"] = code_sha256(files)

    named = SimpleNamespace(fit_dir=str(out), record_sha256=_rewritten(out, other_merging))
    with pytest.raises(CalibrationRefused, match=r"merging\.py differs from the stage's"):
        read_cluster_fit(named, _expected(manifest))  # type: ignore[arg-type]
    # A record that names no code is not a fit's.
    unnamed = _rewritten(out, lambda record: record.pop("code_closure"))
    with pytest.raises(FilesRefused, match="does not read as a fit's"):
        fits.read_fit(out, unnamed)


def test_a_fit_of_an_export_past_cut_211_is_never_read(tmp_path: Path) -> None:
    frame, spans = _frame(n=600)
    manifest = _regime_export(tmp_path / "export", frame, spans, False)
    out = tmp_path / "out"
    _fitted(tmp_path / "export", manifest, out)
    # The fit's copy of its export now names the selection window: whatever the payload
    # names, the read refuses it before anything else.
    late = {**manifest, "windows": [*WINDOWS, {"id": "w3", "start": 211, "end": 227}]}
    sha = inputs.write_manifest(out / inputs.MANIFEST, late)

    def to_late(record: dict[str, Any]) -> None:
        record["export"]["manifest_sha256"] = sha
        record["files"][inputs.MANIFEST] = entry_of(out / inputs.MANIFEST)

    named = SimpleNamespace(fit_dir=str(out), record_sha256=_rewritten(out, to_late))
    with pytest.raises(CalibrationRefused, match=r"w3 \(211 to 227\) ends after it"):
        read_cluster_fit(named, _expected(late))  # type: ignore[arg-type]


def test_a_fit_read_back_is_held_to_its_export_and_the_platforms_numerics(
    tmp_path: Path,
) -> None:
    frame, spans = _frame()
    manifest = _regime_export(tmp_path / "export", frame, spans, False)
    fit, record_sha = _fitted(tmp_path / "export", manifest, tmp_path / "out")
    with pytest.raises(FilesRefused, match="hashes to"):
        fits.read_fit(tmp_path / "out", "0" * 64)
    other = {**_expected(manifest), "payload_digest": "e" * 64}
    with pytest.raises(FilesRefused, match="payload_digest"):
        fits.held_to_the_export(fit, other, PLATFORM)
    keep = {**_expected(manifest), "options": {**manifest["options"], "count": 4}}
    with pytest.raises(FilesRefused, match="options"):
        fits.held_to_the_export(fit, keep, PLATFORM)
    with pytest.raises(FilesRefused, match="the platform runs 0.0"):
        fits.held_to_the_export(fit, _expected(manifest), {**PLATFORM, "scipy": "0.0"})
    assert fits.read_fit(tmp_path / "out", record_sha).run()["revision"] == "r"


# ------------------------------------------------------------------ the stage's refusals


def _stage(export: Path, sha: str, out: Path) -> int:
    return stage.main(
        ["--export", str(export), "--manifest-sha256", sha, "--out", str(out), "--revision", "r"]
    )


def test_the_stage_refuses_an_export_it_was_not_given_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    frame, spans = _frame(n=600)
    export = tmp_path / "export"
    manifest = _regime_export(export, frame, spans, False)
    sha = inputs.write_manifest(export / inputs.MANIFEST, manifest)
    assert _stage(export, "0" * 64, tmp_path / "a") == 2
    assert "hashes to" in capsys.readouterr().err

    # A window that ends after the last cut whose truth may leave the platform.
    late = {**manifest, "windows": [*WINDOWS, {"id": "w3", "start": 211, "end": 227}]}
    late_sha = inputs.write_manifest(export / inputs.MANIFEST, late)
    assert _stage(export, late_sha, tmp_path / "b") == 2
    assert "ends after it" in capsys.readouterr().err
    with pytest.raises(FilesRefused, match="w3 .211 to 227."):
        inputs.refuse_late_truth(late["windows"])

    # A file that is not the one the manifest names.
    sha = inputs.write_manifest(export / inputs.MANIFEST, manifest)
    (export / "source-0.parquet").write_bytes(b"not the rows")
    assert _stage(export, sha, tmp_path / "c") == 2
    assert "is not the one its manifest names" in capsys.readouterr().err
    assert not any(p.exists() for p in (tmp_path / "a", tmp_path / "b", tmp_path / "c"))


def test_a_fit_folder_is_written_once(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    frame, spans = _frame(n=600)
    export = tmp_path / "export"
    sha = inputs.write_manifest(
        export / inputs.MANIFEST, _regime_export(export, frame, spans, False)
    )
    assert _stage(export, sha, tmp_path / "out") == 0
    before = (tmp_path / "out" / fits.RECORD).read_bytes()
    assert _stage(export, sha, tmp_path / "out") == 2
    assert "written once" in capsys.readouterr().err
    assert (tmp_path / "out" / fits.RECORD).read_bytes() == before


def test_a_fit_that_fails_exits_one_without_a_record(tmp_path: Path) -> None:
    frame, spans = _frame(n=600)
    export = tmp_path / "export"
    manifest = _regime_export(export, frame, spans, False)
    manifest["units"][0]["keys"] = ["not a key"]
    sha = inputs.write_manifest(export / inputs.MANIFEST, manifest)
    assert _stage(export, sha, tmp_path / "out") == 1
    assert not (tmp_path / "out" / fits.RECORD).exists()


# ------------------------------------------------------------------ a calibrated maximum


def _side_by_side(seed: int, n: int, features: bool) -> tuple[CombinationRows, tuple]:
    rng = np.random.default_rng(seed)
    labels = ("homology", "neighbour", "prior")
    scores = rng.random((n, len(labels)))
    proposed = rng.random((n, len(labels))) < 0.7
    scores = np.where(proposed, scores, 0.0)
    aspects = np.array(["BPO", "MFO", "CCO"], dtype=object)[rng.integers(0, 3, n)]
    categories = np.array(["NK", "LK"], dtype=object)[rng.integers(0, 2, n)]
    cells = np.array([f"{c}:{a}" for c, a in zip(categories, aspects, strict=True)], dtype=object)
    rows = CombinationRows(
        matrix=SourceMatrix(labels, scores, proposed),
        cells=cells,
        aspects=aspects,
        idbar=rng.random(n) if features else np.zeros(n),
        best_evalue=10.0 ** -rng.integers(0, 6, n) if features else np.full(n, np.inf),
    )
    target = (
        (rng.random(n) < scores.max(axis=1)).astype(np.float64),
        rng.integers(0, COUNT, n).astype(np.int64),
        rng.random(n) < 0.9,
    )
    return rows, target


@pytest.mark.parametrize("rule", RULES)
def test_a_combination_fitted_through_files_is_the_fit_made_in_memory(
    rule: str, tmp_path: Path
) -> None:
    features = rule in inputs.FEATURE_RULES
    windows = [_side_by_side(seed, 900 + 300 * seed, features) for seed in (1, 2)]
    export = tmp_path / "export"
    export.mkdir()
    units = []
    for index, (rows, target) in enumerate(windows):
        name = f"window-{index}.parquet"
        sha = inputs.write_table(inputs.maximum_table(rows, target, features), export / name)
        units.append(
            {"window": WINDOWS[index]["id"], "file": name, "rows": len(rows.cells), "sha256": sha}
        )
    labels_by_kind = {"homology_vote": "homology", "nearest_neighbour": "neighbour"}
    options = {
        "count": COUNT,
        "rule": rule,
        "labels": ["homology", "neighbour", "prior"],
        "labels_by_kind": labels_by_kind,
        "features": features,
    }
    manifest = _manifest(inputs.CALIBRATED_MAXIMUM, options, units)
    fit, _ = _fitted(export, manifest, tmp_path / "out")
    read = fits.combination_fit(fit)

    stacked = CombinationRows(
        SourceMatrix(
            windows[0][0].matrix.labels,
            np.vstack([w[0].matrix.scores for w in windows]),
            np.vstack([w[0].matrix.proposed for w in windows]),
        ),
        np.concatenate([w[0].cells for w in windows]),
        np.concatenate([w[0].aspects for w in windows]),
        np.concatenate([w[0].idbar for w in windows]),
        np.concatenate([w[0].best_evalue for w in windows]),
    )
    target = tuple(np.concatenate([w[1][i] for w in windows]) for i in range(3))
    here = fit_out_of_fold(rule, stacked, target, labels_by_kind, COUNT)
    assert np.asarray(read.out_of_fold).tobytes() == here.out_of_fold.tobytes()
    assert _same_bytes(read.record, combination_records(here, stacked, target[2]))
    counts = fits.training_rows(target[1], target[2], COUNT)
    fits.combination_training_held(read, counts)
    start = 0
    for rows, (_, folds, _) in windows:
        reproduced, gap = fits.combination_held(read, rows, folds, start)
        assert reproduced > 0 and gap == 0.0
        start += len(rows.cells)
    with pytest.raises(FilesRefused, match="trained on other rows"):
        fits.combination_training_held(read, {**counts, 0: counts[0] + 1})

    # The full combination it serves, held to every window's fitting rows; a level moved
    # in it is not its cell's rows' mean.
    check = served.ServedCombination(read, options)
    for rows, (labels, _, fitting) in windows:
        check.add(rows, labels, fitting)
    assert check.held() <= fits.REPRODUCED_TOLERANCE
    tampered = copy.deepcopy(read.record)
    cell_maps = tampered["combination"]["cell_maps"]
    _moved(cell_maps[sorted(cell_maps)[0]]["values"])
    moved = served.ServedCombination(dataclasses.replace(read, record=tampered), options)
    for rows, (labels, _, fitting) in windows:
        moved.add(rows, labels, fitting)
    with pytest.raises(FilesRefused, match="levels are not its rows' label means"):
        moved.held()
    rows, (_, folds, _) = windows[1]
    with pytest.raises(FilesRefused, match="not its models'"):
        fits.combination_held(
            read, subset_rows(rows, np.arange(len(rows.cells))[::-1]), folds, 900 + 300
        )


# ------------------------------------------------------------------ a stratum mixture


def _mixture_window(
    seed: int, n: int, leaf_paths: list[tuple[str, str, str, str]]
) -> tuple[np.ndarray, np.ndarray, tuple, np.ndarray]:
    rng = np.random.default_rng(seed)
    probabilities = rng.random((n, 2))
    path_of_row = rng.integers(0, len(leaf_paths), n).astype(np.int64)
    labels = (rng.random(n) < probabilities.mean(axis=1)).astype(np.float64)
    target = (labels, rng.integers(0, COUNT, n).astype(np.int64), rng.random(n) < 0.9)
    return probabilities, path_of_row, target, rng.random(n) * 3.0


@pytest.mark.parametrize("weighting", ["simplex", "one_member_per_stratum"])
def test_a_mixture_fitted_through_files_is_the_fit_made_in_memory(
    weighting: str, tmp_path: Path
) -> None:
    leaf_paths = [
        (CATEGORIES[0], "BPO", IDENTITY_BANDS[0], LENGTH_BANDS[0]),
        (CATEGORIES[0], "BPO", IDENTITY_BANDS[1], LENGTH_BANDS[1]),
        (CATEGORIES[1], "MFO", IDENTITY_BANDS[0], LENGTH_BANDS[0]),
    ]
    windows = [_mixture_window(seed, 700 + 200 * seed, leaf_paths) for seed in (1, 2)]
    export = tmp_path / "export"
    export.mkdir()
    units = []
    for index, (probabilities, path_of_row, target, mass) in enumerate(windows):
        name = f"window-{index}.parquet"
        table = inputs.mixture_table(probabilities, path_of_row, target, mass)
        sha = inputs.write_table(table, export / name)
        units.append(
            {"window": WINDOWS[index]["id"], "file": name, "rows": len(mass), "sha256": sha}
        )
    options = {"count": COUNT, "weighting": weighting, "members": ["homology", "prior"]}
    manifest = {**_manifest(inputs.STRATUM_MIXTURE, options, units), "paths": leaf_paths}
    fit, _ = _fitted(export, manifest, tmp_path / "out")
    read = fits.mixture_fit(fit)

    stacked = MixtureInputs(
        members=("homology", "prior"),
        probabilities=np.vstack([w[0] for w in windows]),
        paths=leaf_paths,
        path_of_row=np.concatenate([w[1] for w in windows]),
        labels=np.concatenate([w[2][0] for w in windows]),
        fitting=np.concatenate([w[2][2] for w in windows]),
        mass=np.concatenate([w[3] for w in windows]),
        folds=np.concatenate([w[2][1] for w in windows]),
    )
    here = fit_mixture(stacked, count=COUNT, weighting=weighting)
    scores = here.out_of_fold(stacked.path_of_row, stacked.folds, stacked.probabilities)
    assert np.asarray(read.out_of_fold).tobytes() == scores.tobytes()
    assert _same_bytes(read.table.document(), here.table().document())
    assert read.table.sha256 == here.table().sha256
    assert _same_bytes(read.record, here.record())
    # The table's parquet, which the platform writes from the table it read back.
    header, methods = {"fitted": "toy"}, {"homology": None, "prior": "m"}
    assert read.table.parquet(header, methods) == here.table().parquet(header, methods)
    samples, start = [], 0
    for probabilities, path_of_row, (_, folds, _), _ in windows:
        samples.append(fits.mixture_sample(start, folds, probabilities, path_of_row, COUNT))
        start += len(folds)
    fitting_rows = int(stacked.fitting.sum())
    reproduced, gap = fits.mixture_held(read, leaf_paths, samples, fitting_rows)
    assert reproduced == sum(s.rows.size for s in samples) and gap == 0.0
    with pytest.raises(FilesRefused, match="fitted on other rows"):
        fits.mixture_held(read, leaf_paths, samples, fitting_rows - 1)

    # The table it serves, held to every stratum's fitting rows and mass.
    tally, short = served.LeafTally(), served.LeafTally()
    for _, path_of_row, (_, _, fitting), mass in windows:
        tally.add(path_of_row, fitting, mass)
        short.add(path_of_row, fitting & (np.arange(fitting.size) > 0), mass)
    assert served.mixture_table_held(read, leaf_paths, tally) <= served.MASS_TOLERANCE
    with pytest.raises(FilesRefused, match="fitted on other rows"):
        served.mixture_table_held(read, leaf_paths, short)
    full = {**read.record["full"], "kept_strata": read.record["full"]["kept_strata"] + 1}
    other = dataclasses.replace(read, record={**read.record, "full": full})
    with pytest.raises(FilesRefused, match="choice of the full fit is not the table's"):
        served.mixture_table_held(other, leaf_paths, tally)
    swapped = [
        fits.MixtureSample(s.start, s.rows, s.folds, s.probabilities[:, ::-1], s.path_of_row)
        for s in samples
    ]
    if weighting == "simplex":
        with pytest.raises(FilesRefused, match="not its models'"):
            fits.mixture_held(read, leaf_paths, swapped, fitting_rows)


# ------------------------------------------------------------------ a file written in batches


def _rows(n: int, seed: int = 0) -> pa.Table:
    """Rows as an export's tables hold them: floats, flags, small integers and strings."""
    rng = np.random.default_rng(seed)
    cells = np.array(["NK:BPO", "LK:MFO", "PK:CCO"], dtype=object)[rng.integers(0, 3, n)]
    return pa.table(
        {
            "score_0": rng.random(n),
            "proposed_0": rng.random(n) < 0.5,
            "score_1": np.round(rng.random(n), 2),
            "cell": pa.array(cells, pa.string()),
            "label": rng.integers(0, 2, n).astype(np.int8),
            "fold": rng.integers(0, COUNT, n).astype(np.int8),
        }
    )


@pytest.mark.parametrize(
    ("rows", "cuts"),
    [
        pytest.param(3_500, [700, 2_000], id="three-batches-across-row-groups"),
        pytest.param(3_500, [1, 999, 1_000, 1_001, 2_999], id="batches-on-a-row-group-edge"),
        pytest.param(2_000, [500, 1_000, 1_500], id="whole-row-groups"),
        pytest.param(10, [3, 6], id="smaller-than-a-row-group"),
        pytest.param(0, [], id="no-rows"),
    ],
)
def test_a_file_written_in_batches_is_the_file_written_at_once(
    rows: int, cuts: list[int], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(inputs, "ROW_GROUP", 1_000)
    whole = _rows(rows)
    at_once = inputs.write_table(whole, tmp_path / "at-once.parquet")
    stream = inputs.TableStream(tmp_path / "in-batches.parquet")
    sink = inputs.Sha256Sink()
    hashed = inputs.TableStream(sink)
    edges = [0, *cuts, rows]
    for start, stop in zip(edges, edges[1:], strict=False):
        # Each batch built afresh, as a batch of a window's rows is.
        batch = pa.Table.from_pylist(whole.slice(start, stop - start).to_pylist(), whole.schema)
        stream.add(batch)
        hashed.add(batch)
    assert stream.close() == hashed.close() == rows
    assert sha256_of(tmp_path / "in-batches.parquet") == at_once == sink.hexdigest()


def test_a_file_written_in_batches_takes_one_schema(tmp_path: Path) -> None:
    stream = inputs.TableStream(tmp_path / "file.parquet")
    stream.add(_rows(5))
    with pytest.raises(ValueError, match="one schema"):
        stream.add(_rows(5).drop_columns(["cell"]))
    with pytest.raises(ValueError, match="at least one batch"):
        inputs.TableStream(tmp_path / "empty.parquet").close()


def test_a_window_is_cut_into_batches_of_whole_proteins_by_their_bytes() -> None:
    words = ["P3", "P1", "P2", "P4", "P0"]
    rows = np.array([4, 2, 0, 1, 3])
    # In the order of their accessions (P0, P1, P3, P4; P2 has no row) at 10 bytes a row,
    # under 40 bytes: P0 (30) and P1 (20) pass 40, so P1 opens a batch; P3 (40) fills one
    # alone, and P4 (10) opens the last.
    batch_of, count = protein_batches(rows, words, 10, 40)
    assert count == 4
    assert batch_of.tolist() == [2, 1, -1, 3, 0]
    # A protein past the budget is a batch of its own; no row at all is one empty batch.
    assert protein_batches(np.array([9, 1]), ["A", "B"], 10, 40)[0].tolist() == [0, 1]
    empty, one = protein_batches(np.zeros(3, dtype=np.int64), ["A", "B", "C"], 10, 40)
    assert one == 1 and empty.tolist() == [-1, -1, -1]


# ------------------------------------------------------------------ the payload's stage fields

_REGIME = {
    "name": "toy",
    "fitting_windows": [str(uuid.UUID(int=1))],
    "sources": [
        {
            "label": "prior",
            "kind": "prior",
            "fit_inputs": {"prediction_sets": {str(uuid.UUID(int=1)): str(uuid.UUID(int=2))}},
        }
    ],
    "strata": ["cell"],
    "folds": {"count": 5, "seed": "ladder-folds-1"},
    "information_accretion_set_ids": {str(uuid.UUID(int=1)): str(uuid.UUID(int=3))},
}


@pytest.mark.parametrize(
    ("fields", "match"),
    [
        pytest.param({"fit_dir": "/fit"}, "come together", id="a-folder-without-its-record"),
        pytest.param({"record_sha256": "a" * 64}, "come together", id="a-record-alone"),
        pytest.param(
            {"export_inputs": True, "fit_dir": "/fit", "record_sha256": "a" * 64},
            "one or the other",
            id="an-export-and-a-read",
        ),
        pytest.param(
            {"reproduces_weights_id": str(uuid.UUID(int=4))},
            "reproduces_weights_id",
            id="parity-without-a-read",
        ),
        pytest.param(
            {"fit_dir": "/fit", "record_sha256": "a" * 63}, "64 hexadecimal", id="a-short-sha"
        ),
    ],
)
def test_a_payload_names_one_way_through_the_stage(fields: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        FitRegimeCalibrationPayload.model_validate({**_REGIME, **fields})


def test_an_export_its_fit_and_its_read_name_the_same_fit() -> None:
    made = FitRegimeCalibrationPayload.model_validate(_REGIME)
    read = FitRegimeCalibrationPayload.model_validate(
        {
            **_REGIME,
            "name": "toy-on-the-cluster",
            "fit_dir": "/fit",
            "record_sha256": "A" * 64,
            "reproduces_weights_id": str(uuid.UUID(int=4)),
        }
    )
    exported = FitRegimeCalibrationPayload.model_validate({**_REGIME, "export_inputs": True})
    assert read.record_sha256 == "a" * 64
    assert made.stage_digest() == read.stage_digest() == exported.stage_digest()
    other = FitRegimeCalibrationPayload.model_validate(
        {**_REGIME, "keep_raw_order_within_blocks": True}
    )
    assert other.stage_digest() != made.stage_digest()


# ------------------------------------------------------------------ what the cluster imports


def test_the_stage_imports_without_the_database_the_store_or_the_backends() -> None:
    """The stage's closure imports numpy, pyarrow and scipy only, as a fits-only environment
    holds them: run in a fresh interpreter that refuses SQLAlchemy, the backends, torch,
    pandas, pydantic and LightGBM."""
    blocked = ("sqlalchemy", "protea_backends", "torch", "pandas", "pydantic", "lightgbm")
    script = (
        "import importlib.abc, sys\n"
        f"BLOCKED = {blocked!r}\n"
        "class Refuse(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name.split('.')[0] in BLOCKED:\n"
        "            raise ImportError(f'{name} is not in a fits-only environment')\n"
        "        return None\n"
        "sys.meta_path.insert(0, Refuse())\n"
        "import protea.core.calibration_files.stage\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] in BLOCKED))\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={"PYTHONPATH": str(ROOT), "PATH": "/usr/bin:/bin"},
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"
