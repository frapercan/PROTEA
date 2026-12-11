"""A calibration fit keeps its finished windows in files and drops what only the fit reads.

A window's restored out-of-fold rows are written to the fit's working folder as soon as
they are restored (:meth:`ArtifactPiece.spill`) and read back from their files,
memory-mapped, by the window's evaluation and by the artifact (:class:`SpilledPiece`):
the tables and the artifact's bytes are those of the pieces held in memory. A source's
frame releases its fitting flags and labels once it is fitted
(:meth:`SourceFrame.released`): its rows are scored out of fold as before, the other
columns are the same arrays, and a reading of the released columns fails. The fits'
working folders are the node's scratch folder.
"""

from __future__ import annotations

import tempfile
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow as pa
import pytest

from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.calibration.regime import SourceFrame, fit_source
from protea.core.operations import fit_calibrated_maximum, fit_regime_calibration
from protea.core.operations._calibration_fit import (
    PIECE_COLUMNS,
    ArtifactPiece,
    FitCodes,
    SourceRows,
    SpilledPiece,
    WindowSpan,
    coverage_record,
)
from protea.core.operations._calibration_rows import ROWS_PER_BATCH

ASPECT_OF = {f"GO:{t:07d}": "PFC"[t % 3] for t in range(60)}


def _codes(proteins: int, terms: int) -> FitCodes:
    codes = FitCodes()
    codes.proteins.codes(pa.array([f"P{p:05d}" for p in range(proteins)]))
    codes.terms.codes(pa.array(list(ASPECT_OF)[:terms]))
    return codes


def _piece(rng: np.random.Generator, window: str, size: int) -> ArtifactPiece:
    """A window's restored rows: whole proteins in protein order, terms ascending within one."""
    proteins = np.sort(rng.integers(0, 500, size)).astype(np.int32)
    terms = rng.integers(0, 60, size).astype(np.int32)
    order = np.lexsort((terms, proteins))
    fit = SimpleNamespace(side=SimpleNamespace(aspect_of=ASPECT_OF))
    return ArtifactPiece(
        window=window,
        source="term-frequency",
        fit=fit,  # type: ignore[arg-type]
        proteins=proteins[order],
        terms=terms[order],
        scores=np.round(rng.random(size), 4),
    )


def _folds() -> SimpleNamespace:
    return SimpleNamespace(folds_of=lambda values: np.arange(len(values)) % 5)


@pytest.mark.parametrize("size", [0, 1, 2_000, ROWS_PER_BATCH + 7])
def test_a_spilled_piece_reads_back_the_rows_it_held(size: int, tmp_path: Path) -> None:
    rng = np.random.default_rng(size)
    codes = _codes(500, 60)
    piece = _piece(rng, "9a1b-window", size)
    spilled = piece.spill(tmp_path / "piece")
    assert isinstance(spilled, SpilledPiece) and spilled.size == size
    # Two int32 codes and a float64 score: 16 bytes a row, beside each file's header.
    for name in PIECE_COLUMNS:
        stored = np.load(tmp_path / "piece" / f"{name}.npy", allow_pickle=False)
        assert np.array_equal(stored, getattr(piece, name))
        assert stored.dtype == getattr(piece, name).dtype
    held, read = list(piece.batches(codes)), list(spilled.batches(codes))
    assert len(read) == len(held) and all(a.equals(b) for a, b in zip(held, read, strict=True))
    fold_of = np.arange(500) % 5
    held, read = list(piece.tables(codes, fold_of)), list(spilled.tables(codes, fold_of))
    assert len(read) == len(held) and all(a.equals(b) for a, b in zip(held, read, strict=True))


def test_the_artifact_of_spilled_pieces_is_the_artifact_of_the_pieces_held(
    tmp_path: Path,
) -> None:
    rng = np.random.default_rng(11)
    codes = _codes(500, 60)
    pieces = [
        replace(_piece(rng, window, size), source=source)
        for window, size in (
            ("51f0-window", 300_000),
            ("2e0c-window", 0),
            ("9a1b-window", 1_100_000),
        )
        for source in ("term-frequency", "homology")
    ]
    held = fit_regime_calibration.artifact_of(pieces, codes, _folds())  # type: ignore[arg-type]
    spilled = [p.spill(tmp_path / p.source / p.window) for p in pieces]
    assert fit_regime_calibration.artifact_of(spilled, codes, _folds()) == held  # type: ignore[arg-type]


def _frame(rng: np.random.Generator, n: int = 3000) -> SourceFrame:
    keys = tuple(
        StratumKey(c, "BPO", "ours", "truth", r, "none")
        for c in ("NK", "PK")
        for r in ("experimental", "reviewed")
    )
    index = rng.integers(0, len(keys), n).astype(np.uint8)
    scores = np.round(rng.random(n), 3)
    labels = rng.random(n) < scores * 0.8
    proteins = (np.arange(n) % 400).astype(np.uint16)
    return SourceFrame(
        "ours",
        keys,
        index,
        scores,
        (proteins % 5).astype(np.uint8),
        rng.random(n) < 0.9,
        labels,
        proteins,
    )


def test_a_released_frame_scores_its_rows_as_the_whole_frame() -> None:
    frame = _frame(np.random.default_rng(3))
    fitted = fit_source(frame, 5)
    released = frame.released()
    assert released.is_released and not frame.is_released
    assert released.fitting.size == released.labels.size == 0
    for name in ("key_index", "scores", "folds", "proteins"):
        assert getattr(released, name) is getattr(frame, name)
    again = replace(fitted, frame=released)
    for start, stop in ((0, 1000), (1000, 2200), (2200, 3000)):
        assert np.array_equal(again.scores_of(start, stop)[0], fitted.scores_of(start, stop)[0])
    with pytest.raises(ValueError, match="released"):
        released.fitting_rows()


def test_a_released_frame_refuses_a_reading_of_its_coverage() -> None:
    frame = _frame(np.random.default_rng(4))
    window = SimpleNamespace(window=SimpleNamespace(id="9a1b-window"))
    span = WindowSpan(window, 0, 3000, {}, set())  # type: ignore[arg-type]
    rows = SourceRows(frame, np.zeros(3000, dtype=np.uint8), [span])
    assert coverage_record(rows)["9a1b-window"]["fitting_rows"] == int(frame.fitting.sum())
    with pytest.raises(ValueError, match="released"):
        coverage_record(SourceRows(frame.released(), rows.terms, [span]))


def test_a_frame_with_one_column_missing_is_not_a_released_frame() -> None:
    frame = _frame(np.random.default_rng(5))
    with pytest.raises(ValueError, match="fitting is not aligned"):
        replace(frame, fitting=np.zeros(0, dtype=np.bool_))


@pytest.mark.parametrize(
    ("operation", "runner"),
    [
        (fit_regime_calibration, fit_regime_calibration.FitRegimeCalibrationOperation),
        (fit_calibrated_maximum, fit_calibrated_maximum.FitCalibratedMaximumOperation),
    ],
)
def test_a_fit_works_in_the_nodes_scratch_folder(
    operation: Any, runner: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both fits make their working folder in the node's scratch folder."""
    made: list[object] = []

    class Stop(Exception):
        pass

    def folder(*_args: object, **kwargs: object) -> object:
        made.append(kwargs.get("dir"))
        raise Stop

    # A fit made here: no export of its inputs and no cluster fit read back.
    payload = SimpleNamespace(
        fitting_windows=[],
        information_accretion_set_ids={},
        folds=SimpleNamespace(seed="ladder-folds-1", count=5),
        sources=[],
        export_inputs=False,
        fit_dir=None,
        record_sha256=None,
        reproduces_weights_id=None,
    )
    for name in ("FitRegimeCalibrationPayload", "FitCalibratedMaximumPayload"):
        if hasattr(operation, name):
            monkeypatch.setattr(getattr(operation, name), "model_validate", lambda _p: payload)
    for name in (
        "fitting_windows",
        "information_accretion_sets",
        "fit_instance",
        "certify_inputs",
        "lower_levels",
        "sub_sources",
    ):
        if hasattr(operation, name):
            monkeypatch.setattr(operation, name, lambda *_a, **_k: {})
    monkeypatch.setattr(operation.records, "calibration_store", lambda: None)
    monkeypatch.setattr(operation, "scratch_root", lambda: str(tmp_path))
    monkeypatch.setattr(tempfile, "TemporaryDirectory", folder)
    with pytest.raises(Stop):
        runner().execute(None, {}, emit=lambda *_a, **_k: None)
    assert made == [str(tmp_path)]
