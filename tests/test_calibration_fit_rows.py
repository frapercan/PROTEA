"""A fit's out-of-fold scores are restored under the window's ancestry before any grid.

A per-stratum map can put a term above its ancestor; the fit restores every window's
out-of-fold calibrated scores (each ancestor takes the maximum of itself and its
predicted descendants, a missing ancestor is added) before they are kept, rendered
and evaluated, so the grid reads a hierarchy-consistent set.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np

from protea.core.operating_point.hierarchy import ancestry_from_obo
from tests.helpers.operating_point import write_frame


def test_out_of_fold_scores_are_restored_before_any_grid(tmp_path: Path) -> None:
    from types import SimpleNamespace

    from protea.core.operating_point.hierarchy import restoration_counts
    from protea.core.operations._calibration_fit import WindowSlice, restored_window_scores

    inputs = write_frame(tmp_path / "frame")
    fit = SimpleNamespace(side=SimpleNamespace(ancestry=ancestry_from_obo(inputs.obo_path)))
    piece = WindowSlice(
        window="w",
        proteins=["P1", "P1"],
        terms=["GO:0000003", "GO:0000002"],
        aspects=["P", "P"],
        scores=np.zeros(2),
        fitting=np.ones(2, bool),
        labels=np.zeros(2, bool),
        keys=[],
        restoration={},
    )
    table, moved = restored_window_scores(fit, piece, np.array([0.8, 0.3]))  # type: ignore[arg-type]
    scores = dict(zip(table["go_id"].to_pylist(), table["score"].to_pylist(), strict=True))
    assert scores["GO:0000002"] == 0.8 and scores["GO:0008150"] == 0.8
    assert moved["raised"] == 1 and moved["added"] >= 1
    assert not restoration_counts(table, fit.side.ancestry).changed
