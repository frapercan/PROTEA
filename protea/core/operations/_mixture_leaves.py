"""A stratum mixture's leaf paths: each row's cell, identity band and length band, numbered.

A row's leaf path is its cell (its protein's t0 category and the aspect), then its
protein's identity band and length band in the window's placement. The paths are numbered
across the fitting windows in order of first appearance (:class:`LeafPaths`), a window's
new ones in :func:`leaf_order`, as :func:`window_paths` numbers the rows of a window read
whole; a window read in batches numbers its paths first, so every batch reads the same
numbers.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
from sqlalchemy.orm import Session

from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._maximum_rows import CodedSideBySide
from protea.core.strata import homology_band_for, length_band_for
from protea.core.stratum_mixture.table import IDENTITY_BANDS, LENGTH_BANDS
from protea.core.stratum_mixture.table import Path as LeafPath
from protea.core.window_placement import WindowNotPlacedError, placement_of_window


class LeafPaths:
    """The leaf paths seen so far, numbered in order of first appearance."""

    def __init__(self) -> None:
        self.paths: list[LeafPath] = []
        self.index: dict[LeafPath, int] = {}

    def code(self, path: LeafPath) -> int:
        found = self.index.get(path)
        if found is None:
            found = self.index[path] = len(self.paths)
            self.paths.append(path)
        return found


def window_placement(session: Session, window: str) -> Mapping[str, Any]:
    """The window's placement, which bands its targets by identity and length."""
    try:
        return placement_of_window(session, window)
    except WindowNotPlacedError as exc:
        raise CalibrationRefused(str(exc)) from exc


def leaf_rows(
    words: Sequence[str], window: str, kept: CodedSideBySide, placement: Mapping[str, Any]
) -> tuple[np.ndarray, list[LeafPath]]:
    """Each row's leaf path, as an index into the rows' distinct leaf paths, and those paths
    in the order :func:`window_paths` numbers them: by cell, then identity band, then length
    band (:func:`leaf_order`). ``words`` spells each protein code."""
    distinct, at = np.unique(kept.proteins, return_inverse=True)
    bands = np.zeros((distinct.size, 2), dtype=np.int64)
    for i, code in enumerate(distinct.tolist()):
        accession = words[int(code)]
        placed = placement.get(accession)
        if placed is None:
            raise CalibrationRefused(
                f"target {accession} of window {window} has no placement, so its stratum has no "
                "identity or length band; the mixture reads the bands the readings are cut by"
            )
        bands[i, 0] = IDENTITY_BANDS.index(homology_band_for(placed.identity).value)
        bands[i, 1] = LENGTH_BANDS.index(length_band_for(placed.residues).value)
    at = np.asarray(at).reshape(-1)
    cells, cell_at = np.unique(kept.rows.cells.astype(str), return_inverse=True)
    composite = (
        (np.asarray(cell_at).reshape(-1).astype(np.int64) << 16)
        | (bands[at, 0] << 8)
        | bands[at, 1]
    )
    values, inverse = np.unique(composite, return_inverse=True)
    leaves: list[LeafPath] = []
    for value in values.tolist():
        category, aspect = str(cells[value >> 16]).split(":")
        leaves.append(
            (category, aspect, IDENTITY_BANDS[(value >> 8) & 0xFF], LENGTH_BANDS[value & 0xFF])
        )
    return np.asarray(inverse).reshape(-1), leaves


def leaf_order(leaf: LeafPath) -> tuple[str, int, int]:
    """Where :func:`window_paths` numbers a leaf path among a window's new ones: by its cell's
    text, then its identity band's place, then its length band's."""
    category, aspect, identity, length = leaf
    return f"{category}:{aspect}", IDENTITY_BANDS.index(identity), LENGTH_BANDS.index(length)


def window_paths(
    words: Sequence[str],
    window: str,
    kept: CodedSideBySide,
    paths: LeafPaths,
    placement: Mapping[str, Any],
) -> np.ndarray:
    """Each row's leaf path on its window: the cell, then its protein's bands in the
    placement; the rows' paths not numbered yet are numbered in ``paths`` in
    :func:`leaf_order`."""
    inverse, leaves = leaf_rows(words, window, kept, placement)
    codes = np.array([paths.code(leaf) for leaf in leaves], dtype=np.int64)
    return codes[inverse]


__all__ = [
    "LeafPath",
    "LeafPaths",
    "leaf_order",
    "leaf_rows",
    "window_paths",
    "window_placement",
]
