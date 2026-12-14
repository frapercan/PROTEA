"""The model a cluster's fit serves, held to the rows it was fitted on without fitting it again.

:mod:`~protea.core.calibration_files.fits` holds a fit's fold models to the stored scores of
a sample of rows; the model the weights serve is its full model, which no stored score comes
from. Each kind's full model is held here by a check as cheap as reading its rows once, a
batch at a time, and exact up to the tolerance a reproduced score has:

- **an isotonic map** (:class:`BlocksTally`), a regime calibration's per final stratum and
  its source map, or a calibrated maximum's per cell, fitted by
  :func:`~protea.core.calibration.isotonic.fit_isotonic`: each block holds some of the rows
  it was fitted on, starts at their smallest score (and, keeping the raw order, ends at their
  largest) and its level is their labels' mean;
- **a regime calibration** (:func:`regime_full_held`): every map of the full model on the
  source's fitting rows under the fit's own merges (a final stratum with no fitting row is
  the source map), and the record's maps the ones it serves;
- **a calibrated maximum** (:class:`ServedCombination`): the full combination of the payload's
  rule and sub-sources, a map for every cell its fitting rows hold and no other, each map on
  the combined scores of its cell's fitting rows; the rule's own fitted weights (a convex
  mix's alphas, a weighted vote's average precisions) are fitted on every row at once and are
  not held here;
- **a stratum mixture** (:func:`mixture_table_held`): the table's strata are the windows'
  leaves', each stratum counts the windows' fitting rows under it and their
  information-accretion mass, and the record's choice of the full fit is the table's; its
  weights are fitted on every row at once and are not held here.

Pure: numpy and the calibration cores.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np

from protea.core.calibration.isotonic import StepFunction
from protea.core.calibration.maximum import Combination, CombinationRows, subset_rows
from protea.core.calibration.regime import SourceFrame, StrataMaps
from protea.core.calibration_files.fits import (
    REPRODUCED_TOLERANCE,
    CombinationFitRead,
    MixtureFitRead,
    RegimeSourceFit,
)
from protea.core.fit_files import FilesRefused, plain
from protea.core.stratum_mixture.table import StratumTree, key_text, render_strength

#: Rows of a frame read at a time by :func:`regime_full_held`.
_CHUNK = 1 << 22
#: How far a node's information-accretion mass may stray from the table's, which renders it at
#: six decimals.
MASS_TOLERANCE = 1e-6


class BlocksTally:
    """Per block of each step function, the rows it was fitted on, counted a batch at a time:
    how many, how many are positive, and their smallest and largest score."""

    def __init__(self, functions: Sequence[StepFunction], names: Sequence[str]) -> None:
        self.functions = list(functions)
        self.names = list(names)
        sizes = [function.blocks for function in self.functions]
        self.offsets = np.concatenate(([0], np.cumsum(sizes, dtype=np.int64)))
        total = int(self.offsets[-1])
        self.rows = np.zeros(total, dtype=np.int64)
        self.positives = np.zeros(total, dtype=np.float64)
        self.lowest = np.full(total, np.inf)
        self.highest = np.full(total, -np.inf)

    def add(self, which: int, scores: np.ndarray, labels: np.ndarray) -> None:
        """Rows the ``which``-th function was fitted on: their scores and 0 or 1 labels."""
        scores = np.asarray(scores, dtype=np.float64)
        if not scores.size:
            return
        function = self.functions[which]
        last = function.blocks - 1
        block = np.clip(np.searchsorted(function.starts, scores, side="right") - 1, 0, last)
        at = slice(int(self.offsets[which]), int(self.offsets[which + 1]))
        self.rows[at] += np.bincount(block, minlength=function.blocks)
        weights = np.asarray(labels, dtype=np.float64)
        self.positives[at] += np.bincount(block, weights=weights, minlength=function.blocks)
        np.minimum.at(self.lowest[at], block, scores)
        np.maximum.at(self.highest[at], block, scores)

    def fitted_rows(self, which: int) -> int:
        """How many rows the ``which``-th function was given."""
        return int(self.rows[int(self.offsets[which]) : int(self.offsets[which + 1])].sum())

    def refuse_unless_fitted(self, skip: Sequence[int] = ()) -> float:
        """Refuse a function, but those of ``skip``, a block of which holds none of its rows,
        does not start at their smallest score (nor end at their largest, when it keeps the
        raw order), or whose level is not their labels' mean; the largest gap of a level."""
        gap = 0.0
        for which, function in enumerate(self.functions):
            if which in skip:
                continue
            at = slice(int(self.offsets[which]), int(self.offsets[which + 1]))
            rows = self.rows[at]
            what = self.names[which]
            if np.any(rows == 0):
                raise FilesRefused(f"{what}: a block holds none of its rows: fitted on other rows")
            ends = function.ends
            if not np.array_equal(self.lowest[at], function.starts) or (
                ends is not None and not np.array_equal(self.highest[at], ends)
            ):
                raise FilesRefused(
                    f"{what}: its blocks do not start and end at its rows' scores: fitted on "
                    "other rows"
                )
            found = float(np.max(np.abs(self.positives[at] / rows - function.values)))
            if not found <= REPRODUCED_TOLERANCE:
                raise FilesRefused(
                    f"{what}: its levels are not its rows' label means (a gap of {found:.3g}): "
                    "fitted on other rows"
                )
            gap = max(gap, found)
        return gap


def regime_full_held(source: RegimeSourceFit, frame: SourceFrame) -> float:
    """Refuse a source whose full model, the maps its weights serve, is not fitted on the
    frame's fitting rows under its own merges; the largest gap of a level.

    ``frame`` is the source's frame before its fitting flags and labels are released. Read a
    chunk of rows at a time.
    """
    body = source.full.document()
    after = [entry.get("map") for entry in source.record.get("after") or []]
    if plain(after) != plain(body.get("maps")) or plain(source.record.get("source_map")) != plain(
        body.get("source_map")
    ):
        raise FilesRefused("its record's maps are not the maps it serves")
    model = StrataMaps.from_document(body)
    names = ["the source map", *(f"the map of final stratum {s}" for s in range(len(model.maps)))]
    tally = BlocksTally([model.source_map, *model.maps], names)
    per_key = np.array(
        [-1 if (s := model.stratum_of(key.text())) is None else s for key in frame.keys],
        dtype=np.int64,
    )
    total = int(frame.key_index.shape[0])
    for start in range(0, total, _CHUNK):
        window = slice(start, min(total, start + _CHUNK))
        keep = np.asarray(frame.fitting[window], dtype=bool)
        scores = np.asarray(frame.scores[window], dtype=np.float64)[keep]
        labels = np.asarray(frame.labels[window])[keep]
        strata = per_key[np.asarray(frame.key_index[window], dtype=np.int64)[keep]]
        tally.add(0, scores, labels)
        for stratum in np.unique(strata[strata >= 0]).tolist():
            mine = strata == stratum
            tally.add(int(stratum) + 1, scores[mine], labels[mine])
    empty = [s + 1 for s in range(len(model.maps)) if tally.fitted_rows(s + 1) == 0]
    source_map = model.source_map.document()
    if any(model.maps[s - 1].document() != source_map for s in empty):
        raise FilesRefused("a final stratum without fitting rows is not mapped by the source map")
    return tally.refuse_unless_fitted(empty)


class ServedCombination:
    """A calibrated maximum's full combination, the model its weights serve, held to the
    windows' rows a batch at a time (:meth:`add`) and refused at the end (:meth:`held`)."""

    def __init__(self, read: CombinationFitRead, options: Mapping[str, Any]) -> None:
        try:
            self.combination = Combination.from_document(read.record["combination"])
        except (KeyError, TypeError, ValueError) as error:
            raise FilesRefused(f"its record names no combination it serves: {error!r}") from error
        rule, by_kind = self.combination.rule, self.combination.labels_by_kind
        if rule != options["rule"] or plain(by_kind) != plain(options["labels_by_kind"]):
            raise FilesRefused("the combination it serves is of another rule or sub-sources")
        self.cells = sorted(self.combination.cell_maps)
        maps = [self.combination.cell_maps[cell] for cell in self.cells]
        self.tally = BlocksTally(maps, [f"the map of cell {cell}" for cell in self.cells])
        self.seen: set[str] = set()

    def add(self, rows: CombinationRows, labels: np.ndarray, fitting: np.ndarray) -> None:
        """A batch of a window's rows side by side, with their labels and fitting flags."""
        keep = np.flatnonzero(np.asarray(fitting, dtype=bool))
        if not keep.size:
            return
        mine = subset_rows(rows, keep)
        raw = self.combination.combine(mine)
        cells = np.asarray(mine.cells).astype(str)
        held = np.asarray(labels)[keep]
        for cell in np.unique(cells).tolist():
            self.seen.add(cell)
            if cell not in self.combination.cell_maps:
                raise FilesRefused(f"the combination it serves maps no cell {cell}")
            at = cells == cell
            self.tally.add(self.cells.index(cell), raw[at], held[at])

    def held(self) -> float:
        """Refuse a combination whose maps are not its cells' on the rows added; the largest
        gap of a level."""
        if sorted(self.seen) != self.cells:
            raise FilesRefused(f"the combination it serves maps cells {self.cells}")
        return self.tally.refuse_unless_fitted()


class LeafTally:
    """Per leaf path (an index into the export's paths), the windows' fitting rows and their
    information-accretion mass, counted a batch at a time."""

    def __init__(self) -> None:
        self.rows = np.zeros(0, dtype=np.int64)
        self.mass = np.zeros(0, dtype=np.float64)

    def add(self, path_of_row: np.ndarray, fitting: np.ndarray, mass: np.ndarray) -> None:
        paths = np.asarray(path_of_row, dtype=np.int64)
        keep = np.asarray(fitting, dtype=bool)
        size = max(self.rows.size, int(paths.max()) + 1 if paths.size else 0)
        self.rows = np.pad(self.rows, (0, size - self.rows.size))
        self.mass = np.pad(self.mass, (0, size - self.mass.size))
        self.rows += np.bincount(paths[keep], minlength=size)
        weights = np.where(keep, np.asarray(mass, dtype=np.float64), 0.0)
        self.mass += np.bincount(paths, weights=weights, minlength=size)


def _per_node(tree: StratumTree, per_leaf: np.ndarray) -> np.ndarray:
    cumulative = np.concatenate(([0.0], np.cumsum(per_leaf, dtype=np.float64)))
    return cumulative[tree.last_leaf] - cumulative[tree.first_leaf]


def mixture_table_held(
    read: MixtureFitRead, leaf_paths: Sequence[Sequence[str]], tally: LeafTally
) -> float:
    """Refuse a mixture whose table, the model its weights serve, is not over the windows'
    leaves, counting their fitting rows and mass under each stratum, with the record's choice
    of the full fit; the largest gap of a stratum's mass."""
    tree = StratumTree.over(leaf_paths)
    nodes = read.table.nodes
    if [node.key for node in nodes] != list(tree.keys):
        raise FilesRefused("the table's strata are not the windows' leaves'")
    leaves = len(tree.leaves)
    at = tree.leaf_index(leaf_paths)
    per_leaf_rows, per_leaf_mass = np.zeros(leaves), np.zeros(leaves)
    per_leaf_rows[at[: tally.rows.size]] = tally.rows
    per_leaf_mass[at[: tally.mass.size]] = tally.mass
    rows = np.rint(_per_node(tree, per_leaf_rows)).astype(np.int64)
    mass = _per_node(tree, per_leaf_mass)
    for node, found in zip(nodes, rows.tolist(), strict=True):
        if int(node.rows) != found:
            raise FilesRefused(
                f"the table's stratum {key_text(node.key)} counts {node.rows} fitting rows, and "
                f"the windows hold {found}: it was fitted on other rows"
            )
    gaps = np.abs(np.array([node.mass for node in nodes]) - mass)
    gap = float(gaps.max()) if gaps.size else 0.0
    if not gap <= MASS_TOLERANCE + REPRODUCED_TOLERANCE * float(np.max(np.abs(mass), initial=0)):
        raise FilesRefused(f"the table's masses are not the windows' (a gap of {gap:.3g})")
    full = read.record.get("full") or {}
    children = [node for node in nodes if node.level > 0]
    chosen = {
        "strength": render_strength(read.table.strength),
        "kept_strata": sum(1 for node in children if node.kept),
        "strata": len(children),
    }
    if any(plain(full.get(key)) != plain(value) for key, value in chosen.items()):
        raise FilesRefused("the record's choice of the full fit is not the table's")
    return gap


__all__ = [
    "MASS_TOLERANCE",
    "BlocksTally",
    "LeafTally",
    "ServedCombination",
    "mixture_table_held",
    "regime_full_held",
]
