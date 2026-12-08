"""One source's regime calibration: its strata merged nested in the folds, an isotonic map each.

The fit reads one source's **scoring rows** on the fitting windows: every candidate
(protein, term) of the windows' benchmark pairs, after the raw scores' hierarchy
restoration, each with its calibration stratum (:mod:`~protea.core.calibration.calibration_stratum`),
its protein's fold and its label. The **fitting rows** are the scoring rows the
evaluator would score (the partial-knowledge known terms, the terms outside the
terms of interest and the roots left out); only they choose merges and fit maps.

For each outer fold ``f`` (:func:`protea.core.calibration.nested.nested_cross_validated`):
the merges are chosen by a cross-validation inside the folds other than ``f``
(:func:`~protea.core.calibration.merging.choose_merges`), an isotonic map is fitted
per final stratum on those folds, and every scoring row of fold ``f`` is scored by
them, before any restoration: these are the out-of-fold calibrated scores. The full
model, which the apply step uses, takes its merges from a cross-validation over every
fold and its maps from every fold.

A row whose stratum the model never saw (its key absent from the training rows of a
fold, or from every fitting row for the full model) is scored by the source's own map,
fitted on the same rows with every stratum pooled, and counted: :class:`StrataMaps`
says how many.

A fit that keeps the raw order within blocks (``keep_raw_order_within_blocks``) fits
the same merges and the same maps, and records each map's block ends, so every map,
the fold models' and the full model's, reads a score keeping the raw order within its
blocks (:mod:`protea.core.calibration.isotonic`): the out-of-fold scores and every apply
of the full model read it so. The merges compare plain maps either way.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import cached_property, partial
from typing import Any

import numpy as np

from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.calibration.isotonic import StepFunction, fit_isotonic
from protea.core.calibration.merging import MergePlan, StratumRows, choose_merges
from protea.core.calibration.nested import (
    EmptyFoldModel,
    FoldLayout,
    NestedFit,
    nested_cross_validated,
)
from protea.core.calibration.venn_abers import out_of_fold_widths


@dataclass(frozen=True)
class SourceFrame:
    """One source's scoring rows on the fitting windows, aligned arrays.

    The arrays may be compact: ``key_index``, ``folds`` and ``proteins`` (codes, one
    per protein) any integer type, ``labels`` boolean; ``scores`` are float64, the
    precision the maps' block starts are written in. Every computation reads the labels
    as 0 and 1 in float64 (a sum of them is exact), so a frame of booleans and one of
    floats fit the same maps.

    The fitting flags and the labels are read by the fit, its records and the coverage
    record only. A frame :meth:`released` after its fit holds both as empty arrays, so
    its rows are scored out of fold without them; its fitting rows and its coverage are
    refused rather than read from rows that are not there.
    """

    label: str
    keys: tuple[StratumKey, ...]
    key_index: np.ndarray
    scores: np.ndarray
    folds: np.ndarray
    fitting: np.ndarray
    labels: np.ndarray
    proteins: np.ndarray

    def __post_init__(self) -> None:
        n = self.key_index.shape[0]
        names: tuple[str, ...] = ("scores", "folds", "proteins")
        if not self.is_released:
            names += ("fitting", "labels")
        for name in names:
            if getattr(self, name).shape[0] != n:
                raise ValueError(f"{self.label}: {name} is not aligned with the rows")

    @property
    def is_released(self) -> bool:
        """Whether the frame's fitting flags and labels were released after its fit."""
        return bool(self.key_index.shape[0]) and self.fitting.shape[0] == self.labels.shape[0] == 0

    def released(self) -> SourceFrame:
        """The frame without its fitting flags and labels, the columns only a fit reads.

        The other columns are the same arrays, not copies.
        """
        empty = np.zeros(0, dtype=np.bool_)
        return replace(self, fitting=empty, labels=empty)

    def fitting_rows(self) -> StratumRows:
        """The rows that choose merges and fit maps, as the merges read them."""
        if self.is_released:
            raise ValueError(f"{self.label}: a released frame holds no fitting flags or labels")
        keep = np.flatnonzero(self.fitting)
        return StratumRows(
            keys=self.keys,
            key_index=self.key_index[keep],
            scores=self.scores[keep],
            labels=self.labels[keep],
            folds=self.folds[keep],
        )


@dataclass(frozen=True)
class StrataMaps:
    """A plan's maps: one step function per final stratum and the source's own map."""

    plan: MergePlan
    maps: tuple[StepFunction, ...]
    source_map: StepFunction
    _where: dict[str, int] = field(default_factory=dict, compare=False, repr=False)

    def __post_init__(self) -> None:
        self._where.update(self.plan.stratum_of_key())

    def stratum_of(self, key_text: str) -> int | None:
        """The final stratum of a key, or None for a key the plan never saw."""
        return self._where.get(key_text)

    def apply(self, key_texts: Sequence[str], scores: np.ndarray) -> tuple[np.ndarray, int]:
        """Each row mapped by its stratum's map, and how many rows the source's map took."""
        strata = np.array([self._where.get(k, -1) for k in key_texts], dtype=np.int64)
        return self._mapped(strata, scores)

    def apply_keys(
        self, keys: Sequence[StratumKey], key_index: np.ndarray, scores: np.ndarray
    ) -> tuple[np.ndarray, int]:
        """:meth:`apply` for rows given as indices into ``keys``: a key's stratum is read once."""
        per_key = np.array([self._where.get(key.text(), -1) for key in keys], dtype=np.int64)
        return self._mapped(per_key[np.asarray(key_index, dtype=np.int64)], scores)

    def _mapped(self, strata: np.ndarray, scores: np.ndarray) -> tuple[np.ndarray, int]:
        scores = np.asarray(scores, dtype=np.float64)
        out = np.empty(scores.shape[0], dtype=np.float64)
        for s in np.unique(strata):
            rows = strata == s
            out[rows] = (self.source_map if s < 0 else self.maps[int(s)])(scores[rows])
        return out, int((strata < 0).sum())

    def document(self) -> dict[str, Any]:
        return {
            **self.plan.document(),
            "maps": [m.document() for m in self.maps],
            "source_map": self.source_map.document(),
        }

    @classmethod
    def from_document(cls, document: dict[str, Any]) -> StrataMaps:
        keys: list[StratumKey] = []
        strata: list[tuple[int, ...]] = []
        for group in document["strata"]:
            start = len(keys)
            keys.extend(StratumKey.from_text(text) for text in group)
            strata.append(tuple(range(start, len(keys))))
        plan = MergePlan(keys=tuple(keys), strata=tuple(strata), log=())
        return cls(
            plan=plan,
            maps=tuple(StepFunction.from_document(m) for m in document["maps"]),
            source_map=StepFunction.from_document(document["source_map"]),
        )


def fit_maps(
    table: StratumRows,
    rows: np.ndarray,
    plan: MergePlan,
    *,
    keep_raw_order_within_blocks: bool = False,
) -> StrataMaps:
    """An isotonic map per final stratum on ``rows`` (indices into ``table``), and the source's.

    A model with no training row knows nothing and is refused (:class:`EmptyFoldModel`);
    a stratum without a training row of its own is mapped by the source's map. With
    ``keep_raw_order_within_blocks`` every map records its block ends and keeps the raw
    order within its blocks.
    """
    rows = np.asarray(rows, dtype=np.int64)
    if rows.size == 0:
        raise EmptyFoldModel("a map is fitted on at least one training row, and none was given")
    fit = partial(fit_isotonic, keep_raw_order_within_blocks=keep_raw_order_within_blocks)
    source_map = fit(table.scores[rows], table.labels[rows])
    maps: list[StepFunction] = []
    for group in plan.strata:
        mine = rows[np.isin(table.key_index[rows], np.asarray(group, dtype=np.int64))]
        maps.append(fit(table.scores[mine], table.labels[mine]) if mine.size else source_map)
    return StrataMaps(plan=plan, maps=tuple(maps), source_map=source_map)


@dataclass(frozen=True)
class RegimeFit:
    """A source's nested fit, its frame and its records; its rows scored out of fold on demand.

    :meth:`scores_of` scores a span of the frame's rows (a window's), each by the model
    of its own fold, so a fit's out-of-fold scores are made one window at a time; a
    row's score depends on its own key, score and fold only, so a span's scores are the
    same rows' scores of :attr:`out_of_fold`, which scores every row at once.
    """

    label: str
    nested: NestedFit[StrataMaps]
    frame: SourceFrame
    record: dict[str, Any]

    @property
    def full(self) -> StrataMaps:
        return self.nested.full_model

    def scores_of(self, start: int, stop: int) -> tuple[np.ndarray, int]:
        """The out-of-fold calibrated scores of rows ``[start, stop)``, and how many of them
        the source's map scored (their key unseen by their fold's model)."""
        frame = self.frame
        keys = frame.key_index[start:stop]
        scores = frame.scores[start:stop]
        mapped = [0]

        def score(model: StrataMaps, rows: np.ndarray) -> np.ndarray:
            values, fallback = model.apply_keys(frame.keys, keys[rows], scores[rows])
            mapped[0] += fallback
            return values

        return self.nested.out_of_fold(frame.folds[start:stop], score), mapped[0]

    @cached_property
    def _every_row(self) -> tuple[np.ndarray, int]:
        return self.scores_of(0, int(self.frame.key_index.shape[0]))

    @property
    def out_of_fold(self) -> np.ndarray:
        """Every scoring row's out-of-fold calibrated score."""
        return self._every_row[0]

    @property
    def source_mapped(self) -> int:
        """How many scoring rows the source's map scored."""
        return self._every_row[1]


def _census(
    key_index: np.ndarray, labels: np.ndarray, proteins: np.ndarray, size: int
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Per key, its fitting rows, their positives and their distinct proteins."""
    key_index = np.asarray(key_index, dtype=np.int64)
    rows = np.bincount(key_index, minlength=size)
    positives = np.bincount(key_index, weights=np.asarray(labels, dtype=np.float64), minlength=size)
    if key_index.size:
        codes = np.unique(np.asarray(proteins), return_inverse=True)[1].reshape(-1)
        width = np.int64(int(codes.max()) + 1)
        pairs = np.unique(key_index * width + codes)
        distinct = np.bincount(pairs // width, minlength=size)
    else:
        distinct = np.zeros(size, dtype=np.int64)
    return rows, positives, distinct


def _records(
    frame: SourceFrame, table: StratumRows, nested: NestedFit[StrataMaps], count: int
) -> dict[str, Any]:
    """The tree before and after merging, the maps, the Venn-Abers widths and the nested choices.

    The census of a stratum counts its fitting rows (``table``), their positives and
    their distinct proteins.
    """
    proteins = frame.proteins[np.flatnonzero(frame.fitting)]
    rows, positives, distinct = _census(table.key_index, table.labels, proteins, len(frame.keys))
    before = [
        {
            "stratum": key.text(),
            "rows": int(rows[k]),
            "positives": int(positives[k]),
            "proteins": int(distinct[k]),
        }
        for k, key in enumerate(frame.keys)
        if rows[k]
    ]
    after = []
    full = nested.full_model
    for s, group in enumerate(full.plan.strata):
        mine = np.isin(table.key_index, np.asarray(group, dtype=np.int64))
        after.append(
            {
                "keys": [frame.keys[k].text() for k in group],
                "rows": int(mine.sum()),
                "positives": int(np.asarray(table.labels[mine], dtype=np.float64).sum()),
                "proteins": int(np.unique(proteins[mine]).size),
                "map": full.maps[s].document(),
                "venn_abers": out_of_fold_widths(
                    table.scores[mine], table.labels[mine], table.folds[mine], count
                ),
            }
        )
    return {
        "before": before,
        "after": after,
        "merges": [step.document() for step in full.plan.log],
        "source_map": full.source_map.document(),
        "nested": nested.record(lambda plan: plan.document()),
    }


def fit_source(
    frame: SourceFrame, count: int, *, keep_raw_order_within_blocks: bool = False
) -> RegimeFit:
    """The nested regime calibration of one source, and its out-of-fold calibrated scores.

    With ``keep_raw_order_within_blocks`` the merges and the maps are the same, and every
    map keeps the raw order within its blocks.
    """
    table = frame.fitting_rows()
    if table.key_index.size == 0:
        raise ValueError(f"source {frame.label} has no fitting row on the fitting windows")

    layout = FoldLayout(count)

    def choose(training: tuple[int, ...]) -> MergePlan:
        return choose_merges(table, training, layout.training_parts(training))

    def fit(rows: np.ndarray, plan: MergePlan) -> StrataMaps:
        return fit_maps(
            table, rows, plan, keep_raw_order_within_blocks=keep_raw_order_within_blocks
        )

    nested = nested_cross_validated(table.folds, choose, fit, count=count)
    return RegimeFit(
        label=frame.label,
        nested=nested,
        frame=frame,
        record=_records(frame, table, nested, count),
    )


#: The key parts whose values an apply must have seen in its fit (feature coverage parity).
PARITY_PARTS: tuple[str, ...] = ("channel", "route", "band")


def seen_values(keys: Iterable[StratumKey]) -> dict[str, list[str]]:
    """The channel, route and band values ``keys`` hold: what a fit's scoring rows covered."""
    keys = list(keys)
    return {part: sorted({getattr(key, part) for key in keys}) for part in PARITY_PARTS}


def unseen_values(
    seen: Mapping[str, Sequence[str]], applied: Sequence[StratumKey]
) -> dict[str, list[str]]:
    """The channel, route and band values the applied rows hold and the fitting windows did not."""
    out: dict[str, list[str]] = {}
    for part in PARITY_PARTS:
        new = sorted({getattr(key, part) for key in applied} - set(seen.get(part, ())))
        if new:
            out[part] = new
    return out


def apply_maps(
    maps: StrataMaps, keys: Sequence[StratumKey], scores: np.ndarray
) -> tuple[np.ndarray, int]:
    """Each row through its stratum's map; a key the fit never saw through the source's map."""
    return maps.apply([key.text() for key in keys], scores)


__all__ = [
    "PARITY_PARTS",
    "RegimeFit",
    "SourceFrame",
    "StrataMaps",
    "apply_maps",
    "fit_maps",
    "fit_source",
    "seen_values",
    "unseen_values",
]
