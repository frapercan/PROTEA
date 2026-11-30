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
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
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
    """One source's scoring rows on the fitting windows, aligned arrays."""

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
        for name in ("scores", "folds", "fitting", "labels", "proteins"):
            if getattr(self, name).shape[0] != n:
                raise ValueError(f"{self.label}: {name} is not aligned with the rows")

    def fitting_rows(self) -> StratumRows:
        """The rows that choose merges and fit maps, as the merges read them."""
        keep = np.flatnonzero(self.fitting)
        return StratumRows(
            keys=self.keys,
            key_index=self.key_index[keep],
            scores=self.scores[keep],
            labels=self.labels[keep].astype(np.float64),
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
        scores = np.asarray(scores, dtype=np.float64)
        strata = np.array([self._where.get(k, -1) for k in key_texts], dtype=np.int64)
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


def fit_maps(table: StratumRows, rows: np.ndarray, plan: MergePlan) -> StrataMaps:
    """An isotonic map per final stratum on ``rows`` (indices into ``table``), and the source's.

    A model with no training row knows nothing and is refused (:class:`EmptyFoldModel`);
    a stratum without a training row of its own is mapped by the source's map.
    """
    rows = np.asarray(rows, dtype=np.int64)
    if rows.size == 0:
        raise EmptyFoldModel("a map is fitted on at least one training row, and none was given")
    source_map = fit_isotonic(table.scores[rows], table.labels[rows])
    maps: list[StepFunction] = []
    for group in plan.strata:
        mine = rows[np.isin(table.key_index[rows], np.asarray(group, dtype=np.int64))]
        maps.append(
            fit_isotonic(table.scores[mine], table.labels[mine]) if mine.size else source_map
        )
    return StrataMaps(plan=plan, maps=tuple(maps), source_map=source_map)


@dataclass(frozen=True)
class RegimeFit:
    """A source's nested fit, its out-of-fold calibrated scores and its records."""

    label: str
    nested: NestedFit[StrataMaps]
    out_of_fold: np.ndarray
    source_mapped: int
    record: dict[str, Any]

    @property
    def full(self) -> StrataMaps:
        return self.nested.full_model


def _stratum_census(frame: SourceFrame, members: np.ndarray) -> dict[str, int]:
    rows = np.flatnonzero(frame.fitting & members)
    return {
        "rows": int(rows.size),
        "positives": int(frame.labels[rows].sum()),
        "proteins": int(np.unique(frame.proteins[rows]).size),
    }


def _records(frame: SourceFrame, nested: NestedFit[StrataMaps], count: int) -> dict[str, Any]:
    """The tree before and after merging, the maps, the Venn-Abers widths and the nested choices."""
    table = frame.fitting_rows()
    before = [
        {"stratum": key.text(), **_stratum_census(frame, frame.key_index == k)}
        for k, key in enumerate(frame.keys)
        if (frame.fitting & (frame.key_index == k)).any()
    ]
    after = []
    full = nested.full_model
    for s, group in enumerate(full.plan.strata):
        members = np.isin(frame.key_index, np.asarray(group, dtype=np.int64))
        mine = np.isin(table.key_index, np.asarray(group, dtype=np.int64))
        after.append(
            {
                "keys": [frame.keys[k].text() for k in group],
                **_stratum_census(frame, members),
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


def fit_source(frame: SourceFrame, count: int) -> RegimeFit:
    """The nested regime calibration of one source, and its out-of-fold calibrated scores."""
    table = frame.fitting_rows()
    if table.key_index.size == 0:
        raise ValueError(f"source {frame.label} has no fitting row on the fitting windows")

    layout = FoldLayout(count)

    def choose(training: tuple[int, ...]) -> MergePlan:
        return choose_merges(table, training, layout.training_parts(training))

    def fit(rows: np.ndarray, plan: MergePlan) -> StrataMaps:
        return fit_maps(table, rows, plan)

    nested = nested_cross_validated(table.folds, choose, fit, count=count)
    texts = np.array([key.text() for key in frame.keys], dtype=object)[frame.key_index]
    mapped = [0]

    def score(model: StrataMaps, rows: np.ndarray) -> np.ndarray:
        values, fallback = model.apply(list(texts[rows]), frame.scores[rows])
        mapped[0] += fallback
        return values

    out_of_fold = nested.out_of_fold(frame.folds, score)
    return RegimeFit(
        label=frame.label,
        nested=nested,
        out_of_fold=out_of_fold,
        source_mapped=mapped[0],
        record=_records(frame, nested, count),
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
