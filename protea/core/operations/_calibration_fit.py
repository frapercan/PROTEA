"""The rows a calibration fit reads on its fitting windows, and what it keeps of its scores.

For every source and fitting window: the source's scores on the window's targets
(a set per window, or a lower level's out-of-fold artifact), made hierarchy-consistent
under the window's ancestry before anything is dropped; the rows of the window's
benchmark pairs kept as **scoring rows**; among them the **fitting rows**, without the
partial-knowledge known terms, the terms outside the terms of interest and the roots
(the rows the evaluator scores); each row's label (the term is among the pair's
gains), its stratum key (the t0 category, never the evaluator's) and its protein's
fold. Only a fit reads a window's truth, and only a fitting window's.

After the fit, each window's out-of-fold calibrated scores are restored under the
window's ancestry, kept as the out-of-fold artifact, and evaluated to declare the
thresholds (:mod:`protea.core.operations._calibration_records`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from protea.core.calibration.artifacts import out_of_fold_table, rows_of
from protea.core.calibration.folds import FoldAssignment
from protea.core.calibration.regime import SourceFrame
from protea.core.calibration.strata import UNDECLARED, StratumKey, cell_of
from protea.core.domain.aspect import Aspect
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations._calibration_frame import CalibrationRefused, FitWindow
from protea.core.operations._calibration_rows import (
    AttributeReader,
    RestoredRows,
    restored,
    row_attributes,
    undeclared_attributes,
)
from protea.core.t0_category import disagreement_table
from protea.core.term_frequency import ROOTS

#: An aspect code to the CAFA aspect a cell is spelled with.
CAFA_OF: dict[str, str] = {aspect.code: aspect.cafa for aspect in Aspect}


@dataclass
class WindowSlice:
    """One source's scoring rows on one window, as aligned lists."""

    window: str
    proteins: list[str]
    terms: list[str]
    aspects: list[str]
    scores: np.ndarray
    fitting: np.ndarray
    labels: np.ndarray
    keys: list[StratumKey]
    restoration: dict[str, int]


def benchmark_rows(fit: FitWindow, rows: RestoredRows) -> tuple[RestoredRows, list[str]]:
    """The rows of the window's benchmark pairs, and each one's aspect code."""
    keep: list[int] = []
    aspects: list[str] = []
    for i, (protein, term) in enumerate(zip(rows.proteins, rows.terms, strict=True)):
        aspect = fit.side.aspect_of.get(term)
        if aspect is not None and (protein, aspect) in fit.benchmark:
            keep.append(i)
            aspects.append(aspect)
    kept = RestoredRows(
        proteins=[rows.proteins[i] for i in keep],
        terms=[rows.terms[i] for i in keep],
        scores=rows.scores[keep],
        restoration=rows.restoration,
    )
    return kept, aspects


def scoring_slice(
    fit: FitWindow,
    rows: tuple[RestoredRows, list[str]],
    attributes: tuple[list[str], list[str]],
    key_parts: tuple[str, str],
) -> WindowSlice:
    """The scoring rows of one window, each with its fitting flag, label and stratum key.

    ``rows`` are :func:`benchmark_rows`'s; ``attributes`` each row's route and band;
    ``key_parts`` the source's label and channel.
    """
    kept, aspects = rows
    label, channel = key_parts
    routes, bands = attributes
    pairs = list(zip(kept.proteins, kept.terms, aspects, strict=True))
    fitting = np.array(
        [
            t in fit.toi
            and t not in ROOTS
            and not (fit.benchmark[(p, a)] == "PK" and t in fit.pk_known.get(p, frozenset()))
            for p, t, a in pairs
        ],
        dtype=bool,
    )
    labels = np.array([t in fit.gains.get(p, frozenset()) for p, t, _ in pairs], dtype=bool)
    keys = [
        StratumKey(fit.side.t0.category(p, a).code, CAFA_OF[a], label, channel, route, band)
        for (p, _, a), route, band in zip(pairs, routes, bands, strict=True)
    ]
    counts = kept.restoration
    return WindowSlice(
        window=str(fit.window.id),
        proteins=kept.proteins,
        terms=kept.terms,
        aspects=aspects,
        scores=kept.scores,
        fitting=fitting,
        labels=labels,
        keys=keys,
        restoration={
            "rows_in": counts.rows_in,
            "rows_out": counts.rows_out,
            "raised": counts.raised,
            "added": counts.added,
        },
    )


@dataclass
class SourceSlices:
    """One source's slices over the fitting windows, and how to join them into a frame."""

    label: str
    slices: list[WindowSlice] = field(default_factory=list)

    def frame(self, folds: FoldAssignment) -> SourceFrame:
        keys: dict[StratumKey, int] = {}
        index = [keys.setdefault(k, len(keys)) for s in self.slices for k in s.keys]
        proteins = [p for s in self.slices for p in s.proteins]
        if not proteins:
            raise CalibrationRefused(
                f"source {self.label!r} has no row in any benchmark pair of the fitting windows"
            )
        return SourceFrame(
            label=self.label,
            keys=tuple(keys),
            key_index=np.asarray(index, dtype=np.int64),
            scores=np.concatenate([s.scores for s in self.slices]),
            folds=folds.folds_of(proteins),
            fitting=np.concatenate([s.fitting for s in self.slices]),
            labels=np.concatenate([s.labels for s in self.slices]).astype(np.float64),
            proteins=np.asarray(proteins, dtype=object),
        )


def attributes_of(
    reader: AttributeReader,
    kind: str,
    row: dict[str, Any] | None,
    rows: RestoredRows,
    strata: Sequence[str],
) -> tuple[list[str], list[str]]:
    """Each row's route and band when the fit declares either key, else the undeclared value."""
    if "route" not in strata and "identity_band" not in strata:
        return undeclared_attributes(rows)
    routes, bands = row_attributes(reader, kind, row or {}, rows)
    return (
        routes if "route" in strata else [UNDECLARED] * rows.size,
        bands if "identity_band" in strata else [UNDECLARED] * rows.size,
    )


def artifact_scores(table: pa.Table, window: str) -> pa.Table:
    """One window's rows of a lower level's out-of-fold artifact, as a table of scores."""
    mine = table.filter(pc.equal(table["window"], window))
    return pa.table(
        {
            "protein_accession": mine["protein"],
            "go_id": mine["term"],
            "score": mine["score"],
        }
    )


def lower_level_rows(artifact: pa.Table, label: str, window: str, fit: FitWindow) -> RestoredRows:
    """A source read through a lower level's out-of-fold artifact on one window."""
    return restored(artifact_scores(rows_of(artifact, label), window), fit.side)


def restored_window_scores(
    fit: FitWindow, slice_: WindowSlice, scores: np.ndarray
) -> tuple[pa.Table, dict[str, int]]:
    """A window's out-of-fold calibrated scores, restored under its ancestry, and what moved."""
    table = pa.table(
        {
            "protein_accession": pa.array(slice_.proteins, pa.string()),
            "go_id": pa.array(slice_.terms, pa.string()),
            "score": pa.array(np.asarray(scores, dtype=np.float64), pa.float64()),
        }
    )
    rows, counts = restore_with_counts(table, fit.side.ancestry)
    return rows, {"raised": counts.raised, "added": counts.added, "rows": counts.rows_out}


def artifact_rows(fit: FitWindow, label: str, scores: pa.Table, folds: FoldAssignment) -> pa.Table:
    """A window's restored out-of-fold scores as rows of the out-of-fold artifact."""
    proteins = [str(p) for p in scores["protein_accession"].to_pylist()]
    terms = [str(t) for t in scores["go_id"].to_pylist()]
    aspects = [CAFA_OF.get(fit.side.aspect_of.get(t, ""), "") for t in terms]
    return out_of_fold_table(
        str(fit.window.id),
        label,
        (
            proteins,
            aspects,
            terms,
            np.asarray(scores["score"].to_numpy(zero_copy_only=False), dtype=np.float64),
            folds.folds_of(proteins),
        ),
    )


def covered_pairs(sources: Sequence[SourceSlices], window: str) -> set[tuple[str, str]]:
    """The (protein, aspect) pairs of a window some source proposes for."""
    return {
        (p, a)
        for source in sources
        for s in source.slices
        if s.window == window
        for p, a in zip(s.proteins, s.aspects, strict=True)
    }


def window_record(fit: FitWindow, covered: set[tuple[str, str]]) -> dict[str, Any]:
    """A fitting window's record: its pairs, the recall gap, the t0 categories' disagreement."""
    pairs = [(p, a, c) for (p, a), c in sorted(fit.benchmark.items())]
    return {
        "evaluation_set_id": str(fit.window.id),
        "benchmark_pairs": len(pairs),
        "pairs_without_a_candidate": len(set(fit.benchmark) - covered),
        "t0_category_disagreement": disagreement_table(fit.side.t0, pairs),
    }


def coverage_record(source: SourceSlices) -> dict[str, Any]:
    """Per window, the share of a source's fitting rows in each channel, route and band."""
    out: dict[str, Any] = {}
    for s in source.slices:
        keys = [k for k, f in zip(s.keys, s.fitting, strict=True) if f]
        total = max(len(keys), 1)
        out[s.window] = {
            part: {
                value: sum(1 for k in keys if getattr(k, part) == value) / total
                for value in sorted({getattr(k, part) for k in keys})
            }
            for part in ("channel", "route", "band")
        }
        out[s.window]["fitting_rows"] = len(keys)
        out[s.window]["cells"] = sorted({cell_of(k.category, k.aspect) for k in keys})
    return out


__all__ = [
    "CAFA_OF",
    "benchmark_rows",
    "SourceSlices",
    "WindowSlice",
    "artifact_rows",
    "artifact_scores",
    "attributes_of",
    "coverage_record",
    "covered_pairs",
    "lower_level_rows",
    "restored_window_scores",
    "scoring_slice",
    "window_record",
]
