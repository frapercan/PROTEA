"""Read one evaluation result at the per-cell thresholds a weights row declares.

The reading of the literature ladder: an arm's result on a window, read at the
threshold each evaluator cell declared before the read (a reading's fit, or a
transport threshold of ``declare_operating_threshold``). The per-protein grid
the evaluation stored is read at the declared column of each cell with the
evaluator's own formulas (:func:`protea.core.operating_point.grid.metric_curves`),
so a number here and the evaluator's curve at that threshold are one number.

**Per cell** (one ``evaluation_operating_point`` row, ``cells``): the declared
threshold and whether it is the grid's first or last element; the population in
both weightings (``n``, ``n_w``); ``f_micro_w``, ``f_w``, the micro and macro
precisions and recalls, the coverage and S in both weightings at it; S's minimum
in both weightings with its threshold; the oracle maximum of ``f_micro_w`` (and
of ``f_w``) with its threshold and edge, and the oracle threshold's distance
from half the oracle value (a calibrated scale puts its optimum near half its
F). **Per stratum** (the window's identity band by length band inside each
cell, from its placement): the same numbers, read on the stratum's proteins at
the cell's declared threshold, with the stratum's size, those under
``min_population`` flagged and never withheld, in a parquet named by URI and
sha256.

**The t0 category's disagreement.** On a window of LAFA's frame the reading
records the 3 x 3 table of the t0 category (what a method may key by,
:mod:`protea.core.t0_category`) against the evaluator's category over the
window's benchmark pairs. An evaluation step may read the truth; a method never
does.

A result and a threshold are read once: asking again returns the row already
written, and a ``ladder_declaration`` the first read did not carry is refused,
since a declaration precedes its read. Refused before anything is written: an
unknown result or weights, a weights row of a kind that declares no threshold or
whose bytes do not hash to its record, a result without the information-accretion
weighting, a declared threshold off the result's grid, and strata asked of a
window with no placement.

Reads one evaluation result at the per-cell thresholds a weights row declares, and writes
one ``evaluation_operating_point`` row. A job on ``protea.evaluations``. The weights are
of a kind that declares per-cell thresholds (``operating_threshold``, ``regime_calibration``
or ``calibrated_maximum``), and their artifact is read only after its bytes hash to the
registered sha256. A regime calibration of several sources declares a block per source,
and a result is read at the block of the input label its set applied.

Per cell, the result's per-protein grid is read at the declared column with the
evaluator's own formulas (:func:`protea.core.operating_point.grid.metric_curves`): the
population in both weightings (``n``, ``n_w``); ``f_micro_w``, ``f_w``, the micro and
macro precisions and recalls, the coverage and S in both weightings; S's minimum in both
weightings with its threshold; the oracle maximum of ``f_micro_w`` and of ``f_w`` with its
threshold and edge, and the oracle threshold's distance from half the oracle value. A
declared threshold off the result's grid is refused, never snapped to a neighbour. Per
stratum inside each cell (the window's identity band by length band, from its
placement), the same numbers, read on the stratum's proteins at the cell's declared
threshold, with the stratum's size and the cell's edge flag, go to a parquet under
``operating-points/<result>/<weights>/``, named on the row by URI and sha256; a stratum
under ``min_population`` is flagged and never withheld. A cell of a setting the result
records outside its set's declared coverage (:mod:`protea.core.declared_coverage`) is
listed unread, with that reason, as a cell whose weights declare no threshold is.

On a window of LAFA's frame the row also records the 3 x 3 table of the t0 category
(:mod:`protea.core.t0_category`, what a method may key by) against the evaluator's
category over the window's benchmark pairs. A result and a weights row are read once:
asking again returns the row already written, and a declaration the first read did not
carry is refused.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_result_id``
     - The result read.
   * - ``declared_threshold_id``
     - The weights whose artifact declares the per-cell thresholds.
   * - ``axes``
     - ``category`` and ``aspect`` (the cell, always), and ``homology`` and ``length``
       for the strata by default; ``coverage`` and ``gain_origin`` when asked. A strata
       axis needs the window's placement, and ``gain_origin`` the graph-only aspects
       ``place_window_targets`` keeps beside it.
   * - ``min_population``
     - Strata below this many proteins are flagged (30 by default).
   * - ``ladder_declaration``
     - Optional: the rung of the literature ladder the reading belongs to, declared before
       the read (``rung``, ``variant``, ``label``, ``stack_version``;
       :mod:`protea.core.ladder_declaration`). Recorded in the job's payload and result; it
       changes nothing the reading computes.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import uuid
from collections.abc import Iterator, Mapping
from typing import Any

import numpy as np
from pydantic import Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import own_graph_frame
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.declared_coverage import cells_outside_the_declared_coverage
from protea.core.ladder_declaration import (
    LadderDeclaration,
    refuse_unless_reading,
    summary_prefix,
)
from protea.core.operating_point import (
    DeclaredThreshold,
    ReadAt,
    load_declared_threshold_for,
)
from protea.core.operating_point.grid import extremum, metric_curves, metrics_at
from protea.core.operations._operating_point_reads import (
    OperatingPointRefused,
    ResultRead,
    operating_point_store,
    read_result,
)
from protea.core.operations._paired_panels_bootstrap import PanelArrays
from protea.core.strata import (
    coverage_band_for,
    gain_origin_in_cell,
    homology_band_for,
    length_band_for,
)
from protea.core.t0_category import disagreement_table, disagreements, t0_categories
from protea.core.utils import contract_payload, job_id_from_payload
from protea.core.window_placement import (
    WindowNotPlacedError,
    kept_graph_only_aspects,
    placement_of_window,
)
from protea.infrastructure.orm.models.annotation.evaluation_operating_point import (
    EvaluationOperatingPoint,
)
from protea.infrastructure.orm.models.job import Job

#: The axes a reading can cross. The cell is category by aspect, always; the stratum
#: axes are the window's placement of each target, and its gain origin in the cell
#: (:class:`protea.core.strata.GainOrigin`), read from the graph-only aspects kept
#: beside the placement. A reading crosses the first four unless it asks otherwise
#: (:data:`DEFAULT_AXES`): the coverage band and the gain origin joined later, and a
#: default that grew would change what an earlier payload reads.
AXES: tuple[str, ...] = ("category", "aspect", "homology", "length", "coverage", "gain_origin")
STRATUM_AXES: tuple[str, ...] = ("homology", "length", "coverage", "gain_origin")
DEFAULT_AXES: tuple[str, ...] = ("category", "aspect", "homology", "length")

#: What a stratum row carries of its cell's reading: every number
#: :func:`cell_reading` writes, read on the stratum at the cell's declared
#: threshold. The population in both weightings and the threshold; the metrics
#: in both weightings; S's minimum with its threshold in both; the oracle maxima
#: of ``f_micro_w`` and ``f_w`` with their thresholds and edges; and the oracle
#: threshold's distance from half its value, null where nothing is covered.
STRATUM_METRICS: tuple[str, ...] = (
    "n",
    "n_w",
    "tau",
    "tau_index",
    "f_micro_w",
    "f_w",
    "pr_micro_w",
    "rc_micro_w",
    "pr_w",
    "rc_w",
    "cov_w",
    "s_w",
    "ru_w",
    "mi_w",
    "f_micro",
    "f",
    "pr_micro",
    "rc_micro",
    "pr",
    "rc",
    "cov",
    "s",
    "ru",
    "mi",
    "smin",
    "tau_smin",
    "smin_w",
    "tau_smin_w",
    "oracle_f_micro_w",
    "oracle_tau_f_micro_w",
    "oracle_edge_f_micro_w",
    "oracle_f_w",
    "oracle_tau_f_w",
    "oracle_edge_f_w",
    "oracle_distance_from_half",
)


class ReadOperatingPointPayload(ProteaPayload, frozen=True):
    """The result, the weights declaring its thresholds, the axes and the population floor."""

    evaluation_result_id: str
    declared_threshold_id: str
    axes: list[str] = Field(default_factory=lambda: list(DEFAULT_AXES))
    min_population: int = Field(default=30, ge=1)
    #: The rung of the literature ladder this reading belongs to, declared before the
    #: read: the rung, the variant of the arm, its label and the stack version where the
    #: rung reads one. Recorded with the job; it changes nothing the reading computes.
    ladder_declaration: LadderDeclaration | None = None

    @field_validator("evaluation_result_id", "declared_threshold_id")
    @classmethod
    def _an_id(cls, value: str) -> str:
        return str(uuid.UUID(value))

    @field_validator("axes")
    @classmethod
    def _known_axes(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - set(AXES))
        if unknown:
            raise ValueError(f"unknown axes {unknown}; the axes are {list(AXES)}")
        if len(set(value)) != len(value):
            raise ValueError("an axis is listed more than once")
        if not {"category", "aspect"} <= set(value):
            raise ValueError("a reading is per cell: the axes include category and aspect")
        return value

    @model_validator(mode="after")
    def _a_readings_declaration(self) -> ReadOperatingPointPayload:
        refuse_unless_reading(self.ladder_declaration)
        return self


def _rounded(values: dict[str, float]) -> dict[str, float]:
    return {key: round(float(value), 6) for key, value in values.items()}


def cell_reading(
    weighted: PanelArrays, unweighted: PanelArrays, index: int, grid: np.ndarray
) -> dict[str, Any]:
    """One cell at grid column ``index``, with S's minimum and the oracle maximum beside it.

    ``n`` and ``n_w`` are the cell's population in each weighting, the rows the
    evaluator normalised by, as ``n`` is in the strata parquet. cafaeval's own
    ``n`` column is the count of proteins predicting at the threshold, which is
    ``cov`` times the population, so it is not written beside it.
    """
    cw, cu = metric_curves(weighted), metric_curves(unweighted)
    covered = cu["n"] > 0
    metrics = {**metrics_at(cw, index, suffix="_w"), **metrics_at(cu, index)}
    out: dict[str, Any] = {
        "tau": float(grid[index]),
        "tau_index": int(index),
        "n": unweighted.n,
        "n_w": weighted.n,
        **_rounded({name: value for name, value in metrics.items() if name not in ("n", "n_w")}),
    }
    for key, curve in (("", cu["s"]), ("_w", cw["s"])):
        low = extremum(curve, covered, grid, lowest=True)
        out[f"smin{key}"] = None if low is None else round(low.value, 6)
        out[f"tau_smin{key}"] = None if low is None else low.tau
    for key, curve in (("f_micro_w", cw["f_micro"]), ("f_w", cw["f"])):
        top = extremum(curve, covered, grid)
        out[f"oracle_{key}"] = None if top is None else round(top.value, 6)
        out[f"oracle_tau_{key}"] = None if top is None else top.tau
        out[f"oracle_edge_{key}"] = None if top is None else top.edge
    if out["oracle_tau_f_micro_w"] is not None:
        out["oracle_distance_from_half"] = round(
            abs(out["oracle_tau_f_micro_w"] - out["oracle_f_micro_w"] / 2.0), 6
        )
    return out


def _stratum_rows(
    arrays: PanelArrays, stratum_of: dict[str, tuple[str, ...]]
) -> dict[tuple[str, ...], np.ndarray]:
    """Each stratum's row positions in ``arrays``, ascending, in one pass over its accessions.

    A row whose protein ``stratum_of`` does not name is in no stratum.
    """
    rows: dict[tuple[str, ...], list[int]] = {}
    for i, accession in enumerate(arrays.accessions):
        bands = stratum_of.get(accession)
        if bands is not None:
            rows.setdefault(bands, []).append(i)
    return {bands: np.array(found, dtype=np.int64) for bands, found in rows.items()}


def _bands(
    placement: dict[str, Any], accession: str, axes: list[str], gain_origin: str | None = None
) -> tuple[str, ...]:
    """The target's bands on ``axes``, in :data:`STRATUM_AXES`' order.

    ``gain_origin`` is the target's band in the cell being read, given by the caller,
    which knows the cell; ``None`` when the reading does not cross that axis.
    """
    if not axes:
        return ()
    where = placement.get(accession)
    if where is None:
        raise OperatingPointRefused(
            f"protein {accession} is scored in the grid and is not a target of the window's "
            "placement; the grid and the placement describe different windows"
        )
    bands = {
        "homology": homology_band_for(where.identity).value,
        "length": length_band_for(where.residues).value,
        "coverage": coverage_band_for(where.coverage).value,
        "gain_origin": gain_origin,
    }
    return tuple(bands[axis] for axis in STRATUM_AXES if axis in axes)


def _gain_origin(
    cell: str, graph_only: Mapping[str, frozenset[str]] | None, accession: str
) -> str | None:
    """The target's gain origin band in ``cell``, or None when the reading does not cross it."""
    if graph_only is None:
        return None
    return gain_origin_in_cell(cell, graph_only.get(accession)).value


def strata_rows(
    read: ResultRead,
    declared: DeclaredThreshold,
    placement: dict[str, Any],
    p: Any,
    graph_only: Mapping[str, frozenset[str]] | None = None,
) -> Iterator[dict[str, Any]]:
    """Each cell's strata at its declared threshold, one row per nonempty stratum.

    A row carries every number its cell's block carries (:data:`STRATUM_METRICS`,
    with the cell's ``at_grid_edge``), read on the stratum's proteins, and
    whether the stratum is under ``min_population``. A cell's strata are its
    unweighted proteins' bands; each weighting's rows are sorted into them in
    one pass (:func:`_stratum_rows`), in the order the rows hold. ``graph_only``
    holds each target's graph-only aspects (:func:`_graph_only`) when the reading
    crosses the gain origin, which is read per cell.
    """
    axes = [axis for axis in STRATUM_AXES if axis in p.axes]
    if "gain_origin" in axes and graph_only is None:
        raise OperatingPointRefused("the gain origin is crossed and no graph-only aspect was read")
    weighted, unweighted = read.cells("weighted"), read.cells("unweighted")
    meta = read.tau_grid()
    no_rows = np.array([], dtype=np.int64)
    for cell in sorted(set(weighted) & set(unweighted)):
        if cell not in declared.taus:
            continue
        index = meta.tau_index(declared.tau(cell))
        stratum_of = {
            accession: _bands(placement, accession, axes, _gain_origin(cell, graph_only, accession))
            for accession in unweighted[cell].accessions
        }
        unweighted_rows = _stratum_rows(unweighted[cell], stratum_of)
        weighted_rows = _stratum_rows(weighted[cell], stratum_of)
        for bands in sorted(unweighted_rows):
            reading = cell_reading(
                weighted[cell].take(weighted_rows.get(bands, no_rows)),
                unweighted[cell].take(unweighted_rows[bands]),
                index,
                meta.tau_grid,
            )
            setting, aspect = cell.split(":")
            placed: dict[str, str] = {}
            for axis, band in zip(axes, bands, strict=True):
                placed[axis] = band
            yield {
                "cell": cell,
                "setting": setting,
                "aspect": aspect,
                **placed,
                "small": reading["n"] < p.min_population,
                "at_grid_edge": declared.at_grid_edge[cell],
                **{name: reading.get(name) for name in STRATUM_METRICS},
            }


def _parquet(rows: list[dict[str, Any]]) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pylist(rows) if rows else pa.table({"cell": pa.array([], pa.string())})
    sink = io.BytesIO()
    pq.write_table(table, sink)
    return sink.getvalue()


def _benchmark_pairs(session: Session, window: Any) -> list[tuple[str, str, str]]:
    """``(accession, aspect, evaluator category)`` of the window's benchmark pairs, from its truth.

    Reduced by the rule the window's sample is drawn by
    (:func:`~protea.core.operations.declare_window_sample.pair_categories`), with
    its refusals: a pair two buckets hold, and a term the pivot does not hold.
    """
    from protea.core.operations import declare_window_sample as sample

    try:
        categories = sample.pair_categories(
            window, sample.scored_truth(window), sample._aspects(session, window.pivot_snapshot_id)
        )
    except sample.WindowSampleRefused as exc:
        raise OperatingPointRefused(str(exc)) from exc
    return [
        (accession, aspect, category)
        for (accession, aspect), category in sorted(categories.items())
    ]


def _disagreement(session: Session, window: Any) -> dict[str, Any] | None:
    """The t0 category against the evaluator's on the window's benchmark pairs, or None."""
    if window.truth_profile != own_graph_frame.PROFILE:
        return None
    pairs = _benchmark_pairs(session, window)
    t0 = t0_categories(session, window, {accession for accession, _, _ in pairs})
    table = disagreement_table(t0, pairs)
    return {"table": table, "pairs": len(pairs), "disagreements": disagreements(table)}


def _placement(session: Session, read: ResultRead, p: Any) -> dict[str, Any]:
    if not set(STRATUM_AXES) & set(p.axes):
        return {}
    try:
        return placement_of_window(session, str(read.window.id))
    except WindowNotPlacedError as exc:
        raise OperatingPointRefused(str(exc)) from exc


def _graph_only(session: Session, read: ResultRead, p: Any) -> dict[str, frozenset[str]] | None:
    """Each target's graph-only aspects as the window keeps them, when the reading asks."""
    if "gain_origin" not in p.axes:
        return None
    try:
        return kept_graph_only_aspects(session, str(read.window.id))
    except WindowNotPlacedError as exc:
        raise OperatingPointRefused(str(exc)) from exc


#: Why a cell of a setting the result records outside its set's declared coverage is not read.
OUTSIDE_THE_DECLARED_COVERAGE_REASON = (
    "the prediction set declares this cell's knowledge category outside its coverage"
)


def _cells(read: ResultRead, declared: DeclaredThreshold) -> dict[str, Any]:
    weighted, unweighted = read.cells("weighted"), read.cells("unweighted")
    meta = read.tau_grid()
    outside = set(cells_outside_the_declared_coverage(read.result.results))
    out: dict[str, Any] = {}
    for cell in sorted((set(weighted) & set(unweighted)) | outside):
        if cell in outside:
            out[cell] = {"read": False, "reason": OUTSIDE_THE_DECLARED_COVERAGE_REASON}
            continue
        if cell not in declared.taus:
            out[cell] = {"read": False, "reason": "the weights declare no threshold for this cell"}
            continue
        index = meta.tau_index(declared.tau(cell))
        reading = cell_reading(weighted[cell], unweighted[cell], index, meta.tau_grid)
        out[cell] = {"read": True, "at_grid_edge": declared.at_grid_edge[cell], **reading}
    return out


def _declared(result: dict[str, Any], p: ReadOperatingPointPayload) -> dict[str, Any]:
    """The job's result, with the reading's declaration when it carries one."""
    if p.ladder_declaration is None:
        return result
    return {**result, "ladder_declaration": p.ladder_declaration.record()}


def _refuse_a_late_declaration(
    session: Session, row: EvaluationOperatingPoint, p: ReadOperatingPointPayload
) -> None:
    """A declaration precedes its read: a row read before it takes no new or other one."""
    if p.ladder_declaration is None:
        return
    job = session.get(Job, row.job_id) if row.job_id is not None else None
    raw = (job.payload or {}).get("ladder_declaration") if job is not None else None
    earlier = None if raw is None else LadderDeclaration.model_validate(raw).record()
    if earlier != p.ladder_declaration.record():
        raise OperatingPointRefused(
            f"result {row.evaluation_result_id} was read at weights {row.declared_threshold_id} "
            f"by job {row.job_id} under the declaration {earlier}; a declaration precedes its "
            "read, so it is not added to or changed on a reading made before it"
        )


def _refuse_an_axis_not_read(store: Any, row: EvaluationOperatingPoint, p: Any) -> None:
    """A reading holds the strata it was read with; an axis it did not cross is refused.

    A result is read once per weights, so asking again with another stratum axis cannot add
    it, and returning the first reading as if it answered would succeed without the strata
    asked for. The axes a reading crossed are its parquet's stratum columns. A parquet with
    no rows holds no stratum to tell them by, and the reading is returned as it is.
    """
    asked = [axis for axis in STRATUM_AXES if axis in p.axes]
    if not asked:
        return
    import pyarrow.parquet as pq

    table = pq.read_table(io.BytesIO(store.get(row.strata_uri)))
    if table.num_rows == 0:
        return
    held = [axis for axis in STRATUM_AXES if axis in table.column_names]
    missing = [axis for axis in asked if axis not in held]
    if missing:
        raise OperatingPointRefused(
            f"result {row.evaluation_result_id} was read at weights {row.declared_threshold_id} "
            f"with the stratum axes {held}; a result is read once per weights, so {missing} "
            "cannot be added to that reading"
        )


def describe(read: ResultRead, declared: DeclaredThreshold, cells: dict[str, Any]) -> str:
    """The row's description, derived from what was read."""
    read_cells = [cell for cell, block in cells.items() if block.get("read")]
    return (
        f"Evaluation result {read.result_id} (prediction set {read.result.prediction_set_id} on "
        f"window {read.window.id}) read at the per-cell thresholds declared by "
        f"{declared.kind} weights {declared.weights_id}: {len(read_cells)} cell(s) read at "
        "their declared threshold, with f_micro_w, f_w, precision, recall, coverage and S in "
        "both weightings, S's minimum and the oracle maximum, and each cell's strata on the "
        "axes read."
    )


def _read_at(session: Session, p: ReadOperatingPointPayload) -> ReadAt:
    """The result's set and its window: what the declared threshold is read for, and where."""
    from protea.core.operating_point.window_fields import prediction_set_row
    from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult

    try:
        result = session.get(EvaluationResult, uuid.UUID(str(p.evaluation_result_id)))
    except ValueError:
        result = None
    row = None if result is None else prediction_set_row(session, result.prediction_set_id)
    if result is None or row is None:
        raise OperatingPointRefused(
            f"evaluation result {p.evaluation_result_id} names no stored prediction set, so the "
            "thresholds it would be read at cannot be checked against what it read"
        )
    return ReadAt(row, str(result.evaluation_set_id))


class ReadOperatingPointOperation:
    """A result read at a declared threshold per cell, and per stratum inside each cell."""

    name = "read_operating_point"
    description = (
        "Read one evaluation result at the per-cell thresholds a weights row declares: per "
        "cell f_micro_w, f_w, precision, recall, coverage and S in both weightings, S's "
        "minimum and the oracle maximum; per stratum of the axes asked (identity and length "
        "unless others are) the same numbers at the cell's threshold, with its size, small "
        "strata flagged; and the t0 category's disagreement table."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        result = str(payload.get("evaluation_result_id", "?"))[:8]
        weights = str(payload.get("declared_threshold_id", "?"))[:8]
        rung = summary_prefix(payload, "variant")
        return f"{rung}result {result} at the thresholds of weights {weights}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ReadOperatingPointPayload.model_validate(contract_payload(payload))
        store = operating_point_store()
        declared = load_declared_threshold_for(
            session, p.declared_threshold_id, store, _read_at(session, p)
        )
        existing = self._existing(session, p.evaluation_result_id, declared.weights_id)
        if existing is not None:
            _refuse_a_late_declaration(session, existing, p)
            _refuse_an_axis_not_read(store, existing, p)
            emit("read_operating_point.already_read", None, {"id": str(existing.id)}, "info")
            return OperationResult(result=_declared(self._result(existing), p))
        with contextlib.ExitStack() as stack:
            read = read_result(
                session, store, p.evaluation_result_id, ("weighted", "unweighted"), stack
            )
            cells = _cells(read, declared)
            placement = _placement(session, read, p)
            rows = list(strata_rows(read, declared, placement, p, _graph_only(session, read, p)))
        disagreement = _disagreement(session, read.window)
        blob = _parquet(rows)
        sha = hashlib.sha256(blob).hexdigest()
        uri = str(
            store.put(
                f"operating-points/{read.result_id}/{declared.weights_id}/{sha}/strata.parquet",
                blob,
            )
        )
        row = EvaluationOperatingPoint(
            evaluation_result_id=read.result.id,
            declared_threshold_id=uuid.UUID(declared.weights_id),
            cells=cells,
            t0_category_disagreement=disagreement,
            strata_uri=uri,
            strata_sha256=sha,
            description=describe(read, declared, cells),
            job_id=job_id_from_payload(payload),
            code_revision=code_revision(),
        )
        session.add(row)
        session.flush()
        self._emit(emit, row, rows)
        return OperationResult(result=_declared(self._result(row), p))

    @staticmethod
    def _existing(
        session: Session, result_id: str, weights_id: str
    ) -> EvaluationOperatingPoint | None:
        """The row already read for this result and these weights, if any."""
        return session.execute(
            select(EvaluationOperatingPoint).where(
                EvaluationOperatingPoint.evaluation_result_id == uuid.UUID(result_id),
                EvaluationOperatingPoint.declared_threshold_id == uuid.UUID(weights_id),
            )
        ).scalar_one_or_none()

    @staticmethod
    def _emit(emit: EmitFn, row: EvaluationOperatingPoint, rows: list[dict[str, Any]]) -> None:
        small = sum(1 for r in rows if r["small"])
        emit(
            "read_operating_point.read",
            None,
            {
                "id": str(row.id),
                "cells": {cell: block.get("f_micro_w") for cell, block in row.cells.items()},
                "strata": len(rows),
                "small_strata": small,
            },
            "info",
        )
        edges = sorted(c for c, b in row.cells.items() if b.get("at_grid_edge"))
        if edges:
            emit(
                "read_operating_point.threshold_at_grid_edge",
                f"cells {edges} are read at a threshold at the grid's first or last element",
                {"cells": edges},
                "warning",
            )

    @staticmethod
    def _result(row: EvaluationOperatingPoint) -> dict[str, Any]:
        return {
            "evaluation_operating_point_id": str(row.id),
            "evaluation_result_id": str(row.evaluation_result_id),
            "declared_threshold_id": str(row.declared_threshold_id),
            "cells": row.cells,
            "t0_category_disagreement": row.t0_category_disagreement,
            "strata": {"uri": row.strata_uri, "sha256": row.strata_sha256},
        }
