"""Rung 7's bundle inputs: a regime calibration's fit and one source's rows at the window's t0.

The regime calibration's part of :mod:`protea.core.operations.export_bundle_inputs` (its
module docstring states what the bundle holds and why the fit's windows are named). The
calibrated set names the fit's method, its window and the one input it applied the fit to,
under its source's label. The export reads that input on the window with the functions
``apply_regime_calibration`` reads it with (:mod:`protea.core.operations._calibration_apply`),
at the window's t0, and writes what the image needs to apply the fit's maps to it
(:mod:`protea.core.method_runtime.regime_calibration`).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import refuse_uncertifiable_encoding
from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.hierarchy_restoration import Ancestry
from protea.core.method_runtime import regime_calibration as calibration
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import MethodDeclaration, calibrated_declaration
from protea.core.operations import _calibration_records as records
from protea.core.operations._bundle_inputs_common import refuse_another_population, stored
from protea.core.operations._calibration_apply import (
    ApplyContext,
    KeyRule,
    WindowInput,
    input_keys,
    input_row,
    open_apply,
    window_input,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet


@dataclass(frozen=True)
class CalibrationInputs:
    """A calibrated set's bundle inputs: its image-run method, its window, recipe and inputs."""

    declared: MethodDeclaration
    native_method: str
    window_id: str
    recipe: dict[str, Any]
    inputs: list[dict[str, Any]]


@dataclass(frozen=True)
class AppliedSource:
    """A calibrated set as the export reads it: the fit, the set, its source and window."""

    registered: records.Registered
    pset: PredictionSet
    label: str
    input_id: str
    window_id: str
    declared: MethodDeclaration


def calibrated_set(
    session: Session, registered: records.Registered, prediction_set_id: str
) -> tuple[PredictionSet, str, str]:
    """The set, the label it applied and its input: refused unless the fit's method wrote it
    from one input."""
    pset = session.get(PredictionSet, uuid.UUID(prediction_set_id))
    if pset is None:
        raise BundleRefused(f"prediction set {prediction_set_id} not found")
    fitted = records.fitted_spec(registered)
    if pset.method_id != fitted.method_id:
        raise BundleRefused(
            f"prediction set {pset.id} was not written by {fitted.code}, the method of the fit "
            f"{registered.weights.id}: a calibrated set is exported with the fit it applied"
        )
    inputs = (pset.meta or {}).get("input_sets") or {}
    if len(inputs) != 1:
        raise BundleRefused(
            f"prediction set {pset.id} names {len(inputs)} inputs; a calibrated set applies its "
            "fit to the input of one source"
        )
    ((label, input_id),) = inputs.items()
    return pset, str(label), str(input_id)


def applied_source(
    session: Session, store: Any, weights_id: str, prediction_set_id: str
) -> AppliedSource:
    """The fit and the set it wrote, with the image-run method of the set's source.

    A set that checks the fit on one of its own fitting windows is refused: it is never
    scored, and the fit's labels end past that window's t0.
    """
    registered = records.read_fit(session, store, weights_id, (calibration.APPLIED_KIND,))
    pset, label, input_id = calibrated_set(session, registered, prediction_set_id)
    window_id = str((pset.meta or {}).get("evaluation_set_id"))
    if window_id in (registered.document.get("fitting_windows") or ()):
        raise BundleRefused(
            f"prediction set {pset.id} checks the fit on its own fitting window {window_id}: "
            "such a set is never scored, and the fit's labels end past the window's t0"
        )
    declared = calibrated_declaration(records.fitted_spec(registered).code, label)
    return AppliedSource(registered, pset, label, input_id, window_id, declared)


def source_rows(
    session: Session, ctx: ApplyContext, source: AppliedSource
) -> tuple[WindowInput, list[StratumKey]]:
    """The input's rows on the window and their strata, as the apply reads and keys them.

    The input is certified on the window as the evaluator certifies a set's inputs, since
    the image-run set will not name it (``input_sets``).
    """
    side = ctx.side
    refuse_another_population(source.pset, side.targets, ctx.declared)
    row = input_row(session, side, source.input_id)
    read = session.get(PredictionSet, uuid.UUID(source.input_id))
    refuse_uncertifiable_encoding(session, read, side.window)
    document = source.registered.document
    entry, recipe = document["sources"][source.label], document["recipe"]
    rule = KeyRule(
        source.label, entry["kind"], entry.get("channel"), recipe["strata"], recipe["identity"]
    )
    data = window_input(session, side, source.input_id)
    return data, input_keys(session, ctx, rule, row, data)


def term_ancestors(ancestry: Ancestry, terms: Iterable[str]) -> Iterator[tuple[str, list[str]]]:
    """Each of ``terms`` the ancestry holds, with its ancestors, itself included."""
    where = ancestry.index()
    for term in sorted(set(terms)):
        if term in where:
            yield term, [ancestry.terms[int(j)] for j in ancestry.ancestors[where[term]]]


def write_files(
    folder: Path,
    ctx: ApplyContext,
    source: AppliedSource,
    data: WindowInput,
    keys: list[StratumKey],
) -> dict[str, Path]:
    """The bundle's files the fit's document is not, written in ``folder``."""
    side, rows, weights = ctx.side, data.rows, source.registered.weights
    record = {
        "evaluation_set_id": source.window_id,
        "input_set_id": source.input_id,
        "model_weights_id": str(weights.id),
        "model_weights_sha256": weights.sha256,
        "rows": rows.size,
        "targets": len(side.targets),
    }
    return calibration.write_calibration_inputs(
        folder,
        calibration.Source(source.declared.reproduces, source.label, record),
        calibration.SourceRows(
            rows.proteins,
            rows.terms,
            data.aspects,
            rows.scores,
            [key.route for key in keys],
            [key.band for key in keys],
        ),
        ((accession, aspect, c.code) for (accession, aspect), c in side.t0.categories.items()),
        term_ancestors(side.ancestry, rows.terms),
    )


def bundle_inputs(
    store: Any, ctx: ApplyContext, source: AppliedSource, written: dict[str, Path]
) -> list[dict[str, Any]]:
    """Each file as ``build_method_bundle`` takes it: the fit's document as the store holds
    it, named with the fit and its fitting windows, and the files written here."""
    weights = source.registered.weights
    fitted = [f"model_weights:{weights.id}"]
    windows = [f"evaluation_set:{w}" for w in source.registered.document["fitting_windows"]]
    at_cut = [f"cut_photo:{ctx.side.photo.id}"]
    tables = (calibration.ROWS_FILE, calibration.CATEGORIES_FILE, calibration.TERM_ANCESTORS_FILE)
    pset, window = source.pset, ctx.side.window
    return [
        {
            "path": calibration.CALIBRATION_FILE,
            "uri": weights.uri,
            "sha256": weights.sha256,
            "refs": fitted + windows,
        },
        stored(store, pset, window, written[calibration.SOURCE_FILE], fitted),
        *(stored(store, pset, window, written[name], at_cut) for name in tables),
    ]


def calibration_inputs(
    session: Session, store: Any, weights_id: str, prediction_set_id: str, work: Path
) -> CalibrationInputs:
    """Rung 7: the fit's document and one source's rows, categories and graph at t0."""
    source = applied_source(session, store, weights_id, prediction_set_id)
    kinds = (calibration.APPLIED_KIND,)
    ctx = open_apply(session, weights_id, source.window_id, kinds, work / "go")
    data, keys = source_rows(session, ctx, source)
    written = write_files(work / "bundle", ctx, source, data, keys)
    return CalibrationInputs(
        declared=source.declared,
        native_method=source.pset.method.short_name,
        window_id=source.window_id,
        recipe=dict(source.registered.document["recipe"]),
        inputs=bundle_inputs(store, ctx, source, written),
    )


__all__ = [
    "AppliedSource",
    "CalibrationInputs",
    "applied_source",
    "bundle_inputs",
    "calibrated_set",
    "calibration_inputs",
    "source_rows",
    "term_ancestors",
    "write_files",
]
