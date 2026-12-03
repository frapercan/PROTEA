"""Rung 9's bundle inputs: the fit's model and the window's candidates at its t0.

The own-annotation ranker's part of :mod:`protea.core.operations.export_bundle_inputs` (its
module docstring states what the bundle holds and why the fit's windows are named).
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core.file_stage import file_sha256
from protea.core.method_runtime import own_annotation_ranker as ranker
from protea.core.method_runtime.contract import BundleRefused
from protea.core.operating_point.hierarchy import ancestry_from_obo
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_frame import window_obo
from protea.core.own_annotation_ranker.apply import ModelInputs
from protea.core.own_annotation_ranker.facts import (
    opening_photo,
    own_graph_window,
    window_features,
)
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet


def ranker_inputs(
    session: Session, store: Any, weights_id: str, prediction_set_id: str, work: Path
) -> tuple[EvaluationSet, dict[str, Any], list[dict[str, Any]]]:
    """Rung 9: the fit's model and the window's candidates at its t0 (the module docstring).

    Returns the window, the fit's recipe and the inputs.
    """
    registered = records.read_fit(session, store, weights_id, (ranker.APPLIED_KIND,))
    document, weights = registered.document, registered.weights
    pset = session.get(PredictionSet, uuid.UUID(prediction_set_id))
    window_id = ((pset.meta or {}) if pset is not None else {}).get("evaluation_set_id")
    if window_id is None:
        raise BundleRefused(f"prediction set {prediction_set_id} names no window it was read on")
    channels = tuple(document["recipe"]["evidence_channels"])
    built = window_features(session, str(window_id), prediction_set_id, channels)
    window = own_graph_window(session, str(window_id))
    photo = opening_photo(session, window)
    ancestry = ancestry_from_obo(window_obo(session, window, work / "ontology"))
    terms = sorted(set(built.table["go_id"].to_pylist()))
    ranker.write_term_ancestors(
        work / ranker.TERM_ANCESTORS_FILE, ((t, ancestry.ancestors_of(t)) for t in terms)
    )
    pq.write_table(built.table, work / ranker.CANDIDATES_FILE, compression="zstd")
    booster = document["boosters"]["full"]
    record = {
        "model_weights_id": str(weights.id),
        "model_weights_sha256": weights.sha256,
        "booster_sha256": booster["sha256"],
        "evidence_channels": list(channels),
        "fitting_windows": list(document["fitting_windows"]),
    }
    inputs_document = ModelInputs.from_document(document["model_inputs"])
    ranker.write_model_inputs(work / ranker.MODEL_INPUTS_FILE, inputs_document, record)
    fitted = [f"model_weights:{weights.id}"]
    windows = [f"evaluation_set:{w}" for w in document["fitting_windows"]]
    at_cut = [f"cut_photo:{photo.id}"]
    inputs = [
        {
            "path": ranker.BOOSTER_FILE,
            "uri": booster["uri"],
            "sha256": booster["sha256"],
            "refs": fitted + windows,
        },
        ranked_input(store, window, work / ranker.MODEL_INPUTS_FILE, fitted),
        ranked_input(store, window, work / ranker.CANDIDATES_FILE, at_cut),
        ranked_input(store, window, work / ranker.TERM_ANCESTORS_FILE, at_cut),
    ]
    return window, dict(document["recipe"]), inputs


def ranked_input(store: Any, window: EvaluationSet, path: Path, refs: list[str]) -> dict[str, Any]:
    """Put one written file of the ranker's bundle in the store under its sha256; its input."""
    sha256 = file_sha256(path)
    key = f"bundle-inputs/{ranker.CODE}/{window.id}/{sha256}/{path.name}"
    return {"path": path.name, "uri": str(store.put(key, path)), "sha256": sha256, "refs": refs}


__all__ = ["ranked_input", "ranker_inputs"]
