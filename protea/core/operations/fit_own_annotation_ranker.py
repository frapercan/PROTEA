"""Fit the own-annotation ranker (rung 9) on the fitting windows, nested in the shared folds.

The ranker's trees learn, from each own term's features at t0, the probability that
it becomes an experimental gain by t1 (:mod:`protea.core.own_annotation_ranker`). They
are fitted here, natively, and applied by the method runtime image from a bundle that
packages the fit's full model (ADR-D70): the fit writes no prediction set.

1. **The windows.** Only fitting windows (role ``training``, the own-graph frame) are
   read, ordered by the cut they end at; the instance is the cut the latest one ends at,
   and its shared fold assignment is drawn over the instance's photos and checked
   against the one the store keeps (:mod:`protea.core.calibration.folds`).
2. **The candidates.** One own annotations set per window (rung 1, ``candidate_sets``),
   each certified by the evaluator's leakage guard on its window and dated by its start,
   all of one arm, and written under the channels the feature table counts
   (``evidence_channels``, every own channel when unset).
3. **The rows.** Each window's feature table, read at its t0
   (:mod:`protea.core.own_annotation_ranker.facts`), kept to its benchmark pairs (the
   scoring rows); the rows fitted on are those without the partial-knowledge known
   terms, the terms outside the terms of interest and the roots; a row's label is 1
   when the term is among the pair's gains, and its fold is its protein's.
4. **The fit.** LightGBM, its leaves, minimum leaf and rounds chosen by nested
   selection (:mod:`protea.core.own_annotation_ranker.fit`); the organisms the trees
   tell apart are the fitting rows', most proteins first.
5. **What it keeps.** Each scoring row scored by the fold model of its fold, restored
   within the window's candidates (:mod:`protea.core.own_annotation_ranker.apply`): the
   out-of-fold artifact, which the levels above read (rung 7 reads the ranker through
   it), and, rendered and evaluated by the evaluator's code, the declared threshold per
   cell. The full model and the five fold models are stored by sha256; the weights (kind
   ``own_annotation_ranker``, a JSON document) name them, the model's inputs (the
   columns, the categories, the channels), the nested record, the windows' records and
   the declared block, and are registered once per content, as fitted on the latest
   window's t1 corpus.

It refuses before fitting a window that is not a fitting window, an accretion set not
computed on its window's graph or counted after its start, a candidates set the guard
cannot certify on its window, a set of another arm, of another window or written under
other channels, and payloads that name other windows than the fit reads.

Fits the own-annotation ranker (rung 9) on the fitting windows and registers
``own_annotation_ranker`` weights: LightGBM over each own term's features at t0, its
leaves, minimum leaf and rounds chosen by nested selection in the shared folds. A job on
``protea.training``, of the explainable-units family; the apply is the method runtime
image's predict, by a method named by the fit (code
``own-annotation-ranker-<the first twelve characters of the fit's content digest>-container``).

Only windows of role ``training`` of the own-graph frame are read: their own annotations
sets (the candidates), their truth (the gains of their benchmark pairs and the
partial-knowledge known terms), their terms of interest and their t0 side. The feature
table is computed for the declared channel set and kept to the benchmark pairs; the rows
fitted on leave out the known terms, the terms outside the terms of interest and the
roots. The fold models' scores of every benchmark row, restored within the candidates,
are the out-of-fold artifact and give the declared threshold per cell; the full model,
the fold models, the model's inputs and the nested record are the weights.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``name``
     - The weights' name.
   * - ``fitting_windows``
     - The fitting windows (role ``training``).
   * - ``candidate_sets``
     - Per fitting window, the own annotations set whose rows are the candidates.
   * - ``evidence_channels``
     - The own channels the feature table counts (every one when unset); the
       candidates must be written under the same channels.
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``information_accretion_set_ids``
     - Per fitting window, the information-accretion set its out-of-fold grid is weighted
       by, computed on the window's own graph from a corpus dated at or before its start.

.. rubric:: Result fields

``weights_id``, ``sha256``, ``fold_assignment_digest``, ``full_choice`` (leaves, minimum
leaf, rounds), ``rows`` (scoring and fitting), ``positives`` and ``declared_thresholds``
(per cell).
"""

from __future__ import annotations

import hashlib
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa
from protea_contracts.payloads import EvidenceChannel
from pydantic import Field, field_validator, model_validator
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import refuse_late_reads, refuse_uncertifiable_encoding
from protea.core.calibration.artifacts import artifact_bytes
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import artifact_rows, window_record
from protea.core.operations._calibration_frame import (
    FitWindow,
    Instance,
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._calibration_payload import _FitPayload
from protea.core.operations._calibration_provenance import refuse_other_arms
from protea.core.own_annotation_ranker.apply import ModelInputs, restored_within_candidates
from protea.core.own_annotation_ranker.facts import window_features
from protea.core.own_annotation_ranker.features import (
    CATEGORICAL,
    FEATURE_NAMES,
    admitted_channels,
)
from protea.core.own_annotation_ranker.fit import (
    BASE_PARAMETERS,
    GRID,
    LEARNING_RATE,
    MAXIMUM_ROUNDS,
    PATIENCE,
    RankerFit,
    TrainingRows,
    feature_importance,
    fit_ranker,
)
from protea.core.term_frequency import ROOTS
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The weights kind this operation registers, and the label of its out-of-fold rows.
KIND = "own_annotation_ranker"
#: The categories the trees number the t0 category and the aspect by (the laboratory's).
FIXED_CATEGORIES: dict[str, tuple[str, ...]] = {
    "t0_category": ("NK", "LK", "PK"),
    "aspect": ("P", "F", "C"),
}


class FitOwnAnnotationRankerPayload(_FitPayload, frozen=True):
    """The ranker's fit: the candidates per fitting window and the channels the table counts."""

    candidate_sets: Annotated[dict[str, str], Field(min_length=1)]
    evidence_channels: list[EvidenceChannel] | None = None

    @field_validator("candidate_sets")
    @classmethod
    def _uuids(cls, value: dict[str, str]) -> dict[str, str]:
        return {str(uuid.UUID(str(w))): str(uuid.UUID(str(s))) for w, s in value.items()}

    @field_validator("evidence_channels")
    @classmethod
    def _own_channels(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        if len(set(value)) != len(value):
            raise ValueError(f"evidence_channels lists a channel twice: {value}")
        return list(admitted_channels(value))

    @model_validator(mode="after")
    def _one_set_per_window(self) -> FitOwnAnnotationRankerPayload:
        self.check_inputs([])
        if set(self.candidate_sets) != set(self.fitting_windows):
            raise ValueError(
                f"candidate_sets names windows {sorted(self.candidate_sets)}, and the fit reads "
                f"{sorted(self.fitting_windows)}: one own annotations set per fitting window"
            )
        return self


def certify_candidates(
    session: Session, sets: dict[str, str], windows: list[EvaluationSet]
) -> None:
    """Every candidates set may be scored on its window, read nothing later, and is one arm."""
    for window in windows:
        pset = session.get(PredictionSet, uuid.UUID(sets[str(window.id)]))
        if pset is None:
            raise ValueError(f"prediction set {sets[str(window.id)]} is not stored")
        refuse_uncertifiable_encoding(session, pset, window)
        refuse_late_reads(session, pset, window)
    refuse_other_arms(session, sets, what="the candidates sets")


@dataclass(frozen=True)
class RankerSlice:
    """One fitting window's scoring rows: their features, fitting flags, labels and folds."""

    fit: FitWindow
    table: pa.Table
    fitting: np.ndarray
    labels: np.ndarray
    folds: np.ndarray
    record: dict[str, Any]


def window_slice(
    session: Session, fit: FitWindow, set_id: str, channels: tuple[str, ...], instance: Instance
) -> RankerSlice:
    """A window's feature table kept to its benchmark pairs, with each row's flags (step 3)."""
    built = window_features(session, str(fit.window.id), set_id, channels)
    table = built.table
    keys = list(
        zip(
            table["accession"].to_pylist(),
            table["go_id"].to_pylist(),
            table["aspect"].to_pylist(),
            strict=True,
        )
    )
    scoring = [i for i, (a, _, asp) in enumerate(keys) if (a, asp) in fit.benchmark]
    kept = table.take(pa.array(scoring, pa.int64()))
    rows = [keys[i] for i in scoring]
    fitting = np.array(
        [
            t in fit.toi
            and t not in ROOTS
            and not (fit.benchmark[(a, asp)] == "PK" and t in fit.pk_known.get(a, frozenset()))
            for a, t, asp in rows
        ],
        dtype=bool,
    )
    labels = np.array([t in fit.gains.get(a, frozenset()) for a, t, _ in rows], dtype=bool)
    folds = instance.folds.folds_of([a for a, _, _ in rows])
    return RankerSlice(fit, kept, fitting, labels, folds, built.record)


def model_inputs(slices: list[RankerSlice]) -> ModelInputs:
    """The trees' inputs: every feature by its own name, and the organisms the fitting rows hold."""
    proteins: dict[int, set[str]] = {}
    for piece in slices:
        accessions = piece.table["accession"].to_pylist()
        organisms = piece.table["organism"].to_pylist()
        for i in np.flatnonzero(piece.fitting):
            if organisms[i] is not None:
                proteins.setdefault(int(organisms[i]), set()).add(accessions[i])
    ordered = tuple(sorted(proteins, key=lambda taxon: (-len(proteins[taxon]), taxon)))
    return ModelInputs(
        features=tuple((name, name) for name in FEATURE_NAMES),
        categories={**FIXED_CATEGORIES, "organism": ordered},
    )


def training_rows(slices: list[RankerSlice], inputs: ModelInputs) -> TrainingRows:
    """The fitting rows of every window, as the trees read them."""
    matrices = [inputs.matrix(s.table)[s.fitting] for s in slices]
    return TrainingRows(
        matrix=np.vstack(matrices),
        labels=np.concatenate([s.labels[s.fitting] for s in slices]).astype(np.float64),
        folds=np.concatenate([s.folds[s.fitting] for s in slices]),
        feature_names=FEATURE_NAMES,
        categorical=CATEGORICAL,
    )


def out_of_fold_scores(fitted: RankerFit, piece: RankerSlice, inputs: ModelInputs) -> pa.Table:
    """A window's scoring rows scored by their folds' models and restored within the candidates."""
    matrix = inputs.matrix(piece.table)
    raw = fitted.nested.out_of_fold(
        piece.folds, lambda model, rows: np.asarray(model.predict(matrix[rows]), dtype=np.float64)
    )
    scores = restored_within_candidates(piece.table, raw, piece.fit.side.ancestry)
    return pa.table(
        {
            "protein_accession": piece.table["accession"],
            "go_id": piece.table["go_id"],
            "score": pa.array(scores, pa.float64()),
        }
    )


def stored_booster(store: Any, booster: lgb.Booster, what: dict[str, Any]) -> dict[str, Any]:
    """Put one booster's model text in the store under its sha256; its entry in the document."""
    body = booster.model_to_string().encode()
    sha = hashlib.sha256(body).hexdigest()
    key = f"model-weights/{KIND}/booster-{sha}.txt"
    store.put(key, body)
    return {**what, "uri": key, "sha256": sha, "bytes": len(body)}


def booster_entries(store: Any, fitted: RankerFit) -> dict[str, Any]:
    """The full model and the fold models, each stored and named."""
    nested = fitted.nested
    return {
        "full": stored_booster(
            store, nested.full_model, {"choice": fitted.describe(nested.full_choice)}
        ),
        "folds": [
            stored_booster(
                store, fit.model, {"fold": fit.fold, "choice": fitted.describe(fit.choice)}
            )
            for fit in nested.fold_fits
        ],
    }


def recipe(
    p: FitOwnAnnotationRankerPayload, instance: Instance, channels: tuple[str, ...]
) -> dict[str, Any]:
    """What the fitted model is: its features, channels, grid, constants, folds and windows."""
    return {
        "ranker": "gradient-boosted trees (LightGBM, binary) over each own term's features at t0",
        "features": list(FEATURE_NAMES),
        "evidence_channels": list(channels),
        "grid": [point.document() for point in GRID],
        "learning_rate": LEARNING_RATE,
        "patience": PATIENCE,
        "maximum_rounds": MAXIMUM_ROUNDS,
        "parameters": BASE_PARAMETERS,
        "restoration": "each candidate takes its candidates' maximum below it, under the window's ancestry",
        "folds": {"count": p.folds.count, "seed": p.folds.seed, "digest": instance.folds.digest},
        "fitting_windows": sorted(p.fitting_windows),
    }


def window_entry(piece: RankerSlice) -> dict[str, Any]:
    """A fitting window's record: its pairs and recall gap, its rows, the table it read."""
    covered = set(
        zip(piece.table["accession"].to_pylist(), piece.table["aspect"].to_pylist(), strict=True)
    )
    return {
        **window_record(piece.fit, covered),
        "scoring_rows": piece.table.num_rows,
        "fitting_rows": int(piece.fitting.sum()),
        "positives": int((piece.labels & piece.fitting).sum()),
        "features": piece.record,
    }


class FitOwnAnnotationRankerOperation:
    """Fit the own-annotation ranker on the fitting windows, nested in the shared folds."""

    name = "fit_own_annotation_ranker"
    description = (
        "Fit the own-annotation ranker (rung 9) on the fitting windows: LightGBM over each own "
        "term's features at t0, its leaves, minimum leaf and rounds chosen by nested selection "
        "in the shared folds; declares the threshold per cell on its restored out-of-fold "
        "scores and registers own_annotation_ranker weights with the boosters and the "
        "out-of-fold artifact. Applied by the method runtime image."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        windows = payload.get("fitting_windows") or []
        return f"{payload.get('name', '?')}: the own-annotation ranker on {len(windows)} window(s)"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = FitOwnAnnotationRankerPayload.model_validate(contract_payload(payload))
        windows = fitting_windows(session, p.fitting_windows)
        accretion = information_accretion_sets(session, windows, p.information_accretion_set_ids)
        store = records.calibration_store()
        instance = fit_instance(session, windows, p.folds.seed, p.folds.count, store)
        channels = admitted_channels(p.evidence_channels)
        certify_candidates(session, p.candidate_sets, windows)
        with tempfile.TemporaryDirectory(prefix="protea_ranker_") as tmp:
            root = Path(tmp)
            slices = []
            for w in windows:
                fit = fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit)
                slices.append(
                    window_slice(session, fit, p.candidate_sets[str(w.id)], channels, instance)
                )
                emit("fit_own_annotation_ranker.window", None, slices[-1].record, "info")
            inputs = model_inputs(slices)
            fitted = fit_ranker(training_rows(slices, inputs), p.folds.count)
            emit("fit_own_annotation_ranker.fitted", None, fitted.record()["full"], "info")
            scores = {str(s.fit.window.id): out_of_fold_scores(fitted, s, inputs) for s in slices}
            pooled = records.declared_thresholds([s.fit for s in slices], scores, root / "grids")
        tables = [
            artifact_rows(s.fit, KIND, scores[str(s.fit.window.id)], instance.folds) for s in slices
        ]
        document = self._document(p, (instance, channels, accretion), slices, inputs, fitted)
        document.update(
            boosters=booster_entries(store, fitted), **records.threshold_document(pooled)
        )
        registered = records.register_fit(session, store, KIND, document, artifact_bytes(tables))
        result = self._result(registered, instance, fitted, slices)
        emit("fit_own_annotation_ranker.done", None, result, "info")
        return OperationResult(result=result)

    @staticmethod
    def _document(
        p: FitOwnAnnotationRankerPayload,
        frame: tuple[Instance, tuple[str, ...], dict[str, Any]],
        slices: list[RankerSlice],
        inputs: ModelInputs,
        fitted: RankerFit,
    ) -> dict[str, Any]:
        instance, channels, accretion = frame
        return {
            "kind": KIND,
            "name": p.name,
            "description": (
                f"The own-annotation ranker {p.name}: LightGBM over {len(FEATURE_NAMES)} features "
                f"of each own term at t0 (channels {list(channels)}), fitted on "
                f"{len(slices)} fitting window(s) under fold assignment "
                f"{instance.folds.digest[:12]} (seed {p.folds.seed}), its leaves, minimum leaf "
                "and rounds nested in the folds; a threshold per cell."
            ),
            "recipe": recipe(p, instance, channels),
            "instance": {
                "release": instance.cut.release,
                "ontology_snapshot_id": str(instance.cut.ontology_snapshot_id),
            },
            "fitting_windows": sorted(p.fitting_windows),
            "candidate_sets": dict(sorted(p.candidate_sets.items())),
            "information_accretion_sets": accretion,
            "trained_on_annotation_set_id": str(instance.latest_window.new_annotation_set_id),
            "fold_assignment": instance.folds.record(),
            "windows": [window_entry(s) for s in slices],
            "model_inputs": inputs.document(),
            "nested": fitted.record(),
            "feature_importance": feature_importance(fitted.nested.full_model),
        }

    @staticmethod
    def _result(
        registered: records.Registered,
        instance: Instance,
        fitted: RankerFit,
        slices: list[RankerSlice],
    ) -> dict[str, Any]:
        document = registered.document
        return {
            "weights_id": str(registered.weights.id),
            "sha256": registered.weights.sha256,
            "fold_assignment_digest": instance.folds.digest,
            "full_choice": fitted.describe(fitted.nested.full_choice),
            "rows": {
                "scoring": sum(s.table.num_rows for s in slices),
                "fitting": sum(int(s.fitting.sum()) for s in slices),
            },
            "positives": sum(int((s.labels & s.fitting).sum()) for s in slices),
            "declared_thresholds": {
                cell: entry["tau"]
                for cell, entry in document.get("declared_thresholds", {}).items()
            },
        }


__all__ = [
    "FIXED_CATEGORIES",
    "KIND",
    "FitOwnAnnotationRankerOperation",
    "FitOwnAnnotationRankerPayload",
    "RankerSlice",
    "certify_candidates",
    "model_inputs",
    "out_of_fold_scores",
    "training_rows",
    "window_slice",
]
