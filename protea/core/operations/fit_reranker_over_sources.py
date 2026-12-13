"""Fit the trees over the sources (rung 11a) on an export of a stack's candidates.

The rows are those :mod:`~protea.core.operations.export_reranker_dataset_from_sources`
wrote for a stack on the fitting windows: every window's candidates with the contract's
source columns, labels, folds and groups. The fit streams them from the export's files
into the nested trainer (:mod:`protea.core.reranker_sources.trainer`): one objective a
fit, ``binary`` or ``lambdarank``, its leaves, minimum leaf and rounds nested in the
shared folds. The trees' out-of-fold scores are mapped per cell by isotonic maps fitted
out of fold (:mod:`protea.core.reranker_sources.cells`), restored under each window's
ancestry, kept as the out-of-fold artifact (its one source labelled by the weights kind)
and pooled per cell into the declared threshold, whose fitting-window image the
objective's pick reads.

The weights (kind ``reranker_over_sources``) name the full model and the five fold
models (LightGBM text files stored by sha256), the full cell maps, the export read, the
nested record, each window's column coverage, the declared threshold per cell, and the
run record the reranker registry imports: the families, the feature-schema sha computed
with protea-contracts' ``compute_feature_schema_sha``, the categorical codes and the
feature importance, so the booster is imported (inactive) without protea-reranker-lab.

A fit too large for the platform's node is made by a cluster stage on a copy of the export
(``deploy/cluster/reranker_over_sources_fit.sh``, :mod:`protea.core.reranker_sources.train`)
with this code, and read back instead of fitted: the payload names the fit's folder and its
record's sha256. The fit is refused unless it is this export's, by this revision's search,
LightGBM parameters and version, its models trained on the rows the folds give and its
stored out-of-fold scores what its models give a sample of every outer fold's rows
(:func:`~protea.core.reranker_sources.files.held_to_the_export`); everything after it, the
cell maps, the restored pieces, the thresholds and the document, is computed here as for a
fit made here, so the document is the one that fit registers, with ``cluster_fit`` naming the
record, revision, environment and seconds of the run. A fit made here has no ``cluster_fit``,
and the key is not part of a fit's identity (``content_digest``): where a fit was computed
does not make it another fit.

Fits the trees over the sources (rung 11a) on an export of a stack's candidates and
registers ``reranker_over_sources`` weights with the out-of-fold artifact. A job on
``protea.training``, of the embedding-reranker family.

Payload fields: ``name``, ``dataset`` (the export's prefix in the store, as its job
result names it), ``objective`` (``binary`` or ``lambdarank``), and, together or not at
all, ``trees_dir`` (a cluster stage's fit of this export and objective, its folder on the
host the job runs on) and ``record_sha256`` (the sha256 of that fit's record, as the stage
logs it).
"""

from __future__ import annotations

import hashlib
import json
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from protea_contracts import compute_feature_schema_sha
from pydantic import field_validator, model_validator

from protea.core._artifact_identity import fetch_and_verify, fetch_verified_to_file
from protea.core.calibration.nested import NestedFit
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_fit import FitCodes, SpilledPiece, restored_piece
from protea.core.operations._calibration_frame import (
    CalibrationRefused,
    FitWindow,
    Instance,
    fit_instance,
    fit_window,
    fitting_windows,
    information_accretion_sets,
)
from protea.core.operations._method_node import scratch_root
from protea.core.operations.export_reranker_dataset_from_sources import MANIFEST
from protea.core.operations.fit_regime_calibration import artifact_of, declared_thresholds
from protea.core.reranker_sources.cells import CellMaps, cell_maps_out_of_fold
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS, SOURCE_FEATURE_FAMILIES
from protea.core.reranker_sources.encoding import category_record
from protea.core.reranker_sources.files import (
    FilesRefused,
    held_to_the_export,
    read_fitted,
    tree_rows,
)
from protea.core.reranker_sources.trainer import (
    GRID,
    OBJECTIVES,
    SEARCH,
    TreeFit,
    TreeRows,
    fit_steps,
    fit_trees,
)
from protea.core.utils import contract_payload

#: The weights kind this operation registers.
KIND = "reranker_over_sources"


class FitRerankerOverSourcesPayload(ProteaPayload, frozen=True):
    """The export the trees are fitted on, and the objective of this fit."""

    name: str
    dataset: str
    objective: Literal["binary", "lambdarank"]
    #: A cluster stage's fit of this export and objective (``deploy/cluster/
    #: reranker_over_sources_fit.sh``): its folder on the host the job runs on, and the
    #: sha256 of its record. Read and held to the export instead of fitted; both or neither.
    trees_dir: str | None = None
    record_sha256: str | None = None

    @field_validator("dataset")
    @classmethod
    def _prefix(cls, value: str) -> str:
        parts = value.strip("/").split("/")
        if len(parts) != 3 or parts[0] != "reranker-over-sources" or len(parts[2]) != 64:
            raise ValueError(
                "dataset is an export's prefix, reranker-over-sources/<release>/<manifest sha256>"
            )
        return "/".join(parts)

    @field_validator("record_sha256", mode="before")
    @classmethod
    def _digest(cls, value: Any) -> str | None:
        if value is None:
            return None
        text = str(value).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("record_sha256 is 64 hexadecimal characters")
        return text

    @model_validator(mode="after")
    def _both_or_neither(self) -> FitRerankerOverSourcesPayload:
        """A cluster fit is named by its folder and its record's sha256 together."""
        if (self.trees_dir is None) != (self.record_sha256 is None):
            raise ValueError(
                "trees_dir and record_sha256 come together: a cluster fit's folder and the "
                "sha256 of its record"
            )
        return self


def read_manifest(store: Any, dataset: str) -> dict[str, Any]:
    """The export's manifest, verified against the sha256 its prefix names, and checked.

    Refused when the export is not complete, or when its columns, its codes or its
    feature-schema sha are not this revision's: the trees read the columns by position
    and the categorical columns by code.
    """
    sha = dataset.rsplit("/", 1)[1]
    manifest = json.loads(fetch_and_verify(store, f"{dataset}/{MANIFEST}", sha, "the export"))
    families = list(SOURCE_FEATURE_FAMILIES)
    checks = {
        "status": (manifest.get("status"), "complete"),
        "feature_columns": (manifest.get("feature_columns"), list(SOURCE_FEATURE_COLUMNS)),
        "category_values": (manifest.get("category_values"), category_record()),
        "families": (manifest.get("families"), families),
        "feature_schema_sha": (
            manifest.get("feature_schema_sha"),
            compute_feature_schema_sha(families),
        ),
    }
    wrong = [name for name, (found, wanted) in checks.items() if found != wanted]
    if wrong:
        raise CalibrationRefused(
            f"the export {dataset} is not one this revision fits on: its {wrong} differ"
        )
    return manifest


def export_files(store: Any, dataset: str, manifest: dict[str, Any], root: Path) -> list[Path]:
    """The export's window files, fetched and verified, in the order their groups run."""
    names = sorted(manifest["files"], key=lambda n: manifest["files"][n]["first_group"])
    return [
        fetch_verified_to_file(
            store,
            f"{dataset}/{name}",
            manifest["files"][name]["sha256"],
            root / name,
            f"the export's {name}",
        )
        for name in names
    ]


def coverage(paths: list[Path]) -> dict[str, dict[str, float]]:
    """Each window's share of rows with a value, per column: what an apply's columns are held to."""
    found: dict[str, dict[str, float]] = {}
    for path in paths:
        table = pq.read_table(path, columns=["window", *SOURCE_FEATURE_COLUMNS])
        window = str(table["window"][0]) if table.num_rows else path.stem
        found[window] = {
            c: round(float(np.mean(~np.isnan(table[c].to_numpy(zero_copy_only=False)))), 6)
            for c in SOURCE_FEATURE_COLUMNS
        }
    return found


def stored_booster(store: Any, booster: lgb.Booster, what: dict[str, Any]) -> dict[str, Any]:
    """Put one booster's model text in the store under its sha256; its entry in the document."""
    body = booster.model_to_string().encode()
    sha = hashlib.sha256(body).hexdigest()
    key = f"model-weights/{KIND}/booster-{sha}.txt"
    store.put(key, body)
    return {**what, "uri": key, "sha256": sha, "bytes": len(body)}


def booster_entries(store: Any, fitted: TreeFit) -> dict[str, Any]:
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


def run_record(
    p: FitRerankerOverSourcesPayload, manifest: dict[str, Any], fitted: TreeFit, rows: int
) -> dict[str, Any]:
    """What the reranker registry imports with the booster: its families and their sha.

    ``features.families_enabled`` names the contract's families, so the import computes
    the family-aware sha itself with protea-contracts and finds it equal to the one
    recorded here.
    """
    families = list(SOURCE_FEATURE_FAMILIES)
    sha = compute_feature_schema_sha(families)
    return {
        "run_id": p.name,
        "objective": p.objective,
        "features": {
            "families_enabled": families,
            "families_available": families,
            "drop_features": [],
            "feature_count": len(SOURCE_FEATURE_COLUMNS),
            "feature_schema_sha": sha,
        },
        "categorical_codes": category_record(),
        "dataset": {
            "name": manifest["name"],
            "prefix": p.dataset,
            "feature_families": families,
            "schema_sha": sha,
            "ontology_snapshot_id": manifest["instance"]["ontology_snapshot_id"],
        },
        "metrics": {
            "objective": p.objective,
            "full_choice": fitted.describe(fitted.nested.full_choice),
            "rows": rows,
        },
        "feature_importance": fitted.record()["feature_importance"],
    }


def window_pieces(
    fits: list[FitWindow], keys: pa.Table, scores: np.ndarray, codes: FitCodes, folder: Path
) -> list[SpilledPiece]:
    """Each window's mapped out-of-fold scores, restored under its ancestry, kept in files.

    A window's restored scores are written as a piece of the out-of-fold artifact to
    ``folder / <window>``, as the calibrations keep theirs; nothing returned holds the rows.
    """
    windows = keys["window"].to_numpy(zero_copy_only=False)
    pieces = []
    for fit in fits:
        mine = np.flatnonzero(windows == str(fit.window.id))
        proteins = codes.proteins.codes(keys["accession"].take(pa.array(mine)))
        terms = codes.terms.codes(keys["go_id"].take(pa.array(mine)))
        piece = restored_piece(fit, KIND, codes, (proteins, terms, scores[mine]))
        pieces.append(piece.spill(folder / str(fit.window.id)))
        del piece
    return pieces


def _instance(session: Any, manifest: dict[str, Any], store: Any) -> tuple[list[Any], Instance]:
    """The export's fitting windows and instance, refused unless its folds are the instance's."""
    windows = fitting_windows(session, manifest["fitting_windows"])
    record = manifest["fold_assignment"]
    instance = fit_instance(session, windows, record["seed"], int(record["count"]), store)
    if instance.folds.digest != record["digest"]:
        raise CalibrationRefused(
            f"the export's folds ({record['digest'][:12]}) are not the instance's "
            f"({instance.folds.digest[:12]})"
        )
    return windows, instance


class FitRerankerOverSourcesOperation:
    """Fit the trees over the sources on an export, one objective, nested in the shared folds."""

    name = "fit_reranker_over_sources"
    description = (
        "Fit the trees over the sources (rung 11a) on an export of a stack's candidates: "
        "LightGBM with the binary or lambdarank objective, its leaves, minimum leaf and rounds "
        "nested in the shared folds, its out-of-fold scores mapped per cell and pooled into a "
        "declared threshold per cell; registers reranker_over_sources weights with the boosters, "
        "the out-of-fold artifact and the run record the reranker registry imports."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"{payload.get('name', '?')}: {payload.get('objective', '?')}"

    def execute(self, session: Any, payload: dict[str, Any], *, emit: EmitFn) -> OperationResult:
        p = FitRerankerOverSourcesPayload.model_validate(contract_payload(payload))
        store = records.calibration_store()
        manifest = read_manifest(store, p.dataset)
        windows, instance = _instance(session, manifest, store)
        accretion = information_accretion_sets(
            session,
            windows,
            {w: e["id"] for w, e in manifest["information_accretion_sets"].items()},
        )
        with tempfile.TemporaryDirectory(prefix="protea-trees-", dir=scratch_root()) as tmp:
            trees = fitted_trees(
                session, (p, manifest, store), (windows, accretion), Path(tmp), emit
            )
            artifact = artifact_of(trees.pieces, trees.codes, instance.folds)
        document = fit_document(p, manifest, instance, trees, store)
        registered = records.register_fit(session, store, KIND, document, artifact)
        method = records.fitted_method(session, registered)
        result = {
            "weights_id": str(registered.weights.id),
            "sha256": registered.weights.sha256,
            "method_id": str(method.id),
            "method": method.short_name,
            "objective": p.objective,
            "full_choice": trees.fitted.describe(trees.fitted.nested.full_choice),
            "feature_schema_sha": document["run"]["features"]["feature_schema_sha"],
            "booster": registered.document["boosters"]["full"]["uri"],
            "declared_thresholds": {
                c: v["tau"] for c, v in trees.block["declared_thresholds"].items()
            },
        }
        steps = job_steps(int(manifest["fold_assignment"]["count"]))
        emit(
            "fit_reranker_over_sources.done",
            None,
            {**result, "_progress_current": steps, "_progress_total": steps},
            "info",
        )
        return OperationResult(result=result)


def job_steps(count: int) -> int:
    """The job's steps: the trees' fit's (:func:`fit_steps`, its last the ``fitted`` event)
    and one more, the cell maps, the windows' pieces and thresholds and the registration,
    which the ``done`` event ends."""
    return fit_steps(SEARCH.grid, count) + 1


@dataclass(frozen=True)
class FittedTrees:
    """What a fit computed: the trees, the cell maps, the windows' pieces and thresholds.

    The pieces are read from their files, which live as long as the fit's folder.
    """

    fitted: TreeFit
    maps: NestedFit[CellMaps]
    codes: FitCodes
    pieces: list[SpilledPiece]
    block: dict[str, Any]
    coverage: dict[str, dict[str, float]]
    rows: int
    #: What the document records of a cluster stage's run, when the trees were read from
    #: one (:func:`cluster_trees`); None when they were fitted here.
    cluster: dict[str, Any] | None = None


def cluster_trees(
    p: FitRerankerOverSourcesPayload,
    folder: str,
    sha256: str,
    rows: TreeRows,
    folds: dict[str, Any],
    emit: EmitFn,
) -> tuple[TreeFit, dict[str, Any]]:
    """A cluster stage's fit of this export, read from its folder and held to the export
    (:func:`~protea.core.reranker_sources.files.held_to_the_export`): its manifest's sha256,
    the export's fold assignment ``folds`` and the payload's objective; what the document
    records of its run: the record's sha256, the revision, environment and seconds it
    names, and the rows whose scores were reproduced."""
    export = {
        "manifest_sha256": p.dataset.rsplit("/", 1)[1],
        "fold_assignment": folds,
        "objective": p.objective,
    }
    try:
        fitted, record = read_fitted(Path(folder), sha256)
        checked = held_to_the_export(fitted, record, rows, export)
    except FilesRefused as refused:
        raise CalibrationRefused(f"the cluster fit in {folder}: {refused}") from refused
    run = {
        "record_sha256": sha256,
        **{key: record[key] for key in ("revision", "environment", "seconds")},
        **checked,
    }
    emit("fit_reranker_over_sources.cluster_fit", None, run, "info")
    return fitted, run


def trees_of(
    p: FitRerankerOverSourcesPayload, rows: TreeRows, folds: dict[str, Any], emit: EmitFn
) -> tuple[TreeFit, dict[str, Any] | None]:
    """The trees on the export's fold assignment ``folds``: a cluster stage's fit when the
    payload names one (:func:`cluster_trees`), else fitted here, each grid point's curves
    and each outer fold's model an event with the job's progress."""
    if p.trees_dir is not None and p.record_sha256 is not None:
        return cluster_trees(p, p.trees_dir, p.record_sha256, rows, folds, emit)
    count = int(folds["count"])
    steps = job_steps(count)

    def progress(name: str, fields: dict[str, Any]) -> None:
        emit(
            f"fit_reranker_over_sources.{name}",
            None,
            {**fields, "_progress_current": fields["step"], "_progress_total": steps},
            "info",
        )

    return fit_trees(rows, p.objective, count, progress=progress), None


def fitted_trees(
    session: Any,
    source: tuple[FitRerankerOverSourcesPayload, dict[str, Any], Any],
    frame: tuple[list[Any], dict[str, dict[str, Any]]],
    root: Path,
    emit: EmitFn,
) -> FittedTrees:
    """The trees fitted on the export's files, mapped per cell, restored and thresholded."""
    p, manifest, store = source
    windows, accretion = frame
    count = int(manifest["fold_assignment"]["count"])
    paths = export_files(store, p.dataset, manifest, root)
    rows, keys = tree_rows(paths)
    steps = job_steps(count)
    fitted, cluster = trees_of(p, rows, manifest["fold_assignment"], emit)
    emit(
        "fit_reranker_over_sources.fitted",
        None,
        {
            "full": fitted.describe(fitted.nested.full_choice),
            "_progress_current": steps - 1,
            "_progress_total": steps,
        },
        "info",
    )
    cells = keys["cell"].to_numpy(zero_copy_only=False)
    maps, mapped = cell_maps_out_of_fold(
        fitted.out_of_fold, rows.labels, cells, rows.folds, rows.fitting, count
    )
    fits = [
        fit_window(session, w, root / str(w.id), accretion[str(w.id)]["id"], emit) for w in windows
    ]
    codes = FitCodes()
    pieces = window_pieces(fits, keys, mapped, codes, root / "out_of_fold")
    block = declared_thresholds(pieces, codes, root / "grids")
    return FittedTrees(fitted, maps, codes, pieces, block, coverage(paths), rows.size, cluster)


def fit_document(
    p: FitRerankerOverSourcesPayload,
    manifest: dict[str, Any],
    instance: Instance,
    trees: FittedTrees,
    store: Any,
) -> dict[str, Any]:
    """The weights document of a fit of the trees over the sources."""
    fitted = trees.fitted
    return {
        "version": "1",
        "kind": KIND,
        "name": p.name,
        "th_step": records.TH_STEP,
        "description": (
            f"The trees over the sources {p.name}: LightGBM ({p.objective}) over the "
            f"{len(SOURCE_FEATURE_COLUMNS)} source columns of {len(manifest['stack'])} "
            f"sub-source(s), fitted on {len(manifest['fitting_windows'])} fitting window(s) "
            f"under fold assignment {instance.folds.digest[:12]}, its leaves, minimum leaf and "
            "rounds nested in the folds; mapped per cell, a threshold per cell."
            + (
                " Fitted by a cluster stage and read back, held to the export."
                if trees.cluster is not None
                else ""
            )
        ),
        "recipe": {
            "learner": "lightgbm",
            "objective": p.objective,
            "grid": [point.document() for point in GRID],
            "calibrator": "isotonic",
            "strata": ["cell"],
            "folds": {k: manifest["fold_assignment"][k] for k in ("count", "seed", "digest")},
            "fitting_windows": sorted(manifest["fitting_windows"]),
            "stack": manifest["stack"],
            "families": list(SOURCE_FEATURE_FAMILIES),
        },
        "instance": manifest["instance"],
        "fitting_windows": sorted(manifest["fitting_windows"]),
        "information_accretion_sets": manifest["information_accretion_sets"],
        "trained_on_annotation_set_id": str(instance.latest_window.new_annotation_set_id),
        "fold_assignment": instance.folds.record(),
        "dataset": {"prefix": p.dataset, "manifest_sha256": p.dataset.rsplit("/", 1)[1]},
        "read_weights": manifest["read_weights"],
        "nested": fitted.record(),
        **({} if trees.cluster is None else {"cluster_fit": trees.cluster}),
        "cell_maps": trees.maps.full_model.document(),
        "column_coverage": trees.coverage,
        "boosters": booster_entries(store, fitted),
        "run": run_record(p, manifest, fitted, trees.rows),
        **trees.block,
    }


def full_maps(document: dict[str, Any]) -> CellMaps:
    """The full cell maps a fit's document records, as the apply reads them."""
    return CellMaps.from_document(document["cell_maps"])


__all__ = [
    "KIND",
    "OBJECTIVES",
    "FitRerankerOverSourcesOperation",
    "FitRerankerOverSourcesPayload",
    "FittedTrees",
    "fit_document",
    "fitted_trees",
    "cluster_trees",
    "coverage",
    "job_steps",
    "trees_of",
    "export_files",
    "full_maps",
    "read_manifest",
    "run_record",
    "tree_rows",
]
