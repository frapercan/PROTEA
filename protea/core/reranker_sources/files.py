"""The trees over the sources as files: an export read from a folder, a fit written and read.

An export (:mod:`protea.core.operations.export_reranker_dataset_from_sources`) is one
parquet file per fitting window, its rows in :data:`KEY_COLUMNS` and the source columns,
and its manifest :data:`MANIFEST`. A cluster stage (``deploy/cluster/
reranker_over_sources_fit.sh``, :mod:`protea.core.reranker_sources.train`) fits the trees
on a copy of those files with the platform's own trainer and writes the fit's folder:

- ``models/fold-<f>.txt`` and ``models/full.txt``: each booster's model text;
- ``curves.npz``: each grid point's inner curves (``point_<p>``), a row per outer fold and a
  column per round;
- ``selection.npz``: what the nested selection read, as it read it: each outer fold's curve
  over the candidates (``fold_<f>_curve``), the pooled curve, and the candidates as
  (grid point, rounds) pairs;
- ``out-of-fold.npy``: every row's out-of-fold score, in the export's order;
- :data:`FITTED_RECORD`, written last: the export read (its manifest's sha256, fold
  assignment and fitting windows), the objective, the search made and the LightGBM parameters,
  each outer fold's choice, training rows and rescaling, the full model's, the rows, every
  file's sha256 and bytes, and the revision, environment (host, Python, LightGBM and the
  sibling packages' commits) and seconds of the run.

:func:`read_fitted` reads such a folder back into the
:class:`~protea.core.reranker_sources.trainer.TreeFit` the trainer returned, refused unless
the record hashes to the sha256 it is given and every file to what the record names, and
:func:`held_to_the_export` refuses it unless it is the fit of the export the platform reads:
its fold assignment, by this revision's search and parameters, LightGBM and sibling
packages, every model over the export's columns and categorical columns at the grid point
and rounds the record chose, and its out-of-fold scores reproduced on a sample of every
outer fold's rows. ``fit_reranker_over_sources`` reads a fit this way when its payload
names one (``trees_dir`` and ``record_sha256``) instead of fitting it.

Pure: numpy, pyarrow, LightGBM and protea-contracts, so a cluster stage runs it.
"""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from pathlib import Path
from typing import Any, cast

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.calibration.nested import FoldFit, FoldLayout, NestedFit
from protea.core.code_revision import dependency_conflicts, dependency_revisions
from protea.core.own_annotation_ranker.fit import Candidate
from protea.core.reranker_sources.columns import (
    SOURCE_CATEGORICAL_COLUMNS,
    SOURCE_FEATURE_COLUMNS,
)
from protea.core.reranker_sources.trainer import (
    SEARCH,
    GridPoint,
    ParquetFeatureSequence,
    TreeFit,
    TreeRows,
    TreeSearch,
    parameters,
    predict_in_batches,
)

#: The export's manifest.
MANIFEST = "reranker-dataset.json"
#: The columns of an export's file before the source columns.
KEY_COLUMNS: tuple[str, ...] = (
    "window",
    "accession",
    "aspect",
    "go_id",
    "cell",
    "fitting",
    "label",
    "fold",
    "group",
)
#: The key columns the trees themselves read: what the cluster stage reads of the keys, where
#: the platform reads them all to restore each window's scores.
TREES_READ: tuple[str, ...] = ("label", "fold", "group", "fitting")
#: A fit's record, the last file its folder receives.
FITTED_RECORD = "trees.json"
#: The rows of each outer fold, its first in the export's order, whose stored out-of-fold
#: score the platform predicts again before it reads a fit.
REPRODUCED_ROWS = 512
#: How far a reproduced score may stray from the stored one: the same model text read by
#: the same LightGBM on the same features, so only the order of a sum may differ.
REPRODUCED_TOLERANCE = 1e-9


class FilesRefused(ValueError):
    """A folder that is not the export or the fit it is taken for: nothing is read from it."""


def sha256_of(path: Path) -> str:
    """The sha256 of a file, read in blocks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _plain(value: Any) -> Any:
    """``value`` as its JSON reads back, so a record compares with what the code computes."""
    return json.loads(json.dumps(value))


def search_document(search: TreeSearch) -> dict[str, Any]:
    """A search as a fit's record names it: its grid, patience and bound on the rounds."""
    return {
        "grid": [point.document() for point in search.grid],
        "patience": search.patience,
        "maximum_rounds": search.maximum,
    }


def read_export_manifest(folder: Path, sha256: str) -> dict[str, Any]:
    """The manifest of the export copied to ``folder``.

    Refused unless it hashes to ``sha256`` (the last part of the export's prefix), says it
    is complete and names the source columns and the categorical columns this code reads:
    the trees read the columns by position and split the categorical ones as categories, so
    an environment whose protea-contracts gives other columns or other categorical columns
    is refused.
    """
    path = folder / MANIFEST
    if not path.is_file():
        raise FilesRefused(f"{folder} holds no export manifest ({MANIFEST})")
    body = path.read_bytes()
    found = hashlib.sha256(body).hexdigest()
    if found != sha256:
        raise FilesRefused(f"the export's manifest hashes to {found[:12]}, not {sha256[:12]}")
    manifest: dict[str, Any] = json.loads(body)
    if manifest.get("status") != "complete":
        raise FilesRefused(f"the export in {folder} is not complete: {manifest.get('status')!r}")
    if manifest.get("feature_columns") != list(SOURCE_FEATURE_COLUMNS):
        raise FilesRefused(
            f"the export in {folder} names other source columns than this code reads: its "
            "protea-contracts is not this environment's"
        )
    if sorted(manifest.get("category_values") or {}) != sorted(SOURCE_CATEGORICAL_COLUMNS):
        raise FilesRefused(
            f"the export in {folder} names other categorical columns than this code reads: its "
            "protea-contracts is not this environment's"
        )
    return manifest


def export_paths(folder: Path, manifest: dict[str, Any]) -> list[Path]:
    """The export's window files in ``folder``, each verified against the sha256 its
    manifest records, in the order their groups run."""
    names = sorted(manifest["files"], key=lambda n: manifest["files"][n]["first_group"])
    paths = []
    for name in names:
        path = folder / name
        if not path.is_file():
            raise FilesRefused(f"{folder} lacks the export's {name}")
        if sha256_of(path) != manifest["files"][name]["sha256"]:
            raise FilesRefused(f"the export's {name} in {folder} is not the one its manifest names")
        paths.append(path)
    return paths


def tree_rows(
    paths: list[Path], columns: tuple[str, ...] = KEY_COLUMNS
) -> tuple[TreeRows, pa.Table]:
    """The trees' rows from the export's files, and their keys: ``columns`` of them, every
    key column by default, at least :data:`TREES_READ`."""
    if not set(TREES_READ) <= set(columns):
        raise ValueError(f"the trees read {list(TREES_READ)} of the keys")
    keys = pa.concat_tables([pq.read_table(path, columns=list(columns)) for path in paths])
    rows = TreeRows(
        features=ParquetFeatureSequence(paths, SOURCE_FEATURE_COLUMNS),
        labels=keys["label"].to_numpy().astype(np.float64),
        folds=keys["fold"].to_numpy().astype(np.int64),
        groups=keys["group"].to_numpy(),
        fitting=np.asarray(keys["fitting"].to_numpy(zero_copy_only=False), dtype=bool),
        feature_names=tuple(SOURCE_FEATURE_COLUMNS),
        categorical=SOURCE_CATEGORICAL_COLUMNS,
    )
    return rows, keys


def _pairs(candidates: tuple[Candidate, ...]) -> np.ndarray:
    return np.array([(c.point, c.rounds) for c in candidates], dtype=np.int64).reshape(-1, 2)


def _candidates(pairs: np.ndarray) -> tuple[Candidate, ...]:
    return tuple(Candidate(int(point), int(rounds)) for point, rounds in pairs)


def _npz(arrays: dict[str, np.ndarray]) -> bytes:
    body = io.BytesIO()
    np.savez(body, **cast("dict[str, Any]", arrays))
    return body.getvalue()


def _selection(nested: NestedFit[lgb.Booster]) -> dict[str, np.ndarray]:
    """What the selection read: every curve over its candidates, and the candidates."""
    arrays = {
        "candidates": _pairs(nested.candidates),
        "pooled_curve": np.asarray(nested.pooled_curve, dtype=np.float64),
    }
    if nested.full_candidates is not None:
        arrays["full_candidates"] = _pairs(nested.full_candidates)
    for fit in nested.fold_fits:
        arrays[f"fold_{fit.fold}_curve"] = np.asarray(fit.curve, dtype=np.float64)
        if fit.candidates is not None:
            arrays[f"fold_{fit.fold}_candidates"] = _pairs(fit.candidates)
    return arrays


def _choice(candidate: Candidate) -> dict[str, int]:
    return {"point": candidate.point, "rounds": candidate.rounds}


def _fold_entries(nested: NestedFit[lgb.Booster]) -> list[dict[str, Any]]:
    return [
        {
            "fold": fit.fold,
            "choice": _choice(fit.choice),
            "training_folds": list(fit.training_folds),
            "training_rows": fit.training_rows,
            "rescale": fit.rescale,
        }
        for fit in nested.fold_fits
    ]


def _bodies(fitted: TreeFit) -> dict[str, bytes]:
    """Every file of a fit's folder but its record, by its name in the folder."""
    nested = fitted.nested
    bodies = {
        f"models/fold-{fit.fold}.txt": fit.model.model_to_string().encode()
        for fit in nested.fold_fits
    }
    bodies["models/full.txt"] = nested.full_model.model_to_string().encode()
    bodies["curves.npz"] = _npz({f"point_{p}": c for p, c in sorted(fitted.curves.items())})
    bodies["selection.npz"] = _npz(_selection(nested))
    scores = io.BytesIO()
    np.save(scores, np.asarray(fitted.out_of_fold, dtype=np.float64))
    bodies["out-of-fold.npy"] = scores.getvalue()
    return bodies


def write_fitted(fitted: TreeFit, folder: Path, provenance: dict[str, Any]) -> dict[str, Any]:
    """Write a fit's folder, its record last, and return the record.

    ``provenance`` is merged into the record: the export read, the revision, the
    environment and the seconds, as the cluster stage names them. Refused when the folder
    already holds a record: a fit's folder is written once.
    """
    if (folder / FITTED_RECORD).exists():
        raise FilesRefused(f"{folder} already holds a fit's record: a fit's folder is written once")
    bodies = _bodies(fitted)
    (folder / "models").mkdir(parents=True, exist_ok=True)
    for name, body in bodies.items():
        (folder / name).write_bytes(body)
    nested = fitted.nested
    record = {
        **provenance,
        "status": "complete",
        "objective": fitted.objective,
        "search": search_document(fitted.search),
        "parameters": parameters(fitted.objective),
        "folds": {"count": nested.layout.count},
        "outer_folds": _fold_entries(nested),
        "full": {
            "choice": _choice(nested.full_choice),
            "rows": nested.full_rows,
            "rescale": nested.full_rescale,
        },
        "rows": int(np.asarray(fitted.out_of_fold).size),
        "files": {
            name: {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
            for name, body in bodies.items()
        },
    }
    (folder / FITTED_RECORD).write_text(json.dumps(record, indent=1, sort_keys=True) + "\n")
    return record


def _verified(folder: Path, record: dict[str, Any]) -> dict[str, bytes]:
    found: dict[str, bytes] = {}
    for name, entry in record["files"].items():
        path = folder / name
        if not path.is_file():
            raise FilesRefused(f"the fit in {folder} lacks {name}")
        body = path.read_bytes()
        if len(body) != entry["bytes"] or hashlib.sha256(body).hexdigest() != entry["sha256"]:
            raise FilesRefused(f"{name} in {folder} is not the file its record names")
        found[name] = body
    return found


def _booster(body: bytes) -> lgb.Booster:
    return lgb.Booster(model_str=body.decode())


def _fold_fits(
    record: dict[str, Any], files: dict[str, bytes], selection: dict[str, np.ndarray]
) -> tuple[FoldFit[lgb.Booster], ...]:
    fits = []
    for entry in record["outer_folds"]:
        fold = int(entry["fold"])
        ranged = selection.get(f"fold_{fold}_candidates")
        fits.append(
            FoldFit(
                fold=fold,
                choice=Candidate(**entry["choice"]),
                model=_booster(files[f"models/fold-{fold}.txt"]),
                training_folds=tuple(int(f) for f in entry["training_folds"]),
                training_rows=int(entry["training_rows"]),
                curve=tuple(float(v) for v in selection[f"fold_{fold}_curve"]),
                rescale=entry["rescale"],
                candidates=None if ranged is None else _candidates(ranged),
            )
        )
    return tuple(fits)


def _nested(record: dict[str, Any], files: dict[str, bytes]) -> NestedFit[lgb.Booster]:
    """The nested fit a record and its files hold: the stored models, curves and choices."""
    with np.load(io.BytesIO(files["selection.npz"])) as stored:
        selection = {name: stored[name] for name in stored.files}
    full_candidates = selection.get("full_candidates")
    return NestedFit(
        layout=FoldLayout(int(record["folds"]["count"])),
        fold_fits=_fold_fits(record, files, selection),
        full_choice=Candidate(**record["full"]["choice"]),
        full_model=_booster(files["models/full.txt"]),
        full_rows=int(record["full"]["rows"]),
        pooled_curve=tuple(float(v) for v in selection["pooled_curve"]),
        full_rescale=record["full"]["rescale"],
        candidates=_candidates(selection["candidates"]),
        full_candidates=None if full_candidates is None else _candidates(full_candidates),
    )


#: What a folder that is not a fit's raises while its record and files are read: a key or a
#: file the record lacks, a value of another type, an array or a model text that does not
#: parse.
_NOT_A_FIT: tuple[type[Exception], ...] = (
    KeyError,
    TypeError,
    ValueError,
    IndexError,
    AttributeError,
    EOFError,
    OSError,
    zipfile.BadZipFile,
    lgb.basic.LightGBMError,
)


def _fit_of(record: dict[str, Any], files: dict[str, bytes]) -> TreeFit:
    """The fit a record and its verified files hold: the stored models, curves, choices and
    out-of-fold scores."""
    searched = record["search"]
    grid = tuple(GridPoint(p["leaves"], p["minimum_leaf"]) for p in searched["grid"])
    search = TreeSearch(grid, int(searched["patience"]), int(searched["maximum_rounds"]))
    with np.load(io.BytesIO(files["curves.npz"])) as stored:
        curves = {int(name.split("_", 1)[1]): stored[name] for name in stored.files}
    scores = np.load(io.BytesIO(files["out-of-fold.npy"]))
    return TreeFit(record["objective"], _nested(record, files), grid, curves, scores, search)


def read_fitted(folder: Path, record_sha256: str) -> tuple[TreeFit, dict[str, Any]]:
    """The fit a folder holds, as the trainer returned it, and its record.

    Refused unless the record hashes to ``record_sha256``, its status is ``complete``,
    every file hashes to what it names and the record and its files read as a fit's: a
    record that lacks a key, or a file that does not parse, is refused, not raised. The
    models are the stored texts; the curves, the choices and the out-of-fold scores are the
    stored values.
    """
    path = folder / FITTED_RECORD
    if not path.is_file():
        raise FilesRefused(f"{folder} holds no fit's record ({FITTED_RECORD})")
    body = path.read_bytes()
    found = hashlib.sha256(body).hexdigest()
    if found != record_sha256:
        raise FilesRefused(f"the fit's record hashes to {found[:12]}, not {record_sha256[:12]}")
    try:
        record = json.loads(body)
        status = record.get("status")
        if status != "complete":
            raise FilesRefused(f"the fit in {folder} is not complete: {status!r}")
        return _fit_of(record, _verified(folder, record)), record
    except FilesRefused:
        raise
    except _NOT_A_FIT as error:
        raise FilesRefused(f"the folder {folder} does not read as a fit's: {error!r}") from error


def _model_parameters(booster: lgb.Booster) -> dict[str, str]:
    """The parameters a booster's model text records, as the text writes them.

    A booster read from its text has no ``params`` (LightGBM 4.6): the text keeps them
    between ``parameters:`` and ``end of parameters``, one ``[name: value]`` a line.
    """
    text = booster.model_to_string()
    opening = "\nparameters:\n"
    start = text.find(opening)
    end = text.find("\nend of parameters", start + 1)
    if start < 0 or end < 0:
        return {}
    found: dict[str, str] = {}
    for line in text[start + len(opening) : end].splitlines():
        if line.startswith("[") and line.endswith("]"):
            name, _, value = line[1:-1].partition(":")
            found[name.strip()] = value.strip()
    return found


def _models_held(fitted: TreeFit, rows: TreeRows) -> list[str]:
    """Each model that is not what the record says over these rows: its columns, its
    categorical columns, its objective, its grid point or its rounds; empty when all are."""
    names = list(rows.feature_names)
    categorical = ",".join(str(names.index(column)) for column in rows.categorical)
    nested = fitted.nested
    models = [(f"fold {fit.fold}", fit.model, fit.choice) for fit in nested.fold_fits]
    models.append(("full", nested.full_model, nested.full_choice))
    wrong = []
    for label, booster, choice in models:
        if not 0 <= choice.point < len(fitted.grid):
            wrong.append(f"{label}: grid point {choice.point}")
            continue
        point = fitted.grid[choice.point]
        want = {
            "objective": fitted.objective,
            "num_iterations": str(choice.rounds),
            "num_leaves": str(point.leaves),
            "min_data_in_leaf": str(point.minimum_leaf),
            "categorical_feature": categorical,
        }
        found = _model_parameters(booster)
        differ = [name for name, value in want.items() if found.get(name) != value]
        if booster.feature_name() != names:
            differ.append("feature_names")
        if differ:
            wrong.append(f"{label}: {differ}")
    return wrong


def _record_held(record: dict[str, Any], rows: TreeRows, export: dict[str, Any]) -> list[str]:
    """What of the record is not this export's fit by this revision: its export, fold
    assignment, fold count and objective, its search, parameters and LightGBM, its rows, and
    each sibling package both environments name at different commits."""
    try:
        environment = record["environment"]
        found = {
            "manifest_sha256": record["export"]["manifest_sha256"],
            "fold_assignment": record["export"]["fold_assignment"],
            "objective": record["objective"],
            "folds": record["folds"]["count"],
            "search": record["search"],
            "parameters": record["parameters"],
            "lightgbm": environment["lightgbm"],
            "rows": record["rows"],
        }
        siblings = environment.get("sibling_revisions") or {}
        if not isinstance(siblings, dict):
            raise TypeError("sibling_revisions is not a mapping")
    except (KeyError, TypeError, AttributeError) as error:
        return [f"record ({error!r})"]
    want = {
        "manifest_sha256": export["manifest_sha256"],
        "fold_assignment": _plain(export["fold_assignment"]),
        "objective": export["objective"],
        "folds": export["fold_assignment"]["count"],
        "search": _plain(search_document(SEARCH)),
        "parameters": _plain(parameters(export["objective"])),
        "lightgbm": lgb.__version__,
        "rows": rows.size,
    }
    wrong = [name for name, value in want.items() if found[name] != value]
    conflicts = dependency_conflicts(siblings, dependency_revisions())
    wrong += [
        f"{name} (the fit's {fit[:12]}, this environment's {here[:12]})"
        for name, (fit, here) in sorted(conflicts.items())
    ]
    return wrong


def _folds_held(nested: NestedFit[lgb.Booster]) -> bool:
    """Whether every fold of the layout has one outer model, trained on every other fold."""
    layout = nested.layout
    folds = sorted(fit.fold for fit in nested.fold_fits)
    return folds == list(layout.all) and all(
        fit.training_folds == layout.outer_training(fit.fold) for fit in nested.fold_fits
    )


def _rows_held(fitted: TreeFit, rows: TreeRows) -> None:
    """Refuse models trained on other rows than the folds give, or scores on other rows."""
    nested = fitted.nested
    folds = np.asarray(rows.folds)
    held = folds[np.asarray(rows.fitting, dtype=bool)]
    counted = [int(np.isin(held, fit.training_folds).sum()) for fit in nested.fold_fits]
    full = int(np.isin(held, nested.layout.all).sum())
    if counted != [fit.training_rows for fit in nested.fold_fits] or full != nested.full_rows:
        raise FilesRefused("the fit's models trained on other rows than the export's folds give")
    inside = np.isin(folds, nested.layout.all)
    if not np.array_equal(~np.isnan(np.asarray(fitted.out_of_fold)), inside):
        raise FilesRefused("the fit's out-of-fold scores are not the rows the folds hold")


def _reproduced(fitted: TreeFit, rows: TreeRows) -> tuple[int, float]:
    """Every outer fold's first rows scored again by its model: how many, the largest gap."""
    folds = np.asarray(rows.folds)
    stored = np.asarray(fitted.out_of_fold)
    read, worst = 0, 0.0
    for fit in fitted.nested.fold_fits:
        sample = np.flatnonzero(folds == fit.fold)[:REPRODUCED_ROWS]
        if sample.size:
            gap = np.abs(predict_in_batches(fit.model, rows.features, sample) - stored[sample])
            worst = max(worst, float(np.max(np.where(np.isnan(gap), np.inf, gap))))
            read += int(sample.size)
    return read, worst


def held_to_the_export(
    fitted: TreeFit, record: dict[str, Any], rows: TreeRows, export: dict[str, Any]
) -> dict[str, Any]:
    """Refuse a fit read from a folder unless it is the fit of the export the platform
    reads; what was checked.

    ``export`` names the export's manifest sha256, its fold assignment and the objective
    asked for. The record must name them and the assignment's fold count, this revision's
    search and LightGBM parameters, its LightGBM version and the rows, and no sibling
    package at another commit than this environment's
    (:func:`~protea.core.code_revision.dependency_conflicts`). Every fold must have one
    outer model, trained on every other fold; every model must be over the export's
    columns and categorical columns, of the objective, at the grid point and rounds the
    record chose; each outer fold's training rows and the full model's must be the fitting
    rows the folds give, every row inside the folds must hold a score and every other none,
    and the stored scores of every outer fold's first rows must be what its model gives
    them again.
    """
    wrong = _record_held(record, rows, export)
    if wrong:
        raise FilesRefused(f"the fit is not this export's by this revision: its {wrong} differ")
    if not _folds_held(fitted.nested):
        raise FilesRefused(
            "the fit's outer folds are not its fold count's, each trained on every other fold"
        )
    models = _models_held(fitted, rows)
    if models:
        raise FilesRefused(f"the fit's models are not the ones its record names: {models}")
    _rows_held(fitted, rows)
    read, worst = _reproduced(fitted, rows)
    if worst > REPRODUCED_TOLERANCE:
        raise FilesRefused(
            "the fit's out-of-fold scores are not its models' on the export's rows "
            f"(the largest gap is {worst:.3g} over {read} rows)"
        )
    return {"reproduced_rows": read, "largest_gap": worst}


__all__ = [
    "FITTED_RECORD",
    "KEY_COLUMNS",
    "MANIFEST",
    "REPRODUCED_ROWS",
    "REPRODUCED_TOLERANCE",
    "TREES_READ",
    "FilesRefused",
    "export_paths",
    "held_to_the_export",
    "read_export_manifest",
    "read_fitted",
    "search_document",
    "sha256_of",
    "tree_rows",
    "write_fitted",
]
