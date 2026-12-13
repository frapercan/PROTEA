"""A calibration fit made by a cluster stage, as files: written with its record last, read back.

The stage (:mod:`~protea.core.calibration_files.stage`) fits an export
(:mod:`~protea.core.calibration_files.inputs`) with the platform's own cores and writes, under
its folder:

- a copy of the export's manifest (``fit-inputs.json``);
- for a regime calibration, per source ``sources/<n>/fit.json`` (the full model's maps, the
  fit's record, each outer fold's maps and, per window, how many rows the source's own map
  scored) and ``sources/<n>/out-of-fold.npy`` (every row's out-of-fold calibrated score, in
  the export's order);
- for a calibrated maximum, ``fit.json`` (the fit's records and each outer fold's
  combination) and ``out-of-fold.npy``;
- for a stratum mixture, ``fit.json`` (the fit's record, the table and its sha256, the outer
  folds), ``fold-models.npy`` (each outer fold's weights, a row per node) and
  ``out-of-fold.npy``;
- :data:`RECORD`, last: the export read (its manifest's sha256, kind, payload digest, windows,
  fold assignment and options), every file's sha256 and bytes, and the revision, the code
  the stage ran (``code_closure``, :func:`~protea.core.fit_files.code_closure`), the
  environment (the host, its processor and C library, Python, numpy and its BLAS build,
  scipy and pyarrow, and the variables that pin the numeric kernels) and the seconds of the
  run.

:func:`read_fit` reads such a folder back, refused unless the record hashes to the sha256 it
is given and every file to what the record names; :func:`held_to_the_export` refuses it
unless it is the fit of the export the platform would write now, by the platform's numpy and
scipy, and :func:`code_held` unless every ``protea/`` file the stage loaded is the file the
platform's checkout holds; :func:`regime_held`, :func:`combination_held` and
:func:`mixture_held` refuse a fit whose models did not train on the rows the folds give, or
whose stored out-of-fold scores are not what its models give a sample of every outer fold's
rows of every window (:mod:`~protea.core.calibration_files.served` holds the model a fit
serves to its rows).

Pure, so the cluster writes with the file the platform reads with.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq

from protea.core.calibration.maximum import (
    Combination,
    CombinationRows,
    combination_records,
    fit_out_of_fold,
    subset_rows,
)
from protea.core.calibration.regime import SourceFrame, StrataMaps, fit_source
from protea.core.calibration_files.inputs import (
    CALIBRATED_MAXIMUM,
    MANIFEST,
    REGIME_CALIBRATION,
    STRATUM_MIXTURE,
    maximum_inputs,
    mixture_inputs,
    regime_frame,
)
from protea.core.fit_files import (
    CODE_ROOT,
    FilesRefused,
    code_differs,
    code_sha256,
    plain,
    read_named,
    verified_paths,
)
from protea.core.stratum_mixture.fit import MixtureInputs, fit_mixture, mix
from protea.core.stratum_mixture.table import MixtureTable, StratumTree

#: A fit's record, written last.
RECORD = "calibration-fit.json"
#: A fit's results beside its out-of-fold scores.
FIT = "fit.json"
OUT_OF_FOLD = "out-of-fold.npy"
FOLD_MODELS = "fold-models.npy"
#: The rows of each outer fold, its first in the export's order, whose stored out-of-fold
#: score the platform computes again from the fold's model before it reads a fit.
REPRODUCED_ROWS = 512
#: How far a reproduced score may stray from the stored one: the same model applied by the
#: same numpy, so only a mathematical function's last bit may differ between two machines.
REPRODUCED_TOLERANCE = 1e-9
#: The packages a fit read back shares with the platform: the ones that compute its numbers.
NUMERIC_PACKAGES: tuple[str, ...] = ("numpy", "scipy")
#: The variables a stage's job sets so its node runs the numeric kernels the platform's does.
KERNEL_VARIABLES: tuple[str, ...] = (
    "OPENBLAS_CORETYPE",
    "OPENBLAS_NUM_THREADS",
    "NPY_DISABLE_CPU_FEATURES",
)


def source_folder(index: int) -> str:
    """Where a regime calibration's ``index``-th source is written in a fit's folder."""
    return f"sources/{index}"


def _save(path: Path, array: np.ndarray) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    np.save(path, np.asarray(array), allow_pickle=False)


def _write_json(path: Path, document: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, sort_keys=True) + "\n", encoding="utf-8")


# ------------------------------------------------------------------ the stage's fits


def fit_regime_source(
    frame: SourceFrame, unit: Mapping[str, Any], options: Mapping[str, Any], folder: Path
) -> list[str]:
    """One source fitted as the platform fits it, its results written to ``folder``.

    Each window's rows (the spans the manifest names) are scored out of fold as the
    platform scores them, one window at a time.
    """
    fitted = fit_source(
        frame,
        int(options["count"]),
        keep_raw_order_within_blocks=bool(options["keep_raw_order_within_blocks"]),
    )
    values = np.empty(frame.key_index.shape[0], dtype=np.float64)
    mapped = []
    for span in unit["windows"]:
        start, stop = int(span["start"]), int(span["stop"])
        values[start:stop], taken = fitted.scores_of(start, stop)
        mapped.append({"window": span["window"], "start": start, "stop": stop, "rows": taken})
    _save(folder / OUT_OF_FOLD, values)
    _write_json(
        folder / FIT,
        {
            "maps": fitted.full.document(),
            "record": fitted.record,
            "fold_models": [
                {"fold": fit.fold, "maps": fit.model.document()} for fit in fitted.nested.fold_fits
            ],
            "source_map_rows": mapped,
        },
    )
    return [OUT_OF_FOLD, FIT]


def fit_combination(
    rows: CombinationRows,
    target: tuple[np.ndarray, np.ndarray, np.ndarray],
    options: Mapping[str, Any],
    folder: Path,
) -> list[str]:
    """The rule fitted out of fold as the platform fits it, its results written to ``folder``."""
    fitted = fit_out_of_fold(
        str(options["rule"]),
        rows,
        target,
        dict(options["labels_by_kind"]),
        int(options["count"]),
    )
    record = combination_records(fitted, rows, target[2])
    _save(folder / OUT_OF_FOLD, fitted.out_of_fold)
    _write_json(
        folder / FIT,
        {
            "record": record,
            "fold_models": [
                {"fold": fit.fold, "combination": fit.model.document()}
                for fit in fitted.nested.fold_fits
            ],
        },
    )
    return [OUT_OF_FOLD, FIT]


def fit_stratum_mixture(
    inputs: MixtureInputs, options: Mapping[str, Any], folder: Path
) -> list[str]:
    """The mixture fitted as the platform fits it, its results written to ``folder``."""
    fitted = fit_mixture(inputs, count=int(options["count"]), weighting=str(options["weighting"]))
    scores = fitted.out_of_fold(inputs.path_of_row, inputs.folds, inputs.probabilities)
    table = fitted.table()
    _save(folder / OUT_OF_FOLD, scores)
    _save(folder / FOLD_MODELS, np.stack([choice.model for choice in fitted.folds]))
    _write_json(
        folder / FIT,
        {
            "record": fitted.record(),
            "table": table.document(),
            "table_sha256": table.sha256,
            "folds": [choice.fold for choice in fitted.folds],
        },
    )
    return [OUT_OF_FOLD, FOLD_MODELS, FIT]


def fit_export(
    manifest: Mapping[str, Any],
    paths: Sequence[Path],
    out: Path,
    progress: Callable[[str], None] = print,
) -> list[str]:
    """The export fitted by its kind's core, its results written under ``out``; the files
    written, relative to ``out``."""
    kind, options = manifest["kind"], manifest["options"]
    units = list(manifest["units"])
    if kind == REGIME_CALIBRATION:
        written: list[str] = []
        for index, (unit, path) in enumerate(zip(units, paths, strict=True)):
            frame = regime_frame(pq.read_table(path), str(unit["label"]), unit["keys"])
            if frame.key_index.shape[0] != int(unit["rows"]):
                raise FilesRefused(f"{path.name} holds {frame.key_index.shape[0]} rows")
            folder = source_folder(index)
            written += [
                f"{folder}/{name}" for name in fit_regime_source(frame, unit, options, out / folder)
            ]
            progress(f"source {unit['label']}: {int(unit['rows']):,} rows fitted")
            del frame
        return written
    sizes = [int(unit["rows"]) for unit in units]
    if kind == CALIBRATED_MAXIMUM:
        rows, target = maximum_inputs(paths, sizes, options["labels"], bool(options["features"]))
        progress(f"{sum(sizes):,} rows of {len(units)} window(s) read")
        return fit_combination(rows, target, options, out)
    if kind == STRATUM_MIXTURE:
        inputs = mixture_inputs(paths, sizes, options["members"], manifest["paths"])
        progress(f"{sum(sizes):,} rows of {len(units)} window(s) read")
        return fit_stratum_mixture(inputs, options, out)
    raise FilesRefused(f"no fit of kind {kind!r}")


# ------------------------------------------------------------------ a fit, read back


@dataclass(frozen=True)
class ClusterFit:
    """A stage's fit folder, read as its record names it, and the export's manifest it read."""

    folder: Path
    record: dict[str, Any]
    manifest: dict[str, Any]

    def document(self, name: str) -> dict[str, Any]:
        """A JSON file the record names."""
        return dict(json.loads((self.folder / name).read_text(encoding="utf-8")))

    def array(self, name: str) -> np.ndarray:
        """An array file the record names, mapped from disk, not read whole."""
        return np.load(self.folder / name, mmap_mode="r", allow_pickle=False)

    def run(self) -> dict[str, Any]:
        """What a document records of the run: its revision, the sha256 of the code it ran,
        its environment and seconds."""
        found = {key: self.record[key] for key in ("revision", "environment", "seconds")}
        return {**found, "code_closure_sha256": self.record["code_closure"]["sha256"]}


def read_fit(folder: Path, record_sha256: str) -> ClusterFit:
    """The fit a folder holds and the manifest of the export it read.

    Refused unless the record hashes to ``record_sha256`` and is complete, every file it
    names hashes to what it records, and the copy of the export's manifest hashes to the
    sha256 the record names; a record that lacks a key is refused, not raised.
    """
    record = read_named(folder / RECORD, record_sha256, "the fit's record")
    try:
        verified_paths(folder, record["files"])
        if MANIFEST not in record["files"]:
            raise FilesRefused(f"the fit in {folder} holds no copy of its export's manifest")
        manifest = read_named(
            folder / MANIFEST, str(record["export"]["manifest_sha256"]), "the export's manifest"
        )
        for key in ("revision", "environment", "seconds"):
            record[key]  # noqa: B018 - a record that lacks one is not a fit's
        record["code_closure"]["sha256"]  # noqa: B018 - nor one that names no code
    except FilesRefused:
        raise
    except (KeyError, TypeError, ValueError) as error:
        raise FilesRefused(f"the folder {folder} does not read as a fit's: {error!r}") from error
    return ClusterFit(folder, record, manifest)


def held_to_the_export(
    fit: ClusterFit, expected: Mapping[str, Any], platform: Mapping[str, str]
) -> None:
    """Refuse a fit that is not of the export the platform would write now, by its numerics.

    ``expected`` is what the platform computes from the payload and the store now: the
    kind, the payload's digest, the windows, the fold assignment and the options, each
    compared with the manifest the fit read; ``platform`` names its numpy and scipy, which
    the fit's record must name too.
    """
    differs = [
        key for key in sorted(expected) if plain(fit.manifest.get(key)) != plain(expected[key])
    ]
    if fit.record["export"].get("kind") != fit.manifest.get("kind"):
        differs.append("kind")
    environment = fit.record.get("environment") or {}
    for package in NUMERIC_PACKAGES:
        if environment.get(package) != platform.get(package):
            differs.append(
                f"{package} {environment.get(package)} (the platform runs {platform.get(package)})"
            )
    if differs:
        raise FilesRefused(
            f"the fit in {fit.folder} is not this export's by this platform: it differs in "
            + ", ".join(differs)
        )


def code_held(fit: ClusterFit, root: Path = CODE_ROOT) -> None:
    """Refuse a fit whose stage ran other code than the platform's checkout at ``root``.

    The record names every ``protea/`` file the stage loaded, with its sha256, and one sha256
    over them (``code_closure``); the read hashes the same files in the checkout, so a file
    changed since the run (``calibration/merging.py`` edited after the stage ran, say) refuses
    the fit, and is named.
    """
    closure = fit.record["code_closure"]
    files = closure.get("files") if isinstance(closure, Mapping) else None
    if not isinstance(files, Mapping) or not files or code_sha256(files) != closure["sha256"]:
        raise FilesRefused(
            f"the fit in {fit.folder} names no code closure that hashes as the files it lists"
        )
    differs = code_differs(files, root)
    if differs:
        raise FilesRefused(
            f"the fit in {fit.folder} was made by other code than the platform's checkout "
            f"(code closure {str(closure['sha256'])[:12]}): {', '.join(differs)} "
            f"{'differs' if len(differs) == 1 else 'differ'} from the stage's"
        )


def _sample(folds: np.ndarray, fold: int, taken: dict[int, int] | None = None) -> np.ndarray:
    """The first rows of ``fold`` among ``folds``, :data:`REPRODUCED_ROWS` of a window's in
    all: ``taken`` counts, by fold, those its earlier batches gave, and is counted on."""
    before = 0 if taken is None else taken.get(fold, 0)
    mine = np.flatnonzero(np.asarray(folds) == fold)[: max(REPRODUCED_ROWS - before, 0)]
    if taken is not None:
        taken[fold] = before + int(mine.size)
    return mine


def _reproduced(stored: np.ndarray, found: np.ndarray, what: str) -> float:
    """The largest gap between stored and recomputed scores, refused past the tolerance."""
    if stored.shape != found.shape:
        raise FilesRefused(f"{what}: {found.shape[0]} scores reproduced for {stored.shape[0]}")
    if stored.size == 0:
        return 0.0
    gap = float(np.max(np.abs(np.asarray(stored, dtype=np.float64) - found)))
    if not gap <= REPRODUCED_TOLERANCE:
        raise FilesRefused(
            f"{what}: its stored out-of-fold scores are not its models' (a gap of {gap:.3g})"
        )
    return gap


def _training_rows_held(entries: Sequence[Mapping[str, Any]], counts: Mapping[int, int]) -> None:
    for entry in entries:
        fold = int(entry["fold"])
        if int(entry["training_rows"]) != counts[fold]:
            raise FilesRefused(
                f"the model of fold {fold} trained on {entry['training_rows']} rows, and the "
                f"folds give {counts[fold]}: it trained on other rows"
            )


def rows_of_other_folds(held: np.ndarray) -> dict[int, int]:
    """Per outer fold, the fitting rows of every other fold (what its model trains on), from
    each fold's fitting rows (``held``), which may be counted a window at a time."""
    total = int(np.sum(held))
    return {fold: total - int(held[fold]) for fold in range(len(held))}


def training_rows(folds: np.ndarray, fitting: np.ndarray, count: int) -> dict[int, int]:
    """Per outer fold, the fitting rows of every other fold: what its model trains on."""
    held = np.bincount(
        np.asarray(folds, dtype=np.int64)[np.asarray(fitting, bool)], minlength=count
    )
    return rows_of_other_folds(held[:count])


# ------------------------------------------------------------------ a regime calibration


@dataclass(frozen=True)
class _Stored:
    """A model as the fit's document holds it, read through ``document()`` as a model is."""

    body: dict[str, Any]

    def document(self) -> dict[str, Any]:
        return self.body


@dataclass(frozen=True)
class RegimeSourceFit:
    """A source's fit read back, as ``fit_regime_calibration`` reads a fit made on the platform:
    its full model's document, its record and each window's out-of-fold scores."""

    full: _Stored
    record: dict[str, Any]
    out_of_fold: np.ndarray
    source_map_rows: dict[tuple[int, int], int]
    fold_models: dict[int, dict[str, Any]]

    def scores_of(self, start: int, stop: int) -> tuple[np.ndarray, int]:
        """The out-of-fold calibrated scores of rows ``[start, stop)`` (a window's), and how
        many of them the source's map scored."""
        return np.array(self.out_of_fold[start:stop], dtype=np.float64), self.source_map_rows[
            (start, stop)
        ]


def regime_source_fit(fit: ClusterFit, index: int) -> RegimeSourceFit:
    """The ``index``-th source of a regime calibration read back."""
    folder = source_folder(index)
    try:
        body = fit.document(f"{folder}/{FIT}")
        return RegimeSourceFit(
            full=_Stored(dict(body["maps"])),
            record=dict(body["record"]),
            out_of_fold=fit.array(f"{folder}/{OUT_OF_FOLD}"),
            source_map_rows={
                (int(span["start"]), int(span["stop"])): int(span["rows"])
                for span in body["source_map_rows"]
            },
            fold_models={int(entry["fold"]): entry["maps"] for entry in body["fold_models"]},
        )
    except (KeyError, TypeError, ValueError, OSError) as error:
        raise FilesRefused(
            f"source {index} of the fit in {fit.folder} does not read as a fit's: {error!r}"
        ) from error


def regime_held(
    source: RegimeSourceFit,
    frame: SourceFrame,
    count: int,
    spans: Sequence[tuple[int, int]],
) -> dict[str, Any]:
    """Refuse a source's fit unless it scored every row of the frame, its models trained on
    the frame's rows as the folds give them and they give the stored scores of the first rows
    of every outer fold in each window; what was checked.

    ``frame`` is the source's frame as the platform reads it now, before its fit's labels and
    fitting flags are released, and ``spans`` each window's rows in it, ``[start, stop)``.
    """
    rows = int(frame.key_index.shape[0])
    if source.out_of_fold.shape != (rows,):
        raise FilesRefused(
            f"the fit stored {source.out_of_fold.shape[0]} out-of-fold scores for a frame of "
            f"{rows} rows: it scored other rows"
        )
    if sorted(source.source_map_rows) != sorted((int(a), int(b)) for a, b in spans):
        raise FilesRefused(f"the fit scored windows {sorted(source.source_map_rows)}")
    nested = source.record["nested"]
    _training_rows_held(nested["outer_folds"], training_rows(frame.folds, frame.fitting, count))
    if int(nested["full"]["rows"]) != int(np.count_nonzero(frame.fitting)):
        raise FilesRefused(
            f"the full model trained on {nested['full']['rows']} rows, and the frame holds "
            f"{int(np.count_nonzero(frame.fitting))} fitting rows: it trained on other rows"
        )
    if sorted(source.fold_models) != list(range(count)):
        raise FilesRefused(f"the fit holds models of folds {sorted(source.fold_models)}")
    reproduced, gap = 0, 0.0
    models = {fold: StrataMaps.from_document(source.fold_models[fold]) for fold in range(count)}
    for start, stop in spans:
        for fold, model in models.items():
            mine = int(start) + _sample(frame.folds[int(start) : int(stop)], fold)
            found, _ = model.apply_keys(frame.keys, frame.key_index[mine], frame.scores[mine])
            what = f"fold {fold} on rows {start} to {stop}"
            gap = max(gap, _reproduced(source.out_of_fold[mine], found, what))
            reproduced += int(mine.size)
    return {"reproduced_rows": reproduced, "largest_gap": gap}


# ------------------------------------------------------------------ a calibrated maximum


@dataclass(frozen=True)
class CombinationFitRead:
    """A calibrated maximum's fit read back: its records, fold combinations and scores."""

    record: dict[str, Any]
    fold_models: dict[int, Combination]
    out_of_fold: np.ndarray


def combination_fit(fit: ClusterFit) -> CombinationFitRead:
    """A calibrated maximum's fit read back."""
    try:
        body = fit.document(FIT)
        return CombinationFitRead(
            record=dict(body["record"]),
            fold_models={
                int(entry["fold"]): Combination.from_document(entry["combination"])
                for entry in body["fold_models"]
            },
            out_of_fold=fit.array(OUT_OF_FOLD),
        )
    except (KeyError, TypeError, ValueError, OSError) as error:
        raise FilesRefused(
            f"the fit in {fit.folder} does not read as a fit's: {error!r}"
        ) from error


def combination_held(
    read: CombinationFitRead,
    rows: CombinationRows,
    folds: np.ndarray,
    start: int,
    taken: dict[int, int] | None = None,
) -> tuple[int, float]:
    """Refuse unless each fold's combination gives the stored scores of a window's first rows
    of that fold; the rows reproduced and the largest gap. ``start`` is the rows' first
    among every window's; rows that come in batches carry ``taken``, the window's rows of
    each fold reproduced by the batches before."""
    reproduced, gap = 0, 0.0
    for fold, model in sorted(read.fold_models.items()):
        mine = _sample(folds, fold, taken)
        found = model(subset_rows(rows, mine))
        stored = read.out_of_fold[start + mine]
        gap = max(gap, _reproduced(stored, found, f"fold {fold}"))
        reproduced += int(mine.size)
    return reproduced, gap


def combination_training_held(read: CombinationFitRead, counts: Mapping[int, int]) -> None:
    """Refuse unless each fold's combination trained on the fitting rows of every other fold."""
    if sorted(read.fold_models) != sorted(counts):
        raise FilesRefused(f"the fit holds combinations of folds {sorted(read.fold_models)}")
    _training_rows_held(read.record["outer_folds"], counts)


# ------------------------------------------------------------------ a stratum mixture


@dataclass(frozen=True)
class MixtureFitRead:
    """A stratum mixture's fit read back: its record, table, fold models and scores."""

    record: dict[str, Any]
    table: MixtureTable
    folds: list[int]
    fold_models: np.ndarray
    out_of_fold: np.ndarray


def mixture_fit(fit: ClusterFit) -> MixtureFitRead:
    """A stratum mixture's fit read back, its table refused unless it hashes as recorded."""
    try:
        body = fit.document(FIT)
        table = MixtureTable.from_document(body["table"])
        read = MixtureFitRead(
            record=dict(body["record"]),
            table=table,
            folds=[int(f) for f in body["folds"]],
            fold_models=np.asarray(fit.array(FOLD_MODELS), dtype=np.float64),
            out_of_fold=fit.array(OUT_OF_FOLD),
        )
    except (KeyError, TypeError, ValueError, OSError) as error:
        raise FilesRefused(
            f"the fit in {fit.folder} does not read as a fit's: {error!r}"
        ) from error
    if table.sha256 != body["table_sha256"]:
        raise FilesRefused(f"the table in {fit.folder} does not hash as its fit records")
    return read


@dataclass(frozen=True)
class MixtureSample:
    """A window's sampled rows: the first of each outer fold, as the platform reads them now.

    ``start`` is the window's first row among every window's, ``rows`` the sampled rows'
    indices in the window, with their folds, members' probabilities and leaf paths (indices
    into the export's paths).
    """

    start: int
    rows: np.ndarray
    folds: np.ndarray
    probabilities: np.ndarray
    path_of_row: np.ndarray


def mixture_sample(
    start: int,
    folds: np.ndarray,
    probabilities: np.ndarray,
    path_of_row: np.ndarray,
    count: int,
    taken: dict[int, int] | None = None,
) -> MixtureSample:
    """A window's first rows of every outer fold, for :func:`mixture_held`; rows that come in
    batches carry ``taken``, as :func:`combination_held` reads it."""
    rows = np.concatenate([_sample(folds, fold, taken) for fold in range(count)]).astype(np.int64)
    return MixtureSample(
        start, rows, np.asarray(folds)[rows], probabilities[rows], np.asarray(path_of_row)[rows]
    )


def mixture_held(
    read: MixtureFitRead,
    leaf_paths: Sequence[Sequence[str]],
    samples: Sequence[MixtureSample],
    fitting_rows: int,
) -> tuple[int, float]:
    """Refuse unless the table's root counts the windows' fitting rows and each fold's weights
    give the stored scores of the sampled rows; the rows reproduced and the largest gap."""
    if int(read.table.nodes[0].rows) != int(fitting_rows):
        raise FilesRefused(
            f"the table's root counts {read.table.nodes[0].rows} fitting rows, and the windows "
            f"hold {fitting_rows}: it was fitted on other rows"
        )
    tree = StratumTree.over(leaf_paths)
    leaf_of_path = tree.leaf_index(leaf_paths)
    reproduced, gap = 0, 0.0
    for sample in samples:
        leaves = tree.leaves[leaf_of_path[np.asarray(sample.path_of_row, dtype=np.int64)]]
        for position, fold in enumerate(read.folds):
            mine = np.flatnonzero(sample.folds == fold)
            found = mix(sample.probabilities[mine], read.fold_models[position][leaves[mine]])
            stored = read.out_of_fold[sample.start + sample.rows[mine]]
            gap = max(gap, _reproduced(stored, found, f"fold {fold}"))
            reproduced += int(mine.size)
    return reproduced, gap


__all__ = [
    "FIT",
    "FOLD_MODELS",
    "KERNEL_VARIABLES",
    "NUMERIC_PACKAGES",
    "OUT_OF_FOLD",
    "RECORD",
    "REPRODUCED_ROWS",
    "REPRODUCED_TOLERANCE",
    "ClusterFit",
    "CombinationFitRead",
    "MixtureFitRead",
    "MixtureSample",
    "RegimeSourceFit",
    "code_held",
    "combination_fit",
    "combination_held",
    "combination_training_held",
    "fit_combination",
    "fit_export",
    "fit_regime_source",
    "fit_stratum_mixture",
    "held_to_the_export",
    "mixture_fit",
    "mixture_held",
    "mixture_sample",
    "read_fit",
    "regime_held",
    "regime_source_fit",
    "rows_of_other_folds",
    "source_folder",
    "training_rows",
]
