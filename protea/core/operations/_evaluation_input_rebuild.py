"""Rebuild an evaluation's inputs through the writers that staged them.

A result written since 2026-11-30 does not store its prediction file, and a copy
of an input that an earlier result stored is deleted once it is proved
rebuildable (``scripts/delete_rebuildable_evaluation_inputs.py``). Either way the
file is had again by running the writer that staged it on what it was staged
from:

* a truth file: :func:`~protea.core.operations._evaluate_prediction_set_artifacts.write_gt` over
  its bucket of the window's truth, the parquet read through
  :func:`~protea.core.evaluation.read_groundtruth`, the door that checks it
  against the sha256 the window recorded;
* the terms of interest: the window's rule over its ontologies
  (:func:`~protea.core.operations._evaluate_prediction_set_setup.window_terms_of_interest`),
  written by :func:`~protea.core.operations._evaluate_prediction_set_data_helpers.write_terms_of_interest`;
* the prediction file: the set's stored scores of the window's targets
  (:func:`~protea.core.operations._method_score_predictions.write_method_predictions`),
  read as the result read them
  (:func:`~protea.core.operations._evaluate_prediction_set_scale.read_prediction_file`).

What is rebuilt is compared with the sha256 the result recorded and refused when it
differs (:class:`~._evaluation_inputs.RebuiltFileDiffers`). A difference means the
rows changed after the run, or an older writer staged the file, and either way the
bytes are not the ones the result's figures were computed from.

WHAT A REBUILD HOLDS IN MEMORY, because the readers are the API and a script, not an
evaluation worker. Rendering a prediction file whole, as the evaluation does, peaks
near 0.6 GB for 72 MB of text and near 2 GB for 305 MB (measured on 2026-11-30 with
synthetic rows; the development store's prediction files were 23 MB at the median,
73 MB at the 90th percentile and 305 MB at the largest), and reading the largest
window's truth whole, near 1.2 GB. So the truth is read one bucket at a time (the
targets of a prediction file are the proteins of three buckets), and the prediction
file is rendered :data:`TARGETS_PER_BLOCK` targets at a time, in sorted order. The
writer orders its rows by protein first, so the blocks concatenate to the file it
writes whole, and the sha256 check would refuse them if they did not. A raw reading
leaves the file as written; a percentile reading re-reads the whole file, as the
evaluation does.
"""

from __future__ import annotations

import io
import shutil
from collections import defaultdict
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core._artifact_identity import ArtifactMismatch, fetch_verified_to_file, sha256_of_file
from protea.core.evaluation import pivot_snapshot_id_of, read_groundtruth
from protea.core.operations._evaluate_prediction_set_artifacts import (
    WritePredictionsContext,
    write_gt,
)
from protea.core.operations._evaluate_prediction_set_data_helpers import write_terms_of_interest
from protea.core.operations._evaluate_prediction_set_scale import read_prediction_file
from protea.core.operations._evaluate_prediction_set_setup import window_terms_of_interest
from protea.core.operations._evaluation_inputs import (
    PREDICTION_FILE,
    REBUILDABLE_FILES,
    TERMS_OF_INTEREST_FILE,
    TRUTH_FILE_BUCKETS,
    EvaluationFileUnavailable,
    RebuiltFileDiffers,
    RecordedFile,
)
from protea.core.operations._method_score_predictions import write_method_predictions
from protea.core.scoring import MethodScoreMissing
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.storage import ArtifactStore

#: What :func:`materialise_recorded_file` returns for a file it rebuilt.
REBUILT = "rebuilt"

#: How many targets' stored scores a rebuilt prediction file is rendered for at a time.
TARGETS_PER_BLOCK = 1_000

#: The buckets of a window's truth whose proteins are its targets: the three scored
#: categories, as the evaluation takes them (``set(nk) | set(lk) | set(pk)``).
TARGET_BUCKETS: tuple[str, ...] = ("nk", "lk", "pk")

#: Reads a window's truth parquet, checked: :func:`read_window_truth`, or a caller's
#: cache of it.
WindowTruthReader = Callable[[Session, EvaluationSet], bytes]

#: How a run read its scores when neither its result nor its job says: ADR-D55's
#: default, and what every run read before the reading was recorded.
_DEFAULT_READING = ("raw", 0.01)


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


def read_window_truth(session: Session, window: EvaluationSet) -> bytes:
    """A window's truth parquet, through the door that checks it against its sha256."""
    if not window.groundtruth_uri:
        raise EvaluationFileUnavailable(
            f"window {window.id} has no persisted truth (groundtruth_uri), so nothing "
            "staged from it can be rebuilt"
        )
    return read_groundtruth(session, window).blob


def _truth_rows(blob: bytes, columns: list[str], buckets: Iterable[str]) -> pa.Table:
    """The rows of ``buckets`` in a truth parquet, with ``columns``, the others never parsed.

    The long layout of :func:`protea.core.evaluation.serialize_evaluation_data_to_parquet`:
    one row per (protein, term, bucket).
    """
    table = pq.read_table(io.BytesIO(blob), columns=[*columns, "bucket"])
    wanted = pa.array(sorted(buckets), type=pa.string())
    return table.filter(pc.is_in(table["bucket"].cast(pa.string()), value_set=wanted))


def truth_bucket(blob: bytes, bucket: str) -> dict[str, set[str]]:
    """One bucket of a truth parquet as :class:`~protea.core.evaluation.EvaluationData` holds it."""
    rows = _truth_rows(blob, ["protein_accession", "go_id"], (bucket,))
    found: dict[str, set[str]] = defaultdict(set)
    for protein, go_id in zip(
        rows["protein_accession"].to_pylist(), rows["go_id"].to_pylist(), strict=True
    ):
        found[str(protein)].add(str(go_id))
    return dict(found)


def truth_targets(blob: bytes) -> list[str]:
    """The window's targets, the proteins of :data:`TARGET_BUCKETS`, in sorted order."""
    rows = _truth_rows(blob, ["protein_accession"], TARGET_BUCKETS)
    return sorted({str(p) for p in pc.unique(rows["protein_accession"]).to_pylist()})


class RebuildSources:
    """What one result's inputs are rebuilt from, each read once and only when needed."""

    def __init__(
        self,
        session: Session,
        result: EvaluationResult,
        window_truth: WindowTruthReader = read_window_truth,
    ) -> None:
        self.session = session
        self.result = result
        self._window_truth = window_truth
        self._truth: bytes | None = None

    def label(self, relpath: str) -> str:
        return f"{relpath} of evaluation result {self.result.id}"

    def window(self) -> EvaluationSet:
        found = self.session.get(EvaluationSet, self.result.evaluation_set_id)
        if found is None:
            raise EvaluationFileUnavailable(
                f"evaluation result {self.result.id} names window "
                f"{self.result.evaluation_set_id}, which is gone, so its inputs cannot be rebuilt"
            )
        return found

    def truth(self) -> bytes:
        """The window's truth parquet, read once, checked against its sha256."""
        if self._truth is None:
            window = self.window()
            try:
                self._truth = self._window_truth(self.session, window)
            except Exception as exc:
                raise EvaluationFileUnavailable(
                    f"the truth of window {window.id} could not be read, so the inputs of "
                    f"evaluation result {self.result.id} cannot be rebuilt from it: {exc}"
                ) from exc
        return self._truth

    def reading(self) -> tuple[str, float]:
        """How the result read its scores: as it recorded, else as its job asked, else raw."""
        recorded = (self.result.results or {}).get("reading") or {}
        asked: dict[str, Any] = {}
        if not recorded and self.result.job_id is not None:
            job = self.session.get(Job, self.result.job_id)
            asked = (job.payload or {}) if job is not None else {}
        reading = recorded.get("score_reading") or asked.get("score_reading") or _DEFAULT_READING[0]
        th_step = recorded.get("th_step") or asked.get("th_step") or _DEFAULT_READING[1]
        return str(reading), float(th_step)

    def write(self, relpath: str, dest: Path) -> None:
        """Write ``relpath`` at ``dest`` through the writer that staged it."""
        dest.parent.mkdir(parents=True, exist_ok=True)
        if relpath in TRUTH_FILE_BUCKETS:
            write_gt(truth_bucket(self.truth(), TRUTH_FILE_BUCKETS[relpath]), str(dest))
        elif relpath == TERMS_OF_INTEREST_FILE:
            self._write_terms_of_interest(dest)
        elif relpath == PREDICTION_FILE:
            self._write_predictions(dest)
        else:
            raise EvaluationFileUnavailable(
                f"{self.label(relpath)} is not a file the evaluator stages, so it has no "
                "writer to be rebuilt by"
            )

    def _write_terms_of_interest(self, dest: Path) -> None:
        window = self.window()
        try:
            pivot = pivot_snapshot_id_of(self.session, window)
            _rule, terms = window_terms_of_interest(self.session, window, pivot)
        except ValueError as exc:
            raise EvaluationFileUnavailable(
                f"the terms of interest of window {window.id} cannot be rebuilt: {exc}"
            ) from exc
        write_terms_of_interest(str(dest), terms, emit=_quiet)

    def _write_predictions(self, dest: Path) -> None:
        """The set's stored scores of the window's targets, block by block, then read."""
        targets = truth_targets(self.truth())
        block = dest.with_name(f"{dest.name}.block")
        try:
            with dest.open("wb") as out:
                for start in range(0, len(targets), TARGETS_PER_BLOCK):
                    part = set(targets[start : start + TARGETS_PER_BLOCK])
                    context = WritePredictionsContext(
                        pred_set_id=self.result.prediction_set_id,
                        delta_proteins=part,
                        path=str(block),
                    )
                    write_method_predictions(self.session, context)
                    with block.open("rb") as written:
                        shutil.copyfileobj(written, out)
            reading, th_step = self.reading()
            if reading != _DEFAULT_READING[0]:
                read_prediction_file(str(dest), reading, th_step)
        except (MethodScoreMissing, ValueError) as exc:
            raise EvaluationFileUnavailable(
                f"{self.label(PREDICTION_FILE)} cannot be rebuilt: {exc}"
            ) from exc
        finally:
            block.unlink(missing_ok=True)


def stored_key_of(store: ArtifactStore, recorded: RecordedFile) -> str | None:
    """The first key that holds the file's bytes, or None when the store holds none."""
    return next((key for key in recorded.stored_keys if store.exists(key)), None)


def rebuild_recorded_file(recorded: RecordedFile, dest: Path, sources: RebuildSources) -> None:
    """Rebuild one recorded file at ``dest``, refused unless it has the recorded sha256."""
    label = sources.label(recorded.relpath)
    if recorded.relpath not in REBUILDABLE_FILES:
        raise EvaluationFileUnavailable(
            f"{label} is not in the store, and it is not an input the evaluator can "
            "rebuild: only the run that wrote it could produce it again"
        )
    if recorded.sha256 is None:
        raise EvaluationFileUnavailable(
            f"{label} is not in the store, and the result recorded no sha256 for it, so a "
            "rebuilt copy could not be checked against the file the run read"
        )
    sources.write(recorded.relpath, dest)
    got = sha256_of_file(dest)
    if got != recorded.sha256:
        dest.unlink(missing_ok=True)
        raise RebuiltFileDiffers(
            f"{label} was rebuilt through the writer that staged it and hashes to {got}, "
            f"and the result recorded {recorded.sha256}. The rows it was rebuilt from "
            "changed after the run, or an older writer staged it; either way these are not "
            "the bytes the result's figures were computed from, so they are not served."
        )


def _copy_stored(store: ArtifactStore, key: str, dest: Path) -> None:
    with dest.open("wb") as handle:
        for chunk in store.iter_chunks(key):
            handle.write(chunk)


def materialise_recorded_file(
    store: ArtifactStore, recorded: RecordedFile, dest: Path, sources: RebuildSources
) -> str:
    """Put one recorded file's bytes at ``dest``: the key it was read from, or :data:`REBUILT`.

    A stored file is checked against its recorded sha256 on the way. One that a
    result older than the digests recorded is copied as stored, as it always was,
    since there is nothing to check it against.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    key = stored_key_of(store, recorded)
    if key is None:
        rebuild_recorded_file(recorded, dest, sources)
        return REBUILT
    if recorded.sha256 is None:
        _copy_stored(store, key, dest)
        return key
    try:
        fetch_verified_to_file(store, key, recorded.sha256, dest, sources.label(recorded.relpath))
    except ArtifactMismatch as exc:
        raise EvaluationFileUnavailable(str(exc)) from exc
    return key


__all__ = [
    "REBUILT",
    "TARGETS_PER_BLOCK",
    "TARGET_BUCKETS",
    "RebuildSources",
    "WindowTruthReader",
    "materialise_recorded_file",
    "read_window_truth",
    "rebuild_recorded_file",
    "stored_key_of",
    "truth_bucket",
    "truth_targets",
]
