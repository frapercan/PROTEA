"""Rebuild an evaluation's inputs through the writers that staged them.

A result written since 2026-11-30 does not store its prediction file, and a copy
of an input that an earlier result stored is deleted once it is proved
rebuildable (``scripts/delete_rebuildable_evaluation_inputs.py``). Either way the
file is had again by running the writer that staged it on what it was staged
from:

* a truth file: :func:`~protea.core.operations._run_cafa_artifacts.write_gt` over
  its bucket of the window's truth, read through
  :func:`~protea.core.evaluation.load_evaluation_data_for_set`, which checks the
  parquet against the sha256 the window recorded;
* the terms of interest: the window's rule over its ontologies
  (:func:`~protea.core.operations._run_cafa_setup.window_terms_of_interest`),
  written by :func:`~protea.core.operations._run_cafa_data_helpers.write_terms_of_interest`;
* the prediction file: the set's stored scores of the window's targets
  (:func:`~protea.core.operations._method_score_predictions.write_method_predictions`),
  read as the result read them
  (:func:`~protea.core.operations._run_cafa_scale.read_prediction_file`).

What is rebuilt is compared with the sha256 the result recorded and refused when it
differs (:class:`~._evaluation_inputs.RebuiltFileDiffers`). A difference means the
rows changed after the run, or an older writer staged the file, and either way the
bytes are not the ones the result's figures were computed from.

THE MEMORY OF A REBUILD IS THE STAGING'S. The writers are the evaluation's own and
they hold what the evaluation holds: the window's truth as sets, and the prediction
file rendered whole. On the development store on 2026-11-30 the prediction files
were 23 MB at the median, 73 MB at the 90th percentile and 305 MB at the largest.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from sqlalchemy.orm import Session

from protea.core._artifact_identity import ArtifactMismatch, fetch_verified_to_file, sha256_of_file
from protea.core.evaluation import (
    EvaluationData,
    load_evaluation_data_for_set,
    pivot_snapshot_id_of,
)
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
from protea.core.operations._run_cafa_artifacts import WritePredictionsContext, write_gt
from protea.core.operations._run_cafa_data_helpers import write_terms_of_interest
from protea.core.operations._run_cafa_scale import read_prediction_file
from protea.core.operations._run_cafa_setup import window_terms_of_interest
from protea.core.scoring import MethodScoreMissing
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.storage import ArtifactStore

#: What :func:`materialise_recorded_file` returns for a file it rebuilt.
REBUILT = "rebuilt"

#: Reads a window's truth and pivot: :func:`load_evaluation_data_for_set`, or a
#: caller's cache of it.
WindowTruthReader = Callable[[Session, EvaluationSet], tuple[EvaluationData, uuid.UUID]]

#: How a run read its scores when neither its result nor its job says: ADR-D55's
#: default, and what every run read before the reading was recorded.
_DEFAULT_READING = ("raw", 0.01)


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


class RebuildSources:
    """What one result's inputs are rebuilt from, each read once and only when needed."""

    def __init__(
        self,
        session: Session,
        result: EvaluationResult,
        window_truth: WindowTruthReader = load_evaluation_data_for_set,
    ) -> None:
        self.session = session
        self.result = result
        self._window_truth = window_truth
        self._truth: tuple[EvaluationData, uuid.UUID] | None = None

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

    def truth(self) -> EvaluationData:
        """The window's truth, read once, through the door that checks its sha256."""
        if self._truth is None:
            window = self.window()
            try:
                self._truth = self._window_truth(self.session, window)
            except Exception as exc:
                raise EvaluationFileUnavailable(
                    f"the truth of window {window.id} could not be read, so the inputs of "
                    f"evaluation result {self.result.id} cannot be rebuilt from it: {exc}"
                ) from exc
        return self._truth[0]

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
            write_gt(getattr(self.truth(), TRUTH_FILE_BUCKETS[relpath]), str(dest))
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
        truth = self.truth()
        targets = set(truth.nk) | set(truth.lk) | set(truth.pk)
        context = WritePredictionsContext(
            pred_set_id=self.result.prediction_set_id, delta_proteins=targets, path=str(dest)
        )
        try:
            write_method_predictions(self.session, context)
        except MethodScoreMissing as exc:
            raise EvaluationFileUnavailable(
                f"{self.label(PREDICTION_FILE)} cannot be rebuilt: {exc}"
            ) from exc
        reading, th_step = self.reading()
        read_prediction_file(str(dest), reading, th_step)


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
    "RebuildSources",
    "WindowTruthReader",
    "materialise_recorded_file",
    "rebuild_recorded_file",
    "stored_key_of",
]
