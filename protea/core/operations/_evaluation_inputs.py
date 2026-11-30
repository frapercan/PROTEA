"""The inputs an evaluation reads: stored once by their content, or rebuilt on demand.

Until 2026-11-30 every result uploaded everything its run had staged under its own
prefix, ``eval_artifacts/<result>/``: beside the files only the run produces, the
window's truth of each category, two known-terms files, the window's terms of
interest and the prediction file. The truths, the known terms and the terms of
interest are the same bytes for every result on a window, and the prediction file
is the prediction set's stored scores as the run read them, so the store kept one
copy per result of data the platform already held. Measured on the development
store on 2026-11-30: 49.45 GB of the 51.07 GB under ``eval_artifacts/`` were those
copies, over 417 results on eight windows (``known_terms.tsv`` 21.69 GB, the
prediction files 16.34 GB, ``pk_known_terms.tsv`` 8.93 GB, the three truths
2.31 GB and the terms of interest 0.18 GB).

A result now keeps three kinds of file apart, and its record says which is which:

* what only the run produces (each category's curve, its best tables and its
  per-protein grid) under the result's own prefix, as before: ``keys`` and
  ``sha256`` in the record;
* the window's inputs (:data:`WINDOW_INPUT_FILES`) once per content, under
  :func:`shared_input_key`, written by the first result that staged those bytes
  and skipped by every later one: ``shared_inputs`` in the record, the path under
  the result to the shared key and the sha256;
* the prediction file (:data:`PREDICTION_FILE`), not stored at all: its bytes are
  the set's stored scores read as the result read them, so they are rebuilt from
  the set on demand: ``rebuilt_on_demand`` in the record, the path to the sha256.

``known_terms.tsv`` is no longer written. cafaeval reads PK's known terms from
``pk_known_terms.tsv``; the other file was staged and uploaded and read by nothing.
The window's known terms are still served by the window, from its truth
(``/annotations/evaluation-sets/{id}/known-terms.tsv``).

A file the store does not hold is rebuilt by the writer that staged it
(:mod:`._evaluation_input_rebuild`) and compared with the sha256 the result
recorded. A rebuilt file that differs is refused by name and never served: a
different file under the recorded name would describe a run that did not happen.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any, NamedTuple

from protea.core._artifact_identity import sha256_of_file
from protea.core.operations._evaluate_prediction_set_helpers import eval_artifact_key
from protea.infrastructure.storage import ArtifactStore

#: Where an input shared by every result that staged the same bytes is stored.
SHARED_INPUTS_PREFIX = "eval_inputs"

#: Each truth file the evaluator stages, by the bucket of the window's truth it
#: holds (:class:`protea.core.evaluation.EvaluationData`).
STAGED_TRUTH_FILES: dict[str, str] = {
    "nk": "gt_NK.tsv",
    "lk": "gt_LK.tsv",
    "pk": "gt_PK.tsv",
    "pk_known": "pk_known_terms.tsv",
}

#: The truth file the evaluator stopped staging on 2026-11-30, which the results
#: written before then recorded and which can still be rebuilt for them.
RETIRED_TRUTH_FILES: dict[str, str] = {"known": "known_terms.tsv"}

#: The window's terms of interest, as cafaeval's ``-toi`` reads them.
TERMS_OF_INTEREST_FILE = "terms_of_interest.txt"

#: The prediction file every setting reads: the set's stored scores, as read.
PREDICTION_FILE = "predictions/predictions.tsv"

#: The staged files that are the same bytes for every result on a window.
WINDOW_INPUT_FILES: frozenset[str] = frozenset(
    {*STAGED_TRUTH_FILES.values(), TERMS_OF_INTEREST_FILE}
)

#: The bucket of the window's truth each truth file a result may have recorded holds.
TRUTH_FILE_BUCKETS: dict[str, str] = {
    name: bucket for bucket, name in {**STAGED_TRUTH_FILES, **RETIRED_TRUTH_FILES}.items()
}

#: Every input a result may have recorded, and so every file the evaluator can
#: rebuild through the writer that staged it.
REBUILDABLE_FILES: frozenset[str] = frozenset(
    {*TRUTH_FILE_BUCKETS, TERMS_OF_INTEREST_FILE, PREDICTION_FILE}
)


class EvaluationFileUnavailable(RuntimeError):
    """A file a result recorded can be neither read from the store nor rebuilt as it was."""


class RebuiltFileDiffers(EvaluationFileUnavailable):
    """A file was rebuilt through its writer and the bytes differ from the recorded sha256."""


def shared_input_key(sha256: str) -> str:
    """The key of an input stored once for every result that staged these bytes."""
    return f"{SHARED_INPUTS_PREFIX}/{sha256}"


class StoredEvaluationFiles(NamedTuple):
    """What one run's staging tree became: three records, one per kind of file."""

    #: Key under the result's prefix to the sha256 of the file stored there.
    owned: dict[str, str]
    #: Path under the result to its shared key and sha256.
    shared_inputs: dict[str, dict[str, str]]
    #: Path under the result to the sha256 its rebuilt file must have.
    rebuilt_on_demand: dict[str, str]
    #: How many shared inputs this run wrote; the rest were in the store already.
    shared_inputs_written: int


def store_evaluation_files(
    store: ArtifactStore, result_id: uuid.UUID, artifacts_root: Path
) -> StoredEvaluationFiles:
    """Store what a run staged: its own files under its prefix, each window input once.

    Every digest is read from the file before anything is put, so the record
    names the bytes written. A shared input already in the store is not written
    again: its key is its sha256, so an object under it holds those bytes. The
    prediction file is not stored; its digest is recorded so a rebuilt copy can be
    checked against it.
    """
    owned: dict[str, str] = {}
    shared: dict[str, dict[str, str]] = {}
    rebuilt: dict[str, str] = {}
    written = 0
    for path in sorted(artifacts_root.rglob("*")):
        if not path.is_file():
            continue
        relpath = path.relative_to(artifacts_root).as_posix()
        digest = sha256_of_file(path)
        if relpath in WINDOW_INPUT_FILES:
            key = shared_input_key(digest)
            if not store.exists(key):
                store.put(key, path)
                written += 1
            shared[relpath] = {"key": key, "sha256": digest}
        elif relpath == PREDICTION_FILE:
            rebuilt[relpath] = digest
        else:
            key = eval_artifact_key(result_id, relpath)
            store.put(key, path)
            owned[key] = digest
    return StoredEvaluationFiles(owned, shared, rebuilt, written)


class RecordedFile(NamedTuple):
    """One file a result recorded, and where its bytes can be had."""

    #: The path under the result, as the evaluator wrote it.
    relpath: str
    #: The sha256 the result recorded, or None for a file of a result older than
    #: the digests (2026-11-21).
    sha256: str | None
    #: The keys that may hold the bytes, in the order to try them. Empty for a
    #: file that is only ever rebuilt.
    stored_keys: tuple[str, ...]


def _terms_of_interest_digest(results: dict[str, Any]) -> str | None:
    """The terms-of-interest sha256 a result recorded beside the rule, older than the record."""
    return (results.get("terms_of_interest") or {}).get("sha256")


def _owned_file(result_id: uuid.UUID, key: str, digest: str | None) -> RecordedFile:
    """A file stored under the result's prefix, with the shared key its content would have."""
    prefix = eval_artifact_key(result_id, "")
    relpath = key[len(prefix) :] if key.startswith(prefix) else key
    keys: tuple[str, ...] = (key,)
    if digest and relpath in REBUILDABLE_FILES:
        # A copy deleted as redundant (scripts/delete_rebuildable_evaluation_inputs.py)
        # is still had from the shared input with the same bytes, when one exists.
        keys = (key, shared_input_key(digest))
    return RecordedFile(relpath, digest, keys)


def recorded_files(result_id: uuid.UUID, results: dict[str, Any] | None) -> list[RecordedFile]:
    """Every file a result recorded, by its path under the result, whatever its kind.

    A result written before 2026-11-30 records every file under ``keys``; one
    written since records the window's inputs under ``shared_inputs`` and the
    prediction file under ``rebuilt_on_demand``. A terms-of-interest file with no
    digest among the files takes the one ``results.terms_of_interest`` recorded,
    which is older than the per-file digests.
    """
    results = results or {}
    record = results.get("artifacts") or {}
    digests: dict[str, str] = record.get("sha256") or {}
    files: dict[str, RecordedFile] = {}
    for key in record.get("keys") or []:
        found = _owned_file(result_id, key, digests.get(key))
        if found.relpath == TERMS_OF_INTEREST_FILE and found.sha256 is None:
            found = _owned_file(result_id, key, _terms_of_interest_digest(results))
        files[found.relpath] = found
    for relpath, entry in (record.get("shared_inputs") or {}).items():
        files[relpath] = RecordedFile(relpath, entry["sha256"], (entry["key"],))
    for relpath, digest in (record.get("rebuilt_on_demand") or {}).items():
        files[relpath] = RecordedFile(relpath, digest, ())
    return [files[relpath] for relpath in sorted(files)]


__all__ = [
    "PREDICTION_FILE",
    "REBUILDABLE_FILES",
    "RETIRED_TRUTH_FILES",
    "SHARED_INPUTS_PREFIX",
    "STAGED_TRUTH_FILES",
    "TERMS_OF_INTEREST_FILE",
    "TRUTH_FILE_BUCKETS",
    "WINDOW_INPUT_FILES",
    "EvaluationFileUnavailable",
    "RebuiltFileDiffers",
    "RecordedFile",
    "StoredEvaluationFiles",
    "recorded_files",
    "shared_input_key",
    "store_evaluation_files",
]
