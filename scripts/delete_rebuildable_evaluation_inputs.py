"""Delete the copies of evaluation inputs that the platform can rebuild. Read only by default.

Until 2026-11-30 every evaluation result stored, under ``eval_artifacts/<result>/``, a
copy of each input its run read: the window's truth of each category, two known-terms
files, the terms of interest and the prediction file. A result written since stores the
window's inputs once, under ``eval_inputs/<sha256>``, and rebuilds the prediction file
from its set on demand (``protea.core.operations._evaluation_inputs``); the copies the
earlier results hold are what this deletes. On the development store on 2026-11-30 they
were 49.45 GB of the 51.07 GB under ``eval_artifacts/``.

AN OBJECT IS DELETED ONLY WITH ITS PROOF, all three parts of it, or it stays:

1. the result recorded a sha256 for the file (``results.artifacts.sha256``, written
   since 2026-11-21, or for the terms of interest ``results.terms_of_interest.sha256``),
   so whatever a reader gets in the copy's place is checked against it;
2. the stored bytes, read in full, hash to that sha256;
3. the same bytes are had without the copy: the shared input ``eval_inputs/<sha256>``
   holds them, read in full, or the writer that staged the file rebuilds them, from the
   window's truth, the window's terms or the prediction set, to that sha256. A reader
   asking for the file afterwards takes the same two paths
   (``protea.core.operations._evaluation_input_rebuild``).

Every copy it looks at is reported: the ones it would delete, or deleted, with their
bytes, and the ones it keeps with the part of the proof that failed. A copy already gone
is reported as gone. Only the copies a result stored under its own prefix are looked at:
the files only a run produces (the curves, the best tables, the grids) are not inputs
and are never touched.

RUN IT after the change that stops the copies is deployed, with no stage running, and in
a unit with a memory cap. It reads every copy in full (49 GB on the development store),
holds one window's truth parquet at a time, and rebuilds one file at a time, a prediction
file a block of targets at a time, under TMPDIR. A truth file is rebuilt from its bucket
of the truth alone, and ``known_terms.tsv`` of the largest window is about 3 million
pairs. The database is read in READ ONLY transactions, one per result; nothing changes
but the deleted objects.

Usage:
    python scripts/delete_rebuildable_evaluation_inputs.py [--dry-run | --delete]
        [--evaluation-set ID ...] [--limit N] [--record FILE.jsonl]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
import uuid
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, TextIO

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import sha256_of_file
from protea.core.operations._evaluate_prediction_set_helpers import eval_artifact_key
from protea.core.operations._evaluation_input_rebuild import (
    RebuildSources,
    WindowTruthReader,
    read_window_truth,
)
from protea.core.operations._evaluation_inputs import (
    PREDICTION_FILE,
    REBUILDABLE_FILES,
    EvaluationFileUnavailable,
    RecordedFile,
    recorded_files,
    shared_input_key,
)
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.session import build_session_factory
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import ArtifactStore, get_artifact_store

#: What the script decided about one copy.
DELETE, DELETED, KEEP, GONE = "delete", "deleted", "keep", "gone"

_RESULTS = text(
    "SELECT id FROM evaluation_result "
    "WHERE (CAST(:all_sets AS boolean) OR evaluation_set_id IN :sets) "
    "ORDER BY evaluation_set_id, created_at, id"
).bindparams(bindparam("sets", expanding=True))


@dataclass(frozen=True)
class Verdict:
    """One stored copy of an input, what was decided about it, and why."""

    evaluation_result_id: str
    key: str
    relpath: str
    decision: str
    reason: str
    bytes: int | None = None
    sha256: str | None = None


def stored_copies(result: EvaluationResult) -> list[RecordedFile]:
    """The copies of inputs a result stored under its own prefix, as it recorded them."""
    prefix = eval_artifact_key(result.id, "")
    return [
        found
        for found in recorded_files(result.id, result.results)
        if found.relpath in REBUILDABLE_FILES
        and found.stored_keys
        and found.stored_keys[0].startswith(prefix)
    ]


def hash_stored(store: ArtifactStore, key: str) -> tuple[str, int]:
    """The sha256 and the size of the object at ``key``, read in full."""
    digest = hashlib.sha256()
    size = 0
    for chunk in store.iter_chunks(key):
        digest.update(chunk)
        size += len(chunk)
    return digest.hexdigest(), size


def one_window_at_a_time() -> WindowTruthReader:
    """The window truth reader, holding the last window's parquet: results come window by window."""
    held: dict[uuid.UUID, bytes] = {}

    def read(session: Session, window: EvaluationSet) -> bytes:
        if window.id not in held:
            held.clear()
            held[window.id] = read_window_truth(session, window)
        return held[window.id]

    return read


class Proofs:
    """Every shared input checked and every file rebuilt, each done once for all its copies."""

    def __init__(self, store: ArtifactStore, workdir: Path) -> None:
        self.store = store
        self.workdir = workdir
        self._shared: dict[str, bool] = {}
        self._rebuilt: dict[tuple[str, ...], str | EvaluationFileUnavailable] = {}

    def shared_input_holds(self, sha256: str) -> bool:
        """Whether ``eval_inputs/<sha256>`` exists and its bytes, read in full, hash to it."""
        if sha256 not in self._shared:
            key = shared_input_key(sha256)
            self._shared[sha256] = (
                self.store.exists(key) and hash_stored(self.store, key)[0] == sha256
            )
        return self._shared[sha256]

    def rebuilt_digest(self, copy: RecordedFile, sources: RebuildSources) -> str:
        """The sha256 of ``copy`` rebuilt through its writer; raises when it cannot be."""
        identity = _identity(copy, sources)
        if identity not in self._rebuilt:
            dest = self.workdir / uuid.uuid4().hex
            try:
                sources.write(copy.relpath, dest)
                self._rebuilt[identity] = sha256_of_file(dest)
            except EvaluationFileUnavailable as exc:
                self._rebuilt[identity] = exc
            finally:
                dest.unlink(missing_ok=True)
        found = self._rebuilt[identity]
        if isinstance(found, EvaluationFileUnavailable):
            raise found
        return found


def _identity(copy: RecordedFile, sources: RebuildSources) -> tuple[str, ...]:
    """What a rebuilt file is a function of: the window, and for predictions the set and reading."""
    window = str(sources.result.evaluation_set_id)
    if copy.relpath != PREDICTION_FILE:
        return (window, copy.relpath)
    reading, _th_step = sources.reading()
    return (window, copy.relpath, str(sources.result.prediction_set_id), reading)


def judge(
    store: ArtifactStore, proofs: Proofs, sources: RebuildSources, copy: RecordedFile
) -> Verdict:
    """Whether one stored copy can go, with the proof, or why it stays."""
    key = copy.stored_keys[0]
    base = Verdict(str(sources.result.id), key, copy.relpath, KEEP, "", sha256=copy.sha256)
    if not store.exists(key):
        return replace(base, decision=GONE, reason="the store no longer holds it")
    actual, size = hash_stored(store, key)
    base = replace(base, bytes=size)
    if copy.sha256 is None:
        return replace(
            base,
            reason="the result recorded no sha256 for it, so nothing could check a copy read "
            "in its place",
        )
    if actual != copy.sha256:
        return replace(base, reason=f"its bytes hash to {actual}, not to the recorded sha256")
    if proofs.shared_input_holds(copy.sha256):
        return replace(base, decision=DELETE, reason=f"{shared_input_key(copy.sha256)} holds it")
    try:
        rebuilt = proofs.rebuilt_digest(copy, sources)
    except EvaluationFileUnavailable as exc:
        return replace(base, reason=f"it cannot be rebuilt: {exc}")
    if rebuilt != copy.sha256:
        return replace(
            base, reason=f"its writer rebuilds it to {rebuilt}, not to the recorded sha256"
        )
    return replace(base, decision=DELETE, reason="its writer rebuilds the same bytes")


def result_ids(
    session: Session, evaluation_sets: list[uuid.UUID], limit: int | None
) -> list[uuid.UUID]:
    """The results to look at, window by window, oldest first."""
    rows = session.execute(
        _RESULTS, {"all_sets": not evaluation_sets, "sets": evaluation_sets or [uuid.uuid4()]}
    )
    found = [row[0] for row in rows]
    return found[:limit] if limit is not None else found


def verdicts(
    session: Session,
    store: ArtifactStore,
    *,
    delete: bool,
    evaluation_sets: list[uuid.UUID],
    limit: int | None = None,
) -> Iterator[Verdict]:
    """Judge every stored copy of the chosen results, deleting the proven ones when asked."""
    window_truth = one_window_at_a_time()
    session.rollback()
    session.execute(text("SET TRANSACTION READ ONLY"))
    chosen = result_ids(session, evaluation_sets, limit)
    with tempfile.TemporaryDirectory(prefix="protea_rebuildable_inputs_") as scratch:
        proofs = Proofs(store, Path(scratch))
        for result_id in chosen:
            # One read-only transaction per result, so no snapshot is held for the whole run.
            session.rollback()
            session.execute(text("SET TRANSACTION READ ONLY"))
            result = session.get(EvaluationResult, result_id)
            if result is None:
                continue
            sources = RebuildSources(session, result, window_truth)
            for copy in stored_copies(result):
                verdict = judge(store, proofs, sources, copy)
                if delete and verdict.decision == DELETE:
                    gone = store.delete(verdict.key)
                    verdict = replace(verdict, decision=DELETED if gone else GONE)
                yield verdict
        session.rollback()


def summarise(found: list[Verdict], *, deleting: bool) -> dict[str, Any]:
    """Objects and bytes per file name and decision, and the bytes freed or that would be."""
    table: dict[str, dict[str, dict[str, int]]] = defaultdict(
        lambda: defaultdict(lambda: {"objects": 0, "bytes": 0})
    )
    for verdict in found:
        cell = table[verdict.relpath][verdict.decision]
        cell["objects"] += 1
        cell["bytes"] += verdict.bytes or 0
    freed = sum(v.bytes or 0 for v in found if v.decision in (DELETE, DELETED))
    return {
        "mode": "delete" if deleting else "dry run",
        "objects": len(found),
        "by_file": {name: dict(cells) for name, cells in sorted(table.items())},
        "bytes_freed" if deleting else "bytes_it_would_free": freed,
    }


def _print_verdict(verdict: Verdict, out: TextIO) -> None:
    size = "" if verdict.bytes is None else str(verdict.bytes)
    out.write(f"{verdict.decision:<8} {size:>12}  {verdict.key}  ({verdict.reason})\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="report only (the default)")
    mode.add_argument("--delete", action="store_true", help="delete the copies proved rebuildable")
    parser.add_argument("--evaluation-set", type=uuid.UUID, action="append", default=[])
    parser.add_argument("--limit", type=int, default=None, help="at most this many results")
    parser.add_argument("--record", type=Path, default=None, help="one JSON line per copy")
    args = parser.parse_args(argv)

    settings = load_settings(PROJECT_ROOT)
    store = get_artifact_store(settings)
    found: list[Verdict] = []
    record = args.record.open("a", encoding="utf-8") if args.record is not None else None
    try:
        with build_session_factory(settings.db_url)() as session:
            for verdict in verdicts(
                session,
                store,
                delete=args.delete,
                evaluation_sets=args.evaluation_set,
                limit=args.limit,
            ):
                found.append(verdict)
                _print_verdict(verdict, sys.stdout)
                if record is not None:
                    record.write(json.dumps(asdict(verdict), sort_keys=True) + "\n")
    finally:
        if record is not None:
            record.close()
    print(json.dumps(summarise(found, deleting=args.delete), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
