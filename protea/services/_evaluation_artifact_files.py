"""The files an evaluation result recorded, served from the store or rebuilt.

Both doors that hand a result's files out, the zip of all of them and the route
that serves one, read them the same way
(:mod:`protea.core.operations._evaluation_inputs`):

* a file the store holds (what only the run produced, under the result's prefix,
  and the window's inputs, under their shared key) is read from the store;
* a file it does not hold (the prediction file of a result written since
  2026-11-30, or an input copy deleted as redundant) is rebuilt through the writer
  that staged it, and refused when its sha256 is not the one the result recorded
  (:class:`~protea.core.operations._evaluation_inputs.EvaluationFileUnavailable`,
  which the router answers with ``409``).

The zip is written to a temporary directory and streamed from there, rather than
built in memory: every refusal has to be known before the first byte is sent, and
a large prediction file should not be held twice, once as text and once
compressed.
"""

from __future__ import annotations

import shutil
import tempfile
import zipfile
from collections.abc import Iterator
from pathlib import Path, PurePosixPath
from typing import NamedTuple

from sqlalchemy.orm import Session

from protea.core.operations._evaluation_input_rebuild import (
    RebuildSources,
    materialise_recorded_file,
    rebuild_recorded_file,
    stored_key_of,
)
from protea.core.operations._evaluation_inputs import EvaluationFileUnavailable, RecordedFile
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.services._annotations_streaming_helpers import (
    _artifact_store,
    iter_evaluation_artifact,
)

#: Read and sent in blocks of this size.
_CHUNK = 1 << 20


class ServedFile(NamedTuple):
    """Where one recorded file is served from, and the sha256 the result recorded."""

    sha256: str | None
    #: The key holding the bytes, when the store holds them.
    key: str | None
    #: The rebuilt file, when it does not; removed with its directory once sent.
    rebuilt: Path | None


def _inside(root: Path, relpath: str) -> Path:
    """``relpath`` under ``root``, refused when it would land anywhere else."""
    dest = (root / relpath).resolve()
    if not dest.is_relative_to(root.resolve()):
        raise EvaluationFileUnavailable(f"recorded path {relpath!r} leaves the result")
    return dest


def write_evaluation_artifacts_zip(
    session: Session, result: EvaluationResult, files: list[RecordedFile], workdir: Path
) -> Path:
    """Write every recorded file of ``result`` into one zip under ``workdir``; its path.

    The entries are the paths under the result, as the evaluator wrote them. Each
    file is read or rebuilt into ``workdir``, added and removed before the next one,
    so the directory holds the zip and one file at a time.
    """
    store = _artifact_store()
    sources = RebuildSources(session, result)
    staging = workdir / "files"
    bundle = workdir / "artifacts.zip"
    with zipfile.ZipFile(bundle, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for recorded in files:
            dest = _inside(staging, recorded.relpath)
            materialise_recorded_file(store, recorded, dest, sources)
            archive.write(dest, arcname=recorded.relpath)
            dest.unlink()
    return bundle


def locate_evaluation_artifact(
    session: Session, result: EvaluationResult, recorded: RecordedFile
) -> ServedFile:
    """Where to serve one recorded file from: its stored key, or a copy rebuilt now."""
    key = stored_key_of(_artifact_store(), recorded)
    if key is not None:
        return ServedFile(recorded.sha256, key, None)
    workdir = Path(tempfile.mkdtemp(prefix="protea_evaluation_file_"))
    try:
        dest = workdir / PurePosixPath(recorded.relpath).name
        rebuild_recorded_file(recorded, dest, RebuildSources(session, result))
    except BaseException:
        shutil.rmtree(workdir, ignore_errors=True)
        raise
    return ServedFile(recorded.sha256, None, dest)


def iter_file_then_remove(path: Path, directory: Path) -> Iterator[bytes]:
    """Stream ``path`` in blocks, then remove ``directory``, sent in full or not."""
    try:
        with path.open("rb") as handle:
            while chunk := handle.read(_CHUNK):
                yield chunk
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def iter_served_file(served: ServedFile) -> Iterator[bytes]:
    """The bytes of a served file, from the store or from its rebuilt copy."""
    if served.key is not None:
        return iter_evaluation_artifact(served.key)
    if served.rebuilt is None:
        raise ValueError("a served file names neither a stored key nor a rebuilt copy")
    return iter_file_then_remove(served.rebuilt, served.rebuilt.parent)


__all__ = [
    "ServedFile",
    "iter_file_then_remove",
    "iter_served_file",
    "locate_evaluation_artifact",
    "write_evaluation_artifacts_zip",
]
