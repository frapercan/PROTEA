"""``scripts/delete_rebuildable_evaluation_inputs.py`` keeps every copy it cannot prove.

Each part of the proof is checked here on its own, against a local store and a stand-in
for the rebuild: a copy already gone, one whose writer cannot rebuild it, one its writer
rebuilds differently, and the report's totals. The whole run, rebuilds included, is in
``tests/test_evaluation_inputs_rebuild_pg.py``.
"""

from __future__ import annotations

import hashlib
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from protea.core.operations._evaluate_prediction_set_helpers import eval_artifact_key
from protea.core.operations._evaluation_inputs import (
    PREDICTION_FILE,
    EvaluationFileUnavailable,
    RecordedFile,
)
from protea.infrastructure.storage.local import LocalFsArtifactStore

_SCRIPT = (
    Path(__file__).resolve().parents[1] / "scripts" / "delete_rebuildable_evaluation_inputs.py"
)
_spec = importlib.util.spec_from_file_location("delete_rebuildable_evaluation_inputs", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
sys.modules["delete_rebuildable_evaluation_inputs"] = script
_spec.loader.exec_module(script)

BODY = b"P1\tGO:0000001\n"


def _sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


class _Sources:
    """A stand-in for the rebuild: writes ``body``, or refuses as an unreadable window does."""

    def __init__(self, body: bytes | None) -> None:
        self.body = body
        self.result = SimpleNamespace(
            id=uuid.uuid4(), evaluation_set_id=uuid.uuid4(), prediction_set_id=uuid.uuid4()
        )

    def reading(self) -> tuple[str, float]:
        return ("raw", 0.01)

    def write(self, relpath: str, dest: Path) -> None:
        if self.body is None:
            raise EvaluationFileUnavailable("the truth of the window could not be read")
        dest.write_bytes(self.body)


def _copy(store: LocalFsArtifactStore, sources: _Sources, relpath: str, body: bytes | None):
    key = eval_artifact_key(sources.result.id, relpath)
    if body is not None:
        store.put(key, body)
    return RecordedFile(relpath, _sha(BODY), (key,))


def _judge(tmp_path: Path, rebuilt: bytes | None, stored: bytes | None, relpath: str = "gt_NK.tsv"):
    store = LocalFsArtifactStore(tmp_path / "store")
    sources = _Sources(rebuilt)
    copy = _copy(store, sources, relpath, stored)
    proofs = script.Proofs(store, tmp_path)
    return script.judge(store, proofs, sources, copy)


def test_a_copy_its_writer_rebuilds_is_deleted_with_its_bytes(tmp_path: Path) -> None:
    verdict = _judge(tmp_path, rebuilt=BODY, stored=BODY)
    assert (verdict.decision, verdict.bytes) == (script.DELETE, len(BODY))


def test_a_copy_already_gone_is_said_to_be(tmp_path: Path) -> None:
    assert _judge(tmp_path, rebuilt=BODY, stored=None).decision == script.GONE


def test_a_copy_its_writer_cannot_rebuild_stays_and_says_why(tmp_path: Path) -> None:
    verdict = _judge(tmp_path, rebuilt=None, stored=BODY)
    assert verdict.decision == script.KEEP
    assert verdict.reason == "it cannot be rebuilt: the truth of the window could not be read"


def test_a_copy_its_writer_rebuilds_differently_stays(tmp_path: Path) -> None:
    other = b"P1\tGO:0000002\n"
    verdict = _judge(tmp_path, rebuilt=other, stored=BODY, relpath=PREDICTION_FILE)
    assert verdict.decision == script.KEEP
    assert verdict.reason.startswith(f"its writer rebuilds it to {_sha(other)}")


class _CountingSources(_Sources):
    def __init__(self, body: bytes) -> None:
        super().__init__(body)
        self.calls: list[str] = []

    def write(self, relpath: str, dest: Path) -> None:
        self.calls.append(relpath)
        super().write(relpath, dest)


def test_each_rebuild_is_done_once_for_every_copy_it_proves(tmp_path: Path) -> None:
    store = LocalFsArtifactStore(tmp_path / "store")
    sources = _CountingSources(BODY)
    proofs = script.Proofs(store, tmp_path)
    for _ in range(3):
        copy = _copy(store, sources, "gt_NK.tsv", BODY)
        assert script.judge(store, proofs, sources, copy).decision == script.DELETE
    assert sources.calls == ["gt_NK.tsv"]


def test_the_report_totals_what_it_would_free_by_file() -> None:
    found = [
        script.Verdict("r", "k1", "gt_NK.tsv", script.DELETE, "", bytes=10),
        script.Verdict("r", "k2", "gt_NK.tsv", script.KEEP, "", bytes=5),
        script.Verdict("r", "k3", PREDICTION_FILE, script.DELETE, "", bytes=7),
    ]
    summary = script.summarise(found, deleting=False)
    assert summary["bytes_it_would_free"] == 17
    assert summary["by_file"]["gt_NK.tsv"] == {
        "delete": {"objects": 1, "bytes": 10},
        "keep": {"objects": 1, "bytes": 5},
    }
    assert script.summarise(found, deleting=True)["bytes_freed"] == 17


def test_deleting_has_to_be_asked_for_and_is_not_a_dry_run() -> None:
    with pytest.raises(SystemExit):
        script.main(["--dry-run", "--delete"])
