"""A process declares the revision it loaded, not what the tree says now.

WHY THIS TEST EXISTS. ``code_revision()`` asked git on every call, which
answers a different question: it reports what the WORKING TREE says at that
moment, not what the process imported. Those coincide only while nobody touches
the tree.

On 2026-08-30 they did not. A branch was checked out in the deploy tree while a
twelve arm retrieval sweep was running. The workers had loaded their code at
06:04 and never reloaded, so every arm computed identically, but arms 7 and 8
recorded a revision the running processes had never held. Six arms carry a true
label and two carry a false one, produced by the reporting path of the guard
that exists to prevent exactly that.

The data was never wrong. The label was. That distinction is the reason this is
a reporting fix and not a recomputation.

A process cannot reload its own modules because a file changed underneath it,
so the revision at import IS the revision of the code that will run. The two
answers now differ precisely when something is wrong.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest

import protea.core.code_revision as cr


def test_the_stamp_survives_a_tree_that_moves_underneath() -> None:
    """The exact situation: git starts answering something else mid-run.

    Driven by making the reader return a different sha, which is what a
    checkout does, and asserting the already-imported process does not follow
    it.
    """
    before = cr.code_revision()
    original = cr.resolve_protea_git_sha
    try:
        cr.resolve_protea_git_sha = lambda: "f" * 40  # type: ignore[assignment]
        assert cr.code_revision() == before, "the stamp followed the tree"
        # And the tree reader, which exists for callers that want the tree,
        # does see the move. Without this the test would pass on a module that
        # simply cached a constant and could never report drift at all.
        assert cr.tree_revision_now() != before
    finally:
        cr.resolve_protea_git_sha = original  # type: ignore[assignment]


def test_the_stamp_is_taken_at_import_not_at_first_call() -> None:
    """A worker that never receives a batch must still declare correctly.

    Taking it lazily would mean the first caller decides, and on this fleet the
    first caller can be an hour after start.
    """
    assert isinstance(cr._REVISION_AT_IMPORT, str)
    assert cr._REVISION_AT_IMPORT
    assert cr.code_revision() == cr._REVISION_AT_IMPORT


def test_the_two_readings_agree_on_an_untouched_tree() -> None:
    """The normal case has to stay silent, or the difference means nothing."""
    assert cr.code_revision() == cr.tree_revision_now()


def test_the_tree_reader_is_not_used_to_label_anything() -> None:
    """It exists for drift reporting, and using it as a label is the defect.

    Read from source across the package, because a future caller reaching for
    the wrong one of two similarly named functions is exactly how this returns.
    """
    from pathlib import Path

    root = Path(__file__).resolve().parents[1] / "protea"
    callers = [
        f"{path.relative_to(root)}:{i + 1}"
        for path in root.rglob("*.py")
        for i, line in enumerate(path.read_text().splitlines())
        if "tree_revision_now(" in line
        and "def tree_revision_now" not in line
        and "code_revision.py" not in str(path)
    ]
    assert not callers, f"tree_revision_now used outside its module: {callers}"


def test_the_startup_line_carries_the_revision() -> None:
    """grep has to answer "what was this process running" on its own.

    The line carried queue, repo and a clock verdict and not the revision,
    which is why a tree moving under two live arms was invisible until the
    labels were read back out of the database hours later.
    """
    from pathlib import Path

    import scripts.worker as worker_script

    assert worker_script._revision_words() == f"revision={cr.code_revision()}"
    src = (Path(__file__).resolve().parents[1] / "scripts/worker.py").read_text()
    at = src.index('"Worker started.')
    assert "_revision_words()" in src[at : at + 120]


def test_the_words_say_when_the_tree_has_moved(monkeypatch: pytest.MonkeyPatch) -> None:
    """And it must say so when the tree has moved away from what it loaded,
    because that is the only moment the difference matters."""
    import scripts.worker as worker_script

    monkeypatch.setattr(cr, "resolve_protea_git_sha", lambda: "f" * 40)
    assert worker_script._revision_words() == (
        f"revision={cr.code_revision()} TREE_HAS_MOVED_TO={cr.tree_revision_now()}"
    )


class _StoppedReaper:
    """A reaper that returns at once, so the startup line is all that runs."""

    def __init__(self, *_args: Any, **_kwargs: Any) -> None:
        pass

    def run(self, interval_seconds: int = 60) -> None:
        return None


def test_the_reapers_startup_line_names_its_revision(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The reaper is no consumer, and its line names what it loaded all the same.

    The deploy checks waited for a revision on every worker's line, and the
    reaper's named none, so a check had to take its bare start line on trust.
    """
    import sys
    from pathlib import Path
    from unittest.mock import MagicMock

    import scripts.worker as worker_script
    from protea.infrastructure.settings import Settings

    monkeypatch.setattr("protea.infrastructure.logging.configure_logging", lambda **_kw: None)
    monkeypatch.setattr("protea.infrastructure.telemetry.configure_telemetry", lambda **_kw: None)
    settings = Settings(
        db_url="postgresql+psycopg://protea:pw@127.0.0.1:1/protea",
        amqp_url="amqp://protea:pw@127.0.0.1:1/",
        artifacts_dir=Path("unused"),
    )
    monkeypatch.setattr(worker_script, "load_settings", lambda _root: settings)
    monkeypatch.setattr(worker_script, "build_session_factory", lambda _url: MagicMock())
    monkeypatch.setattr(worker_script, "build_operation_registry", MagicMock)
    monkeypatch.setattr(worker_script, "StaleJobReaper", _StoppedReaper)
    monkeypatch.setattr(sys, "argv", ["worker.py", "--queue", "reaper"])
    with caplog.at_level(logging.INFO):
        worker_script.main()
    started = [r.getMessage() for r in caplog.records if "reaper started" in r.getMessage()]
    assert len(started) == 1
    assert started[0].startswith(
        f"Stale job reaper started. revision={cr.code_revision()} timeout="
    )


def test_the_startup_line_comes_before_the_taxonomy_warmup() -> None:
    """The proof of what a process loaded must not wait on a download.

    The revision is settled at import, so the line could always have been
    written first. Behind the warm-up it waited on a ~100 MB download and 2.9
    million parsed nodes for three queues, and the compute node's deploy sync
    reads this exact line, with a bounded wait, as the only witness that a
    worker came back on the declared revision. On that node the dump is already
    cached and the warm-up costs under 1 ms, so nothing was failing there; the
    coupling is the defect, and a node without the dump would publish its
    identity minutes late or never.
    """
    from pathlib import Path

    text_ = (Path(__file__).resolve().parents[1] / "scripts/worker.py").read_text()
    assert text_.index('"Worker started.') < text_.index("warmup_taxonomy_db()"), (
        "the startup line must be stamped before the taxonomy warm-up, not after it"
    )
