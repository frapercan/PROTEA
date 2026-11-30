"""The recall-beyond-rank script starts on its own, as an operator runs it.

Run alone, it imported the ground-truth loader from its private module first; that module
imports ``protea.core.evaluation``, which imports the half-initialised module back, and the
script stopped with an ImportError before ``main``. Inside a test session the cycle is hidden,
because ``protea.core.evaluation`` is already imported, so the check runs a fresh interpreter.
The loader's public surface is ``protea.core.evaluation``.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "count_map_recall_beyond_rank.py"

_LOAD = """
import importlib.util
spec = importlib.util.spec_from_file_location("count_map_recall_beyond_rank", {path!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
assert callable(module.main)
"""


def test_the_script_imports_in_a_fresh_interpreter() -> None:
    done = subprocess.run(
        [sys.executable, "-I", "-c", _LOAD.format(path=str(_SCRIPT))],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-2000:]
