"""The gate refuses a measure's name beside a figure and lets a named one through.

Six measures share the name "Fmax" in these sources, so a number written as "Fmax 0.7291"
cannot be read, compared or subtracted. ``scripts/check_measure_is_named.py`` keeps the
2026-12-24 cleanup clean. The examples below are the contract it holds: the word is an
identifier wherever it quotes no figure, and a violation wherever it does.

The last case is the gate pointed at the repository's own documentation, which is what CI
runs: it must pass, or the gate has found something real and the tree is dirty.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = _REPO_ROOT / "scripts" / "check_measure_is_named.py"


def _load_gate():
    """The script, loaded BY PATH: ``scripts/`` is not an importable package."""
    spec = importlib.util.spec_from_file_location("_check_measure_is_named", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["_check_measure_is_named"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def gate():
    return _load_gate()


def _page(tmp_path: Path, body: str) -> Path:
    root = tmp_path / "docs" / "source"
    root.mkdir(parents=True, exist_ok=True)
    (root / "page.rst").write_text(body, encoding="utf-8")
    return root


REFUSED = [
    pytest.param("NK+LK Fmax 0.7291 on the frame.", id="the name beside a figure"),
    pytest.param("the F-max was 0.40765 here", id="hyphenated"),
    pytest.param("an F measure of .4312 per cell was read", id="spelled as two words"),
    pytest.param("Fmax differences of 0.03 to 0.05", id="a difference is a figure too"),
]

ALLOWED_THROUGH = [
    pytest.param("``f_micro_w`` 0.40765 on the frame", id="the stored key names it"),
    pytest.param("cafaeval ``fmax`` 0.7291 beside it", id="the key in backticks"),
    pytest.param("the weighted Fmax read 0.4312", id="a word picks one of the six"),
    pytest.param("the oracle Fmax at 0.5523", id="oracle picks one"),
    pytest.param("Fmax is what the evaluator maximises", id="the word with no figure"),
    pytest.param("version 2.10 changed how Fmax is stored", id="a figure that is not a measure"),
]


@pytest.mark.parametrize("line", REFUSED)
def test_a_bare_name_beside_a_figure_is_refused(gate, tmp_path: Path, line: str) -> None:
    found, scanned = gate.bare_lines(_page(tmp_path, line))
    assert scanned == 1
    assert len(found) == 1, f"the gate let {line!r} through"


@pytest.mark.parametrize("line", ALLOWED_THROUGH)
def test_a_named_measure_passes(gate, tmp_path: Path, line: str) -> None:
    found, _ = gate.bare_lines(_page(tmp_path, line))
    assert found == [], f"the gate refused {line!r}, which names the measure"


def test_the_allowlist_is_keyed_on_the_line_so_editing_it_retires_the_entry(gate) -> None:
    """An entry is (path, the line's exact text): change the line and it must be looked at."""
    assert gate.ALLOWED, "the allowlist is empty, so this contract is untested"
    for (path, line), reason in gate.ALLOWED.items():
        assert path.startswith("docs/"), f"{path} is outside the documentation"
        assert line == line.strip(), f"the entry for {path} is not the stripped line"
        assert gate.NAME.search(line), f"the entry for {path} holds no measure name"
        assert gate.NUMBER.search(line), f"the entry for {path} quotes no figure"
        assert not gate.QUALIFIER.search(line), f"the entry for {path} already names the measure"
        assert len(reason) > 20, f"the entry for {path} gives no reason"
        real = Path(gate.__file__).resolve().parents[1] / path
        assert real.exists(), f"{path} does not exist, so the entry excuses nothing"
        body = real.read_text(encoding="utf-8")
        assert line in body, f"{path} no longer holds that line; retire the entry"


def test_the_repositorys_own_documentation_passes(gate) -> None:
    """What CI runs. A failure here is a real bare figure, not a broken test."""
    assert gate.main([str(_SCRIPT)]) == 0
