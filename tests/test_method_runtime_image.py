"""The method runtime image (ADR-D70): what its Dockerfile copies, runs and pins, and its build.

The image is built from PROTEA's database-free modules, so its Dockerfile copies the
import closure of the entry point inside ``protea/`` and nothing else, and that closure
needs only the standard library, pyarrow (the bundles' parquet files), torch (which the
shared environment helper asks about the card when it is installed), numpy and scipy (the
count map's reading and a regime calibration's maps, at the scipy the platform asks) and
LightGBM (the own-annotation ranker's booster). The Dockerfile pins the torch and the
LightGBM poetry.lock pins, runs the verbs, and declares the revision it was built from; the release workflow
passes it. ``deploy/method_runtime/build_image.sh`` is checked offline: its syntax and
the calls it refuses before podman is reached.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

from tests.helpers.import_closure import closure

ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = ROOT / "apps" / "method_runtime" / "Dockerfile"
BUILD = ROOT / "deploy" / "method_runtime" / "build_image.sh"
WORKFLOW = ROOT / ".github" / "workflows" / "method-runtime-container.yml"
ENTRY_POINT = "protea.core.method_runtime.__main__"


def _copied_protea_files() -> set[str]:
    """The files under ``protea/`` the Dockerfile's COPY lines bring, a folder as its modules."""
    copied: set[str] = set()
    for line in DOCKERFILE.read_text(encoding="utf-8").splitlines():
        words = line.split()
        if len(words) == 3 and words[0] == "COPY" and words[1].startswith("protea/"):
            source = ROOT / words[1]
            found = sorted(source.rglob("*.py")) if source.is_dir() else [source]
            copied |= {str(path.relative_to(ROOT)) for path in found}
    return copied


def test_the_image_copies_exactly_the_entry_points_closure() -> None:
    files, _ = closure((ENTRY_POINT,))
    assert "protea/core/method_runtime/verbs.py" in files
    assert _copied_protea_files() == files


#: What the closure may need outside the standard library: torch, which the shared
#: environment helper asks about the card when it is installed and the supervised heads
#: score with; pyarrow, which reads the bundles' parquet files; numpy and scipy, which the
#: count map's reading and a regime calibration's maps compute with; LightGBM, which the
#: own-annotation ranker's predict path reads its booster with; and protea-method, whose
#: neighbour search and transfer the own segment encoder's predict path runs. The Dockerfile
#: installs each (numpy through protea-method, and protea-backends, which a head's predict
#: path embeds a visitor's sequence with, through its t5 extra).
INSTALLED: frozenset[str] = frozenset(
    {"__future__", "torch", "pyarrow", "numpy", "scipy", "lightgbm", "protea_method"}
)


def test_the_closure_needs_no_database() -> None:
    _, outside = closure((ENTRY_POINT,))
    unexpected = outside - set(sys.stdlib_module_names) - INSTALLED
    assert not unexpected, f"the image would need {sorted(unexpected)}"


def test_the_image_installs_what_the_closure_needs() -> None:
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert '"pyarrow>=14"' in text and '"torch==${TORCH_VERSION}+${TORCH_CUDA}"' in text
    assert '"scipy>=1.12"' in text and '"protea-method[t5] @ git+' in text
    # numpy comes with pyarrow and LightGBM; LightGBM is pinned (the next test).
    assert '"lightgbm==${LIGHTGBM_VERSION}"' in text


def test_the_image_asks_the_scipy_the_platform_asks() -> None:
    """A regime calibration's maps module imports ``scipy.optimize.isotonic_regression``,
    which scipy 1.12 added: the image asks at least the scipy PROTEA asks."""
    image = re.search(r'"scipy>=(\d+)\.(\d+)"', DOCKERFILE.read_text(encoding="utf-8"))
    platform = re.search(
        r'"scipy \(>=(\d+)\.(\d+)', (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    )
    assert image is not None and platform is not None
    floor = tuple(int(part) for part in platform.groups())
    assert tuple(int(part) for part in image.groups()) == floor and floor >= (1, 12)


def test_the_image_pins_the_lightgbm_poetry_lock_pins() -> None:
    """The ranker's booster is fitted on the platform and read in the image by one LightGBM."""
    pinned = re.search(r"^ARG LIGHTGBM_VERSION=(\S+)$", DOCKERFILE.read_text(), re.MULTILINE)
    assert pinned is not None
    lock = (ROOT / "poetry.lock").read_text(encoding="utf-8")
    locked = re.findall(r'^name = "lightgbm"\nversion = "([^"]+)"', lock, re.MULTILINE)
    assert locked == [pinned.group(1)]


def test_the_image_runs_the_verbs_and_declares_its_revision() -> None:
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert 'ENTRYPOINT ["python", "-m", "protea.core.method_runtime"]' in text
    assert "PROTEA_CODE_REVISION=${PROTEA_REVISION}" in text
    assert "PYTHONPATH=/app" in text
    assert "PROTEA_REVISION=${{ github.sha }}" in WORKFLOW.read_text(encoding="utf-8")
    assert "file: apps/method_runtime/Dockerfile" in WORKFLOW.read_text(encoding="utf-8")


def test_the_image_pins_the_torch_poetry_lock_pins() -> None:
    pinned = re.search(r"^ARG TORCH_VERSION=(\S+)$", DOCKERFILE.read_text(), re.MULTILINE)
    assert pinned is not None
    lock = (ROOT / "poetry.lock").read_text(encoding="utf-8")
    locked = re.findall(r'^name = "torch"\nversion = "([^"+]+)', lock, re.MULTILINE)
    assert pinned.group(1) in locked


def test_the_build_script_reads_the_protea_method_pin() -> None:
    script = BUILD.read_text(encoding="utf-8")
    pattern = re.search(r"pin='s/(.+)/\\1/p'", script)
    assert pattern is not None
    done = subprocess.run(
        ["sed", "-n", f"s/{pattern.group(1)}/\\1/p", "pyproject.toml"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert re.fullmatch(r"[0-9a-f]{40}\n", done.stdout)


def _build(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(BUILD), *args], capture_output=True, text=True, timeout=60, check=False
    )


def test_the_build_script_parses() -> None:
    done = subprocess.run(["bash", "-n", str(BUILD)], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr


def test_the_build_script_refuses_a_call_it_does_not_take(tmp_path: Path) -> None:
    usage = _build()
    assert usage.returncode == 2 and "usage:" in usage.stderr
    unknown = _build("no-such-revision-of-this-repository")
    assert unknown.returncode == 2 and "is not a commit" in unknown.stderr
    folder = _build("HEAD", str(tmp_path / "absent"))
    assert folder.returncode == 2 and "does not exist" in folder.stderr
