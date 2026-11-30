"""Every image declares the licences of what it contains.

The images used to declare MIT, which is not the repository's licence, and the sparse
search image baked in the weights of Ankh base, which is licensed CC BY-NC-SA 4.0. These
tests read the Dockerfiles and the platform image's workflow as text.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
APP_DOCKERFILES = sorted(p for p in (ROOT / "apps").glob("*/Dockerfile") if p.parent.name != "web")
PLATFORM_LICENCES = "Unlicense AND GPL-3.0-or-later AND LicenseRef-Cambrian-Open-License-Agreement"


def _label(text: str, key: str) -> str | None:
    match = re.search(rf'{re.escape(key)}="([^"]*)"', text)
    return match.group(1) if match else None


@pytest.mark.parametrize("dockerfile", APP_DOCKERFILES, ids=lambda p: p.parent.name)
def test_every_app_image_declares_the_unlicense_and_never_mit(dockerfile: Path) -> None:
    text = dockerfile.read_text()
    assert _label(text, "org.opencontainers.image.licenses") == "Unlicense"
    assert '"MIT"' not in text


def test_the_platform_image_declares_the_evaluator_package_and_ships_its_notice() -> None:
    text = (ROOT / "Dockerfile").read_text()
    assert _label(text, "org.opencontainers.image.licenses") == PLATFORM_LICENCES
    assert "COPY LICENSE NOTICE ./" in text
    notice = (ROOT / "NOTICE").read_text()
    assert "cafaeval-protea" in notice and "version 3 or later" in notice


def test_the_platform_workflow_labels_the_same_licences() -> None:
    """The metadata step would otherwise label the repository's licence alone."""
    workflow = (ROOT / ".github" / "workflows" / "docker.yml").read_text()
    assert f"org.opencontainers.image.licenses={PLATFORM_LICENCES}" in workflow


def test_the_sparse_search_image_does_not_bake_its_backbone() -> None:
    text = (ROOT / "apps" / "lafa_sparse_knn" / "Dockerfile").read_text()
    assert "from_pretrained" not in text and "BAKE_BACKBONE" not in text
    assert "COPY apps/lafa_sparse_knn/backbone.py" in text
    assert "COPY apps/lafa_sparse_knn/NOTICE /app/NOTICE" in text


@pytest.mark.parametrize("app", ["lafa_sparse_knn", "lafa_knn_8plm"])
def test_an_image_that_runs_ankh_names_its_licence_and_attribution(app: str) -> None:
    text = (ROOT / "apps" / app / "Dockerfile").read_text()
    assert _label(text, "io.github.frapercan.protea.backbone.licenses") == "CC-BY-NC-SA-4.0"
    attribution = _label(text, "io.github.frapercan.protea.backbone.attribution") or ""
    assert "arXiv:2301.06568" in attribution and "non-commercial research" in attribution


def test_the_sparse_search_notice_says_derived_results_are_non_commercial() -> None:
    notice = (ROOT / "apps" / "lafa_sparse_knn" / "NOTICE").read_text()
    assert "https://creativecommons.org/licenses/by-nc-sa/4.0/" in notice
    assert "non-commercial research" in notice
    assert notice.isascii()


def test_the_platform_image_carries_the_cambrian_agreement_and_points_to_it() -> None:
    """esm 3.2.1.post1 ships only a table of licences, so the agreement's text is copied
    into the image beside the package's own licence file, and NOTICE names both."""
    assert "COPY licences/ ./licences/" in (ROOT / "Dockerfile").read_text()
    agreement = (ROOT / "licences" / "cambrian-open-license-agreement.txt").read_text()
    assert agreement.startswith("EvolutionaryScale Cambrian Open License Agreement\n")
    assert "Built with ESM" in agreement and "Severability." in agreement
    package = (ROOT / "licences" / "esm-3.2.1.post1-LICENSE.md").read_text()
    assert "Cambrian Open License Agreement" in package
    notice = (ROOT / "NOTICE").read_text()
    for name in (
        "licences/cambrian-open-license-agreement.txt",
        "licences/esm-3.2.1.post1-LICENSE.md",
    ):
        assert name in notice
