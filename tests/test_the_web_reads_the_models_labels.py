"""The web reads the labels of the semantic model's concepts from the model (route question Q29).

``scripts/build_model_labels.py`` writes ``apps/web/messages/model/<locale>.json`` from the
platform's pinned copy: for every concept the model labels in all five locales of the user
interface, its label by concept id. These tests keep the committed files equal to what the
pin gives, and pin what the web relies on: the same keys in every locale, and every rung of
the literature ladder among them.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType

import pytest

from protea.core import semantic_model

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "build_model_labels.py"
FOLDER = ROOT / "apps" / "web" / "messages" / "model"


@pytest.fixture(scope="module")
def builder() -> ModuleType:
    spec = importlib.util.spec_from_file_location("build_model_labels", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _labels(locale: str) -> dict[str, str]:
    data = json.loads((FOLDER / f"{locale}.json").read_text(encoding="utf-8"))
    return {k: v for k, v in data.items() if not k.startswith("_")}


def test_the_committed_files_are_what_the_pin_gives(builder: ModuleType) -> None:
    for locale, text in builder.documents().items():
        assert (FOLDER / f"{locale}.json").read_text(encoding="utf-8") == text, locale


def test_every_locale_holds_the_same_concepts(builder: ModuleType) -> None:
    keys = {locale: list(_labels(locale)) for locale in builder.LOCALES}
    assert all(order == keys["en"] for order in keys.values())


def test_every_rung_is_labelled_in_every_locale_as_the_model_labels_it(
    builder: ModuleType,
) -> None:
    rungs = semantic_model.load().rungs()
    for locale in builder.LOCALES:
        labels = _labels(locale)
        assert [r.id for r in rungs] == list(labels)[: len(rungs)], locale
        for rung in rungs:
            assert labels[rung.id] == rung.labels()[locale], (locale, rung.id)


def test_a_file_names_the_release_it_comes_from(builder: ModuleType) -> None:
    about = json.loads((FOLDER / "en.json").read_text(encoding="utf-8"))["_about"]
    assert semantic_model.read_pin().tag in about
