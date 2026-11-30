"""The semantic model of protein function prediction, vendored: one copy and one reader.

PROTEA takes its names from the semantic model of protein function prediction
(``frapercan/protein-function-prediction-semantic-model``): ADR-D67, decision 16,
asks that every new canonical name be accepted by the author, and recorded in the
model, before the code that carries it merges. This package holds the platform's
one copy of the model and this module is the one reader of it.

THE COPY. ``concepts.json`` is the model's concepts at one release tag: the
model's ``data/concepts.yaml`` at that tag, converted to JSON so that any reader,
this module or the web's tests, parses it without YAML. ``pin.json`` is the pin
record: the repository, the tag, the commit the tag names, the model's version,
and for each vendored file the sha256 of its source at the tag and the sha256 of
the copy. ``scripts/sync_semantic_model.py --tag <tag>`` writes both from the tag
and checks the tag's commit; ``scripts/sync_semantic_model.py --check`` and
``tests/test_the_semantic_model_is_vendored.py`` verify them offline.

THE COMPONENT KEY. ``components.json`` beside the copy is generated from it and
from the code's declarations by ``scripts/build_components.py`` (committed, and
``--check`` in CI): every operation and every table with the concept ids it
implements or stores, what stays outside the model, and the family registry's
slugs mapped to the concept they are values of. The concept id is the one key a
component is found by (route question Q30).

WHO READS IT. No operation and no worker: the platform computes the same without
it. The read routes ``GET /components`` and ``GET /ladder``
(:mod:`protea.api.routers.components`) serve the copy and ``components.json``. It
is also read by the check that every operation and every table declares the
concept it implements (:mod:`protea.core.semantic_model.declarations`), by the
documentation's pages generated per concept and per piece
(``docs/source/_ext/semantic_model_pages.py``), and by the tests that keep a
vocabulary of the code equal to the model's (the literature ladder's rungs,
``tests/test_ladder_declaration.py``).
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import Any

__all__ = [
    "CONCEPT_ID",
    "Concept",
    "NameUse",
    "Pin",
    "SemanticModel",
    "VendoredFile",
    "copy_problems",
    "load",
    "load_components",
    "parse_concepts",
    "read_pin",
]

#: The folder that holds the copy and its pin record.
HERE = Path(__file__).resolve().parent
#: The vendored concepts, as JSON.
CONCEPTS_FILE = HERE / "concepts.json"
#: The pin record: the tag, its commit and the sha256 of each vendored file.
PIN_FILE = HERE / "pin.json"
#: The components keyed by concept id, generated from the copy and the declarations.
COMPONENTS_FILE = HERE / "components.json"

#: A concept's identifier: snake_case English, the pattern of the model's schema.
CONCEPT_ID = re.compile(r"^[a-z][a-z0-9]*(_[a-z0-9]+)*$")


@dataclass(frozen=True)
class NameUse:
    """The names one place of the project gives a concept today (the model's ``NameUse``)."""

    where: str
    names: tuple[str, ...]


@dataclass(frozen=True)
class Concept:
    """One card of the model, with the slots PROTEA reads."""

    id: str
    status: str
    label_en: str
    label_es: str
    top_category: str
    definition_en: str
    canonical_name: str | None = None
    values: tuple[str, ...] = ()
    examples: tuple[str, ...] = ()
    external_match: str | None = None
    current_names: tuple[NameUse, ...] = ()
    deprecated_names: tuple[str, ...] = ()
    ladder_order: int | None = None
    ladder_position: str | None = None
    method_family: str | None = None
    label_de: str | None = None
    label_pt: str | None = None
    label_zh: str | None = None

    @property
    def is_rung(self) -> bool:
        """A rung of the literature ladder is a card that carries a ladder order."""
        return self.ladder_order is not None

    def labels(self) -> dict[str, str]:
        """The concept's label in each locale of the user interface the model gives it."""
        found = {
            "en": self.label_en,
            "es": self.label_es,
            "de": self.label_de,
            "pt": self.label_pt,
            "zh": self.label_zh,
        }
        return {locale: label for locale, label in found.items() if label}


@dataclass(frozen=True)
class SemanticModel:
    """The model's version and its concepts by identifier, in the model's order."""

    version: str
    concepts: Mapping[str, Concept]

    def rungs(self) -> tuple[Concept, ...]:
        """The literature ladder: the cards that carry a ladder order, sorted by it."""
        rungs = [c for c in self.concepts.values() if c.ladder_order is not None]
        return tuple(sorted(rungs, key=lambda c: c.ladder_order or 0))

    def family_values(self) -> tuple[str, ...]:
        """The values of the ``method_family`` card: the three method families."""
        card = self.concepts.get("method_family")
        return card.values if card is not None else ()


@dataclass(frozen=True)
class VendoredFile:
    """One vendored file: where it came from, and the sha256 of its source and of the copy."""

    path: str
    source: str
    source_sha256: str
    sha256: str


@dataclass(frozen=True)
class Pin:
    """The pin record of the copy (``pin.json``)."""

    model: str
    repository: str
    tag: str
    commit: str
    version: str
    files: tuple[VendoredFile, ...]


def _strings(value: Any) -> tuple[str, ...]:
    return tuple(str(item) for item in value or ())


def _concept(card: Mapping[str, Any]) -> Concept:
    return Concept(
        id=card["id"],
        status=card["status"],
        label_en=card["label_en"],
        label_es=card["label_es"],
        top_category=card["top_category"],
        definition_en=" ".join(str(card["definition_en"]).split()),
        canonical_name=card.get("canonical_name"),
        values=_strings(card.get("values")),
        examples=_strings(card.get("examples")),
        external_match=card.get("external_match"),
        current_names=tuple(
            NameUse(where=str(use["where"]), names=_strings(use.get("names")))
            for use in card.get("current_names") or ()
        ),
        deprecated_names=_strings(card.get("deprecated_names")),
        ladder_order=card.get("ladder_order"),
        ladder_position=card.get("ladder_position"),
        method_family=card.get("method_family"),
        label_de=card.get("label_de"),
        label_pt=card.get("label_pt"),
        label_zh=card.get("label_zh"),
    )


def parse_concepts(document: Mapping[str, Any]) -> SemanticModel:
    """The model a concepts document holds (the model's ``SemanticModel`` as JSON)."""
    concepts = {card["id"]: _concept(card) for card in document["concepts"]}
    return SemanticModel(version=str(document["version"]), concepts=MappingProxyType(concepts))


def read_pin(path: Path = PIN_FILE) -> Pin:
    """The pin record at ``path``."""
    data = json.loads(path.read_text(encoding="utf-8"))
    return Pin(
        model=data["model"],
        repository=data["repository"],
        tag=data["tag"],
        commit=data["commit"],
        version=data["version"],
        files=tuple(
            VendoredFile(
                path=item["path"],
                source=item["source"],
                source_sha256=item["source_sha256"],
                sha256=item["sha256"],
            )
            for item in data["files"]
        ),
    )


@cache
def load() -> SemanticModel:
    """The vendored model, read once per process."""
    return parse_concepts(json.loads(CONCEPTS_FILE.read_text(encoding="utf-8")))


@cache
def load_components() -> dict[str, Any]:
    """The components document (``components.json``), read once per process."""
    data: dict[str, Any] = json.loads(COMPONENTS_FILE.read_text(encoding="utf-8"))
    return data


def sha256_of(path: Path) -> str:
    """The sha256 of a file's bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def copy_problems(pin_path: Path = PIN_FILE) -> list[str]:
    """Everything that makes the copy beside ``pin_path`` disagree with its pin record.

    Each vendored file must exist and hash to the sha256 the record gives, the tag must
    name the version the record gives (``v0.2.9`` for ``0.2.9``), the commit must be a
    full one, and the concepts must declare that version. Empty when the copy holds.
    """
    pin = read_pin(pin_path)
    folder = pin_path.parent
    problems = []
    if pin.tag != f"v{pin.version}":
        problems.append(f"the tag {pin.tag} does not name the version {pin.version}")
    if not re.fullmatch(r"[0-9a-f]{40}", pin.commit):
        problems.append(f"the commit {pin.commit!r} is not a full commit id")
    for item in pin.files:
        path = folder / item.path
        if not path.is_file():
            problems.append(f"{item.path} is missing")
        elif sha256_of(path) != item.sha256:
            problems.append(f"{item.path} does not hash to the sha256 of the pin record")
    concepts = folder / "concepts.json"
    if concepts.is_file():
        version = str(json.loads(concepts.read_text(encoding="utf-8")).get("version"))
        if version != pin.version:
            problems.append(f"concepts.json declares version {version}, the pin {pin.version}")
    return problems
