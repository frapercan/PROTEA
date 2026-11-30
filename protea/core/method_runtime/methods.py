"""The methods this revision's runtime declares, and the files each one's bundle holds.

A declaration is what ``describe`` answers for a method code and what ``build`` checks
a bundle's inputs against: the method's family, whether it explains its predictions,
the device it runs on, and each file its bundle holds, by its path and what it is. A
bundle holds those files and nothing else.

AN IMAGE-RUN METHOD IS A METHOD OF ITS OWN. Its spec's runtime is ``container``, so its
id differs from the native method it reproduces, and its code differs too: the
platform's short name is the code and the instance release, unique among methods
(ADR-D58), so the code that runs a native method's outputs through the image ends in
``-container``. ``check_method_parity`` (route step B2) compares the two sets.

``predict`` is the function the image's ``predict`` verb calls for the method: given
the bundle's folder, verified, and the queries (accession to sequence, in the order of
the query file), it yields one row per (protein, term): the protein, the GO id, its
aspect and the score. Each query's rows depend on that query alone. This revision
declares no predict path yet: route step B2 adds them for rungs 0, 1, 2a and 2b, over
the same pure functions their native operations call.

Standard library only.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from protea.core.method_runtime.contract import BundleRefused

#: One row of a prediction: the protein, the GO id, its aspect and the score.
PredictionRow = tuple[str, str, str, float]
#: A method's predict path: the verified bundle folder and the queries, to its rows.
Predictor = Callable[[Path, Mapping[str, str]], Iterable[PredictionRow]]
#: Where a method runs: on the processor or on the node's card, spelled as an
#: operation's ``resource`` is (``protea.core.operation_spec.Resource``).
Device = Literal["cpu", "gpu"]


@dataclass(frozen=True)
class DeclaredInput:
    """One file of a method's bundle: its path inside the bundle and what it holds."""

    path: str
    about: str


@dataclass(frozen=True)
class MethodDeclaration:
    """What the runtime says about one method code (see the module docstring)."""

    code: str
    family: str
    explains: bool
    device: Device
    inputs: tuple[DeclaredInput, ...]
    predict: Predictor | None = None

    def document(self) -> dict[str, object]:
        """The method's part of the ``describe`` document."""
        return {
            "method": {
                "code": self.code,
                "family": self.family,
                "runtime": "container",
                "explains": self.explains,
            },
            "inputs": [{"path": i.path, "about": i.about} for i in self.inputs],
            "resources": {"device": self.device},
        }


#: Rung 0's bundle: the count table its native operation writes as the set's evidence.
_TERM_FREQUENCY_TABLE = DeclaredInput(
    path="term-frequency.parquet",
    about=(
        "The count table of term frequency at the instance cut, as run_term_frequency "
        "writes it for a window that starts there (the set's evidence artifact): per "
        "counted term its GO id, aspect, proteins, the aspect's denominator and its score. "
        "Every query receives each term that has a score."
    ),
)


def _term_frequency(native_code: str) -> MethodDeclaration:
    """Rung 0 through the image: the native variant's count table, the same vector per query."""
    return MethodDeclaration(
        code=f"{native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=(_TERM_FREQUENCY_TABLE,),
    )


#: Every method this revision's runtime declares, by code.
DECLARED: Mapping[str, MethodDeclaration] = MappingProxyType(
    {
        d.code: d
        for d in (
            _term_frequency("term-frequency-direct-reviewed-experimental"),
            _term_frequency("term-frequency-propagated-reviewed-experimental"),
            _term_frequency("term-frequency-propagated-experimental"),
        )
    }
)


def declaration(code: str) -> MethodDeclaration:
    """The declaration of ``code``, refused when this revision's runtime declares none."""
    found = DECLARED.get(code)
    if found is None:
        raise BundleRefused(
            f"this revision's runtime declares no method {code!r}; it declares {sorted(DECLARED)}"
        )
    return found


__all__ = [
    "DECLARED",
    "DeclaredInput",
    "Device",
    "MethodDeclaration",
    "PredictionRow",
    "Predictor",
    "declaration",
]
