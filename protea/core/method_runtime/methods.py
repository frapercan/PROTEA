"""The methods this revision's runtime declares, and the files each one's bundle holds.

A declaration is what ``describe`` answers for a method code and what ``build`` checks
a bundle's inputs against: the method's family, whether it explains its predictions,
the device it runs on, and each file its bundle holds, by its path and what it is. A
bundle holds those files and nothing else.

AN IMAGE-RUN METHOD IS A METHOD OF ITS OWN. Its spec's runtime is ``container``, so its
id differs from the native method it reproduces, and its code differs too: the
platform's short name is the code and the instance release, unique among methods
(ADR-D58), so the code that runs a native method's outputs through the image ends in
``-container``. ``check_method_parity`` (:mod:`.parity`) compares the two sets.

``predict`` is the function the image's ``predict`` verb calls for the method: given
the bundle's folder, verified, and the queries (accession to sequence, in the order of
the query file), it yields one row per (protein, term): the protein, the GO id, its
aspect and the score. Each query's rows depend on that query alone. Each method's
predict path reads its bundle's files and calls the one apply its native operation
calls (route step B2): term frequency's vector (:mod:`.term_frequency`), a target's own
annotations (:mod:`.own_annotations`), and the homology transfer's votes
(:mod:`.homology_transfer`).

THE RESOURCES a method declares are what ``run_method`` gives its container: the
device, the memory ceiling, and on the card the free memory it waits for. They are
ceilings set per method, to be replaced by the peaks a run measures.

Standard library only, but for the predict paths' parquet files (pyarrow, which the
image installs).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from protea.core.method_runtime import homology_transfer, own_annotations, term_frequency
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
    #: The container's memory ceiling, in GB.
    memory_gb: int = 4
    #: On the card, the free memory the run waits for, in MiB; None on the processor.
    min_free_card_mib: int | None = None

    def resources(self) -> dict[str, object]:
        """The ``resources`` block of the ``describe`` document."""
        found: dict[str, object] = {"device": self.device, "memory_gb": self.memory_gb}
        if self.min_free_card_mib is not None:
            found["min_free_card_mib"] = self.min_free_card_mib
        return found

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
            "resources": self.resources(),
        }


#: Rung 0's bundle: the count table its native operation writes as the set's evidence.
_TERM_FREQUENCY_TABLE = DeclaredInput(
    path=term_frequency.COUNT_TABLE,
    about=(
        "The count table of term frequency at the instance cut, as run_term_frequency "
        "writes it for a window that starts there (the set's evidence artifact): per "
        "counted term its GO id, aspect, proteins, the aspect's denominator and its score. "
        "Every query receives each term that has a score."
    ),
)

#: Rung 1's bundle: the targets' own terms, as its native operation writes them.
_OWN_TERMS_TABLE = DeclaredInput(
    path=own_annotations.OWN_TERMS_TABLE,
    about=(
        "Per target of the window the bundle was built for, every term run_own_annotations "
        "writes for it (its reconciled own non-experimental terms at t0 in the admitted "
        "channels, roots, denials and terms the window's pivot lacks out), with its aspect, "
        "the codes of the direct annotations that imply it and its channel mask. A query "
        "receives its own terms, each scored 1; a query the table does not name, none."
    ),
)

#: Rungs 2a and 2b's bundle: what the native operation gathers at the cut for its targets.
_TRANSFER_INPUTS = (
    DeclaredInput(
        path=homology_transfer.RULE_FILE,
        about=(
            "The rule and its variants (rule, identity, denominator, multiplicity, hit_cap), "
            "the self exclusion and, as a record, the donor policy the donors were admitted by."
        ),
    ),
    DeclaredInput(
        path=homology_transfer.HITS_FILE,
        about=(
            "Each target sequence's hits of the cut's homology table, the first hit_cap by "
            "bit score when the rule caps them: query and target md5, fident, alnlen, evalue "
            "and bits."
        ),
    ),
    DeclaredInput(
        path=homology_transfer.DONORS_FILE,
        about=(
            "Each admitted donor's state at t0 by the sequence it donates through: md5, "
            "accession, GO id and aspect, roots out; a donor with no state is not listed."
        ),
    ),
    DeclaredInput(
        path=homology_transfer.SEQUENCES_FILE,
        about=(
            "Per sequence the transfer reads, its length when the rule reads global identity "
            "and its self score when the rule weighs by bit score."
        ),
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
        predict=term_frequency.predict,
        memory_gb=4,
    )


def _own_annotations(native_code: str) -> MethodDeclaration:
    """Rung 1 through the image: the targets' own terms, read by accession."""
    return MethodDeclaration(
        code=f"{native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=(_OWN_TERMS_TABLE,),
        predict=own_annotations.predict,
        memory_gb=4,
    )


def _homology_transfer(native_code: str) -> MethodDeclaration:
    """Rungs 2a and 2b through the image: the native rule over the gathered hits and donors."""
    return MethodDeclaration(
        code=f"{native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=_TRANSFER_INPUTS,
        predict=homology_transfer.predict,
        memory_gb=8,
    )


#: Every method this revision's runtime declares, by code: the native arms of rungs 0,
#: 1, 2a and 2b that the toy windows of the ladder read, each through the image.
DECLARED: Mapping[str, MethodDeclaration] = MappingProxyType(
    {
        d.code: d
        for d in (
            _term_frequency("term-frequency-lafa-direct"),
            _term_frequency("term-frequency-propagated-reviewed-experimental"),
            _term_frequency("term-frequency-propagated-experimental"),
            _own_annotations("own-annotations-nonexp-lafa"),
            _own_annotations("own-annotations-recipe-channels-lafa"),
            _homology_transfer("homology-top-hit"),
            _homology_transfer("homology-bits"),
            _homology_transfer("homology-bits-identity"),
            _homology_transfer("homology-bits-identity-same-aspect"),
            _homology_transfer("homology-bits-identity-top-100"),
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
