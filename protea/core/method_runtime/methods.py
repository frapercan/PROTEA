"""The methods this revision's runtime declares, and the files each one's bundle holds.

A declaration is what ``describe`` answers for a method code and what ``build`` checks
a bundle's inputs against: the method's family, whether it explains its predictions,
the device it runs on, and each file its bundle holds, by its path and what it is. A
bundle holds those files and nothing else.

AN IMAGE-RUN METHOD IS A METHOD OF ITS OWN. Its spec's runtime is ``container``, so its
id differs from the native method it reproduces, and its code differs too: the
platform's short name is the code and the instance release, unique among methods
(ADR-D58), so the code that runs a native method's outputs through the image ends in
``-container``. A declaration names the native code it reproduces (``native_code``),
and ``check_method_parity`` (:mod:`.parity`) compares the two sets.

THE DONORS GO IN THE CODE. A native homology transfer keeps its donors in its set's
receipt, so the ladder's arms that differ only in their donors share one native code at
one cut. Through the image the donors are in the bundle, so each such arm is a method of
its own and needs a code of its own (the author's decision on the ADR-D58 question):
every arm that shares a native code with another arm takes its name in the ladder, which
names its donors, plus ``-container`` (``top-hit-identity-lafa-donors-container``), and
its declaration states those donors (:class:`DeclaredDonors`: the flag rule of the donor
set, none for every member, and the evidence channels admitted). An arm whose native
code no other arm shares keeps the native code plus ``-container``.
:func:`image_declaration` finds the image-run method of a native code and its donors.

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
from dataclasses import dataclass, field
from functools import partial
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
class DeclaredDonors:
    """The donors an image-run arm's code names: the donor set's flag rule and the channels.

    ``any_of`` and ``all_of`` are the flag rule of the donor set (a declared set of the
    photo's members, ``protea.core.cut_photo.members.FlagRule``), both empty for every
    member, that is, no donor set; ``channels`` are the evidence channels the donor
    policy admits. Kept as sets, so two spellings of one rule are one rule.
    """

    any_of: frozenset[str] = field(default_factory=frozenset)
    all_of: frozenset[str] = field(default_factory=frozenset)
    channels: frozenset[str] = field(default_factory=frozenset)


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
    #: The native method code this image-run method reproduces; the code without
    #: ``-container`` when not given.
    native_code: str | None = None
    #: The donors its code names, for an arm that shares its native code with others.
    donors: DeclaredDonors | None = None

    @property
    def reproduces(self) -> str:
        """The native method code this image-run method reproduces."""
        return self.native_code or self.code.removesuffix("-container")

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


def _homology_transfer(
    native_code: str, arm: str | None = None, donors: DeclaredDonors | None = None
) -> MethodDeclaration:
    """Rungs 2a and 2b through the image: the native rule over the gathered hits and donors.

    ``arm`` and ``donors`` name an arm that shares its native code with others: its
    code is the arm's name in the ladder plus ``-container``.
    """
    return MethodDeclaration(
        code=f"{arm or native_code}-container",
        family="explainable-units",
        explains=False,
        device="cpu",
        inputs=_TRANSFER_INPUTS,
        predict=partial(homology_transfer.predict, native_code=native_code),
        memory_gb=8,
        native_code=native_code,
        donors=donors,
    )


#: The truth channel alone, and the five recipe channels (design-final 4.2) in the order of
#: ``protea.core.cut_photo.channels.CHANNELS``: the channels the ladder's homology arms admit.
_TRUTH = frozenset({"truth"})
_RECIPE_CHANNELS: tuple[str, ...] = (
    "truth",
    "curated",
    "phylogenetic",
    "orthology_electronic",
    "reviewed_field_electronic",
)
#: The donor sets of the ladder's homology arms, by their flag rule: LAFA's donors (the
#: reviewed experimental members), and the cumulative breadth levels 1 to 3.
_REVIEWED_EXPERIMENTAL = frozenset({"truth", "superset"})
_LEVELS: dict[int, frozenset[str]] = {
    1: frozenset({"truth"}),
    2: frozenset({"truth", "superset"}),
    3: frozenset({"truth", "superset", "curated"}),
}
#: The S2 rule of the ladder (the bit score and global identity vote, any-aspect denominator).
_S2 = "homology-bits-identity"


def _s2(arm: str, donors: DeclaredDonors) -> MethodDeclaration:
    return _homology_transfer(_S2, f"homology-s2-{arm}", donors)


#: Every method this revision's runtime declares, by code: the native arms of rungs 0,
#: 1, 2a and 2b that the toy windows of the ladder read, each through the image. The arms
#: of the top hit and of S2 differ in their donors, so each is named by them.
DECLARED: Mapping[str, MethodDeclaration] = MappingProxyType(
    {
        d.code: d
        for d in (
            _term_frequency("term-frequency-lafa-direct"),
            _term_frequency("term-frequency-propagated-reviewed-experimental"),
            _term_frequency("term-frequency-propagated-experimental"),
            _own_annotations("own-annotations-nonexp-lafa"),
            _own_annotations("own-annotations-recipe-channels-lafa"),
            _homology_transfer(
                "homology-top-hit",
                "top-hit-identity-lafa-donors",
                DeclaredDonors(all_of=_REVIEWED_EXPERIMENTAL, channels=_TRUTH),
            ),
            _homology_transfer(
                "homology-top-hit",
                "top-hit-identity-cafa5-donors",
                DeclaredDonors(any_of=_LEVELS[1], channels=_TRUTH),
            ),
            _homology_transfer("homology-bits"),
            _s2("level-1-truth", DeclaredDonors(any_of=_LEVELS[1], channels=_TRUTH)),
            *(
                _s2(
                    f"level-{level}-recipe-channels",
                    DeclaredDonors(any_of=_LEVELS[level], channels=frozenset(_RECIPE_CHANNELS)),
                )
                for level in (1, 2, 3)
            ),
            # Level 4, every member: the ladder's arm is homology-s2-toy-recipe, whose name
            # says where it ran, not who donates; named by its donors as its siblings are.
            _s2("level-4-recipe-channels", DeclaredDonors(channels=frozenset(_RECIPE_CHANNELS))),
            *(
                _s2(
                    f"channel-{channel.replace('_', '-')}",
                    DeclaredDonors(channels=frozenset({channel})),
                )
                for channel in _RECIPE_CHANNELS
            ),
            _homology_transfer("homology-bits-identity-same-aspect"),
            _homology_transfer("homology-bits-identity-top-100"),
        )
    }
)


def image_declaration(native_code: str, donors: DeclaredDonors | None) -> MethodDeclaration:
    """The image-run method of a native code and the donors a native set read.

    A native code whose arms differ in their donors has one image-run method per donors
    (the module docstring), and ``donors`` picks it; any other has one, whatever the
    donors. Refused when this revision declares none, or none names these donors.
    """
    candidates = [d for d in DECLARED.values() if d.reproduces == native_code]
    plain = [d for d in candidates if d.donors is None]
    if len(plain) == 1 and len(candidates) == 1:
        return plain[0]
    named = [d for d in candidates if d.donors is not None and d.donors == donors]
    if len(named) != 1:
        raise BundleRefused(
            f"this revision's runtime declares {sorted(d.code for d in candidates)} for the "
            f"native code {native_code!r}, and none of them names the donors {donors}: a code "
            "names its donors when its native code's arms differ in them"
        )
    return named[0]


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
    "DeclaredDonors",
    "DeclaredInput",
    "Device",
    "MethodDeclaration",
    "PredictionRow",
    "Predictor",
    "declaration",
    "image_declaration",
]
