"""Whether a method's image-run set is its native set: rows, scores and provenance (ADR-D70).

Before any reading goes through the runtime image, the set a method's image wrote is
held equal to the set its native operation wrote on the same window
(``check_method_parity``). The two are two methods (an image-run method's code is the
native code plus ``-container``), so the comparison is not the method seal's: it reads
the rows themselves, and the facts each set records about where they came from.

THE ROWS, IN THE CONTRACT'S SPELLING. Each side's rows are written as the platform form
writes a prediction file's body (``protein``, ``go_id``, ``aspect`` and the score at nine
significant digits, tab-separated, :func:`protea.core.method_runtime.contract.score_text`)
and sorted by protein and term: one line per pair. The two sides are equal byte for byte
when those lines are, and each side's lines are named by their sha256. A side that gives
a pair twice cannot be written that way and is named for it.

THE PROVENANCE. Both sides must state the same instance release, window, corpus,
ontology snapshot and population (:data:`PARITY_FACTS`); the image side's code must be
one this revision declares for the native side's code (the native code plus
``-container``, or an arm's name when the code names its donors,
:mod:`protea.core.method_runtime.methods`); and the image side's receipt must name the
image digest, the bundle root sha256 and the method id the set names
(:data:`RECEIPT_FACTS`).

A RESTRICTION. Given ``proteins``, both sides are read on those proteins only, and the
population and the window are not compared, since a run on a subset is asked about other
proteins by construction, by a query set rather than the window: this is how a run on a
subset of a window's targets is held equal to the native set restricted to them.

AN EARLIER SPELLING. A method row keeps the code it was written with, and a code renamed
by its content on 2026-11-30 is read under its current name, as every reader reads it
(:mod:`protea.core.earlier_names`): a native set written as ``term-frequency-lafa-direct``
is compared as ``term-frequency-direct-reviewed-experimental``. The reader that builds a
side resolves it (:func:`protea.core.method_parity.side_of`) and keeps the stored spelling
(``earlier_code``); the report states every resolution it compared under
(``earlier_codes``), so the record says which spelling the set holds.

Every difference is named, none is summarised away. Standard library only.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from protea.core.method_runtime.contract import score_text
from protea.core.method_runtime.methods import DECLARED

#: One row of a set: the protein, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]

#: The facts both sides must state alike: where the rows came from.
PARITY_FACTS: tuple[str, ...] = (
    "instance_release",
    "evaluation_set_id",
    "annotation_set_id",
    "ontology_snapshot_id",
    "population",
)
#: The facts a restricted comparison leaves out: who was asked, and through which window.
RESTRICTED_FACTS: frozenset[str] = frozenset({"evaluation_set_id", "population"})
#: The facts an image-run set's receipt must name.
RECEIPT_FACTS: tuple[str, ...] = ("image_digest", "bundle_sha256", "method_id")
#: The suffix an image-run method's code adds to the native method's code.
IMAGE_CODE_SUFFIX = "-container"

#: The kinds of difference, in the order a report lists them.
DIFFERENCE_KINDS: tuple[str, ...] = (
    "code",
    "fact",
    "receipt",
    "repeated",
    "only_in_native",
    "only_in_image",
    "aspect",
    "score",
)

_SHA256 = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class ParitySide:
    """One set as the comparison reads it: its method, its rows, its facts and its receipt.

    ``facts`` holds the values of :data:`PARITY_FACTS` (a missing one reads as None);
    ``receipt`` the image side's :data:`RECEIPT_FACTS`; ``method_id`` the method the
    set names. ``earlier_code`` is the spelling the set's method row stores when its code
    was renamed by its content, ``method_code`` then being the current code it reads as;
    None when the stored code is current.
    """

    method_code: str
    method_id: str
    rows: tuple[Row, ...]
    facts: Mapping[str, Any] = field(default_factory=dict)
    receipt: Mapping[str, Any] = field(default_factory=dict)
    earlier_code: str | None = None


@dataclass(frozen=True)
class ParityDifference:
    """One difference: its kind, what it is about, and each side's value."""

    kind: str
    about: str
    native: str | None
    image: str | None

    def document(self) -> dict[str, str | None]:
        return {"kind": self.kind, "about": self.about, "native": self.native, "image": self.image}


@dataclass(frozen=True)
class ParityReport:
    """What the comparison found: each side's lines and their sha256, and every difference.

    ``earlier_codes`` names each side whose stored code was read under its current name:
    the side, and its ``earlier`` and ``current`` spellings. A resolution is not a
    difference; it is stated so the record says which spelling the set holds.
    """

    lines: Mapping[str, int]
    sha256: Mapping[str, str]
    differences: tuple[ParityDifference, ...]
    restricted_to: int | None = None
    earlier_codes: Mapping[str, Mapping[str, str]] = field(
        default_factory=lambda: MappingProxyType({})
    )

    @property
    def equal(self) -> bool:
        return not self.differences

    def counts(self) -> dict[str, int]:
        """How many differences of each kind, in the order of :data:`DIFFERENCE_KINDS`."""
        found = Counter(d.kind for d in self.differences)
        return {kind: found[kind] for kind in DIFFERENCE_KINDS if found[kind]}

    def document(self) -> dict[str, Any]:
        """The report as a record: what a parity record cites."""
        return {
            "equal": self.equal,
            "lines": dict(self.lines),
            "sha256": dict(self.sha256),
            "restricted_to": self.restricted_to,
            "earlier_codes": {side: dict(codes) for side, codes in self.earlier_codes.items()},
            "differences": self.counts(),
            "listed": [d.document() for d in self.differences],
        }


def canonical_line(row: Row) -> str:
    """A row as the platform form's prediction file writes it, without the header."""
    protein, go_id, aspect, score = row
    return f"{protein}\t{go_id}\t{aspect}\t{score_text(score)}\n"


#: A side's rows by (protein, GO id).
Keyed = dict[tuple[str, str], Row]


def _keyed(rows: Iterable[Row], proteins: Collection[str] | None) -> tuple[Keyed, list[str]]:
    """The rows by (protein, GO id), and the pairs given more than once."""
    keyed: Keyed = {}
    repeated: list[str] = []
    for row in rows:
        if proteins is not None and row[0] not in proteins:
            continue
        key = (row[0], row[1])
        if key in keyed:
            repeated.append(f"{row[0]} {row[1]}")
        keyed[key] = row
    return keyed, repeated


def canonical_sha256(rows: Iterable[Row], proteins: Collection[str] | None = None) -> str:
    """The sha256 of the rows' lines, sorted by protein and term (see the module docstring)."""
    keyed, _ = _keyed(rows, proteins)
    digest = hashlib.sha256()
    for key in sorted(keyed):
        digest.update(canonical_line(keyed[key]).encode())
    return digest.hexdigest()


def _text(value: Any) -> str | None:
    return None if value is None else str(value)


def _reproduces(image_code: str) -> str | None:
    """The native code an image-run code reproduces, as this revision declares it."""
    declared = DECLARED.get(image_code)
    return None if declared is None else declared.reproduces


def _provenance(native: ParitySide, image: ParitySide, restricted: bool) -> list[ParityDifference]:
    found: list[ParityDifference] = []
    if _reproduces(image.method_code) != native.method_code:
        found.append(
            ParityDifference(
                "code", "the image-run method's code", native.method_code, image.method_code
            )
        )
    for fact in PARITY_FACTS:
        if restricted and fact in RESTRICTED_FACTS:
            continue
        mine, theirs = _text(native.facts.get(fact)), _text(image.facts.get(fact))
        if mine is None or mine != theirs:
            found.append(ParityDifference("fact", fact, mine, theirs))
    return found


def _receipt(image: ParitySide) -> list[ParityDifference]:
    """Each receipt fact the image side does not name, or names wrongly."""
    found: list[ParityDifference] = []
    digest = _text(image.receipt.get("image_digest"))
    if not digest:
        found.append(ParityDifference("receipt", "image_digest", None, digest))
    root = _text(image.receipt.get("bundle_sha256"))
    if root is None or not _SHA256.fullmatch(root):
        found.append(ParityDifference("receipt", "bundle_sha256", None, root))
    named = _text(image.receipt.get("method_id"))
    try:
        same = named is not None and uuid.UUID(named) == uuid.UUID(image.method_id)
    except ValueError:
        same = False
    if not same:
        found.append(ParityDifference("receipt", "method_id", image.method_id, named))
    return found


def _rows(native: Keyed, image: Keyed) -> list[ParityDifference]:
    found: list[ParityDifference] = []
    for key in sorted(native.keys() | image.keys()):
        about = f"{key[0]} {key[1]}"
        mine, theirs = native.get(key), image.get(key)
        if mine is None and theirs is not None:
            found.append(ParityDifference("only_in_image", about, None, canonical_line(theirs)))
        elif theirs is None and mine is not None:
            found.append(ParityDifference("only_in_native", about, canonical_line(mine), None))
        elif mine is not None and theirs is not None:
            if mine[2] != theirs[2]:
                found.append(ParityDifference("aspect", about, mine[2], theirs[2]))
            if score_text(mine[3]) != score_text(theirs[3]):
                found.append(
                    ParityDifference("score", about, score_text(mine[3]), score_text(theirs[3]))
                )
    return found


def check_method_parity(
    native: ParitySide, image: ParitySide, *, proteins: Collection[str] | None = None
) -> ParityReport:
    """Hold an image-run set equal to the native set it reproduces; name every difference.

    See the module docstring. ``proteins`` restricts both sides to those proteins and
    leaves the population and the window out of the facts compared.
    """
    wanted = None if proteins is None else frozenset(proteins)
    mine, mine_twice = _keyed(native.rows, wanted)
    theirs, theirs_twice = _keyed(image.rows, wanted)
    differences = _provenance(native, image, wanted is not None)
    differences += _receipt(image)
    differences += [ParityDifference("repeated", pair, pair, None) for pair in mine_twice]
    differences += [ParityDifference("repeated", pair, None, pair) for pair in theirs_twice]
    differences += _rows(mine, theirs)
    order = {kind: i for i, kind in enumerate(DIFFERENCE_KINDS)}
    earlier = {
        name: MappingProxyType({"earlier": side.earlier_code, "current": side.method_code})
        for name, side in (("native", native), ("image", image))
        if side.earlier_code is not None
    }
    return ParityReport(
        lines=MappingProxyType({"native": len(mine), "image": len(theirs)}),
        sha256=MappingProxyType(
            {
                "native": canonical_sha256(mine.values()),
                "image": canonical_sha256(theirs.values()),
            }
        ),
        differences=tuple(sorted(differences, key=lambda d: (order[d.kind], d.about))),
        restricted_to=None if wanted is None else len(wanted),
        earlier_codes=MappingProxyType(earlier),
    )


__all__ = [
    "DIFFERENCE_KINDS",
    "IMAGE_CODE_SUFFIX",
    "PARITY_FACTS",
    "RECEIPT_FACTS",
    "RESTRICTED_FACTS",
    "ParityDifference",
    "ParityReport",
    "ParitySide",
    "Row",
    "canonical_line",
    "canonical_sha256",
    "check_method_parity",
]
