"""The feature table of the own-annotation ranker: one row per (target, own term), every column documented.

The candidates are the rows the own annotations method writes for a window's targets
(rung 1, :mod:`protea.core.operations.run_own_annotations`): each own term of a target
at t0, with its aspect, the evidence codes of the direct rows that imply it and their
channels. Every feature is a fact of t0, about the term or about the target, so the
table of a window is computed from its t0 side alone and never from its truth; a fit
adds the label, the apply reads the table as it is.

THE CHANNEL SET. The table is computed for a declared set of own channels (the
channels of a protein's non-experimental rows,
:data:`protea.core.operations.run_own_annotations.OWN_CHANNELS`), which the weights
record: every feature that counts annotation rows (the codes and channels behind a
term, the rows that imply it, the direct terms of the aspect, the direct frequency)
counts only the rows of the truth and of those channels. The recipe reads four of the
five (the mirror, ``signature_electronic``, left out); the laboratory read all five.
The candidates must be written under the same channels, so the codes behind a term
and the rows counted agree.

THE COLUMNS (:data:`FEATURES`, in the order a fit gives the trees). The key columns
are ``accession``, ``go_id`` and ``aspect`` (``P``, ``F`` or ``C``); ``aspect``,
``t0_category`` (``NK``, ``LK``, ``PK``) and ``organism`` (an NCBI taxon id) are
categorical, and the model encodes them by the categories its fit declares
(:mod:`protea.core.own_annotation_ranker.apply`); the others are numbers. The
documentation page of rung 9 lists the same columns
(``docs/source/architecture/own-annotation-ranker.rst``), and a test holds the two
together.

Ported from the laboratory's ``ordena_propias.py`` (``tabla``), whose columns the lab
parity check names beside these (``scripts/own_annotation_ranker_lab_parity.py``).
Pure: pyarrow and the standard library.
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal, NamedTuple

import pyarrow as pa

from protea.core.method_runtime.own_annotations import OwnTerm
from protea.core.own_annotation_ranker.coannotation import CoannotationBound

#: The non-experimental evidence codes a term's codes are read against, each one its
#: own indicator (the laboratory's twelve); any other code is ``code_other``.
OWN_EVIDENCE_CODES: tuple[str, ...] = (
    "IEA",
    "IBA",
    "ISS",
    "ISO",
    "ISA",
    "ISM",
    "IGC",
    "RCA",
    "NAS",
    "IKR",
    "IRD",
    "IBD",
)
#: The channels a protein's own non-experimental rows can carry, in the order of
#: ``protea.core.cut_photo.channels.CHANNELS``; each is an indicator of a term.
OWN_CHANNEL_ORDER: tuple[str, ...] = (
    "curated",
    "phylogenetic",
    "orthology_electronic",
    "reviewed_field_electronic",
    "signature_electronic",
)
#: The bit of each channel in a term's ``channel_mask``: one per channel of
#: ``protea.core.cut_photo.channels.CHANNELS``, whose first is the truth.
CHANNEL_BIT: dict[str, int] = {channel: 1 << (i + 1) for i, channel in enumerate(OWN_CHANNEL_ORDER)}

#: The key columns of a table: the target, the term and the term's aspect.
KEY_COLUMNS: tuple[str, ...] = ("accession", "go_id", "aspect")

FeatureKind = Literal["categorical", "indicator", "count", "logarithm", "bound"]


@dataclass(frozen=True)
class Feature:
    """One column the trees read: its name, its kind and what it says."""

    name: str
    kind: FeatureKind
    about: str


def _codes() -> tuple[Feature, ...]:
    return tuple(
        Feature(
            f"code_{code}",
            "indicator",
            f"1 when a direct own row with the evidence code {code} implies the term "
            "(its closure holds it), in the admitted channels.",
        )
        for code in OWN_EVIDENCE_CODES
    )


def _channels() -> tuple[Feature, ...]:
    return tuple(
        Feature(
            f"channel_{channel}",
            "indicator",
            f"1 when a direct own row of the {channel} channel implies the term; always 0 "
            "for a channel the table's channel set leaves out.",
        )
        for channel in OWN_CHANNEL_ORDER
    )


#: Every feature, in the order a fit gives the trees.
FEATURES: tuple[Feature, ...] = (
    Feature(
        "t0_category",
        "categorical",
        "The target's t0 category in the term's aspect (NK, LK or PK), read from its "
        "closed experimental state at t0 (protea.core.t0_category).",
    ),
    Feature("aspect", "categorical", "The term's aspect: P, F or C."),
    Feature(
        "organism",
        "categorical",
        "The target's NCBI taxon at the cut, as the photo of the window's opening cut "
        "records it (cut_photo_member.taxon_id); empty when the photo records none.",
    ),
    *_codes(),
    Feature(
        "code_other",
        "indicator",
        "1 when a direct own row with a code outside the twelve implies the term.",
    ),
    Feature("distinct_codes", "count", "How many distinct evidence codes imply the term."),
    Feature(
        "stated_directly",
        "indicator",
        "1 when the term is itself one of the target's direct own terms, 0 when it is only "
        "implied by one below it.",
    ),
    Feature(
        "supporting_rows",
        "count",
        "How many of the target's own rows imply the term: every direct row in the "
        "admitted channels whose closure under the window's ontology holds it, a row per "
        "annotation statement (one per reference and qualifier).",
    ),
    Feature(
        "experimental_frequency",
        "logarithm",
        "log(1 + n), n the proteins whose closed experimental state at t0 holds the term.",
    ),
    Feature(
        "direct_frequency",
        "logarithm",
        "log(1 + n), n the proteins with a direct row of the term at t0, any evidence code "
        "but ND, NOT rows out, in the truth and the admitted channels.",
    ),
    Feature(
        "ancestors",
        "count",
        "How many terms the term's closure under the window's ontology holds, itself included.",
    ),
    Feature(
        "own_terms_in_aspect",
        "count",
        "How many own terms the target has in the term's aspect: the candidates of the aspect.",
    ),
    Feature(
        "direct_own_terms_in_aspect",
        "count",
        "How many distinct terms the target's direct own rows name in the term's aspect.",
    ),
    Feature(
        "known_terms_in_aspect",
        "count",
        "How many terms the target's closed experimental state at t0 holds in the term's aspect.",
    ),
    Feature(
        "known_terms",
        "count",
        "How many terms the target's closed experimental state at t0 holds, every aspect.",
    ),
    Feature(
        "coannotation_bound",
        "bound",
        "The best 95 % Wilson lower bound of P(term | known term) over the target's known "
        "terms that anchor (protea.core.own_annotation_ranker.coannotation); 0 when none "
        "does.",
    ),
    *_channels(),
)
#: The categorical features, encoded by the categories a fit declares.
CATEGORICAL: tuple[str, ...] = tuple(f.name for f in FEATURES if f.kind == "categorical")
#: Every feature by name.
FEATURE_NAMES: tuple[str, ...] = tuple(f.name for f in FEATURES)


class OwnRowCount(NamedTuple):
    """Direct own rows of a target that share a GO id, a code and a channel, and how many."""

    go_id: str
    code: str
    channel: str | None
    rows: int


@dataclass(frozen=True)
class TargetState:
    """What t0 says of a target: its closed experimental terms by aspect, its categories, its organism."""

    known: Mapping[str, frozenset[str]]
    categories: Mapping[str, str]
    organism: int | None = None

    def known_terms(self) -> frozenset[str]:
        """Every known term, all aspects together."""
        return frozenset().union(*self.known.values()) if self.known else frozenset()


@dataclass
class CutStatistics:
    """What t0 says of a term: its frequencies, its closure, and the co-annotation bound.

    ``parents`` and ``aspect_of`` are the window's ontology (its pivot, which on a
    window of the own-graph frame is t0's), ``universe`` its terms with an aspect. A
    closure is kept once per term.
    """

    parents: Mapping[str, Iterable[str]]
    aspect_of: Mapping[str, str]
    experimental_holders: Mapping[str, int]
    direct_holders: Mapping[str, int]
    coannotation: CoannotationBound
    _closures: dict[str, frozenset[str]] = field(default_factory=dict, repr=False)

    def closure(self, go_id: str) -> frozenset[str]:
        """``go_id`` and every term above it, within the ontology's terms with an aspect."""
        found = self._closures.get(go_id)
        if found is None:
            seen = {go_id}
            stack = [go_id]
            while stack:
                for parent in self.parents.get(stack.pop(), ()):
                    if parent not in seen:
                        seen.add(parent)
                        stack.append(parent)
            found = self._closures[go_id] = frozenset(t for t in seen if t in self.aspect_of)
        return found


def _support(rows: Sequence[OwnRowCount], cut: CutStatistics) -> tuple[Counter[str], set[str]]:
    """How many rows imply each term, and the direct terms (with an aspect) the rows name."""
    support: Counter[str] = Counter()
    direct: set[str] = set()
    for row in rows:
        for term in cut.closure(row.go_id):
            support[term] += row.rows
        if row.go_id in cut.aspect_of:
            direct.add(row.go_id)
    return support, direct


class _Columns:
    """The table's columns as they are filled, one list per column."""

    def __init__(self) -> None:
        self.data: dict[str, list[object]] = defaultdict(list)

    def add(self, **values: object) -> None:
        for name, value in values.items():
            self.data[name].append(value)


def _code_flags(codes: Sequence[str]) -> dict[str, int]:
    held = set(codes)
    flags = {f"code_{code}": int(code in held) for code in OWN_EVIDENCE_CODES}
    flags["code_other"] = int(bool(held - set(OWN_EVIDENCE_CODES)))
    flags["distinct_codes"] = len(held)
    return flags


def _channel_flags(mask: int | None) -> dict[str, int]:
    bits = mask or 0
    return {f"channel_{c}": int(bool(bits & CHANNEL_BIT[c])) for c in OWN_CHANNEL_ORDER}


def _bounds(ordered: Sequence[OwnTerm], known: frozenset[str], cut: CutStatistics) -> list[float]:
    """Each term's co-annotation bound, in the terms' order; 0 for a term the corpus lacks."""
    column = cut.coannotation.column()
    reached = [i for i, term in enumerate(ordered) if term.go_id in column]
    best = cut.coannotation.best(known, [column[ordered[i].go_id] for i in reached])
    bounds = [0.0] * len(ordered)
    for i, value in zip(reached, best, strict=True):
        bounds[i] = float(value)
    return bounds


def _target_rows(
    accession: str,
    terms: Sequence[OwnTerm],
    rows: Sequence[OwnRowCount],
    state: TargetState,
    cut: CutStatistics,
) -> Iterable[dict[str, object]]:
    """The rows of one target, in aspect then GO id order."""
    support, direct = _support(rows, cut)
    candidates_by_aspect = Counter(t.aspect for t in terms)
    direct_by_aspect = Counter(cut.aspect_of[t] for t in direct)
    known_all = state.known_terms()
    ordered = sorted(terms, key=lambda t: (t.aspect, t.go_id))
    bounds = _bounds(ordered, known_all, cut)
    for term, bound in zip(ordered, bounds, strict=True):
        known_here = state.known.get(term.aspect, frozenset())
        yield {
            "accession": accession,
            "go_id": term.go_id,
            "aspect": term.aspect,
            "t0_category": state.categories[term.aspect],
            "organism": state.organism,
            **_code_flags(term.codes),
            "stated_directly": int(term.go_id in direct),
            "supporting_rows": support.get(term.go_id, 0),
            "experimental_frequency": math.log1p(cut.experimental_holders.get(term.go_id, 0)),
            "direct_frequency": math.log1p(cut.direct_holders.get(term.go_id, 0)),
            "ancestors": len(cut.closure(term.go_id)),
            "own_terms_in_aspect": candidates_by_aspect[term.aspect],
            "direct_own_terms_in_aspect": direct_by_aspect.get(term.aspect, 0),
            "known_terms_in_aspect": len(known_here),
            "known_terms": len(known_all),
            "coannotation_bound": bound,
            **_channel_flags(term.channel_mask),
        }


#: The arrow type of each column.
_TYPES: dict[str, pa.DataType] = {
    "accession": pa.string(),
    "go_id": pa.string(),
    "aspect": pa.string(),
    "t0_category": pa.string(),
    "organism": pa.int64(),
    **{f.name: pa.int32() for f in FEATURES if f.kind in ("indicator", "count")},
    **{f.name: pa.float64() for f in FEATURES if f.kind in ("logarithm", "bound")},
}
#: The table's schema: the key columns, then every feature.
SCHEMA = pa.schema(
    [(name, _TYPES[name]) for name in (*KEY_COLUMNS, *(n for n in FEATURE_NAMES if n != "aspect"))]
)


def feature_table(
    candidates: Mapping[str, Sequence[OwnTerm]],
    own_rows: Mapping[str, Sequence[OwnRowCount]],
    states: Mapping[str, TargetState],
    cut: CutStatistics,
) -> pa.Table:
    """The table of every candidate of the targets ``candidates`` names, targets ascending.

    ``own_rows`` holds each target's direct own rows in the admitted channels, and
    ``states`` each target's t0 state; a target without either reads as having none.
    """
    columns = _Columns()
    empty = TargetState(known={}, categories={"P": "NK", "F": "NK", "C": "NK"})
    for accession in sorted(candidates):
        state = states.get(accession, empty)
        for row in _target_rows(
            accession, candidates[accession], own_rows.get(accession, ()), state, cut
        ):
            columns.add(**row)
    return pa.table(
        {name: pa.array(columns.data.get(name, []), _TYPES[name]) for name in SCHEMA.names},
        schema=SCHEMA,
    )


def admitted_channels(channels: Sequence[str] | None) -> tuple[str, ...]:
    """The own channels a table counts: every one when unset, else the listed ones in order."""
    if channels is None:
        return OWN_CHANNEL_ORDER
    unknown = sorted(set(channels) - set(OWN_CHANNEL_ORDER))
    if unknown:
        raise ValueError(f"{unknown} are not channels a protein's own rows carry")
    return tuple(c for c in OWN_CHANNEL_ORDER if c in channels)


def every_channel(channels: Sequence[str]) -> bool:
    """Whether ``channels`` admits every own channel, so no row is filtered by its channel."""
    return tuple(channels) == OWN_CHANNEL_ORDER


__all__ = [
    "CATEGORICAL",
    "CHANNEL_BIT",
    "FEATURES",
    "FEATURE_NAMES",
    "KEY_COLUMNS",
    "OWN_CHANNEL_ORDER",
    "OWN_EVIDENCE_CODES",
    "SCHEMA",
    "CutStatistics",
    "Feature",
    "OwnRowCount",
    "TargetState",
    "admitted_channels",
    "every_channel",
    "feature_table",
]
