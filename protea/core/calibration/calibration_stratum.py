"""The calibration stratum: the unit in which regime calibration fits one map.

A stratum is a point on five keys, the names a fit's ``strata`` declares:

- ``cell``: the t0 category (:mod:`protea.core.t0_category`, from the window's t0
  side alone, never the evaluator's category) by aspect, spelled as an evaluator
  cell (``"PK:BPO"``);
- ``source``: the sub-source's label, which never merges;
- ``channel``: the sub-source's evidence channel (ADR-D59), or the label of its
  admitted channel set for a source not split by channel;
- ``route``: the best donor's admission route at the window's opening photo
  (:data:`protea.core.cut_photo.members.ADMISSION_ROUTES`), the target's own
  route for its own annotations, and :data:`NO_ROUTE` for a source without donors;
- ``identity_band``: the band of :class:`protea.core.strata.HomologyBand`, from
  the best donor's identity (a twin at 100), or the target's placement band for a
  source without donors.

A key the fit does not declare is held at :data:`UNDECLARED` for every row, so it
splits nothing. The cell is always declared, since the declared threshold is per
cell; the source is always a key, since sources never merge.

The orders the merges walk are fixed here: the bands along
:data:`BAND_ORDER` (no homolog first, then by identity), and the categories along
:data:`CATEGORY_ORDER` for the last-resort merge of a stratum without a positive or
a negative row.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import NamedTuple

from protea.core.domain.aspect import Aspect
from protea.core.domain.category import Category
from protea.core.domain.cell import cell_key
from protea.core.strata import HomologyBand, homology_band_for

#: The keys a fit's ``strata`` may name, in the order the key is written.
STRATUM_KEYS: tuple[str, ...] = ("cell", "source", "channel", "route", "identity_band")

#: The categories in the order a degenerate stratum merges along: no, limited, partial.
CATEGORY_ORDER: tuple[str, ...] = ("NK", "LK", "PK")

#: The identity bands in the order adjacent bands merge along.
BAND_ORDER: tuple[str, ...] = tuple(band.value for band in HomologyBand)

#: The route of a row with no donor and no admission of its own. Not ``none``, which is
#: the identity band of a target without a homolog.
NO_ROUTE = "no_donor"

#: The value of a key the fit does not declare.
UNDECLARED = "*"

#: The two source kinds with a donor behind each row, named once: the homology vote's
#: and the nearest neighbour's (B40), which the identity gate's comparators read.
HOMOLOGY_VOTE = "homology_vote"
NEAREST_NEIGHBOUR = "nearest_neighbour"

#: The source kinds whose rows have a donor behind them.
DONOR_KINDS: frozenset[str] = frozenset({HOMOLOGY_VOTE, NEAREST_NEIGHBOUR})

#: The source kinds a fit reads (B40), each with what stands for its donor.
SOURCE_KINDS: tuple[str, ...] = (
    "own_annotations",
    HOMOLOGY_VOTE,
    NEAREST_NEIGHBOUR,
    "prior",
    "own_annotations_ranked",
    "supervised_head",
    "count_map",
    "co_annotation",
    "world_model",
)


class StratumKey(NamedTuple):
    """One stratum: the cell (category and aspect), the source and the three finer keys."""

    category: str
    aspect: str
    source: str
    channel: str
    route: str
    band: str

    @property
    def cell(self) -> str:
        """The evaluator cell this stratum's rows are read in, ``"<category>:<aspect>"``."""
        return cell_of(self.category, self.aspect)

    def text(self) -> str:
        """The key as one line: ``cell|source|channel|route|band``."""
        return "|".join((self.cell, self.source, self.channel, self.route, self.band))

    @classmethod
    def from_text(cls, text: str) -> StratumKey:
        """The key :meth:`text` wrote."""
        cell, source, channel, route, band = text.split("|")
        category, aspect = cell.split(":")
        return cls(category, aspect, source, channel, route, band)

    def with_category(self, category: str) -> StratumKey:
        return self._replace(category=category)


def cell_of(category: Category | str, aspect: Aspect | str) -> str:
    """The evaluator cell of a category and an aspect (code or three-letter code), as ``cell_key`` spells it."""
    code = category.code if isinstance(category, Category) else str(category)
    three_letter_code = (
        aspect.three_letter_code
        if isinstance(aspect, Aspect)
        else _THREE_LETTER_CODE.get(str(aspect), str(aspect))
    )
    return cell_key(code, three_letter_code)


#: An aspect's single-character code to its three-letter code.
_THREE_LETTER_CODE: dict[str, str] = {a.code: a.three_letter_code for a in Aspect}


def band_of(identity_percent: float | None, *, twin: bool = False) -> str:
    """The identity band of a best donor: a twin at 100, no donor or no hit ``none``."""
    if twin:
        return HomologyBand.NEAR_IDENTICAL.value
    return homology_band_for(identity_percent).value


def validate_strata(strata: Sequence[str]) -> tuple[str, ...]:
    """The declared keys, checked: known, each once, the cell among them."""
    unknown = sorted(set(strata) - set(STRATUM_KEYS))
    if unknown:
        raise ValueError(f"strata names {unknown}; the keys are {list(STRATUM_KEYS)}")
    if len(set(strata)) != len(strata):
        raise ValueError(f"strata lists a key twice: {list(strata)}")
    if "cell" not in strata:
        raise ValueError(
            "strata must name the cell: the declared threshold is per cell, and a map that "
            "pooled the cells would declare it on scores calibrated across them"
        )
    return tuple(key for key in STRATUM_KEYS if key in strata)


def declared(key: StratumKey, strata: Sequence[str]) -> StratumKey:
    """``key`` with every key the fit does not declare held at :data:`UNDECLARED`."""
    return StratumKey(
        key.category,
        key.aspect,
        key.source,
        key.channel if "channel" in strata else UNDECLARED,
        key.route if "route" in strata else UNDECLARED,
        key.band if "identity_band" in strata else UNDECLARED,
    )


#: The categories a degenerate stratum of each category merges toward, in order (the
#: author's rule, 2026-11-29): no knowledge toward limited; limited toward no knowledge
#: first, since the two share "nothing known in this aspect", then toward partial;
#: partial toward limited. A stratum no rule can merge is refused.
MERGE_DIRECTIONS: dict[str, tuple[str, ...]] = {
    "NK": ("LK",),
    "LK": ("NK", "PK"),
    "PK": ("LK",),
}


def adjacent_categories(category: str) -> tuple[str, ...]:
    """The categories a degenerate stratum of ``category`` merges toward, in order."""
    if category not in MERGE_DIRECTIONS:
        raise ValueError(f"{category!r} is not a knowledge category of {list(CATEGORY_ORDER)}")
    return MERGE_DIRECTIONS[category]


__all__ = [
    "BAND_ORDER",
    "CATEGORY_ORDER",
    "DONOR_KINDS",
    "HOMOLOGY_VOTE",
    "MERGE_DIRECTIONS",
    "NEAREST_NEIGHBOUR",
    "NO_ROUTE",
    "SOURCE_KINDS",
    "STRATUM_KEYS",
    "UNDECLARED",
    "StratumKey",
    "adjacent_categories",
    "band_of",
    "cell_of",
    "declared",
    "validate_strata",
]
