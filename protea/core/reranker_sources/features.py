"""The source families of the contract: what a window's stored sources hold about each candidate.

The trees over the sources (rung 11a) rerank each candidate (protein, GO term) of a
window from what a declared stack of sub-sources stored about it. A sub-source is a
calibrated source, split from its source by evidence channel or by declaration; each
belongs to one of the contract's sources (:data:`SOURCES`), the suffix of the columns
it fills. This module computes the 57 columns of the contract's nine source families
(:data:`~protea.core.reranker_sources.columns.SOURCE_FEATURE_FAMILIES`) from those readings, one batch of candidates at a
time, and reads nothing itself: the export over a window's stored sources gathers
each sub-source's calibrated probability (on a fitting window its out-of-fold one, on
the window the trees are applied to its calibrated set's), its raw score, its channel
masks, the homology vote's evidence and the donors' admission, and hands them here as
:class:`SourceRows`. The retrieval-path research-dataset export does not run it: its
records carry every source column at NaN (declared absent, ADR-D45).

The rules, as each column's ``FeatureDoc`` states them in the contract:

- ``calibrated_<source>``: the largest calibrated probability among the source's
  sub-sources that propose the candidate; 0 when the source is in the stack and none
  does; NaN when the stack has no such source. ``raw_<source>`` is the raw score of
  the sub-source that probability came from (the first in the stack's declared order on
  a tie), NaN when none proposes; ``present_<source>`` is 1, 0 or NaN in the same three
  cases. ``sources_proposing`` counts the sources with a proposing sub-source.
- The channel columns read only the recipe's channels (:data:`CHANNELS_READ`): a
  sub-source that reads one channel supports the candidate through it; one that reads
  several (:data:`SEVERAL_CHANNELS`) through the channels its per-row mask records,
  or through ``recipe_channels`` when it records none. ``channel_<source>`` is the
  first channel, in the evidence-channel order, of the winning sub-source's;
  ``channels_proposing_<source>`` counts the distinct ones over every proposing
  sub-source of the source.
- The homology columns read the evidence row of the winning homology-vote sub-source.
- ``donor_route`` and ``donor_identity_band`` read the donor sub-source (a homology vote
  or a nearest neighbour) with the largest calibrated probability; with none, the
  route is ``no_donor`` and the band the protein's placement band.
- ``maximum_calibrated``, ``maximum_winner`` and ``maximum_runner_up`` are the
  calibrated maximum over every sub-source before any recalibration, the source it
  came from and the largest probability of the other proposing sub-sources.
- ``information_accretion`` is the term's, from the window's table (0 for a term it
  does not hold).

Every numeric column comes back as float64 and every categorical one as an object
array of strings, ``None`` where the column is missing.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields

import numpy as np

from protea.core.calibration.calibration_stratum import NO_ROUTE
from protea.core.cut_photo.channels import CHANNELS, RECIPE_CHANNELS
from protea.core.cut_photo.members import ADMISSION_ROUTES
from protea.core.reranker_sources.columns import SOURCE_FEATURE_COLUMNS, SOURCES
from protea.core.strata import HomologyBand

#: The sources whose channel the ``source_channels`` family reads.
CHANNEL_SOURCES: tuple[str, ...] = ("own_annotations", "homology_vote", "neighbor")

#: The sources with a donor behind each row: their best donor is the candidate's donor.
DONOR_SOURCES: frozenset[str] = frozenset({"homology_vote", "neighbor"})

#: The channel a sub-source that reads several channels declares.
SEVERAL_CHANNELS = "recipe_channels"

#: The channels the channel columns read, in the order the first of several is taken.
CHANNELS_READ: tuple[str, ...] = tuple(c for c in CHANNELS if c in RECIPE_CHANNELS)

#: Bit ``i`` of a channel mask is ``CHANNELS[i]``, as the own annotations record it.
_READ_BITS = sum(1 << CHANNELS.index(c) for c in CHANNELS_READ)
#: The bit that stands for ``recipe_channels`` in a row's union of channels.
_SEVERAL_BIT = 1 << len(CHANNELS)

#: The admission routes a donor can carry, and ``no_donor``: the codes of a route column.
ROUTES: tuple[str, ...] = (*ADMISSION_ROUTES.values(), NO_ROUTE)
#: The identity bands: the codes of a band column.
BANDS: tuple[str, ...] = tuple(band.value for band in HomologyBand)

#: The decimal logarithm an e-value below ``1e-300``, zero or a twin's, reads.
LOG10_EVALUE_FLOOR = -300.0


class SourceRowsRefused(ValueError):
    """The readings handed in cannot be a window's candidates: the reason is the message."""


@dataclass(frozen=True)
class SubSource:
    """One sub-source of a stack: its label, the source it belongs to, the channel it reads.

    ``channel`` is one evidence channel, or :data:`SEVERAL_CHANNELS` for a sub-source
    that reads several (its rows may then record which, in
    :attr:`SourceRows.channel_masks`).
    """

    label: str
    source: str
    channel: str


@dataclass(frozen=True)
class HomologyColumns:
    """A homology-vote sub-source's evidence for each candidate row, NaN where it has none.

    The best voter's local identity (MMseqs2's ``fident``) and global identity
    (``nident / max(qlen, slen)``), its bit score and e-value, whether it is a twin
    (1 or 0), the protein's total vote weight and the voters carrying the term.
    """

    identity_local: np.ndarray
    identity_global: np.ndarray
    bits: np.ndarray
    evalue: np.ndarray
    twin: np.ndarray
    total_weight: np.ndarray
    hits_carrying: np.ndarray


@dataclass(frozen=True)
class DonorColumns:
    """A donor sub-source's best donor for each candidate row, as codes; -1 where none.

    ``route`` indexes :data:`ROUTES` and ``band`` :data:`BANDS`.
    """

    route: np.ndarray
    band: np.ndarray


@dataclass(frozen=True)
class SourceRows:
    """A batch of a window's candidates and what each sub-source stored about them.

    Row ``i`` is one candidate; column ``j`` of the matrices is ``sub_sources[j]``, in
    the stack's declared order. ``calibrated`` and ``raw`` are read only where
    ``proposed`` holds. The per-sub-source mappings are keyed by label:
    ``channel_masks`` for sub-sources that read several channels and record which per
    row (bit ``i`` is ``CHANNELS[i]``), ``homology`` for every homology-vote sub-source
    and ``donors`` for every donor sub-source. ``placement_band`` is each row's
    protein's placement band, as a code into :data:`BANDS`, and
    ``information_accretion`` each row's term's.
    """

    sub_sources: tuple[SubSource, ...]
    calibrated: np.ndarray
    proposed: np.ndarray
    raw: np.ndarray
    placement_band: np.ndarray
    information_accretion: np.ndarray
    channel_masks: Mapping[str, np.ndarray] = field(default_factory=dict)
    homology: Mapping[str, HomologyColumns] = field(default_factory=dict)
    donors: Mapping[str, DonorColumns] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _check(self)

    @property
    def n(self) -> int:
        """The number of candidates in the batch."""
        return int(self.proposed.shape[0])


def _check(rows: SourceRows) -> None:
    """Refuse readings that cannot be a batch of a window's candidates."""
    labels = [s.label for s in rows.sub_sources]
    if len(set(labels)) != len(labels):
        raise SourceRowsRefused(f"a label names two sub-sources: {labels}")
    for s in rows.sub_sources:
        if s.source not in SOURCES:
            raise SourceRowsRefused(f"{s.label}: source {s.source!r} is not one of {SOURCES}")
        if s.channel != SEVERAL_CHANNELS and s.channel not in CHANNELS:
            raise SourceRowsRefused(f"{s.label}: channel {s.channel!r} is not a channel")
    n, m = rows.proposed.shape if rows.proposed.ndim == 2 else (-1, -1)
    if m != len(rows.sub_sources):
        raise SourceRowsRefused(
            f"the matrices have {m} columns for {len(rows.sub_sources)} sub-sources"
        )
    for name in ("calibrated", "raw"):
        if getattr(rows, name).shape != (n, m):
            raise SourceRowsRefused(f"{name} is {getattr(rows, name).shape}, not {(n, m)}")
    for name in ("placement_band", "information_accretion"):
        if getattr(rows, name).shape != (n,):
            raise SourceRowsRefused(f"{name} has {getattr(rows, name).shape}, not ({n},)")
    if rows.proposed.dtype != np.bool_:
        raise SourceRowsRefused(f"proposed is {rows.proposed.dtype}, not bool")
    if n and not rows.proposed.any(axis=1).all():
        raise SourceRowsRefused("a candidate no sub-source proposes is not a candidate")
    per_label: list[tuple[str, str, np.ndarray]] = [
        (label, "channel mask", mask) for label, mask in rows.channel_masks.items()
    ]
    for label, evidence in rows.homology.items():
        per_label += [(label, f.name, getattr(evidence, f.name)) for f in fields(evidence)]
    for label, donors in rows.donors.items():
        per_label += [(label, "route", donors.route), (label, "band", donors.band)]
    for label, name, values in per_label:
        if np.shape(values) != (n,):
            raise SourceRowsRefused(f"{label}: {name} has {np.shape(values)}, not ({n},)")
    by_label = {s.label: s for s in rows.sub_sources}
    for label in rows.channel_masks:
        if label not in by_label or by_label[label].channel != SEVERAL_CHANNELS:
            raise SourceRowsRefused(f"{label}: only a sub-source of several channels has masks")
    for label in rows.homology:
        if label not in by_label or by_label[label].source != "homology_vote":
            raise SourceRowsRefused(f"{label}: only a homology-vote sub-source has evidence")
    for s in rows.sub_sources:
        if s.source == "homology_vote" and s.label not in rows.homology:
            raise SourceRowsRefused(f"{s.label}: a homology-vote sub-source needs its evidence")
        if s.source in DONOR_SOURCES and s.label not in rows.donors:
            raise SourceRowsRefused(f"{s.label}: a donor sub-source needs its donors")


def _winner(
    calibrated: np.ndarray, proposed: np.ndarray, columns: Sequence[int]
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Among ``columns``: whether any proposes each row, the winning column, its probability.

    The winner is the proposing column with the largest probability, the first in
    ``columns``' order on a tie; where none proposes, the winner is ``columns[0]`` and the
    probability 0.
    """
    cols = np.asarray(columns, dtype=np.int64)
    held = proposed[:, cols]
    scores = np.where(held, calibrated[:, cols], -np.inf)
    best = np.argmax(scores, axis=1)
    rows = np.arange(proposed.shape[0])
    anyone = np.asarray(held.any(axis=1), dtype=bool)
    probability = np.where(anyone, scores[rows, best], 0.0)
    return anyone, cols[best], probability


def _channel_bits(rows: SourceRows, column: int) -> np.ndarray:
    """The channels read through which sub-source ``column`` supports each row, as bits."""
    sub = rows.sub_sources[column]
    n = rows.n
    if sub.channel != SEVERAL_CHANNELS:
        bit = 1 << CHANNELS.index(sub.channel) if sub.channel in CHANNELS_READ else 0
        return np.full(n, bit, dtype=np.int64)
    if sub.label in rows.channel_masks:
        return np.asarray(rows.channel_masks[sub.label], dtype=np.int64) & _READ_BITS
    return np.full(n, _SEVERAL_BIT, dtype=np.int64)


def _first_channel(bits: np.ndarray) -> np.ndarray:
    """The first channel a row's bits hold, in the evidence-channel order; None for none."""
    names = np.array([*CHANNELS, SEVERAL_CHANNELS, None], dtype=object)
    lowest = bits & -bits
    index = np.where(lowest > 0, np.log2(np.maximum(lowest, 1)).astype(np.int64), len(names) - 1)
    return names[index]


def _popcount(bits: np.ndarray) -> np.ndarray:
    count = np.zeros(bits.shape, dtype=np.int64)
    rest = bits.copy()
    while rest.any():
        count += rest & 1
        rest >>= 1
    return count


def _per_source(rows: SourceRows, out: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    """The calibrated, raw and presence columns of every source; each source's winner."""
    n = rows.n
    nan = np.full(n, np.nan)
    winners: dict[str, np.ndarray] = {}
    proposing = np.zeros(n, dtype=np.int64)
    for source in SOURCES:
        columns = [j for j, s in enumerate(rows.sub_sources) if s.source == source]
        calibrated, raw, present = f"calibrated_{source}", f"raw_{source}", f"present_{source}"
        if not columns:
            out[calibrated] = nan.copy()
            out[raw] = nan.copy()
            out[present] = nan.copy()
            continue
        anyone, winner, probability = _winner(rows.calibrated, rows.proposed, columns)
        out[calibrated] = probability
        out[raw] = np.where(anyone, rows.raw[np.arange(n), winner], np.nan)
        out[present] = anyone.astype(np.float64)
        winners[source] = np.where(anyone, winner, -1)
        proposing += anyone
    out["sources_proposing"] = proposing.astype(np.float64)
    return winners


def _channels(
    rows: SourceRows, winners: Mapping[str, np.ndarray], out: dict[str, np.ndarray]
) -> None:
    """The channel of each channel source's winning row, and how many channels support it."""
    n = rows.n
    for source in CHANNEL_SOURCES:
        columns = [j for j, s in enumerate(rows.sub_sources) if s.source == source]
        if not columns:
            out[f"channel_{source}"] = np.full(n, None, dtype=object)
            out[f"channels_proposing_{source}"] = np.full(n, np.nan)
            continue
        union = np.zeros(n, dtype=np.int64)
        winning = np.zeros(n, dtype=np.int64)
        winner = winners[source]
        for j in columns:
            bits = np.where(rows.proposed[:, j], _channel_bits(rows, j), 0)
            union |= bits
            winning = np.where(winner == j, bits, winning)
        out[f"channel_{source}"] = _first_channel(winning)
        out[f"channels_proposing_{source}"] = _popcount(union).astype(np.float64)


def _homology(
    rows: SourceRows, winners: Mapping[str, np.ndarray], out: dict[str, np.ndarray]
) -> None:
    """The winning homology-vote sub-source's evidence for each row."""
    n = rows.n
    names = (
        "identity_local",
        "identity_global",
        "bits",
        "log10_evalue",
        "total_weight",
        "hits_carrying",
        "twin",
    )
    values = {name: np.full(n, np.nan) for name in names}
    winner = winners.get("homology_vote")
    if winner is not None:
        for j, sub in enumerate(rows.sub_sources):
            if sub.source != "homology_vote":
                continue
            at = winner == j
            if not at.any():
                continue
            evidence = rows.homology[sub.label]
            twin = np.asarray(evidence.twin, dtype=np.float64)
            evalue = np.asarray(evidence.evalue, dtype=np.float64)
            with np.errstate(divide="ignore", invalid="ignore"):
                logged = np.log10(np.maximum(evalue, 10.0**LOG10_EVALUE_FLOOR))
            logged = np.where(twin == 1.0, LOG10_EVALUE_FLOOR, logged)
            read = {
                "identity_local": evidence.identity_local,
                "identity_global": evidence.identity_global,
                "bits": evidence.bits,
                "log10_evalue": logged,
                "total_weight": evidence.total_weight,
                "hits_carrying": evidence.hits_carrying,
                "twin": twin,
            }
            for name in names:
                values[name][at] = np.asarray(read[name], dtype=np.float64)[at]
    for name in names:
        out[f"homology_{name}"] = values[name]


def _donors(rows: SourceRows, out: dict[str, np.ndarray]) -> None:
    """The route and band of the best donor behind each row, or none and its placement band."""
    n = rows.n
    columns = [j for j, s in enumerate(rows.sub_sources) if s.source in DONOR_SOURCES]
    route = np.full(n, ROUTES.index(NO_ROUTE), dtype=np.int64)
    band = np.asarray(rows.placement_band, dtype=np.int64).copy()
    if columns:
        anyone, winner, _ = _winner(rows.calibrated, rows.proposed, columns)
        for j in columns:
            at = anyone & (winner == j)
            donors = rows.donors[rows.sub_sources[j].label]
            route[at] = np.asarray(donors.route, dtype=np.int64)[at]
            band[at] = np.asarray(donors.band, dtype=np.int64)[at]
    if (route < 0).any() or (band < 0).any():
        raise SourceRowsRefused("a proposed row of a donor sub-source names no donor route or band")
    out["donor_route"] = np.array(ROUTES, dtype=object)[route]
    out["donor_identity_band"] = np.array(BANDS, dtype=object)[band]


def _maximum(rows: SourceRows, out: dict[str, np.ndarray]) -> None:
    """The calibrated maximum over every sub-source, its source and the runner-up."""
    n = rows.n
    if n == 0:
        out["maximum_calibrated"] = np.zeros(0)
        out["maximum_winner"] = np.zeros(0, dtype=object)
        out["maximum_runner_up"] = np.zeros(0)
        return
    scores = np.where(rows.proposed, rows.calibrated, -np.inf)
    winner = np.argmax(scores, axis=1)
    at = np.arange(n)
    out["maximum_calibrated"] = scores[at, winner].astype(np.float64)
    out["maximum_winner"] = np.array([s.source for s in rows.sub_sources], dtype=object)[winner]
    others = scores.copy()
    others[at, winner] = -np.inf
    runner = others.max(axis=1)
    out["maximum_runner_up"] = np.where(np.isfinite(runner), runner, np.nan)


def source_features(rows: SourceRows) -> dict[str, np.ndarray]:
    """The 57 columns of the contract's source families for a batch of candidates.

    Keys are :data:`SOURCE_FEATURE_COLUMNS`, each an array with one value per row of
    ``rows``: float64 for a numeric column, an object array of strings (``None`` where
    missing) for a categorical one.
    """
    out: dict[str, np.ndarray] = {}
    winners = _per_source(rows, out)
    _channels(rows, winners, out)
    _homology(rows, winners, out)
    _donors(rows, out)
    _maximum(rows, out)
    out["information_accretion"] = np.asarray(rows.information_accretion, dtype=np.float64)
    return {column: out[column] for column in SOURCE_FEATURE_COLUMNS}


__all__ = [
    "BANDS",
    "CHANNELS_READ",
    "CHANNEL_SOURCES",
    "DONOR_SOURCES",
    "LOG10_EVALUE_FLOOR",
    "ROUTES",
    "SEVERAL_CHANNELS",
    "SOURCES",
    "SOURCE_FEATURE_COLUMNS",
    "DonorColumns",
    "HomologyColumns",
    "SourceRows",
    "SourceRowsRefused",
    "SubSource",
    "source_features",
]
