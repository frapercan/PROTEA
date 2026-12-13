"""Recount a row's aggregates at a depth, instead of inheriting them.

``vote_count``, ``neighbor_vote_fraction``, ``neighbor_mean_distance`` and
``neighbor_distance_std`` are functions of the neighbourhood the retrieval
used. Cutting that neighbourhood afterwards does not change them, so an arm
cut to depth 2 carries a consensus measured over depth 30 and reports it as
its own. Nothing fails and nothing looks wrong; the numbers are simply about
a different candidate set than the one they are labelled with.

The donor ledger on the row is the detail that makes a recount possible: one
entry per distinct donor, with where it sat and how far it was. At depth d the
voters are the entries at or below d, and the aggregates are taken over those.

Two quantities do not need recounting and are deliberately absent here.
``distance`` and ``neighbor_min_distance`` are minima, and the argument of the
minimum is the term's shallowest donor, which survives every cut that keeps
the row at all. Recomputing them would return the number already stored.

WHAT AN ABSENT LEDGER MEANS. Null arrays say the row was retrieved before the
ledger existed. There is then no honest value for a cut aggregate, and three
answers were available: keep the stored one, which is the defect this module
exists to end; refuse, which makes every historical row unscoreable; or return
nothing and let the signal drop out of the score, which is what
``compute_score`` already does with a None and says out loud in its docstring.
This returns nothing. The caller is responsible for noticing that a whole run
is in that state, because a score built from ten signals on some rows and nine
on others is not comparable within itself, which is worse than either.

VOTES WEIGHTED BY DISTANCE. Two signals read the ledger at the cut and weigh
each donor by how close it is, both fractions in [0, 1]:

- ``neighbor_similarity_vote``: for a term, the summed similarity ``1 - d/2`` of
  the neighbours within the depth that carry it, over the summed similarity of
  every neighbour within the depth (a similarity-weighted vote, the form of
  DiamondScore with similarities for bit scores);
- ``neighbor_kernel_fraction``: for a term, the sum of ``h / (h + d)`` over the
  neighbours within the depth that carry it, divided by the depth (goPredSim's
  reliability index over k neighbours, with its bandwidth ``h = 0.5`` unless the
  scoring configuration names one fitted on the fitting windows,
  :mod:`protea.core.operations._kernel_bandwidth`).

The kernel fraction needs the row alone. The similarity vote's denominator is
the neighbourhood, which no candidate row stores: a ledger names only the
donors of its own term, so a neighbour every one of whose candidates was
dropped (each term it donated a denial of the query, say) is in no ledger.

WHERE THE NEIGHBOURHOOD COMES FROM. A set whose receipt says
``neighbourhoods_recorded`` holds, beside its candidates, every neighbour its
search returned for each query, in one aspect when the search ranked each
aspect's neighbours on their own and in one list when it ranked one list for
all of them (``prediction_neighbourhood``, written by the batch that wrote the
candidates). The vote divides by that record, whatever survived of the
candidates, and each ledger is checked against it (:class:`RecordedNeighbourhood`).
A set written before the record existed has only its ledgers: the
neighbourhood is rebuilt as their union, which is the neighbourhood only if
every neighbour left a candidate, so it is asserted (:func:`similarity_votes`),
and a protein whose ledgers skip a position stops the computation instead of
scoring over a smaller neighbourhood, as it always did.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

__all__ = (
    "KERNEL_BANDWIDTH",
    "KERNEL_FRACTION",
    "NEIGHBOURHOODS_RECORDED",
    "NEIGHBOURHOOD_SIGNALS",
    "SIMILARITY_VOTE",
    "DepthCut",
    "NeighbourhoodIncomplete",
    "NeighbourhoodRequest",
    "RecordedNeighbourhood",
    "RecordedNeighbourhoodMismatch",
    "RecountedAggregates",
    "distances_within",
    "kernel_fraction",
    "neighbourhood_request",
    "recount_at_depth",
    "similarity_votes",
)

#: The two signals computed here from the ledger, by the names a scoring
#: configuration weights them under.
SIMILARITY_VOTE = "neighbor_similarity_vote"
KERNEL_FRACTION = "neighbor_kernel_fraction"
NEIGHBOURHOOD_SIGNALS: tuple[str, ...] = (SIMILARITY_VOTE, KERNEL_FRACTION)

#: The receipt key of a set that records every neighbour its search returned
#: (``predict_go_terms._receipt.run_receipt``). Absent on every set written
#: before the record existed.
NEIGHBOURHOODS_RECORDED = "neighbourhoods_recorded"

#: How far a ledger's distance may sit from the record's at the same position.
#: The two are the same number when depth is counted in proteins. Counted in
#: sequences, a position keeps the smallest distance of its donors, and a
#: ledger may hold only some of them: one sequence's copies are one point of the
#: space, so their distances differ by the float32 search's rounding at most.
_SAME_DISTANCE = 1e-6

#: goPredSim's bandwidth (Littmann et al. 2021): a donor at distance d weighs
#: h / (h + d). The published 0.5 is the default; a scoring configuration may name
#: a bandwidth fitted on the fitting windows' labels instead
#: (:func:`protea.core.operations._kernel_bandwidth.kernel_bandwidth_of`).
KERNEL_BANDWIDTH = 0.5


@dataclass(frozen=True)
class DepthCut:
    """A depth, and the unit it is counted in.

    Exactly one of the two is set. Counting in proteins is what
    ``k_position`` has always meant; counting in sequences is what makes
    the arms comparable, because 38,694 sequences in this bank belong to
    more than one protein and one belongs to 114.
    """

    max_k_position: int | None = None
    max_sequence_rank: int | None = None

    def __post_init__(self) -> None:
        if (self.max_k_position is None) == (self.max_sequence_rank is None):
            raise ValueError(
                "a depth is counted either in proteins or in sequences, "
                "and a cut must say which; got "
                f"max_k_position={self.max_k_position!r} and "
                f"max_sequence_rank={self.max_sequence_rank!r}"
            )


@dataclass(frozen=True)
class RecountedAggregates:
    """What the surviving donors of one row add up to.

    ``donor_count`` counts donors, not annotation rows, which is what the
    column named ``vote_count`` has always counted. The two differ on
    37.6 per cent of pairs in this corpus, so they are not
    interchangeable and this one is named for what it holds.

    ``sequence_count`` is the same survivors counted in distinct
    sequences. It is not redundant: two donors sharing a sequence are two
    donors and one sequence, which is the entire reason depth is counted
    in sequences at all.
    """

    donor_count: int
    sequence_count: int | None
    mean_distance: float | None
    min_distance: float | None
    distance_std: float | None
    cut: DepthCut

    def vote_fraction(self) -> float | None:
        """Voters over the depth they were drawn from, in one unit.

        The numerator has to be counted in the same unit as the
        denominator or the result is not a fraction. A cut at sequence
        depth 1 can admit two donors, because two proteins can share one
        sequence, so donors over that depth would give 2.0. Counted in
        sequences it gives 1.0, which is what the depth admitted and what
        it was asked.

        Bounded by 1 either way. The stored column of this name is not:
        it divides annotation rows by the retrieval K and reaches 4.9 on
        104,627 rows.

        Returns None when the row carries no sequence ranks and the cut
        is counted in sequences, since there is then nothing to count in
        that unit rather than a zero.
        """
        if self.cut.max_sequence_rank is not None:
            if self.sequence_count is None or self.cut.max_sequence_rank <= 0:
                return None
            return self.sequence_count / self.cut.max_sequence_rank
        depth = int(self.cut.max_k_position or 0)
        if depth <= 0:
            return None
        return self.donor_count / depth


def _depth(cut: DepthCut) -> int:
    """The depth itself, in the cut's own unit."""
    if cut.max_sequence_rank is not None:
        return int(cut.max_sequence_rank)
    return int(cut.max_k_position or 0)


def _ranks_for(row: Mapping[str, Any], cut: DepthCut) -> tuple[list[int] | None, int]:
    """The rank list the cut is measured against, and the depth itself."""
    by_sequence = cut.max_sequence_rank is not None
    return row.get("donor_sequence_ranks" if by_sequence else "donor_k_positions"), _depth(cut)


def recount_at_depth(row: dict[str, Any], cut: DepthCut) -> RecountedAggregates | None:
    """Recompute one row's cut-dependent aggregates over its surviving donors.

    Args:
        row: A prediction row carrying the donor ledger. Missing or null
            ledger columns mean the row predates it.
        cut: The depth, and whether it is counted in proteins or in
            sequences.

    Returns:
        The aggregates over the donors at or below the depth, or None
        when the row carries no ledger in the unit the cut asks for. A
        run whose rows disagree about that is not internally comparable,
        so the caller must decide per run, not per row.

        A ledger that exists but has no donor within the depth returns a
        count of zero with distances of None. That is a real, readable
        state: the term is on the row because a donor gave it, but that
        donor sits deeper than this cut, so the row should not have
        survived the cut either.
    """
    ranks, depth = _ranks_for(row, cut)
    distances = row.get("donor_distances")
    if ranks is None or distances is None or len(ranks) != len(distances):
        return None
    survivors = [
        (rank, float(d))
        for rank, d in zip(ranks, distances, strict=True)
        if rank <= depth
    ]
    sequence_ranks = row.get("donor_sequence_ranks")
    kept_sequences = (
        None
        if sequence_ranks is None or len(sequence_ranks) != len(distances)
        else len({
            seq
            for seq, rank in zip(sequence_ranks, ranks, strict=True)
            if rank <= depth
        })
    )
    if not survivors:
        return RecountedAggregates(0, kept_sequences and 0, None, None, None, cut)
    kept = [d for _, d in survivors]
    mean = math.fsum(kept) / len(kept)
    variance = math.fsum((d - mean) ** 2 for d in kept) / len(kept)
    return RecountedAggregates(
        donor_count=len(kept),
        sequence_count=kept_sequences,
        mean_distance=mean,
        min_distance=min(kept),
        distance_std=math.sqrt(variance) if len(kept) > 1 else 0.0,
        cut=cut,
    )


class NeighbourhoodIncomplete(ValueError):
    """A protein's candidates do not name every neighbour within the depth.

    Raised over a set written before every neighbour was recorded, whose
    neighbourhood is the union of its candidates' ledgers.
    """


class RecordedNeighbourhoodMismatch(ValueError):
    """A set's recorded neighbourhoods and its candidates do not describe one search.

    A set whose receipt says ``neighbourhoods_recorded`` has a record for every
    query and ranked list its candidates come from, and every donor a ledger
    names sits in that record at its position and distance. Either missing is a
    defect of the write, not a state a scoring may read past.
    """


@dataclass(frozen=True)
class RecordedNeighbourhood:
    """Every neighbour one query's search returned in one ranked list, nearest first.

    The n-th entry sat at ``k_position`` n. ``sequence_ranks`` numbers the same
    list in distinct sequences, as the ledgers do, and is None when the run
    counted nothing in sequences.
    """

    accessions: tuple[str, ...]
    distances: tuple[float, ...]
    sequence_ranks: tuple[int, ...] | None

    def positions(self, cut: DepthCut) -> dict[int, float] | None:
        """Every neighbour by its position in the cut's unit, with its distance.

        A position holds one neighbour in proteins, and every neighbour of one
        sequence in sequences, at the smallest of their distances, as
        :func:`_positions` reads a ledger. None when the cut counts in
        sequences and the run did not.
        """
        if cut.max_sequence_rank is None:
            return {k: float(d) for k, d in enumerate(self.distances, start=1)}
        if self.sequence_ranks is None:
            return None
        out: dict[int, float] = {}
        for rank, distance in zip(self.sequence_ranks, self.distances, strict=True):
            position, d = int(rank), float(distance)
            if d < out.get(position, math.inf):
                out[position] = d
        return out


@dataclass(frozen=True)
class NeighbourhoodRequest:
    """The neighbourhood signals a scoring reads, and how the neighbours were ranked.

    ``by_aspect`` is the search's mode as the candidate set recorded it
    (``aspect_separated_knn``): True ranks each aspect's neighbours on their
    own, so a neighbourhood is one protein's in one aspect; False ranks one
    list for every aspect, so it is the protein's. None when the set does not
    say, which only the kernel fraction can do without. ``recorded`` is True
    when the set records every neighbour its search returned
    (:data:`NEIGHBOURHOODS_RECORDED`), so the similarity vote reads that record
    instead of rebuilding the neighbourhood from the candidates.
    ``kernel_bandwidth`` is the h the kernel fraction weighs a donor with,
    goPredSim's unless the configuration names a fitted one.
    """

    signals: frozenset[str]
    by_aspect: bool | None
    recorded: bool = False
    kernel_bandwidth: float = KERNEL_BANDWIDTH


def neighbourhood_request(
    weights: Mapping[str, Any],
    meta: Mapping[str, Any] | None,
    cut: DepthCut | None,
    kernel_bandwidth: float = KERNEL_BANDWIDTH,
) -> NeighbourhoodRequest | None:
    """The neighbourhood signals a configuration weights, or None when it weights neither.

    Args:
        weights: The configuration's signal weights.
        meta: The candidate set's record, which says how its neighbours were
            ranked and whether every one of them was recorded.
        cut: The depth the scoring reads, or None when it names none.
        kernel_bandwidth: The kernel fraction's h, goPredSim's unless the
            configuration names a fitted one.

    Raises:
        ValueError: When a signal is weighted with no depth named, since both
            are read at a depth; or when the similarity vote is weighted over a
            set that does not record how its neighbours were ranked, since its
            neighbourhood is then neither known to be one aspect's nor the
            protein's.
    """
    wanted = frozenset(s for s in NEIGHBOURHOOD_SIGNALS if float(weights.get(s) or 0.0) != 0.0)
    if not wanted:
        return None
    if cut is None:
        raise ValueError(
            f"{' and '.join(sorted(wanted))} are read over the neighbourhood at a depth, "
            "and none was named: name max_k_position or max_sequence_rank (the depth "
            "the candidates were written at reads every stored neighbour)"
        )
    mode = (meta or {}).get("aspect_separated_knn")
    if SIMILARITY_VOTE in wanted and not isinstance(mode, bool):
        raise ValueError(
            f"{SIMILARITY_VOTE} divides by the neighbourhood, and the candidate set does "
            "not record how its neighbours were ranked (aspect_separated_knn), so it "
            "cannot be rebuilt as one aspect's or the protein's"
        )
    return NeighbourhoodRequest(
        signals=wanted,
        by_aspect=mode if isinstance(mode, bool) else None,
        recorded=(meta or {}).get(NEIGHBOURHOODS_RECORDED) is True,
        kernel_bandwidth=kernel_bandwidth,
    )


def _positions(row: Mapping[str, Any], cut: DepthCut) -> dict[int, float] | None:
    """Every donor of one row by its position in the cut's unit, with its distance.

    A position holds one donor when depth is counted in proteins, and every
    donor of one sequence when it is counted in sequences. Those donors sit at
    one point of the space, so the position keeps the smallest of their
    distances. None when the row carries no ledger in that unit.
    """
    ranks = _ranks_for(row, cut)[0]
    distances = row.get("donor_distances")
    if ranks is None or distances is None or len(ranks) != len(distances):
        return None
    out: dict[int, float] = {}
    for rank, distance in zip(ranks, distances, strict=True):
        position, d = int(rank), float(distance)
        if d < out.get(position, math.inf):
            out[position] = d
    return out


def kernel_fraction(
    row: Mapping[str, Any], cut: DepthCut, bandwidth: float = KERNEL_BANDWIDTH
) -> float | None:
    """goPredSim's reliability index over the depth, for one row's term.

    The sum of ``h / (h + d)`` over the term's donors within the depth, one per
    position, divided by the depth in the cut's unit, as the vote fraction
    divides its count. None when the row carries no ledger in that unit or the
    depth is not positive.
    """
    distances = distances_within(row, cut)
    if distances is None:
        return None
    return math.fsum(bandwidth / (bandwidth + d) for d in distances) / _depth(cut)


def distances_within(row: Mapping[str, Any], cut: DepthCut) -> list[float] | None:
    """The distance of each of a row's donors within the depth, one per position.

    What the kernel fraction weighs, in position order. None when the row carries
    no ledger in the cut's unit or the depth is not positive.
    """
    positions = _positions(row, cut)
    depth = _depth(cut)
    if positions is None or depth <= 0:
        return None
    return [d for p, d in sorted(positions.items()) if p <= depth]


def similarity_votes(
    rows: Sequence[Mapping[str, Any]],
    cut: DepthCut,
    where: str,
    recorded: RecordedNeighbourhood | None = None,
) -> list[float | None]:
    """The similarity-weighted vote of each row of one neighbourhood, in their order.

    Args:
        rows: Every candidate of one protein in one aspect, when its neighbours
            were ranked aspect by aspect, or of one protein, when they were
            ranked in one list.
        cut: The depth, in proteins or in sequences.
        where: The protein, and the aspect when there is one, for the message.
        recorded: Every neighbour the search returned for that protein and
            list, when the set records them; None for a set written before.

    Returns:
        For each row, the summed similarity ``1 - d/2`` of its donors within
        the depth over the summed similarity of every neighbour within it. A
        position's similarity is the same in both sums, so a term every
        neighbour carries scores exactly 1. None for a row without a ledger.

    Raises:
        RecordedNeighbourhoodMismatch: When a ledger names a donor the record
            does not hold at its position and distance.
        NeighbourhoodIncomplete: With no record, when the neighbourhood is not
            whole. Its members are then the union of the rows' ledgers, and
            within the depth they must be the positions 1 to ``min(depth, n)``,
            where ``n`` is the deepest position any of the ledgers reaches: the
            rows record no count of the neighbours a search returned, so that is
            the deepest one known. A neighbour leaves no candidate when every
            term it donated was dropped, for instance as a denial of the query,
            and its similarity would then be missing from the denominator.
    """
    per_row = [_positions(row, cut) for row in rows]
    depth = _depth(cut)
    if recorded is None:
        within = _union_within(per_row, depth, where)
    else:
        within = _recorded_within(recorded, per_row, cut, where)
    if within is None:
        return [None] * len(rows)
    total = math.fsum(1.0 - d / 2.0 for d in within.values())
    if total <= 0.0:
        return [None] * len(rows)
    return [
        None
        if positions is None
        else math.fsum(1.0 - within[p] / 2.0 for p in positions if p <= depth) / total
        for positions in per_row
    ]


def _union_within(
    per_row: list[dict[int, float] | None], depth: int, where: str
) -> dict[int, float] | None:
    """The neighbourhood within the depth as the union of the ledgers, asserted whole.

    None when no row carries a ledger, so there is no neighbourhood to check.
    """
    union: dict[int, float] = {}
    for positions in per_row:
        for position, d in (positions or {}).items():
            if d < union.get(position, math.inf):
                union[position] = d
    if not union:
        return None
    within = {p: d for p, d in union.items() if p <= depth}
    expected = set(range(1, min(depth, max(union)) + 1))
    if set(within) != expected:
        missing, stray = sorted(expected - set(within)), sorted(set(within) - expected)
        found = [f"no candidate names the neighbours at {missing}"] if missing else []
        found += [f"{stray} are not neighbour positions"] if stray else []
        raise NeighbourhoodIncomplete(
            f"{where}: within a depth of {depth} the neighbourhood is the positions 1 to "
            f"{len(expected)}, the deepest a donor ledger reaches being {max(union)}, and "
            f"{' and '.join(found)}, so {SIMILARITY_VOTE} has no whole neighbourhood to "
            "divide by. The set was predicted before every neighbour a search returned "
            f"was recorded beside its candidates ({NEIGHBOURHOODS_RECORDED}); predicting "
            "it again records them"
        )
    return within


def _recorded_within(
    recorded: RecordedNeighbourhood,
    per_row: list[dict[int, float] | None],
    cut: DepthCut,
    where: str,
) -> dict[int, float] | None:
    """The recorded neighbourhood within the depth, after every ledger is checked against it.

    None when the cut counts in sequences and the record does not, which a set's
    ledgers then cannot either: every row's vote is None, as without a ledger.
    """
    depth = _depth(cut)
    positions = recorded.positions(cut)
    if positions is None:
        return None
    within = {p: d for p, d in positions.items() if p <= depth}
    for ledger in per_row:
        for p, d in (ledger or {}).items():
            if p > depth:
                continue
            held = within.get(p)
            if held is None or abs(held - d) > _SAME_DISTANCE:
                raise RecordedNeighbourhoodMismatch(
                    f"{where}: a donor ledger names the neighbour at position {p} at "
                    f"distance {d!r}, and the recorded neighbourhood holds "
                    + ("no neighbour there" if held is None else f"one at {held!r}")
                    + f", so {SIMILARITY_VOTE} cannot divide by it: the record and the "
                    "candidates do not come from one search"
                )
    return within
