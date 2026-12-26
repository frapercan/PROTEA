"""The candidate rule of the acquisition half: which absent cells a step offers, arm by arm.

The acquisition half asks which absent (protein, GO term) cells become present at the next
release. Its candidate set cannot be the series' own universe of pairs, because that universe
is defined by what is present at SOME snapshot and so is built from the future: the same fault
as fitting on a trunk, wearing a different face. A candidate rule has to be buildable at the
step it is used on, from the state and the ontology at that step, and this module is that rule.
Nothing here is fitted, nothing reads a snapshot after the step's start, and no label of any
release is read to build a cell: :func:`the_rule` takes a :class:`Step` and nothing else, and
the gains only ever enter through :func:`reach`, which measures and never selects.

A **cell** here is a (protein, term) pair, keyed as ``protein * width + term`` on one term axis.
A **step** is a pair of consecutive snapshots. The two words are kept apart throughout: a
reading pooled over eight held-out steps pools over steps, never over cells.

**The arms** (:data:`ARMS`). A cell is a pair the truth group does not hold at the step's start
and that one of these three offers:

``promotion``
    the pair is present under another evidence code, on a protein the truth group already
    annotates: a statement the corpus already carries and truth has not confirmed;
``parent``
    the protein already holds a parent of the term, so the cell is one step down the graph;
``descendant``
    the protein already holds a child of the term, so the cell is one step up. This is the
    MIRROR of ``parent``, and the two are one function with the endpoints of the axis' edges
    swapped (:func:`crossed`), so the mirror cannot drift from what it mirrors on the first
    edit.

:func:`the_rule` is the first two, the rule as it was measured; :func:`with_the_descendant_arm`
widens it by the third. Whether an arm is carried is **not a threshold anybody chose**:
:func:`admitted` asks the platform's own description-length rule
(:func:`protea.core.knowledge_presence.counts.bits_saved`, the one that names the campaign
blocks of section 5.12) whether describing the arm's own cells with the arm's own gain rate
saves more bits than the parameter costs, against the null of a draw matching the arm's size
alone. The only constant is the price of a parameter,
:data:`PARAMETER_COST_IN_HALF_LOGS`, which is the one ``counts.named_blocks`` already pays;
:attr:`Admission.the_cost_would_have_to_rise_by` reports how far it would have to move for the
answer to change, so the sensitivity is read off the result rather than argued.

**One convention for every figure** (:class:`Reach`), stated once and used everywhere. Cells
and gains are summed over the steps read (pooled over gains, never the mean of the steps'
ratios). The eligible grid of a step is the proteins truth annotates by the terms the step's
ontology holds. The **level** beside a figure is a draw matching the size alone: as many cells
of the grid as the figure holds INSIDE the grid, times the step's gains, summed over the
steps; a cell a rule offers outside the grid is not counted into the draw, because a draw from
the grid cannot draw it. The **ceiling** is the arithmetic ceiling of the same cells: the
step's gains that fall inside the grid, which is the most any rule confined to the grid can
reach. The **room used** is ``(gains - level) / (ceiling - level)``. A figure at a different
budget gets the level of ITS OWN budget, never the level of another one.

**The failure review** (:func:`causes_of_the_misses`) attributes every gain of a step to one
cause and one only, the reached included, so the buckets sum to the step's gains with no
residual (:data:`CAUSES`).

numpy only, with the platform's description-length rule.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

import numpy as np

from protea.core.knowledge_presence.counts import bits_saved

#: The arms of the rule, in the order the readings name them. The first two are the rule as it
#: was measured; the third is the mirror of ``parent``.
ARMS: Final[tuple[str, ...]] = ("promotion", "parent", "descendant")

#: What a parameter costs in the platform's description-length rule, as a multiple of the
#: base-2 log of the sample size: ``counts.named_blocks`` prices a block-specific rate at half
#: of it, and an arm is priced the same way rather than by a number of this module's own.
PARAMETER_COST_IN_HALF_LOGS: Final[float] = 0.5

#: Every cause a gain can be missed for, and the one cause of its being reached. Mutually
#: exclusive and exhaustive by construction: :func:`causes_of_the_misses` tries them in this
#: order and each gain takes the first that holds.
CAUSES: Final[tuple[str, ...]] = (
    "reached: the rule proposes the cell",
    "the corpus knows nothing of the protein at the step",
    "the corpus knows the protein under another code but truth does not annotate it",
    "the term is not in the ontology at or before the step",
    "inside the grid and outside the rule: a child of the term is on the protein",
    "inside the grid and outside the rule: no parent, no child and no key under another code",
)


@dataclass(frozen=True)
class Step:
    """The state at a step's start and the term axis the arms read it on.

    ``present`` and ``under_any_code`` are sorted key arrays, a key being
    ``protein * width + term``: the pairs the truth group holds, and the pairs present under
    any evidence code at all. ``annotated`` is the sorted proteins truth holds a term for.
    ``edge_child`` and ``edge_parent`` are the endpoints of the axis' edges, one entry an edge,
    as the step's own ontology states them; a term stating the same parent twice states two
    edges, and the arms count edges, not distinct neighbours. ``live`` is one flag a term,
    whether the step's ontology holds it.

    Nothing in here may be read from after the step's start. The caller takes the ontology at
    or before the start and the presence words at the start, which is where that invariant is
    kept; this module cannot reach a later snapshot because it is given none.
    """

    width: int
    present: np.ndarray
    annotated: np.ndarray
    under_any_code: np.ndarray
    edge_child: np.ndarray
    edge_parent: np.ndarray
    live: np.ndarray


@dataclass(frozen=True)
class Holders:
    """Each term's holders at a step, as one slice of one array of proteins in term order."""

    protein: np.ndarray
    opens: np.ndarray
    closes: np.ndarray


def holders_of(step: Step) -> Holders:
    """The present pairs grouped by term once, so a term's holders are a slice and not a scan.

    Comparing every edge against every present row would be tens of thousands of edges times
    hundreds of thousands of rows at every step, the difference between minutes and days.
    """
    term = (step.present % step.width).astype(np.int64)
    protein = (step.present // step.width).astype(np.int64)
    order = np.argsort(term, kind="stable")
    by_term = term[order]
    every = np.arange(step.width, dtype=np.int64)
    return Holders(
        protein=protein[order],
        opens=np.searchsorted(by_term, every, side="left").astype(np.int64),
        closes=np.searchsorted(by_term, every, side="right").astype(np.int64),
    )


def crossed(
    step: Step, holders: Holders, holds: np.ndarray, offers: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """The absent cells one pass over the axis' edges offers, with how many edges offer each.

    For every edge, the holders of its ``holds`` endpoint are crossed with its ``offers``
    endpoint, the cells the protein already holds are dropped, and what is left is returned
    sorted with its edge count. The parent arm is this with ``holds`` the parent and ``offers``
    the child; the descendant arm is the same call with the two swapped, which is the whole of
    what makes one the mirror of the other.

    The expansion carries no Python loop over the edges: a term's holders are a slice, so the
    offered terms are one :func:`numpy.repeat` and the proteins one gather at the slice starts.
    """
    sizes = holders.closes[holds] - holders.opens[holds]
    total = int(sizes.sum())
    if total == 0:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64)
    starts = np.repeat(holders.opens[holds], sizes)
    within = np.arange(total, dtype=np.int64) - np.repeat(np.cumsum(sizes) - sizes, sizes)
    key = holders.protein[starts + within] * step.width + np.repeat(offers, sizes)
    key, edges = np.unique(key, return_counts=True)
    absent = ~np.isin(key, step.present, assume_unique=False)
    return key[absent], edges[absent]


def promotion_cells(step: Step) -> np.ndarray:
    """The promotion arm: present under another code, absent in truth, on a protein truth knows.

    The restriction to proteins truth already annotates is what bounds the arm's cells and it
    is also a WALL: a gain on a protein the truth group knows nothing of is outside every arm
    of this rule however good a model over it would be.
    """
    key = np.unique(step.under_any_code)
    offered = ~np.isin(key, step.present, assume_unique=False) & np.isin(
        key // step.width, step.annotated, assume_unique=False
    )
    return key[offered]


def parent_cells(step: Step, holders: Holders) -> tuple[np.ndarray, np.ndarray]:
    """The parent arm: the protein already holds a parent of the term, with how many."""
    return crossed(step, holders, step.edge_parent, step.edge_child)


def descendant_cells(step: Step, holders: Holders) -> tuple[np.ndarray, np.ndarray]:
    """The descendant arm: the protein already holds a child of the term, with how many.

    :func:`parent_cells` with the endpoints of every edge swapped, and nothing else.
    """
    return crossed(step, holders, step.edge_child, step.edge_parent)


def the_rule(step: Step, holders: Holders | None = None) -> np.ndarray:
    """The rule as it was measured: the promotion arm and the parent arm, as one sorted set."""
    found = holders if holders is not None else holders_of(step)
    return np.union1d(promotion_cells(step), parent_cells(step, found)[0])


def with_the_descendant_arm(step: Step, holders: Holders | None = None) -> np.ndarray:
    """The rule widened by the mirror of its parent arm, as one sorted set."""
    found = holders if holders is not None else holders_of(step)
    return np.union1d(the_rule(step, found), descendant_cells(step, found)[0])


@dataclass(frozen=True)
class Grid:
    """A step's eligible grid: the proteins truth annotates by the terms its ontology holds."""

    proteins: int
    terms: int

    @property
    def cells(self) -> int:
        """How many cells the grid holds."""
        return self.proteins * self.terms


def grid_of(step: Step) -> Grid:
    """The step's eligible grid, from the state and the ontology it was given."""
    return Grid(proteins=int(len(step.annotated)), terms=int(np.count_nonzero(step.live)))


def in_the_grid(step: Step, cells: np.ndarray) -> np.ndarray:
    """Whether each cell sits inside the step's eligible grid."""
    if len(cells) == 0:
        return np.empty(0, dtype=bool)
    return (
        np.isin(cells // step.width, step.annotated, assume_unique=False)
        & step.live[cells % step.width]
    )


@dataclass(frozen=True)
class Reach:
    """What a set of cells reaches at one step, under the one convention this module states.

    ``cells`` is what the set proposes and ``cells_in_grid`` how many of those sit inside the
    eligible grid; the two differ when an arm offers a cell on a term the step's ontology no
    longer holds. ``level`` is the null's own level, a draw of ``cells_in_grid`` cells of the
    grid, and ``ceiling`` the arithmetic ceiling of the same cells, which is the step's gains
    inside the grid. Instances add up over steps (:func:`pooled`).
    """

    cells: int
    cells_in_grid: int
    gains: int
    level: float
    ceiling: int
    step_gains: int

    @property
    def gains_per_million_cells(self) -> float | None:
        """The density of the set, on the cells it proposes."""
        return self.gains / (self.cells / 1e6) if self.cells else None

    @property
    def lift_over_the_level(self) -> float | None:
        """How many times the null's own level the set reaches."""
        return self.gains / self.level if self.level else None

    @property
    def room_used(self) -> float | None:
        """``(gains - level) / (ceiling - level)``, the share of the room there is to use."""
        room = self.ceiling - self.level
        return (self.gains - self.level) / room if room else None


def reach(step: Step, cells: np.ndarray, gained: np.ndarray) -> Reach:
    """Measure ``cells`` against the step's gains, with the null and the ceiling beside them.

    ``gained`` is the step's gained keys. It is read HERE and nowhere else in this module: no
    arm and no union takes it, so the candidate cells cannot depend on a label.
    """
    grid, inside = grid_of(step), in_the_grid(step, cells)
    return Reach(
        cells=int(len(cells)),
        cells_in_grid=int(inside.sum()),
        gains=int(np.isin(cells, gained, assume_unique=False).sum()),
        level=a_draw_matching_the_size(int(inside.sum()), grid, int(len(gained))),
        ceiling=int(in_the_grid(step, gained).sum()),
        step_gains=int(len(gained)),
    )


def a_draw_matching_the_size(cells: int, grid: Grid, step_gains: int) -> float:
    """The null's own level: what a draw of ``cells`` cells of the grid would reach by size."""
    return (cells / grid.cells) * step_gains if grid.cells else 0.0


def pooled(reaches: Sequence[Reach]) -> Reach:
    """Several steps' reaches as one, summed: cells, gains, level and ceiling all add up.

    Summing is the convention of this module. The mean of the steps' ratios is a DIFFERENT
    number, not a rounding of this one, and a figure reported under one of the two is never
    comparable with a figure reported under the other.
    """
    return Reach(
        cells=sum(one.cells for one in reaches),
        cells_in_grid=sum(one.cells_in_grid for one in reaches),
        gains=sum(one.gains for one in reaches),
        level=math.fsum(one.level for one in reaches),
        ceiling=sum(one.ceiling for one in reaches),
        step_gains=sum(one.step_gains for one in reaches),
    )


@dataclass(frozen=True)
class Admission:
    """Whether an arm is carried, by the description-length rule and not by a threshold.

    ``weight_in_bits`` is what describing the arm's own cells with the arm's own gain rate
    saves against the null of a draw matching its size; ``parameter_cost_bits`` what that one
    extra rate costs at :data:`PARAMETER_COST_IN_HALF_LOGS`. The arm is carried when the first
    exceeds the second, and :attr:`the_cost_would_have_to_rise_by` says by what factor the
    price would have to move for the answer to change, which is the sensitivity of the only
    constant in the rule.
    """

    cells: int
    gains: int
    level: float
    weight_in_bits: float
    parameter_cost_bits: float
    cost_multiplier: float

    @property
    def admitted(self) -> bool:
        """Whether the arm saves more bits than it costs."""
        return self.weight_in_bits > self.parameter_cost_bits

    @property
    def bits_per_million_cells(self) -> float | None:
        """The arm's weight spread over the cells it asks for."""
        return self.weight_in_bits / (self.cells / 1e6) if self.cells else None

    @property
    def the_cost_would_have_to_rise_by(self) -> float | None:
        """The factor the parameter's price would have to move by to flip the answer."""
        if not self.parameter_cost_bits:
            return None
        return self.weight_in_bits / self.parameter_cost_bits


def admitted(
    cells: int,
    gains: int,
    level: float,
    cost_multiplier: float = PARAMETER_COST_IN_HALF_LOGS,
) -> Admission:
    """Price an arm by the platform's description-length rule, over its own cells as trials.

    The trials are the cells the arm asks for, the successes the gains only it reaches, and the
    null share the rate a draw matching its size would reach. That is the same binomial
    :func:`protea.core.knowledge_presence.counts.bits_saved` prices a campaign block with, so
    an arm and a block are named by one rule and not by two.
    """
    share = level / cells if cells else 0.0
    return Admission(
        cells=cells,
        gains=gains,
        level=level,
        weight_in_bits=bits_saved(gains, cells, share) if 0.0 < share < 1.0 else 0.0,
        parameter_cost_bits=cost_multiplier * math.log2(cells) if cells > 1 else 0.0,
        cost_multiplier=cost_multiplier,
    )


def causes_of_the_misses(step: Step, gained: np.ndarray, cells: np.ndarray) -> dict[str, int]:
    """Every gain of the step under one cause and one only, the reached included.

    The causes are tried in the order of :data:`CAUSES` and each gain takes the first that
    holds, so the buckets are mutually exclusive by construction and sum to the step's gains
    with no residual. A reading that cannot say WHY it missed a gain has not reviewed its
    failures, and a bucket named "other" is that reading wearing a label.
    """
    protein, term = gained // step.width, gained % step.width
    on_truth = np.isin(protein, step.annotated, assume_unique=False)
    in_corpus = np.isin(protein, step.under_any_code // step.width, assume_unique=False)
    descendant = descendant_cells(step, holders_of(step))[0]
    rest = ~np.isin(gained, cells, assume_unique=False)
    tried = (
        ~rest,
        rest & ~on_truth & ~in_corpus,
        rest & ~on_truth & in_corpus,
        rest & on_truth & ~step.live[term],
        rest & on_truth & step.live[term] & np.isin(gained, descendant, assume_unique=False),
        rest & on_truth & step.live[term] & ~np.isin(gained, descendant, assume_unique=False),
    )
    taken = np.zeros(len(gained), dtype=bool)
    found: dict[str, int] = {}
    for cause, holds in zip(CAUSES, tried, strict=True):
        here = holds & ~taken
        taken |= here
        found[cause] = int(here.sum())
    if not taken.all():
        raise AssertionError("a gain fell through every cause, which the causes forbid")
    return found


__all__ = [
    "ARMS",
    "CAUSES",
    "PARAMETER_COST_IN_HALF_LOGS",
    "Admission",
    "Grid",
    "Holders",
    "Reach",
    "Step",
    "a_draw_matching_the_size",
    "admitted",
    "causes_of_the_misses",
    "crossed",
    "descendant_cells",
    "grid_of",
    "holders_of",
    "in_the_grid",
    "parent_cells",
    "pooled",
    "promotion_cells",
    "reach",
    "the_rule",
    "with_the_descendant_arm",
]
