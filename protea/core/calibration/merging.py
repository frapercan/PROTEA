"""The adaptive merges of calibration strata, chosen by out-of-fold Brier score.

A source's rows start in their finest strata (:mod:`protea.core.calibration.calibration_stratum`)
and are merged, with no fixed minimum size, wherever a pooled map predicts the
held-out labels no worse than separate maps. The score of a group of strata is
its out-of-fold squared error over the folds the choice may read
(:class:`FoldScorer`): each of those folds in turn is scored by an isotonic map
fitted on the others, and the errors are summed (a Brier score times the rows).
A merge happens when the pooled error is at most the sum of the separate ones.

**The order** (regime calibration, method 21 of the design):

1. **Bands**: within each (cell, channel, route), along the ordered band axis
   (:data:`~protea.core.calibration.calibration_stratum.BAND_ORDER`), the adjacent pair whose
   merge lowers the error most (or keeps it equal) is merged, and this repeats.
2. **Routes into their parent**: within each (cell, channel), the routes pooled
   (with their bands merged again on the pooled rows) replace the separate routes
   when no worse.
3. **Channels into their parent**: within each cell, likewise.
4. **Categories, only as a last resort**: a stratum without a positive or without
   a negative row in some outer fold's training folds (each taken whole, as one
   part: a fold's choice judges the folds its model trains on, the full choice
   every outer fold's) merges with the one stratum holding its matching key in
   another category: the same source,
   aspect, channel, route and band (the twin of its first key that has one), along
   :data:`~protea.core.calibration.calibration_stratum.MERGE_DIRECTIONS` (no
   knowledge toward limited; limited toward no knowledge, then partial; partial
   toward limited), each category of a merged stratum adding its own directions in
   turn. Every merge is logged, and a stratum still degenerate when no direction
   holds a twin is refused (:class:`UnmergeableStratum`), never left as it is.

The source and the aspect never merge: a plan is built per source, and step 4 is
the only step that joins two cells, both of one aspect.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from protea.core.calibration.calibration_stratum import (
    BAND_ORDER,
    CATEGORY_ORDER,
    StratumKey,
    adjacent_categories,
)
from protea.core.calibration.isotonic import fit_isotonic, squared_error

Group = frozenset[int]


@dataclass(frozen=True)
class StratumRows:
    """One source's fitting rows: each row's stratum (an index into ``keys``), score, label, fold."""

    keys: tuple[StratumKey, ...]
    key_index: np.ndarray
    scores: np.ndarray
    labels: np.ndarray
    folds: np.ndarray

    def __post_init__(self) -> None:
        n = self.key_index.shape[0]
        if not (self.scores.shape[0] == self.labels.shape[0] == self.folds.shape[0] == n):
            raise ValueError("every row of a stratum table has a key, a score, a label and a fold")


@dataclass(frozen=True)
class MergeStep:
    """One merge the plan made: its level, the node it was made in, what it joined, and why."""

    level: str
    node: str
    joined: tuple[str, ...]
    separate: float
    pooled: float

    def document(self) -> dict[str, Any]:
        return {
            "level": self.level,
            "node": self.node,
            "joined": list(self.joined),
            "out_of_fold_squared_error_separate": self.separate,
            "out_of_fold_squared_error_pooled": self.pooled,
        }


@dataclass(frozen=True)
class MergePlan:
    """The final strata, each a set of the table's keys, and the merges that made them."""

    keys: tuple[StratumKey, ...]
    strata: tuple[tuple[int, ...], ...]
    log: tuple[MergeStep, ...]

    def stratum_of_key(self) -> dict[str, int]:
        """Each key, as text, to its final stratum's position."""
        return {self.keys[k].text(): s for s, group in enumerate(self.strata) for k in group}

    def document(self) -> dict[str, Any]:
        return {
            "strata": [[self.keys[k].text() for k in group] for group in self.strata],
            "merges": [step.document() for step in self.log],
        }


class FoldScorer:
    """The out-of-fold squared error of a group of strata over the folds a choice may read.

    ``parts`` are the training parts a stratum must hold a positive and a negative in
    (:meth:`degenerate`): the training folds of each outer fold the choice serves, one
    part for a fold's choice (all of ``available``), by default.
    """

    def __init__(
        self,
        table: StratumRows,
        available: Sequence[int],
        parts: Sequence[Sequence[int]] | None = None,
    ) -> None:
        self.table = table
        self.available = tuple(int(f) for f in available)
        self.parts = tuple(
            tuple(int(f) for f in part) for part in (parts if parts is not None else [available])
        )
        usable = np.isin(table.folds, np.asarray(self.available, dtype=np.int64))
        self._rows: dict[int, np.ndarray] = {}
        for k in range(len(table.keys)):
            self._rows[k] = np.flatnonzero(usable & (table.key_index == k))
        self._base = {}
        for g in self.available:
            train = usable & (table.folds != g)
            self._base[g] = float(table.labels[train].mean()) if train.any() else 0.0
        self._cache: dict[Group, float] = {}

    def rows(self, group: Group) -> np.ndarray:
        return np.concatenate([self._rows[k] for k in sorted(group)])

    def error(self, group: Group) -> float:
        """The group's out-of-fold squared error; a held-out fold with no training rows reads the base rate."""
        if group in self._cache:
            return self._cache[group]
        rows = self.rows(group)
        folds, scores, labels = (
            self.table.folds[rows],
            self.table.scores[rows],
            self.table.labels[rows],
        )
        total = 0.0
        for g in self.available:
            test = folds == g
            if not test.any():
                continue
            train = ~test
            if train.any():
                predicted = fit_isotonic(scores[train], labels[train])(scores[test])
            else:
                predicted = np.full(int(test.sum()), self._base[g])
            total += squared_error(predicted, labels[test])
        self._cache[group] = total
        return total

    def partition_error(self, groups: Iterable[Group]) -> float:
        return float(sum(self.error(g) for g in groups))

    def degenerate(self, group: Group) -> bool:
        """True when some outer fold's training folds hold no positive or no negative of it.

        Judged on :attr:`parts`, each a training part taken whole (design-final 3.10):
        the folds a fold's model trains on, not the smaller unions the merges' own
        cross-validation reads.
        """
        rows = self.rows(group)
        folds, labels = self.table.folds[rows], self.table.labels[rows]
        for part in self.parts:
            train = labels[np.isin(folds, np.asarray(part, dtype=np.int64))]
            if train.size == 0 or train.min() == train.max():
                return True
        return False


def _names(keys: Sequence[StratumKey], group: Group, part: Callable[[StratumKey], str]) -> str:
    return "+".join(sorted({part(keys[k]) for k in group}, key=_band_position))


def _band_position(value: str) -> tuple[int, str]:
    return (BAND_ORDER.index(value), value) if value in BAND_ORDER else (len(BAND_ORDER), value)


@dataclass
class _Merger:
    """The recursive walk of steps 1 to 3 over one source's keys."""

    scorer: FoldScorer

    @property
    def keys(self) -> tuple[StratumKey, ...]:
        return self.scorer.table.keys

    def bands(self, members: Sequence[int], node: str) -> tuple[list[Group], list[MergeStep]]:
        by_band: dict[str, set[int]] = {}
        for k in members:
            by_band.setdefault(self.keys[k].band, set()).add(k)
        groups = [frozenset(by_band[b]) for b in sorted(by_band, key=_band_position)]
        log: list[MergeStep] = []
        while len(groups) > 1:
            best: tuple[float, int, float, float] | None = None
            for i in range(len(groups) - 1):
                separate = self.scorer.error(groups[i]) + self.scorer.error(groups[i + 1])
                pooled = self.scorer.error(groups[i] | groups[i + 1])
                if pooled <= separate and (best is None or separate - pooled > best[0]):
                    best = (separate - pooled, i, separate, pooled)
            if best is None:
                break
            _, i, separate, pooled = best
            joined = tuple(_names(self.keys, g, lambda key: key.band) for g in groups[i : i + 2])
            log.append(MergeStep("band", node, joined, separate, pooled))
            groups[i : i + 2] = [groups[i] | groups[i + 1]]
        return groups, log

    def _pool(
        self,
        members: Sequence[int],
        node: str,
        level: str,
        below: Callable[[Sequence[int], str], tuple[list[Group], list[MergeStep]]],
    ) -> tuple[list[Group], list[MergeStep]]:
        """Each value of ``level`` apart (merged below), or all of them pooled when no worse."""
        part = _PARTS[level]
        values = sorted({part(self.keys[k]) for k in members})
        separate: list[Group] = []
        separate_log: list[MergeStep] = []
        for value in values:
            chosen = [k for k in members if part(self.keys[k]) == value]
            groups, log = below(chosen, f"{node}/{level}={value}")
            separate += groups
            separate_log += log
        if len(values) < 2:
            return separate, separate_log
        pooled, pooled_log = below(members, f"{node}/{level}=pooled")
        apart = self.scorer.partition_error(separate)
        together = self.scorer.partition_error(pooled)
        if together <= apart:
            return pooled, [*pooled_log, MergeStep(level, node, tuple(values), apart, together)]
        return separate, separate_log

    def routes(self, members: Sequence[int], node: str) -> tuple[list[Group], list[MergeStep]]:
        return self._pool(members, node, "route", self.bands)

    def channels(self, members: Sequence[int], node: str) -> tuple[list[Group], list[MergeStep]]:
        return self._pool(members, node, "channel", self.routes)


#: How each pooled level reads its value off a key.
_PARTS: dict[str, Callable[[StratumKey], str]] = {
    "route": lambda key: key.route,
    "channel": lambda key: key.channel,
}


class UnmergeableStratum(ValueError):
    """A degenerate stratum that no category rule can merge: refused, never left as it is."""


def _directions(keys: Sequence[StratumKey], group: Group) -> list[str]:
    """The categories ``group`` may merge toward, in order: each of its categories' in turn."""
    held = sorted({keys[k].category for k in group}, key=CATEGORY_ORDER.index)
    out: list[str] = []
    for category in held:
        for toward in adjacent_categories(category):
            if toward not in held and toward not in out:
                out.append(toward)
    return out


def _matching_group(
    keys: Sequence[StratumKey], groups: list[Group], group: Group, category: str
) -> Group | None:
    """The one stratum holding the twin, in ``category``, of ``group``'s first key with one."""
    where = {key: k for k, key in enumerate(keys)}
    for k in sorted(group, key=lambda k: keys[k].text()):
        twin = where.get(keys[k].with_category(category))
        if twin is None:
            continue
        for other in groups:
            if other is not group and twin in other:
                return other
    return None


def _category_merges(
    scorer: FoldScorer, groups: list[Group]
) -> tuple[list[Group], list[MergeStep]]:
    """Step 4: each degenerate stratum joins its matching key's stratum, or is refused."""
    keys = scorer.table.keys
    log: list[MergeStep] = []
    while True:
        degenerate = [g for g in groups if scorer.degenerate(g)]
        if not degenerate:
            return groups, log
        group = min(degenerate, key=lambda g: min(keys[k].text() for k in g))
        tried = _directions(keys, group)
        for category in tried:
            target = _matching_group(keys, groups, group, category)
            if target is None:
                continue
            joined = group | target
            first = keys[min(group, key=lambda k: keys[k].text())]
            log.append(
                MergeStep(
                    "category",
                    f"{first.source}/{first.aspect}",
                    (
                        "+".join(
                            sorted({keys[k].category for k in group}, key=CATEGORY_ORDER.index)
                        ),
                        category,
                    ),
                    scorer.partition_error([group, target]),
                    scorer.error(joined),
                )
            )
            groups = [g for g in groups if g is not group and g is not target] + [joined]
            break
        else:
            names = sorted(keys[k].text() for k in group)
            raise UnmergeableStratum(
                f"stratum {names} lacks a positive or a negative row in an outer fold's "
                f"training folds, and no stratum holds its matching key in the categories it "
                f"may merge toward ({tried}); a stratum no rule can merge is refused"
            )


def choose_merges(
    table: StratumRows,
    available: Sequence[int],
    parts: Sequence[Sequence[int]] | None = None,
) -> MergePlan:
    """The final strata of one source, chosen by cross-validation over ``available`` folds.

    ``parts`` are the training parts of the outer folds the choice serves, which a
    stratum's degeneracy is judged on (:meth:`FoldScorer.degenerate`); by default
    ``available`` as one part, a fold's choice.
    """
    scorer = FoldScorer(table, available, parts)
    merger = _Merger(scorer)
    present = {int(k) for k in np.unique(table.key_index[np.isin(table.folds, list(available))])}
    nodes: dict[tuple[str, str, str], list[int]] = {}
    for k in sorted(present):
        key = table.keys[k]
        nodes.setdefault((key.source, key.aspect, key.category), []).append(k)
    groups: list[Group] = []
    log: list[MergeStep] = []
    for (source, aspect, category), members in sorted(
        nodes.items(), key=lambda item: (item[0][0], item[0][1], CATEGORY_ORDER.index(item[0][2]))
    ):
        found, steps = merger.channels(members, f"{source}/{category}:{aspect}")
        groups += found
        log += steps
    groups, steps = _category_merges(scorer, groups)
    log += steps
    ordered = sorted((tuple(sorted(g)) for g in groups), key=lambda g: table.keys[g[0]].text())
    return MergePlan(keys=table.keys, strata=tuple(ordered), log=tuple(log))


__all__ = [
    "FoldScorer",
    "MergePlan",
    "MergeStep",
    "StratumRows",
    "UnmergeableStratum",
    "choose_merges",
]
