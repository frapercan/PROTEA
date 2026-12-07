"""Co-annotation from known terms: a target's known leaves, read as evidence for its new terms.

A source for partial knowledge after King, Foulger, Dwight, White and Roth (2003),
"Predicting gene function from patterns of annotation", Genome Research 13: 896-904,
read under the own-graph frame. A target's known terms are its closed state at t0, and
its category in an aspect is the t0 category's (:mod:`protea.core.t0_category`):

- **partial knowledge** where it holds terms of the aspect: each term of the aspect it
  does not hold is scored from its known leaves in that aspect, the known terms no other
  known term lies under;
- **limited knowledge** where it holds none of the aspect and some of another: each term
  of the aspect is scored from its known leaves in the other aspects;
- **no knowledge** where it holds nothing: no row.

A known leaf k gives a term t of the aspect Y scored the probability

    P(t | k) = (n(k, t) + m prior(t)) / (n(k, Y) + m)

where n(k, Y) counts the members of the population holding k and a term of Y at t0 (n(k)
itself when k is of Y), n(k, t) those holding both k and t, prior(t) is the term
frequency's propagated prior (the members holding t over those holding a term of Y,
:func:`protea.core.term_frequency.propagated`) and m is the shrinkage. A target that is
itself a member of the population is left out of its own evidence: in an aspect it holds
terms of, n(k, Y) and the prior's denominator count one member less (n(k, t) and n(t) do
not change, as the target holds no candidate), and in an aspect it holds none of, it was
never counted. The leaves are joined by the maximum, max_k P(t | k), or by noisy-OR with
the prior as its leak,

    1 - (1 - prior(t)) prod_k (1 - q_k),   q_k = max(0, (P(t | k) - prior(t)) / (1 - prior(t))),

so the prior enters once: one leaf gives max(P(t | k), prior(t)), a large m gives the
prior whatever the number of leaves, and a term every member of the aspect holds scores
1. A leaf no member holds with a term of Y says nothing when m is zero; under noisy-OR a
target whose leaves all say nothing still has the leak. The candidates of an aspect are
the terms of it some member holds, without the target's known terms, the three roots and
the terms it is denied at the cut (its NOT terms and everything under them). A row is
written when its score, rendered with four decimals as the evaluator reads it, is at or
above the first threshold of the evaluator's grid
(:data:`protea.core.count_map.reading.FLOOR_CUT`).

THE COUNTS (:class:`Counts`). Every term some member holds, with its aspect and n(t);
the members holding a term of each aspect (the prior's denominators); and, for each
aspect a leaf is read in, every known leaf k the targets read there (:class:`AspectPairs`),
with n(k, aspect), the members holding k and a term of the aspect (n(k) itself when k is
of the aspect), and n(k, t) to each term t of the aspect, never to a root or to k
itself. Only the leaves the window's targets read are counted, so no term-by-term
matrix is ever built, and each of them is listed, even one no member holds, so the
counts say which targets they serve: :func:`scored` refuses a target whose leaf they did
not count rather than score it from the prior alone. :func:`counts_table` writes the
counts as one table and :func:`read_counts` reads it back unchanged: the native writer's
evidence artifact, and the count table a bundle holds.

THE APPLY. :func:`scored` gives each target its rows as term indices and scores, and
:func:`co_annotation_rows` the same rows spelled as GO ids. ``run_co_annotation`` calls
:func:`scored` to write its set and :func:`predict` calls :func:`co_annotation_rows` on
the files a bundle holds, so the image and the native operation write the same rows. A
target's rows depend on that target alone. A term that co-occurs with none of the
target's leaves scores its prior under noisy-OR and its prior times
``max(m / (n(k, Y) + m))`` under the maximum, and is scored only where that can reach the
floor: below ``FLOOR_CUT``, or ``FLOOR_CUT / max(m / (n(k, Y) + m))``, no such term
reaches it, so the bound skips none that does.

A BUNDLE holds four files: the count table (:data:`COUNT_TABLE`), the reading
(:data:`READING_FILE`: the join, the shrinkage and the native method code it
reproduces), each target's known terms with its leaves marked and whether it is a
member of the population (:data:`KNOWN_TERMS_FILE`), and its denied terms among the
counted ones (:data:`DENIALS_FILE`), for the targets of the window the bundle was built
for; a query the bundle does not name knows nothing, is never a member and receives no
row. No image-run method declares it yet: its code names the join and the
shrinkage, which the stage driver picks on the fitting windows, and until one does the
image does not copy this module (``apps/method_runtime/Dockerfile``).

Needs numpy, scipy and pyarrow, which the image installs, and nothing of the platform's
database side: the roots are restated here, and a test holds them equal to the term
frequency's.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import scipy.sparse as sp

from protea.core.count_map.reading import FLOOR_CUT
from protea.core.domain.category import Category
from protea.core.file_stage import read_record, write_record
from protea.core.method_runtime.contract import BundleRefused

#: The aspects, in the order the counts list their terms.
ASPECTS: tuple[str, ...] = ("P", "F", "C")
#: The three roots, never a candidate: :data:`protea.core.term_frequency.ROOTS`, restated
#: so the image need not hold the platform's term frequency (the module docstring).
ROOTS: frozenset[str] = frozenset({"GO:0008150", "GO:0003674", "GO:0005575"})
#: How the leaves' evidence is joined.
JOINS: tuple[str, ...] = ("noisy_or", "max")
#: The relative margin under the bound that skips terms co-occurring with no leaf: a score
#: computed in floating point stays within 1e-14 of its exact value, far inside it.
BOUND_MARGIN = 1e-9

COUNT_TABLE = "co-annotation-counts.parquet"
READING_FILE = "co-annotation.json"
KNOWN_TERMS_FILE = "known-terms.parquet"
DENIALS_FILE = "denials.parquet"
#: The bundle's files, in the order a bundle lists them.
FILES: tuple[str, ...] = (COUNT_TABLE, READING_FILE, KNOWN_TERMS_FILE, DENIALS_FILE)
#: The bundle's true-or-false columns.
_FLAGS = frozenset({"leaf", "member"})

#: One row: the target, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


@dataclass(frozen=True)
class Reading:
    """How the leaves are read: the join and the shrinkage m."""

    join: str
    shrinkage: float

    def __post_init__(self) -> None:
        if self.join not in JOINS:
            raise BundleRefused(f"the join {self.join!r} is not one of {JOINS}")
        m = self.shrinkage
        if isinstance(m, bool) or not isinstance(m, (int, float)) or not math.isfinite(m) or m < 0:
            raise BundleRefused(f"the shrinkage {m!r} is not a finite number at or above 0")
        # A negative zero reads as zero.
        object.__setattr__(self, "shrinkage", float(m) + 0.0)


@dataclass(frozen=True)
class Knowledge:
    """What a target knows at t0: its closed state and its known leaves by aspect, its denials.

    ``known`` maps each aspect it holds terms of to its closed state there; ``leaves`` the
    same aspects to the known terms no other known term lies under; ``denied`` holds its
    NOT terms at the cut and everything under them; ``member`` says whether the target is
    itself a member of the population counted, so that it is left out of its own evidence.
    """

    known: Mapping[str, frozenset[str]] = field(default_factory=dict)
    leaves: Mapping[str, frozenset[str]] = field(default_factory=dict)
    denied: frozenset[str] = frozenset()
    member: bool = False


def knowledge_category(knowledge: Knowledge, aspect: str) -> str:
    """The target's t0 category in ``aspect`` from what it knows (``NK``, ``LK`` or ``PK``).

    The category :mod:`protea.core.t0_category` gives, read from a :class:`Knowledge`.
    """
    if knowledge.known.get(aspect):
        return Category.PARTIAL_KNOWLEDGE.code
    if any(knowledge.known.values()):
        return Category.LIMITED_KNOWLEDGE.code
    return Category.NO_KNOWLEDGE.code


def evidence_leaves(knowledge: Knowledge, aspect: str) -> frozenset[str]:
    """The known leaves the target's terms of ``aspect`` are scored from (none if it knows none)."""
    category = knowledge_category(knowledge, aspect)
    if category == Category.PARTIAL_KNOWLEDGE.code:
        return frozenset(knowledge.leaves.get(aspect, frozenset()))
    if category == Category.LIMITED_KNOWLEDGE.code:
        others = (knowledge.leaves.get(a, frozenset()) for a in ASPECTS if a != aspect)
        return frozenset().union(*others)
    return frozenset()


@dataclass(frozen=True, eq=False)
class AspectPairs:
    """The leaves counted in one aspect, ascending, with n(k, aspect) and n(k, t) for each.

    ``leaves`` lists every known leaf the targets read in the aspect, one no member holds
    included; ``in_aspect`` gives each the members holding it and a term of the aspect;
    ``counts`` has a row per leaf and a column per term of the aspect, in the order
    :class:`Counts` lists them, a leaf without a pair keeping an empty row.
    """

    leaves: tuple[str, ...]
    in_aspect: np.ndarray
    counts: sp.csr_matrix


@dataclass(frozen=True, eq=False)
class Counts:
    """What a co-annotation scores from (the module docstring).

    ``terms`` lists every counted term in aspect order (:data:`ASPECTS`) then GO id order,
    ``aspects`` their aspects and ``holders`` their n(t); ``denominators`` the members
    holding a term of each aspect; ``pairs`` the leaves counted in each aspect a leaf is
    read in, with their pairs.
    """

    terms: tuple[str, ...]
    aspects: tuple[str, ...]
    holders: np.ndarray
    denominators: Mapping[str, int]
    pairs: Mapping[str, AspectPairs]

    def __post_init__(self) -> None:
        ranked = [(ASPECTS.index(a), t) for t, a in zip(self.terms, self.aspects, strict=True)]
        if ranked != sorted(set(ranked)):
            raise BundleRefused("the counted terms are not unique in aspect then GO id order")
        if self.holders.shape != (len(self.terms),):
            raise BundleRefused("the counts give n(t) for another number of terms")
        for aspect, block in self.pairs.items():
            lo, hi = self.span(aspect)
            shape = (len(block.leaves), hi - lo)
            ordered = list(block.leaves) == sorted(set(block.leaves)) and len(block.leaves) > 0
            if not ordered or block.counts.shape != shape or block.in_aspect.shape != shape[:1]:
                raise BundleRefused(
                    f"the leaves counted in {aspect} are not one or more leaves, ascending, "
                    "each with its members in the aspect and a row of pairs by its terms"
                )

    def span(self, aspect: str) -> tuple[int, int]:
        """Where the terms of ``aspect`` lie in :attr:`terms`."""
        if aspect not in ASPECTS:
            raise BundleRefused(f"{aspect!r} is not an aspect")
        ranks = np.asarray([ASPECTS.index(a) for a in self.aspects], dtype=np.int64)
        rank = ASPECTS.index(aspect)
        return int(np.searchsorted(ranks, rank)), int(np.searchsorted(ranks, rank, "right"))

    def same_as(self, other: Counts) -> bool:
        """Whether two counts hold the same terms, numbers and pairs."""
        if (self.terms, self.aspects) != (other.terms, other.aspects):
            return False
        if dict(self.denominators) != dict(other.denominators):
            return False
        if not np.array_equal(self.holders, other.holders) or set(self.pairs) != set(other.pairs):
            return False
        return all(_same_block(self.pairs[a], other.pairs[a]) for a in self.pairs)


def _same_block(mine: AspectPairs, theirs: AspectPairs) -> bool:
    if mine.leaves != theirs.leaves or mine.counts.shape != theirs.counts.shape:
        return False
    if not np.array_equal(mine.in_aspect, theirs.in_aspect):
        return False
    a, b = mine.counts.tocsr(), theirs.counts.tocsr()
    a.sort_indices()
    b.sort_indices()
    return all(
        np.array_equal(getattr(a, part), getattr(b, part)) for part in ("indptr", "indices", "data")
    )


class _Index:
    """What scoring looks up in the counts, built once: positions, spans and the prior."""

    def __init__(self, counts: Counts) -> None:
        self.counts = counts
        self.term = {t: i for i, t in enumerate(counts.terms)}
        self.span = {a: counts.span(a) for a in ASPECTS}
        self.leaf = {a: {k: r for r, k in enumerate(b.leaves)} for a, b in counts.pairs.items()}
        denominator = np.asarray(
            [counts.denominators.get(a, 0) for a in counts.aspects], dtype=np.float64
        )
        held = counts.holders.astype(np.float64)
        self.prior = np.divide(held, denominator, out=np.zeros_like(held), where=denominator > 0)
        self.roots = np.asarray(sorted(self.term[r] for r in ROOTS if r in self.term), np.int64)
        self.by_prior: dict[str, tuple[np.ndarray, np.ndarray]] = {}
        for aspect, (lo, hi) in self.span.items():
            columns = np.setdiff1d(np.arange(lo, hi, dtype=np.int64), self.roots)
            order = columns[np.argsort(-self.prior[columns], kind="stable")]
            self.by_prior[aspect] = (order, -self.prior[order])

    def at_least(self, aspect: str, bound: float) -> np.ndarray:
        """The non-root terms of ``aspect`` whose prior is at or above ``bound``, ascending."""
        order, negated = self.by_prior[aspect]
        return np.sort(order[: int(np.searchsorted(negated, -bound, side="right"))])

    def indices(self, go_ids: Iterable[str]) -> np.ndarray:
        """The counted ones among ``go_ids``, as term indices, ascending."""
        return np.asarray(sorted({self.term[t] for t in go_ids if t in self.term}), np.int64)


_EMPTY = (np.zeros(0, np.int64), np.zeros(0, np.float64))


def _background(
    index: _Index, aspect: str, carried: np.ndarray, reading: Reading, population: float
) -> np.ndarray:
    """The terms co-occurring with no read leaf that can still reach the floor.

    Such a term scores its prior under noisy-OR (the leak) and its prior times
    ``max(m / (n(k, Y) + m))`` under the maximum. ``population`` is the prior's
    denominator for this target, the members holding a term of the aspect without it.
    """
    whole = index.counts.denominators.get(aspect, 0)
    if population <= 0 or whole <= 0:
        return _EMPTY[0]
    m = reading.shrinkage
    if reading.join == "noisy_or":
        lift = 1.0
    elif m > 0 and len(carried):
        lift = float((m / carried).max())
    else:
        return _EMPTY[0]
    # n(t) / population reaches the bound where the stored prior n(t) / whole reaches
    # the bound times population / whole.
    return index.at_least(aspect, FLOOR_CUT / lift * (1 - BOUND_MARGIN) * population / whole)


def _joined(p: np.ndarray, held: np.ndarray, population: float, join: str) -> np.ndarray:
    """Each candidate's leaf estimates ``p`` (a row per leaf) joined into its score.

    The maximum, or noisy-OR with the prior as its leak: ``room`` is 1 - prior(t), taken
    from the counts so that a term every member of the aspect holds has none and scores 1,
    and ``(1 - P(t | k)) / room``, at most 1, is each leaf's 1 - q_k.
    """
    if join == "max":
        return p.max(axis=0)
    room = (population - held) / population
    some = room > 0
    kept = np.where(some, np.clip((1.0 - p) / np.where(some, room, 1.0), 0.0, 1.0), 1.0)
    return 1.0 - room * np.prod(kept, axis=0)


def _left_out(knowledge: Knowledge, aspect: str) -> int:
    """1 where a target that is a member was counted in ``aspect``: it holds terms of it."""
    return int(knowledge.member and bool(knowledge.known.get(aspect)))


def _aspect_scores(
    index: _Index,
    target: str,
    knowledge: Knowledge,
    aspect: str,
    leaves: Sequence[str],
    reading: Reading,
) -> tuple[np.ndarray, np.ndarray]:
    """One aspect's rows for one target from its counted ``leaves``: term indices and scores."""
    if not leaves:
        return _EMPTY
    block = index.counts.pairs[aspect]
    at = np.asarray([index.leaf[aspect][k] for k in leaves], dtype=np.int64)
    own = _left_out(knowledge, aspect)
    in_aspect = block.in_aspect[at].astype(np.float64) - own
    population = float(index.counts.denominators.get(aspect, 0) - own)
    if own and (population < 0 or (in_aspect < 0).any()):
        raise BundleRefused(
            f"{target} is a member of the population that holds terms of {aspect}, and these "
            "counts cannot have counted it there"
        )
    m = reading.shrinkage
    # A leaf no member holds with a term of the aspect says nothing without the prior.
    read = in_aspect + m > 0
    carried = in_aspect[read] + m
    if reading.join == "max" and not read.any():
        return _EMPTY
    lo, _ = index.span[aspect]
    pairs = block.counts[at[read]]
    found = np.unique(pairs.indices).astype(np.int64) + lo
    candidates = np.union1d(found, _background(index, aspect, carried, reading, population))
    out = np.union1d(
        index.indices(knowledge.known.get(aspect, frozenset()) | knowledge.denied), index.roots
    )
    candidates = candidates[~np.isin(candidates, out)]
    if not len(candidates) or population <= 0:
        return _EMPTY
    held = index.counts.holders[candidates].astype(np.float64)
    both = pairs[:, candidates - lo].toarray().astype(np.float64)
    p = (both + m * held / population) / carried[:, None]
    scores = _joined(p, held, population, reading.join)
    passed = scores >= FLOOR_CUT
    return candidates[passed], scores[passed]


def _counted_leaves(index: _Index, target: str, aspect: str, knowledge: Knowledge) -> list[str]:
    """The target's leaves in ``aspect``, ascending; refused when the counts did not count one."""
    leaves = sorted(evidence_leaves(knowledge, aspect))
    counted = index.leaf.get(aspect, {})
    missing = [k for k in leaves if k not in counted]
    if missing:
        raise BundleRefused(
            f"{target} reads the leaves {missing[:5]} in {aspect}, which these counts did not "
            "count: they were counted for other targets, and a leaf they do not hold would be "
            "read from the prior alone"
        )
    return leaves


def scored(
    counts: Counts,
    knowledge: Mapping[str, Knowledge],
    targets: Iterable[str],
    reading: Reading,
) -> Iterator[tuple[str, np.ndarray, np.ndarray]]:
    """Each target, in order, with its rows as indices into ``counts.terms`` and scores: the apply.

    A target ``knowledge`` does not name knows nothing and receives no row. A target that
    reads a leaf the counts did not count is refused (:class:`AspectPairs`), and so is a
    member these counts cannot have counted: one with a leaf no counted member holds in an
    aspect it holds terms of.
    """
    index = _Index(counts)
    for target in targets:
        state = knowledge.get(target, Knowledge())
        parts = [
            _aspect_scores(
                index,
                target,
                state,
                aspect,
                _counted_leaves(index, target, aspect, state),
                reading,
            )
            for aspect in ASPECTS
        ]
        yield target, np.concatenate([t for t, _ in parts]), np.concatenate([s for _, s in parts])


def co_annotation_rows(
    counts: Counts,
    knowledge: Mapping[str, Knowledge],
    targets: Iterable[str],
    reading: Reading,
) -> Iterator[Row]:
    """Every target's rows, in the targets' order, then by term: :func:`scored` spelled out."""
    for target, terms, scores in scored(counts, knowledge, targets, reading):
        for i, score in zip(terms.tolist(), scores.tolist(), strict=True):
            yield target, counts.terms[i], counts.aspects[i], float(score)


# The count table ------------------------------------------------------------------------


def _names(codes: np.ndarray, dictionary: pa.Array, null: np.ndarray | None = None) -> pa.Array:
    """Positions into ``dictionary`` as a dictionary-encoded column, null where ``null`` says."""
    return pa.DictionaryArray.from_arrays(pa.array(codes, mask=null), dictionary)


def counts_table(counts: Counts, metadata: Mapping[str, str] | None = None) -> pa.Table:
    """The counts as one table: a row per counted term, then per aspect read its leaves and pairs.

    A term's own row has no ``known_go_id``: ``go_id`` is the term t, ``aspect`` its aspect
    and ``proteins`` n(t). A leaf's row has no ``go_id``: ``known_go_id`` is the leaf k,
    ``aspect`` the aspect it is read in and ``proteins`` n(k, aspect). A pair's row has both:
    the leaf k, the term t, the aspect it is read in (t's) and n(k, t). The denominators go
    to the schema's metadata beside ``metadata``. Names are dictionary encoded and the
    numbers are 32-bit, so a pair takes thirteen bytes in memory.
    """
    position = {t: i for i, t in enumerate(counts.terms)}
    unheld = sorted({k for block in counts.pairs.values() for k in block.leaves} - set(position))
    position.update({k: len(position) + i for i, k in enumerate(unheld)})
    names = pa.array([*counts.terms, *unheld], pa.string())
    own = np.arange(len(counts.terms), dtype=np.int32)
    ranks = np.asarray([ASPECTS.index(a) for a in counts.aspects], dtype=np.int8)
    # (known, known is null, term, term is null, aspect, proteins), part by part.
    parts = [(own * 0, True, own, False, ranks, counts.holders)]
    for rank, aspect in enumerate(ASPECTS):
        block = counts.pairs.get(aspect)
        if block is None:
            continue
        pairs = block.counts.tocsr()
        pairs.sort_indices()
        at = np.asarray([position[k] for k in block.leaves], dtype=np.int32)
        lo = np.int32(counts.span(aspect)[0])
        parts.append((at, False, at * 0, True, np.full(len(at), rank, np.int8), block.in_aspect))
        known = np.repeat(at, np.diff(pairs.indptr))
        terms = pairs.indices.astype(np.int32) + lo
        parts.append((known, False, terms, False, np.full(len(terms), rank, np.int8), pairs.data))
    sizes = [len(part[0]) for part in parts]

    def column(i: int) -> np.ndarray:
        return np.concatenate([part[i] for part in parts])

    def nulls(i: int) -> np.ndarray:
        return np.repeat(np.asarray([part[i] for part in parts], dtype=bool), sizes)

    table = pa.table(
        {
            "known_go_id": _names(column(0), names, nulls(1)),
            "go_id": _names(column(2), names, nulls(3)),
            "aspect": _names(column(4), pa.array(ASPECTS)),
            "proteins": pa.array(column(5).astype(np.int32)),
        }
    )
    about = {**(metadata or {}), "denominators": json.dumps(dict(counts.denominators))}
    return table.replace_schema_metadata(about)


def _positions(column: pa.ChunkedArray, names: pa.Array) -> np.ndarray:
    """Each value's position in ``names``, -1 where it is null or not there, chunk by chunk."""
    parts = []
    for chunk in column.chunks:
        if pa.types.is_dictionary(chunk.type):
            where = pc.index_in(chunk.dictionary.cast(pa.string()), value_set=names)
            mapped = np.append(np.asarray(where.fill_null(-1), dtype=np.int64), -1)
            found = mapped[np.asarray(chunk.indices.fill_null(-1), dtype=np.int64)]
        else:
            found = np.asarray(pc.index_in(chunk, value_set=names).fill_null(-1), np.int64)
        found[np.asarray(chunk.is_null())] = -1
        parts.append(found)
    return np.concatenate(parts) if parts else np.zeros(0, np.int64)


def _strings(table: pa.Table, name: str, rows: np.ndarray) -> list[str]:
    """The values of column ``name`` on ``rows``, as strings."""
    return table.select([name]).filter(pa.array(rows)).column(name).cast(pa.string()).to_pylist()


def read_counts(table: pa.Table) -> Counts:
    """The counts :func:`counts_table` wrote; a name given twice or a row out of place is refused."""
    no_leaf = np.asarray(table.column("known_go_id").is_null())
    no_term = np.asarray(table.column("go_id").is_null())
    if (no_leaf & no_term).any():
        raise BundleRefused(f"{COUNT_TABLE} has a row that names neither a leaf nor a term")
    rank = _positions(table.column("aspect"), pa.array(ASPECTS))
    if (rank < 0).any():
        raise BundleRefused(f"{COUNT_TABLE} names an aspect that is not one of {ASPECTS}")
    proteins = np.asarray(table.column("proteins"), dtype=np.int64)
    names = _strings(table, "go_id", no_leaf)
    if len(set(names)) != len(names):
        raise BundleRefused(f"{COUNT_TABLE} gives a term its own row twice")
    ranks = rank[no_leaf]
    order = sorted(range(len(names)), key=lambda i: (ranks[i], names[i]))
    terms = pa.array([names[i] for i in order], pa.string())
    denominators = json.loads((table.schema.metadata or {}).get(b"denominators", b"{}"))
    counted = Counts(
        terms=tuple(terms.to_pylist()),
        aspects=tuple(ASPECTS[ranks[i]] for i in order),
        holders=proteins[no_leaf][order],
        denominators={str(a): int(n) for a, n in denominators.items()},
        pairs={},
    )
    leaf_rows = ~no_leaf & no_term
    named = set(counted.terms) | set(_strings(table, "known_go_id", leaf_rows))
    universe = pa.array(sorted(named), pa.string())
    rows = _Rows(
        leaf=_positions(table.column("known_go_id"), universe),
        term=_positions(table.column("go_id"), terms),
        rank=rank,
        proteins=proteins,
        is_leaf=leaf_rows,
        is_pair=~no_leaf & ~no_term,
    )
    blocks = {a: _block(counted, a, universe, rows) for a in ASPECTS}
    return Counts(
        terms=counted.terms,
        aspects=counted.aspects,
        holders=counted.holders,
        denominators=counted.denominators,
        pairs={a: block for a, block in blocks.items() if block is not None},
    )


@dataclass(frozen=True, eq=False)
class _Rows:
    """The table's rows as positions: each row's leaf and term (-1 when null), aspect, count."""

    leaf: np.ndarray
    term: np.ndarray
    rank: np.ndarray
    proteins: np.ndarray
    is_leaf: np.ndarray
    is_pair: np.ndarray


def _block(counts: Counts, aspect: str, universe: pa.Array, rows: _Rows) -> AspectPairs | None:
    """The leaves counted in ``aspect`` and their pairs, from the table's leaf and pair rows."""
    here = rows.rank == ASPECTS.index(aspect)
    leaves_at, pairs_at = rows.is_leaf & here, rows.is_pair & here
    if not leaves_at.any():
        if pairs_at.any():
            raise BundleRefused(f"{COUNT_TABLE} has pairs read in {aspect} with no leaf row")
        return None
    leaf = rows.leaf[leaves_at]
    if len(np.unique(leaf)) != len(leaf):
        raise BundleRefused(f"{COUNT_TABLE} counts a leaf in {aspect} twice")
    order = np.argsort(leaf, kind="stable")
    row_of = np.full(len(universe), -1, dtype=np.int64)
    row_of[leaf[order]] = np.arange(len(leaf))
    lo, hi = counts.span(aspect)
    named = rows.leaf[pairs_at]
    pair_leaf = np.where(named >= 0, row_of[named], -1)
    pair_term = rows.term[pairs_at]
    if (pair_leaf < 0).any() or (pair_term < lo).any() or (pair_term >= hi).any():
        raise BundleRefused(
            f"{COUNT_TABLE} has a pair read in {aspect} whose leaf has no leaf row there or "
            "whose term is not a counted term of the aspect"
        )
    matrix = sp.csr_matrix(
        (rows.proteins[pairs_at], (pair_leaf, pair_term - lo)), shape=(len(leaf), hi - lo)
    )
    if matrix.nnz != int(pairs_at.sum()):
        raise BundleRefused(f"{COUNT_TABLE} lists a pair read in {aspect} twice")
    matrix.sort_indices()
    names = universe.take(pa.array(leaf[order])).to_pylist()
    return AspectPairs(tuple(names), rows.proteins[leaves_at][order], matrix)


# The bundle -----------------------------------------------------------------------------


def reading_document(native_code: str, reading: Reading) -> dict[str, Any]:
    """What :data:`READING_FILE` holds."""
    return {"native_code": native_code, "join": reading.join, "shrinkage": reading.shrinkage}


def write_co_annotation_inputs(
    folder: Path,
    native_code: str,
    reading: Reading,
    knowledge: Mapping[str, Knowledge],
    counts: Counts,
) -> dict[str, Path]:
    """A bundle's files besides its count table, sorted so the same inputs write the same bytes.

    Each target's known terms (``accession``, ``go_id``, ``aspect``, ``leaf``, and
    ``member``, whether the target is a member of the population counted), and its denied
    terms that are counted, the only ones a candidate can be (``accession``, ``go_id``,
    ``aspect``).
    """
    folder.mkdir(parents=True, exist_ok=True)
    write_record(folder / READING_FILE, reading_document(native_code, reading))
    known = sorted(
        (target, go_id, aspect, go_id in state.leaves.get(aspect, frozenset()), state.member)
        for target, state in knowledge.items()
        for aspect, terms in state.known.items()
        for go_id in terms
    )
    aspect_of = {t: a for t, a in zip(counts.terms, counts.aspects, strict=True)}
    denied = sorted(
        (target, go_id, aspect_of[go_id])
        for target, state in knowledge.items()
        for go_id in state.denied
        if go_id in aspect_of
    )
    _write(folder / KNOWN_TERMS_FILE, ("accession", "go_id", "aspect", "leaf", "member"), known)
    _write(folder / DENIALS_FILE, ("accession", "go_id", "aspect"), denied)
    return {name: folder / name for name in (READING_FILE, KNOWN_TERMS_FILE, DENIALS_FILE)}


def _write(path: Path, names: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
    columns = {
        name: pa.array([r[i] for r in rows], pa.bool_() if name in _FLAGS else pa.string())
        for i, name in enumerate(names)
    }
    pq.write_table(pa.table(columns), path, compression="zstd")


def read_reading(bundle: Path, native_code: str) -> Reading:
    """The bundle's reading, refused unless it reproduces ``native_code``."""
    document = read_record(bundle / READING_FILE)
    if document.get("native_code") != native_code:
        raise BundleRefused(
            f"the bundle reads the co-annotation of {document.get('native_code')!r}, and its "
            f"method reproduces {native_code!r}"
        )
    return Reading(str(document.get("join")), document.get("shrinkage"))  # type: ignore[arg-type]


def read_knowledge(bundle: Path, wanted: Iterable[str]) -> dict[str, Knowledge]:
    """The known terms, leaves, denials and membership of each wanted target the bundle names."""
    keep = pa.array(sorted(set(wanted)), pa.string())
    known: dict[str, dict[str, set[str]]] = {}
    leaves: dict[str, dict[str, set[str]]] = {}
    denied: dict[str, set[str]] = {}
    members: set[str] = set()
    table = pq.read_table(bundle / KNOWN_TERMS_FILE)
    table = table.filter(pc.is_in(table.column("accession"), value_set=keep))
    names = ("accession", "go_id", "aspect", "leaf", "member")
    for target, go_id, aspect, leaf, member in zip(
        *(table.column(n).to_pylist() for n in names), strict=True
    ):
        known.setdefault(target, {}).setdefault(aspect, set()).add(go_id)
        if leaf:
            leaves.setdefault(target, {}).setdefault(aspect, set()).add(go_id)
        if member:
            members.add(target)
    table = pq.read_table(bundle / DENIALS_FILE)
    table = table.filter(pc.is_in(table.column("accession"), value_set=keep))
    for target, go_id in zip(
        table.column("accession").to_pylist(), table.column("go_id").to_pylist(), strict=True
    ):
        denied.setdefault(target, set()).add(go_id)
    return {
        target: Knowledge(
            {a: frozenset(t) for a, t in known.get(target, {}).items()},
            {a: frozenset(t) for a, t in leaves.get(target, {}).items()},
            frozenset(denied.get(target, set())),
            target in members,
        )
        for target in sorted(known.keys() | denied.keys())
    }


def predict(bundle: Path, queries: Mapping[str, str], *, native_code: str) -> Iterator[Row]:
    """The predict path: each query's rows from the bundle's counts and its knowledge at t0.

    ``native_code`` is the native method the image-run method reproduces, which the
    bundle's reading must name. A query is read by its accession.
    """
    reading = read_reading(bundle, native_code)
    counts = read_counts(pq.read_table(bundle / COUNT_TABLE))
    knowledge = read_knowledge(bundle, queries)
    return co_annotation_rows(counts, knowledge, queries, reading)


__all__ = [
    "ASPECTS",
    "BOUND_MARGIN",
    "COUNT_TABLE",
    "DENIALS_FILE",
    "FILES",
    "JOINS",
    "KNOWN_TERMS_FILE",
    "READING_FILE",
    "ROOTS",
    "AspectPairs",
    "Counts",
    "Knowledge",
    "Reading",
    "Row",
    "co_annotation_rows",
    "counts_table",
    "evidence_leaves",
    "knowledge_category",
    "predict",
    "read_counts",
    "read_knowledge",
    "read_reading",
    "reading_document",
    "scored",
    "write_co_annotation_inputs",
]
