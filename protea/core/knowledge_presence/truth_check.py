"""The construction check's store half: a window's end rows and population from a store, and
the comparison of the truth built from them with a window's stored truth.

Invariant 9 of the knowledge-state data model: the store reproduces the stored truth of the
fitting windows, every difference attributed to a cause. The operation
``check_presence_against_window_truth`` reads the window and its stored truth; this module
reads the store and compares, without a database:

:func:`end_rows`
    one snapshot's rows as the platform's own-graph frame reads an end: the experimental
    rows without ``NOT`` by protein, and the ``NOT`` rows (the experimental ones when the
    window's ``not_codes`` is ``experimental``, every one otherwise), each GO id as written;
:func:`population`
    the window's target population read from the store's member runs: every protein, the
    superset at the start, or in Swiss-Prot at both ends with the same sequence md5;
:func:`compared`
    the six buckets of two truths, pair by pair, each pair held by one side only a
    difference;
:func:`attributed`
    each difference's cause, the first that holds of :data:`CAUSES`;
:func:`t0_categories`
    invariant 18's comparison: per (protein, aspect) the stored truth scores, the knowledge
    category at t0 read from the store on t0's own ontology with the input states untouched
    (the binding rule is a flag there, never applied; decision 21), against the category
    the stored truth files the pair's gains under (``nk``, ``lk`` or ``pk``), every
    difference attributed to the first of :data:`CATEGORY_CAUSES` that holds.

No database here: ``numpy`` and ``pyarrow`` over the store's files, and the platform's
:class:`~protea.core.evaluation.EvaluationData` for the two truths.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any, Final

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.cut_photo.formats import TRUTH_CODES
from protea.core.evaluation import EvaluationData
from protea.core.knowledge_presence.events import SliceView, category
from protea.core.knowledge_presence.keys import CODES, go_id_text
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph, binding_only
from protea.core.knowledge_presence.store import Store, read_slice
from protea.core.row_alignment import lookup_by

#: The buckets of a window's truth, in the order the platform writes them.
BUCKETS: Final[tuple[str, ...]] = ("nk", "lk", "pk", "known", "pk_known", "removed")
#: The causes a difference is attributed to, in the order they are tried.
CAUSES: Final[tuple[str, ...]] = (
    "absent_from_the_store",
    "population",
    "rows_at_t0",
    "rows_at_t1",
    "unattributed",
)
#: The populations a window may restrict its targets to, as the platform names them.
POPULATIONS: Final[tuple[str, ...]] = ("every_protein", "superset_at_t0", "swissprot_same_sequence")
_BATCH_ROWS: Final[int] = 1_000_000
#: The knowledge category the stored truth files a pair's gains under, by bucket.
STORED_CATEGORIES: Final[dict[str, str]] = {
    "nk": "no_knowledge",
    "lk": "limited_knowledge",
    "pk": "partial_knowledge",
}
#: The causes a t0 category difference is attributed to, in the order they are tried: the
#: store holds no run of the protein at t0; a ``NOT`` row of its truth group at either end
#: (the frame takes both ends' ``NOT`` ids out at both); a truth key at t0 that t0's ontology
#: cannot name; a truth term at t0 that t1's ontology no longer holds live (the frame trims
#: both ends to the terms live in both); a function side at t0 that holds nothing but the
#: binding terms (the binding rule's moment, the declared difference 5 of S12b).
CATEGORY_CAUSES: Final[tuple[str, ...]] = (
    "population",
    "not",
    "naming",
    "trimming",
    "binding_only_side",
    "unattributed",
)
#: The proteins one store read holds while the categories are compared.
_CATEGORY_SLICE: Final[int] = 2000

Rows = dict[str, set[str]]


@dataclass(frozen=True)
class EndRows:
    """One end's rows as the frame reads them: positives and ``NOT`` ids by protein."""

    positives: Rows
    negations: Rows

    def of(self, accession: str) -> tuple[frozenset[str], frozenset[str]]:
        return (
            frozenset(self.positives.get(accession, ())),
            frozenset(self.negations.get(accession, ())),
        )


def _present(batch: pa.RecordBatch, ordinal: int) -> np.ndarray:
    word = batch.column("presence_low" if ordinal < 64 else "presence_high")
    values = np.asarray(word.to_numpy(zero_copy_only=False), dtype=np.uint64)
    return ((values >> np.uint64(ordinal % 64)) & np.uint64(1)).astype(bool)


def end_rows(store: Store, ordinal: int, experimental_not_only: bool) -> EndRows:
    """The rows of the snapshot of ``ordinal`` as the own-graph frame reads an end."""
    truth = np.zeros(len(CODES), dtype=bool)
    truth[[CODES.index(code) for code in TRUTH_CODES]] = True
    positives: Rows = defaultdict(set)
    negations: Rows = defaultdict(set)
    columns = ["accession", "go_id", "code", "negated", "presence_low", "presence_high"]
    for batch in pq.ParquetFile(store.folder / "keys.parquet").iter_batches(
        _BATCH_ROWS, columns=columns
    ):
        held = _present(batch, ordinal)
        codes = np.asarray(batch.column("code").to_numpy(zero_copy_only=False), dtype=np.int64)
        negated = np.asarray(batch.column("negated").to_numpy(zero_copy_only=False), dtype=bool)
        experimental = truth[codes]
        for wanted, into in (
            (held & experimental & ~negated, positives),
            (held & negated & (experimental | (not experimental_not_only)), negations),
        ):
            mask = pa.array(wanted)
            accessions = pc.filter(batch.column("accession"), mask).to_pylist()
            go_ids = pc.filter(batch.column("go_id"), mask).to_pylist()
            for accession, number in zip(accessions, go_ids, strict=True):
                into[accession].add(go_id_text(int(number)))
    return EndRows(dict(positives), dict(negations))


def _runs_at(store: Store, ordinal: int) -> pa.Table:
    return pq.read_table(
        store.folder / "members.parquet",
        columns=["accession", "superset", "in_swissprot", "sequence_md5"],
        filters=[("first", "<=", ordinal), ("last", ">=", ordinal)],
    )


def held_at(store: Store, ordinals: Collection[int]) -> frozenset[str]:
    """The accessions with a member run at any of ``ordinals``."""
    return frozenset(
        accession
        for ordinal in ordinals
        for accession in _runs_at(store, ordinal).column("accession").to_pylist()
    )


def population(store: Store, rule: str, t0: int, t1: int) -> frozenset[str] | None:
    """The window's target population read from the store's runs; None for every protein."""
    if rule not in POPULATIONS:
        raise ValueError(f"unknown target population {rule!r}; expected one of {POPULATIONS}")
    if rule == "every_protein":
        return None
    start = _runs_at(store, t0)
    if rule == "superset_at_t0":
        return frozenset(start.filter(start.column("superset")).column("accession").to_pylist())

    def sequences(table: pa.Table) -> dict[str, str]:
        kept = table.filter(pc.and_(table["in_swissprot"], pc.is_valid(table["sequence_md5"])))
        rows = kept.select(["accession", "sequence_md5"]).to_pylist()
        found = lookup_by(rows, lambda r: r["accession"], context=f"the runs at {t0} or {t1}")
        return {accession: row["sequence_md5"] for accession, row in found.items()}

    before, after = sequences(start), sequences(_runs_at(store, t1))
    return frozenset(a for a, md5 in before.items() if after.get(a) == md5)


@dataclass
class Comparison:
    """Two truths pair by pair: per bucket, the pairs both hold and the differences."""

    both: Counter[str] = field(default_factory=Counter)
    differences: list[dict[str, Any]] = field(default_factory=list)

    def counts(self) -> dict[str, dict[str, int]]:
        """Per bucket, the pairs both hold and those held by the store's or the stored only."""
        sides: Counter[tuple[str, str]] = Counter(
            (d["bucket"], d["side"]) for d in self.differences
        )
        return {
            bucket: {
                "both": self.both[bucket],
                "store_only": sides[(bucket, "store_only")],
                "stored_only": sides[(bucket, "stored_only")],
            }
            for bucket in BUCKETS
        }

    def accessions(self) -> frozenset[str]:
        return frozenset(d["accession"] for d in self.differences)


def compared(built: EvaluationData, stored: EvaluationData) -> Comparison:
    """The six buckets of the truth built from the store against the stored truth."""
    result = Comparison()
    for bucket in BUCKETS:
        mine: Mapping[str, set[str]] = getattr(built, bucket)
        theirs: Mapping[str, set[str]] = getattr(stored, bucket)
        for accession in sorted(set(mine) | set(theirs)):
            ours, kept = mine.get(accession, set()), theirs.get(accession, set())
            result.both[bucket] += len(ours & kept)
            for side, terms in (("store_only", ours - kept), ("stored_only", kept - ours)):
                result.differences.extend(
                    {"bucket": bucket, "accession": accession, "go_id": go_id, "side": side}
                    for go_id in sorted(terms)
                )
    return result


@dataclass(frozen=True)
class Evidence:
    """What a cause is read from: the store's accessions at either end, both populations
    (None when the window keeps every protein), and both ends' rows from the store and from
    the platform, for the accessions that differ."""

    held: frozenset[str]
    store_population: frozenset[str] | None
    platform_population: frozenset[str] | None
    store_rows: tuple[EndRows, EndRows]
    platform_rows: tuple[EndRows, EndRows]


def cause_of(accession: str, evidence: Evidence) -> str:
    """The first cause of :data:`CAUSES` that holds of one accession."""
    if accession not in evidence.held:
        return CAUSES[0]
    mine, theirs = evidence.store_population, evidence.platform_population
    if mine is not None and theirs is not None and (accession in mine) != (accession in theirs):
        return CAUSES[1]
    for end, cause in ((0, CAUSES[2]), (1, CAUSES[3])):
        if evidence.store_rows[end].of(accession) != evidence.platform_rows[end].of(accession):
            return cause
    return CAUSES[4]


def attributed(comparison: Comparison, evidence: Evidence) -> list[dict[str, Any]]:
    """Every difference with its cause."""
    causes = {a: cause_of(a, evidence) for a in comparison.accessions()}
    return [{**d, "cause": causes[d["accession"]]} for d in comparison.differences]


def by_cause(differences: list[dict[str, Any]]) -> dict[str, int]:
    """How many differences each cause explains, every cause named."""
    found = Counter(d["cause"] for d in differences)
    return {cause: found[cause] for cause in CAUSES}


def stored_categories(stored: EvaluationData, axis: EndOntology) -> dict[tuple[str, str], str]:
    """Per (protein, aspect) the stored truth scores, the category it files the gains under;
    a gained term ``axis`` (t0's ontology) does not hold live names no aspect and is left out,
    as the frame trims it. A pair whose gains the stored truth files under two categories
    gets both names joined by ``+``, which no store category equals."""
    found: dict[tuple[str, str], set[str]] = defaultdict(set)
    for bucket, name in STORED_CATEGORIES.items():
        held: Mapping[str, set[str]] = getattr(stored, bucket)
        for accession, terms in held.items():
            for term in terms:
                aspect = axis.live.get(term)
                if aspect is not None:
                    found[(accession, aspect)].add(name)
    return {pair: "+".join(sorted(names)) for pair, names in found.items()}


def _category_cause(
    view: SliceView, accession: str, ends: tuple[int, int], axis_t1: EndOntology
) -> str:
    """The first of :data:`CATEGORY_CAUSES` that holds of one protein."""
    t0, t1 = ends
    if view.run(accession, t0) is None:
        return CATEGORY_CAUSES[0]
    truth = {
        ordinal: [
            k for k in view.keys_at(accession, ordinal) if view.group_of(k, ordinal) == "truth"
        ]
        for ordinal in ends
    }
    if any(key.negated for ordinal in ends for key in truth[ordinal]):
        return CATEGORY_CAUSES[1]
    named = [view.namer(key.go_id) for key in truth[t0]]
    if any(name is None for name in named):
        return CATEGORY_CAUSES[2]
    if any(name not in axis_t1.live for name in named):
        return CATEGORY_CAUSES[3]
    closed = view.state(accession, "truth", t0).closed
    if binding_only(closed, view.namer, view.binding):
        return CATEGORY_CAUSES[4]
    return CATEGORY_CAUSES[5]


def t0_categories(
    store: Store,
    ends: tuple[int, int],
    stored: Mapping[tuple[str, str], str],
    axes: tuple[EndOntology, EndOntology],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Invariant 18: the t0 category of every (protein, aspect) of ``stored`` read from the
    store against the stored one, with the counts and every difference attributed.

    ``ends`` are the window's two ordinals in the store, ``axes`` its two native
    ontologies. The store's category is :func:`.events.category` on t0's axis under the
    truth-only rule, the truth group's state at t0 untouched by the binding rule.
    """
    t0, _t1 = ends
    graph = Graph(axes[0])
    pairs = sorted(stored)
    proteins = sorted({accession for accession, _ in pairs})
    differences: list[dict[str, Any]] = []
    table: Counter[tuple[str, str]] = Counter()
    binding_side: set[str] = set()
    for start in range(0, len(proteins), _CATEGORY_SLICE):
        piece = proteins[start : start + _CATEGORY_SLICE]
        view = SliceView(store, read_slice(store, piece), graph, TRUTH_ONLY)
        wanted = set(piece)
        causes: dict[str, str] = {}
        for accession in piece:
            closed = view.state(accession, "truth", t0).closed
            if binding_only(closed, view.namer, view.binding):
                binding_side.add(accession)
        for accession, aspect in (p for p in pairs if p[0] in wanted):
            theirs = stored[(accession, aspect)]
            mine = category(view, accession, aspect, t0)
            table[(theirs, mine)] += 1
            if mine == theirs:
                continue
            if accession not in causes:
                causes[accession] = _category_cause(view, accession, ends, axes[1])
            differences.append(
                {
                    "accession": accession,
                    "aspect": aspect,
                    "stored": theirs,
                    "store": mine,
                    "cause": causes[accession],
                }
            )
    found = Counter(d["cause"] for d in differences)
    summary = {
        "pairs": len(pairs),
        "equal": len(pairs) - len(differences),
        "differences": len(differences),
        "by_cause": {cause: found[cause] for cause in CATEGORY_CAUSES},
        "stored_by_store": [
            {"stored": theirs, "store": mine, "pairs": n}
            for (theirs, mine), n in sorted(table.items())
        ],
        "binding_only_function_proteins": len(binding_side),
    }
    return summary, differences


__all__ = [
    "BUCKETS",
    "CATEGORY_CAUSES",
    "CAUSES",
    "POPULATIONS",
    "STORED_CATEGORIES",
    "Comparison",
    "EndRows",
    "Evidence",
    "attributed",
    "by_cause",
    "cause_of",
    "compared",
    "end_rows",
    "held_at",
    "population",
    "stored_categories",
    "t0_categories",
]
