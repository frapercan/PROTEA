"""The counts table per atomic step and stratum, and the campaign blocks named from it.

Invariant 20 of the knowledge-state data model: before anything is trained, the events of
every atomic step (two consecutive snapshots of the store) are counted per stratum, with
n on both populations of section 5.6:

``at_risk``
    the training population: every protein that is a member at the step's earlier end
    under the truth-only rule, chosen there alone (decision 10), every evidence group a
    target block censored per group at the later end by the observation mask;
``swissprot_same_sequence``
    the platform population every reading is read on: in Swiss-Prot at both ends with the
    same sequence.

Each row is one cell of :data:`STRATA` with its proteins and pairs. The strata are those of
section 5.7 that a store holds: the step and its horizon, the evidence group, the aspect,
the knowledge category at t0, the event, a gain's origin and kind, a loss's cause and
whether the protein left the photo, the evidence tier and the assigner of a gain's action,
the history depth at t0, and the binding flag at t0. The identity and length bands of the
ladder's standard strata are not held (:data:`STRATA_NOT_HELD`, which the reading records
with the reason, for the author to rule on before S12b reads the counts).

**Campaign blocks (section 5.12, decision 11).** A block is an (assigner, code) pair. Each
gets its share of a step's annotation-origin gains (``source_block_gain_share``, the gains
whose action is one of its keys) and of its keys gone (``source_block_loss_share``). A
block is named at a step when describing that step's gains with a block-specific rate saves
more bits than the extra parameter costs (the saving in log-likelihood, in bits, exceeds
half the base-2 log of the step's gain count), against the null that the block keeps its
share over every step counted. No fixed threshold: :func:`named_blocks` lists the named
blocks in order of bits saved, each with the direction of its departure (a burst above its
share, or a step it fell silent in). On a store whose steps are not the series' atomic steps the
names are provisional, named again on the series store.

One reader view per slice of proteins serves every step, so each protein's state at each
snapshot is computed once. The slices are independent and their counts add up exactly, so
:func:`count_steps` can count them in processes of their own: one process counts the
heaviest slices alone and its own measured memory peak sizes how many run side by side
(:mod:`protea.core.knowledge_presence._process_budget`); the counts add up, so the table is
the one a single process counts.

Standard library and ``pyarrow`` only, with the events of this package.
"""

from __future__ import annotations

import functools
import math
import multiprocessing
import os
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence._process_budget import (
    memory_headroom,
    own_peak_bytes,
    sized_processes,
    usable_cores,
)
from protea.core.knowledge_presence.events import TIER, SliceView, Transition, transition
from protea.core.knowledge_presence.observation import MEMBER_RULES, TRUTH_ONLY
from protea.core.knowledge_presence.states import Graph
from protea.core.knowledge_presence.store import Store, read_slice

#: The populations a count is read on (section 5.6), as the events name them.
POPULATIONS: Final[tuple[str, ...]] = ("at_risk", "swissprot_same_sequence")
#: The strata of a counts row, in order.
STRATA: Final[tuple[str, ...]] = (
    "earlier",
    "later",
    "horizon_days",
    "horizon_steps",
    "group",
    "aspect",
    "category_t0",
    "event",
    "origin",
    "kind",
    "cause",
    "left_membership",
    "action_tier",
    "action_assigner",
    "history_depth",
    "binding_only_function_t0",
)
#: The strata of section 5.7 the counts do not hold, each with the reason.
STRATA_NOT_HELD: Final[dict[str, str]] = {
    "identity_band": (
        "each protein's placement against the truth members at t0 needs a homology search at "
        "t0, which the store does not hold and a photo holds only at an opening cut"
    ),
    "length_band": (
        "the sequence length is the platform's, by the run's sequence md5; the counts cells "
        "carry no accession, so the band is not joined here"
    ),
}
#: The proteins one reader view holds.
SLICE_SIZE: Final[int] = 2000
#: Fixes how many processes count the slices; unset, they are sized from the machine.
PROCESSES_ENV: Final[str] = "PROTEA_KNOWLEDGE_TRANSITION_PROCESSES"
_STRATA_TYPES: Final[dict[str, pa.DataType]] = {
    "earlier": pa.int32(),
    "later": pa.int32(),
    "horizon_days": pa.int32(),
    "horizon_steps": pa.int32(),
    "left_membership": pa.bool_(),
    "action_tier": pa.int8(),
    "history_depth": pa.int32(),
    "binding_only_function_t0": pa.bool_(),
}
#: The counts table: a population, the strata, then the proteins and pairs of the cell.
COUNTS_SCHEMA: Final[pa.Schema] = pa.schema(
    [("population", pa.string())]
    + [(name, _STRATA_TYPES.get(name, pa.string())) for name in STRATA]
    + [("proteins", pa.int64()), ("pairs", pa.int64())]
)
#: The blocks table: per step and (assigner, code) block, its counts and its two shares.
BLOCKS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("earlier", pa.int32()),
        ("later", pa.int32()),
        ("assigner", pa.string()),
        ("code", pa.string()),
        ("gains", pa.int64()),
        ("step_gains", pa.int64()),
        ("keys_at_t0", pa.int64()),
        ("keys_gone", pa.int64()),
        ("step_keys_gone", pa.int64()),
        ("source_block_gain_share", pa.float64()),
        ("source_block_loss_share", pa.float64()),
    ]
)


def secondary_links(store: Store) -> dict[int, dict[str, list[str]]]:
    """Per ordinal, each primary's secondary accessions there, read once from the runs."""
    table = pq.read_table(
        store.folder / "members.parquet", columns=["accession", "first", "last", "secondary_of"]
    )
    table = table.filter(pc.greater(pc.list_value_length(table.column("secondary_of")), 0))
    links: dict[int, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for row in table.to_pylist():
        for ordinal in range(int(row["first"]), int(row["last"]) + 1):
            for primary in row["secondary_of"]:
                links[ordinal][primary].append(row["accession"])
    return {o: {p: sorted(found) for p, found in by.items()} for o, by in links.items()}


def _cell(event: Mapping[str, Any]) -> tuple[Any, ...]:
    tier = TIER.get(event["action_group"]) if event["action_group"] else None
    values = {**event, "action_tier": tier}
    return tuple(values[name] for name in STRATA)


@dataclass
class Tally:
    """What the counts pass adds up: pairs and proteins per cell, the blocks per step."""

    pairs: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    proteins: Counter[tuple[Any, ...]] = field(default_factory=Counter)
    gains: Counter[tuple[int, int, str, str]] = field(default_factory=Counter)
    keys_at_t0: Counter[tuple[int, int, str, str]] = field(default_factory=Counter)
    keys_gone: Counter[tuple[int, int, str, str]] = field(default_factory=Counter)
    at_risk: Counter[tuple[int, int]] = field(default_factory=Counter)

    def add(self, result: Transition) -> None:
        """One step's events of one slice: proteins counted once per cell in the slice."""
        seen: dict[tuple[Any, ...], set[str]] = defaultdict(set)
        step = (result.earlier, result.later)
        for event in result.events:
            cell = _cell(event)
            for population in POPULATIONS:
                if event[population]:
                    self.pairs[(population, *cell)] += 1
                    seen[(population, *cell)].add(event["accession"])
            if event["event"] == "gain" and event["origin"] == "new_assertion":
                self.gains[(*step, event["action_assigner"], event["action_code"])] += 1
        for cell, accessions in seen.items():
            self.proteins[cell] += len(accessions)
        for (assigner, code), n in result.blocks_at_t0.items():
            self.keys_at_t0[(*step, assigner, code)] += n
        for (assigner, code), n in result.blocks_gone.items():
            self.keys_gone[(*step, assigner, code)] += n

    def add_tally(self, other: Tally) -> None:
        """Another slice's tally: its proteins are not this one's, so every count adds."""
        self.pairs.update(other.pairs)
        self.proteins.update(other.proteins)
        self.gains.update(other.gains)
        self.keys_at_t0.update(other.keys_at_t0)
        self.keys_gone.update(other.keys_gone)
        self.at_risk.update(other.at_risk)


def _secondaries(
    links: Mapping[int, Mapping[str, list[str]]], piece: Sequence[str], last: int
) -> set[str]:
    return {s for o in range(last + 1) for a in piece for s in links.get(o, {}).get(a, ())}


def ever_at_risk(store: Store, last: int) -> list[str]:
    """The accessions that are members under the truth-only rule at some snapshot before
    the one of ordinal ``last``: the only ones a step up to it can hold at risk."""
    flags = list(MEMBER_RULES[TRUTH_ONLY])
    table = pq.read_table(
        store.folder / "members.parquet",
        columns=["accession", *flags],
        filters=[("first", "<", last)],
    )
    member = functools.reduce(pc.or_, (table.column(flag) for flag in flags))
    return sorted(set(table.filter(member).column("accession").to_pylist()))


def _count_slice(
    store: Store,
    graph: Graph,
    links: Mapping[int, Mapping[str, list[str]]],
    piece: Sequence[str],
    last: int,
) -> Tally:
    """Every atomic step up to the ordinal ``last`` over one slice's proteins at risk."""
    tally = Tally()
    extra = _secondaries(links, piece, last)
    view = SliceView(store, read_slice(store, [*piece, *extra]), graph, TRUTH_ONLY)
    for ordinal in range(last):
        at_risk = [a for a in piece if view.member(a, ordinal)]
        if not at_risk:
            continue
        later = links.get(ordinal + 1, {})
        merged = {a: later[a] for a in at_risk if a in later}
        result = transition(view, at_risk, (ordinal, ordinal + 1), merged)
        tally.at_risk[(result.earlier, result.later)] += len(at_risk)
        tally.add(result)
        # The next step reads the later end and the folded history only.
        view.forget_before(ordinal + 1)
    return tally


#: What a counting process holds between its slices: the store, its graph and its links,
#: or the error that kept it from reading them.
_PROCESS: dict[str, Any] = {}
#: The heaviest slices (by keys read) the first process counts alone before the others
#: start: its peak over them sizes how many run side by side.
PROBE_SLICES: Final[int] = 2


def _start_process(store: Store, axis: EndOntology, last: int, threads: int) -> None:
    # An error here would only reach the parent as a broken pool, its cause lost on the
    # child's standard error; it is kept and raised with each slice instead.
    try:
        pa.set_cpu_count(threads)
        _PROCESS.update(store=store, graph=Graph(axis), links=secondary_links(store), last=last)
    except Exception as error:  # noqa: BLE001 - raised again by every slice
        _PROCESS["failed"] = error


def _process_slice(piece: Sequence[str]) -> tuple[Tally, int]:
    """One slice counted in a counting process, with the process's own memory peak."""
    p = _PROCESS
    if "failed" in p:
        raise p["failed"]
    tally = _count_slice(p["store"], p["graph"], p["links"], piece, p["last"])
    return tally, own_peak_bytes()


def slice_weights(store: Store, candidates: Sequence[str], slice_size: int) -> list[int]:
    """The keys each slice of ``candidates`` reads, read from the accession column of
    ``keys.parquet`` one row group at a time."""
    weights = [0] * math.ceil(len(candidates) / slice_size)
    values = pa.array(candidates, pa.string())
    with pq.ParquetFile(store.folder / "keys.parquet") as keys:
        for group in range(keys.metadata.num_row_groups):
            found = pc.index_in(keys.read_row_group(group, columns=["accession"])[0], values)
            found = found.drop_null().cast(pa.int64())
            if len(found):
                pieces = pc.divide(found, pa.scalar(slice_size, pa.int64()))
                for row in pc.value_counts(pieces).to_pylist():
                    weights[row["values"]] += row["counts"]
    return weights


def processes_from_env() -> int | None:
    """The processes :data:`PROCESSES_ENV` fixes, or None to size them from the machine.
    A fixed number is not bounded by the memory: too many is the operator's to answer for."""
    raw = os.environ.get(PROCESSES_ENV, "").strip()
    if not raw:
        return None
    if not raw.isdigit() or int(raw) < 1:
        raise ValueError(f"{PROCESSES_ENV}={raw!r}: a positive whole number of processes")
    return int(raw)


@dataclass(frozen=True)
class Sizing:
    """How many processes counted the slices, and what sized them when it was measured."""

    processes: int
    probe_slices: tuple[int, ...] = ()
    probe_peak_bytes: int | None = None
    headroom_bytes: int | None = None
    cores: int | None = None


#: Told after each slice: the slices counted, the slices, and the largest peak a counting
#: process has reported so far (None in one process).
SliceProgress = Callable[[int, int, int | None], None]


@dataclass(frozen=True)
class Report:
    """Who is told how the counts go: the sizing once, then each slice."""

    on_sized: Callable[[Sizing], None] | None = None
    on_slice: SliceProgress | None = None


@dataclass
class _Counting:
    """One count's slices, the tally they add to, and who is told."""

    store: Store
    axis: EndOntology
    last: int
    pieces: list[list[str]]
    report: Report
    tally: Tally = field(default_factory=Tally)
    done: int = 0
    largest: int | None = None

    def sized(self, sizing: Sizing) -> Sizing:
        if self.report.on_sized is not None:
            self.report.on_sized(sizing)
        return sizing

    def counted(self, part: Tally, peak: int | None) -> None:
        self.tally.add_tally(part)
        self.done += 1
        if peak is not None:
            self.largest = peak if self.largest is None else max(self.largest, peak)
        if self.report.on_slice is not None:
            self.report.on_slice(self.done, len(self.pieces), self.largest)

    def in_this_process(self, indices: Sequence[int]) -> Tally:
        if indices:
            graph, links = Graph(self.axis), secondary_links(self.store)
            for i in indices:
                part = _count_slice(self.store, graph, links, self.pieces[i], self.last)
                self.counted(part, None)
        return self.tally

    def pool(self, workers: int, cores: int) -> ProcessPoolExecutor:
        # Spawned, not forked: the job's worker holds threads and connections a fork copies.
        start = (self.store, self.axis, self.last, max(1, cores // workers))
        return ProcessPoolExecutor(
            workers, multiprocessing.get_context("spawn"), _start_process, start
        )

    def probe(self, candidates: Sequence[str], slice_size: int, cores: int) -> Sizing:
        """The heaviest slices counted in one process alone, and the processes its peak
        over them sizes for the rest."""
        weights = slice_weights(self.store, candidates, slice_size)
        heaviest = sorted(range(len(self.pieces)), key=lambda i: (-weights[i], i))
        heaviest = heaviest[:PROBE_SLICES]
        peak = 0
        with self.pool(1, cores) as alone:
            # One process, so the heaviest slices run one after the other in it.
            for index in heaviest:
                part, peak = alone.submit(_process_slice, self.pieces[index]).result()
                self.counted(part, peak)
        headroom, rest = memory_headroom(), len(self.pieces) - len(heaviest)
        used = sized_processes(peak, rest, headroom, cores)
        return Sizing(used, tuple(heaviest), peak, headroom, cores)

    def in_processes(self, processes: int | None, candidates: Sequence[str], size: int) -> Tally:
        cores = usable_cores()
        if processes is None:
            sizing = self.sized(self.probe(candidates, size, cores))
        else:
            sizing = self.sized(Sizing(processes=processes))
        probed = set(sizing.probe_slices)
        rest = [i for i in range(len(self.pieces)) if i not in probed]
        if sizing.processes == 1 or not rest:
            return self.in_this_process(rest)
        with self.pool(sizing.processes, cores) as pool:
            for part, peak in pool.map(_process_slice, [self.pieces[i] for i in rest]):
                self.counted(part, peak)
        return self.tally


def count_steps(
    store: Store,
    axis: EndOntology,
    cut: int | None = None,
    slice_size: int = SLICE_SIZE,
    processes: int | None = 1,
    report: Report | None = None,
) -> Tally:
    """Every atomic step up to ``cut`` (the store's mark when None), counted on the cut axis
    ``axis`` over the proteins at risk at each step's earlier end.

    ``processes`` 1 counts in this process; another number counts the slices in that many
    processes of their own; None sizes them: one process counts the :data:`PROBE_SLICES`
    heaviest slices alone, and its own peak over them, the memory headroom and the usable
    cores give how many count the rest. ``report`` is told how they were sized, then the
    progress after each slice.
    """
    if processes is not None and processes < 1:
        raise ValueError(f"processes={processes}: one or more, or None to size them")
    last = store.ordinal(cut) if cut is not None else len(store.snapshots) - 1
    candidates = ever_at_risk(store, last)
    pieces = [candidates[s : s + slice_size] for s in range(0, len(candidates), slice_size)]
    counting = _Counting(store, axis, last, pieces, report or Report())
    if processes == 1 or len(pieces) <= 1:
        counting.sized(Sizing(processes=1))
        return counting.in_this_process(range(len(pieces)))
    return counting.in_processes(processes, candidates, slice_size)


def counts_rows(tally: Tally) -> list[dict[str, Any]]:
    """The counts table: one row per population and cell, with its proteins and pairs."""
    return [
        {
            "population": key[0],
            **{name: key[1 + i] for i, name in enumerate(STRATA)},
            "proteins": tally.proteins[key],
            "pairs": n,
        }
        for key, n in sorted(tally.pairs.items(), key=lambda item: tuple(map(str, item[0])))
    ]


def _xlog2(x: float, y: float) -> float:
    """``x * log2(y)``, zero when ``x`` is zero."""
    return 0.0 if x == 0 else x * math.log2(y)


def block_rows(tally: Tally) -> list[dict[str, Any]]:
    """Per step and block: its gains, keys at t0 and keys gone, and its two shares."""
    steps = sorted({key[:2] for key in (*tally.gains, *tally.keys_at_t0, *tally.keys_gone)})
    rows = []
    for step in steps:
        blocks = sorted(
            {k[2:] for k in (*tally.gains, *tally.keys_at_t0, *tally.keys_gone) if k[:2] == step}
        )
        gains = sum(tally.gains[(*step, *b)] for b in blocks)
        gone = sum(tally.keys_gone[(*step, *b)] for b in blocks)
        for assigner, code in blocks:
            key = (*step, assigner, code)
            rows.append(
                {
                    "earlier": step[0],
                    "later": step[1],
                    "assigner": assigner,
                    "code": code,
                    "gains": tally.gains[key],
                    "step_gains": gains,
                    "keys_at_t0": tally.keys_at_t0[key],
                    "keys_gone": tally.keys_gone[key],
                    "step_keys_gone": gone,
                    "source_block_gain_share": tally.gains[key] / gains if gains else None,
                    "source_block_loss_share": tally.keys_gone[key] / gone if gone else None,
                }
            )
    return rows


def bits_saved(gains: int, step_gains: int, null_share: float) -> float:
    """The log-likelihood, in bits, a block-specific rate saves on one step's gains against
    the block's share over every step counted (a binomial over the step's gains)."""
    if step_gains == 0:
        return 0.0
    own = gains / step_gains
    alternative = _xlog2(gains, own) + _xlog2(step_gains - gains, 1 - own)
    null = _xlog2(gains, null_share) + _xlog2(step_gains - gains, 1 - null_share)
    return alternative - null


def named_blocks(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The blocks named at a step by the description-length rule, in order of bits saved."""
    total = sum({(r["earlier"], r["later"]): r["step_gains"] for r in rows}.values())
    per_block: Counter[tuple[str, str]] = Counter()
    for row in rows:
        per_block[(row["assigner"], row["code"])] += row["gains"]
    named = []
    for row in rows:
        if not row["step_gains"] or not total:
            continue
        share = per_block[(row["assigner"], row["code"])] / total
        saved = bits_saved(row["gains"], row["step_gains"], share)
        cost = 0.5 * math.log2(row["step_gains"])
        if saved > cost:
            named.append(
                {
                    "earlier": row["earlier"],
                    "later": row["later"],
                    "assigner": row["assigner"],
                    "code": row["code"],
                    "gains": row["gains"],
                    "step_gains": row["step_gains"],
                    "step_share": row["source_block_gain_share"],
                    "share_over_every_step": share,
                    "direction": "above" if row["gains"] > share * row["step_gains"] else "below",
                    "bits_saved": round(saved, 6),
                    "parameter_cost_bits": round(cost, 6),
                }
            )
    return sorted(named, key=lambda r: (-r["bits_saved"], r["earlier"], r["assigner"], r["code"]))


__all__ = [
    "BLOCKS_SCHEMA",
    "COUNTS_SCHEMA",
    "POPULATIONS",
    "PROBE_SLICES",
    "PROCESSES_ENV",
    "Report",
    "SLICE_SIZE",
    "STRATA",
    "STRATA_NOT_HELD",
    "SliceProgress",
    "Sizing",
    "Tally",
    "bits_saved",
    "block_rows",
    "count_steps",
    "counts_rows",
    "ever_at_risk",
    "named_blocks",
    "processes_from_env",
    "secondary_links",
    "slice_weights",
]
