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
:func:`count_steps` can count them in processes of their own: the first slice runs alone
and its measured memory peak sizes how many run side by side
(:mod:`protea.core.knowledge_presence._process_budget`), and the counts are merged in slice
order, so the table is the one a single process counts.

Standard library and ``pyarrow`` only, with the events of this package.
"""

from __future__ import annotations

import functools
import math
import multiprocessing
import os
import resource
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


#: What a counting process holds between its slices: the store, its graph and its links.
_PROCESS: dict[str, Any] = {}


def _start_process(store: Store, axis: EndOntology, last: int) -> None:
    _PROCESS.update(store=store, graph=Graph(axis), links=secondary_links(store), last=last)


def _process_slice(piece: Sequence[str]) -> tuple[Tally, int]:
    """One slice counted in a counting process, with the process's memory peak in bytes."""
    p = _PROCESS
    tally = _count_slice(p["store"], p["graph"], p["links"], piece, p["last"])
    return tally, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def processes_from_env() -> int | None:
    """The processes :data:`PROCESSES_ENV` fixes, or None to size them from the machine."""
    raw = os.environ.get(PROCESSES_ENV, "").strip()
    if not raw:
        return None
    if not raw.isdigit() or int(raw) < 1:
        raise ValueError(f"{PROCESSES_ENV}={raw!r}: a positive whole number of processes")
    return int(raw)


SliceProgress = Callable[[int, int, int], None]


def count_steps(
    store: Store,
    axis: EndOntology,
    cut: int | None = None,
    slice_size: int = SLICE_SIZE,
    processes: int | None = 1,
    on_slice: SliceProgress | None = None,
) -> Tally:
    """Every atomic step up to ``cut`` (the store's mark when None), counted on the cut axis
    ``axis`` over the proteins at risk at each step's earlier end.

    ``processes`` 1 counts in this process; another number counts the slices in that many
    processes of their own; None sizes them from the first slice's measured memory peak, the
    memory headroom and the usable cores. ``on_slice`` is told the slices counted, the
    slices and the processes after each slice.
    """
    last = store.ordinal(cut) if cut is not None else len(store.snapshots) - 1
    candidates = ever_at_risk(store, last)
    pieces = [candidates[s : s + slice_size] for s in range(0, len(candidates), slice_size)]
    tally, done = Tally(), 0

    def counted(part: Tally, used: int) -> None:
        nonlocal done
        tally.add_tally(part)
        done += 1
        if on_slice is not None:
            on_slice(done, len(pieces), used)

    if processes == 1 or len(pieces) <= 1:
        graph, links = Graph(axis), secondary_links(store)
        for piece in pieces:
            counted(_count_slice(store, graph, links, piece, last), 1)
        return tally
    # Spawned, not forked: the job's worker holds threads and connections a fork would copy.
    pool_of = functools.partial(
        ProcessPoolExecutor,
        mp_context=multiprocessing.get_context("spawn"),
        initializer=_start_process,
        initargs=(store, axis, last),
    )
    used = processes
    if used is None:
        # The first slice runs alone, and its memory peak sizes the processes for the rest.
        with pool_of(max_workers=1) as probe:
            first, peak = probe.submit(_process_slice, pieces[0]).result()
        used = sized_processes(peak, len(pieces) - 1, memory_headroom(), usable_cores())
        counted(first, used)
    with pool_of(max_workers=used) as pool:
        for part, _peak in pool.map(_process_slice, pieces[done:]):
            counted(part, used)
    return tally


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
    "PROCESSES_ENV",
    "SLICE_SIZE",
    "STRATA",
    "STRATA_NOT_HELD",
    "Tally",
    "bits_saved",
    "block_rows",
    "count_steps",
    "counts_rows",
    "ever_at_risk",
    "named_blocks",
    "processes_from_env",
    "secondary_links",
]
