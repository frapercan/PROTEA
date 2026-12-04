"""Mining the hard negatives of the homologous pairs, label-free, on a machine with the platform's aligner.

A hard negative of an anchor (a side of an eligible pair: a homologous pair whose identity band
starts at ``least_pair_identity`` or above) is another sequence of the same population with
exactly the anchor's theme sequence (the themes of every segment of its lexicon cut, in order)
that is a homologue neither of the anchor nor of its partners, the other side of each of its
eligible pairs: no pair of the pairs file or of a further search joins it to any of them, and
its global identity to each by the platform's own alignment
(``protea.core.feature_engineering.compute_nw``: Needleman-Wunsch, BLOSUM62, gap open 10 and
extension 1) is below ``max_identity``. A training draws a pair's negatives from both of its
sides' (``protea.core.own_encoder.hard_negatives``), so every negative is checked against each
side it is drawn against. An anchor with a partner outside the population, whose sequence the
mining does not read, gets no negative.

Each anchor's same-cut group is the population's sequences with its theme sequence; a seeded
draw orders up to ``candidates`` of them (the anchor and its known homologues left out), and they
are aligned in that order, in rounds, until ``per_anchor`` are clear of the anchor and of every
partner or the candidates run out. Every anchor draws, the ones left out included, so the
partner rule only removes candidates and never changes another anchor's draw. Two sequences
whose lengths multiply past ``max_alignment_cells`` are not aligned, and a candidate with such
an alignment is never kept. The parquet (``md5_anchor``, ``md5_negative``, ``identity`` to the
anchor, ``rank``) has a record beside it with the rule, every input's sha256, every count and
the code's revision. The previous record is removed before a new parquet replaces the old one,
so a record never describes another file; the file is the same whichever number of processes
aligns.

Sequence and cut only: no label is read. The population is a declared member list
(``--members``, for instance the member sequences of photo 211, so nothing after cut 211 is
read), and the known homologues come from the pairs file and at least one further search
(``--homologs``, for instance the cut's homology table). The aligner is not on the cluster's
compute nodes, so no cluster tool imports this module and it is not among the files shipped
there; a training reads its output through ``protea.core.own_encoder.hard_negatives``.

  python -m protea.core.own_encoder.hard_negative_mining --pairs PAIRS --bank BANK \
      --lexicon LEXICON --members MD5S --homologs HITS [--homologs HITS ...] --out OUT.parquet \
      [--workers N]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import Executor, ProcessPoolExecutor
from dataclasses import asdict, dataclass
from itertools import chain
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.code_revision import code_revision
from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.own_encoder.corpus import (
    Corpus,
    CorpusRefused,
    LexiconCut,
    checked_lexicon_cut,
    checked_sequences,
    read_corpus,
)
from protea.core.own_encoder.hard_negatives import CHECKED_AGAINST, anchor_bands
from protea.core.own_encoder.homologous_pairs import _md5s, _tables
from protea.core.own_encoder.variants import IDENTITY_BAND_EDGES

__all__ = ["MiningRule", "MiningRun", "main", "mine", "same_cut_groups"]

#: Alignments sent to a worker process at a time, and chunks in flight at once.
CHUNK, CHUNKS_AT_ONCE = 2_000, 64


@dataclass(frozen=True)
class MiningRule:
    """How hard negatives are mined: identity ceiling, counts, the pairs that anchor, the seed.

    ``max_alignment_cells`` bounds the product of two sequences' lengths a pair is aligned at
    (the traceback's table); a candidate with a longer pair, to its anchor or to a partner, is
    never kept.
    """

    max_identity: float = 0.3
    per_anchor: int = 4
    candidates: int = 16
    least_pair_identity: float = 0.5
    max_alignment_cells: int = 25_000_000
    seed: int = 0


@dataclass(frozen=True)
class MiningRun:
    """What a mining reads and writes.

    The population is the md5s ``members`` lists, read from ``bank``'s complete ``lexicon``
    cut and its ``sequences.parquet``; ``homologs`` are further searches' hits (one or more)
    whose pairs are homologues too; ``workers`` processes align, which never changes the file.
    """

    pairs: Path
    bank: Path
    lexicon: str
    out: Path
    members: Path
    homologs: tuple[Path, ...]
    rule: MiningRule = MiningRule()
    workers: int = 1


# Mine ---------------------------------------------------------------------------------


def same_cut_groups(corpus: Corpus) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Each protein's same-cut group: the proteins with exactly the same theme sequence.

    Returns each protein's group id, then the proteins sorted by group (by position within
    one) and each group's start in that order (one more entry than groups). The proteins
    without a segment share one group, which no anchor has.
    """
    found: dict[bytes, int] = {}
    group = np.empty(len(corpus), dtype=np.int64)
    bounds = zip(corpus.offsets[:-1].tolist(), corpus.offsets[1:].tolist(), strict=True)
    themes = corpus.theme.astype(np.int64)
    for protein, (lo, hi) in enumerate(bounds):
        group[protein] = found.setdefault(themes[lo:hi].tobytes(), len(found))
    order = np.argsort(group, kind="stable")
    starts = np.zeros(len(found) + 1, dtype=np.int64)
    np.cumsum(np.bincount(group, minlength=len(found)), out=starts[1:])
    return group, order, starts


def _positions(md5s: list[str]) -> Callable[[np.ndarray], np.ndarray]:
    """A lookup from 32-byte md5s to their places in ``md5s`` (-1 when absent)."""
    named = np.asarray(md5s, dtype="S32")
    order = np.argsort(named, kind="stable")
    ordered = named[order]

    def lookup(wanted: np.ndarray) -> np.ndarray:
        if not len(ordered):
            return np.full(len(wanted), -1, dtype=np.int64)
        at = np.minimum(np.searchsorted(ordered, wanted), len(ordered) - 1)
        return np.where(ordered[at] == wanted, order[at], -1).astype(np.int64)

    return lookup


def _population(members: Path) -> tuple[set[str], dict[str, Any]]:
    """The listed md5s and the list's declaration."""
    listed = {
        line.strip() for line in members.read_text(encoding="ascii").splitlines() if line.strip()
    }
    if not listed:
        raise CorpusRefused(f"{members} lists no md5")
    return listed, {"file": members.name, "sha256": file_sha256(members), "md5s": len(listed)}


def _known_pairs(
    sources: Iterable[tuple[np.ndarray, np.ndarray]],
    position: Callable[[np.ndarray], np.ndarray],
    size: int,
    say: Callable[[str], None],
) -> np.ndarray:
    """The searches' pairs with both sides in the population, as sorted int64 keys.

    A key is the lower place times the population's ``size``, plus the higher place
    (:func:`_is_known` looks keys up).
    """
    keys = [np.zeros(0, np.int64)]
    read = 0
    for left, right in sources:
        a, b = position(left), position(right)
        both = (a >= 0) & (b >= 0)
        a, b = a[both], b[both]
        keys.append(np.unique(np.minimum(a, b) * size + np.maximum(a, b)))
        read += len(left)
        say(f"homologous pairs read: {read:,}, in the population: {sum(map(len, keys)):,}")
    return np.unique(np.concatenate(keys))


def _is_known(known: np.ndarray, keys: np.ndarray) -> np.ndarray:
    """Whether each key is a known pair's (``known`` is sorted): a binary search each."""
    if not len(known):
        return np.zeros(len(keys), dtype=bool)
    at = np.minimum(np.searchsorted(known, keys), len(known) - 1)
    return np.asarray(known[at] == keys)


def _within_a_group(known: np.ndarray, group: np.ndarray, piece: int = 1 << 23) -> int:
    """How many known pairs join two proteins of one same-cut group, a piece of keys at a time."""
    size, within = len(group), 0
    for begin in range(0, len(known), piece):
        keys = known[begin : begin + piece]
        within += int((group[keys // size] == group[keys % size]).sum())
    return within


def _hit_sides(path: Path) -> Iterator[tuple[np.ndarray, np.ndarray]]:
    """The md5s of both sides of a further search's hits, piece by piece.

    A parquet is read by its ``query_md5`` and ``target_md5`` columns alone, a row group at
    a time; a tab-separated file as ``protea.core.own_encoder.homologous_pairs`` reads one.
    """
    if path.suffix == ".parquet":
        reader = pq.ParquetFile(path)
        for piece in range(reader.num_row_groups):
            table = reader.read_row_group(piece, columns=["query_md5", "target_md5"])
            yield _md5s(table.column("query_md5")), _md5s(table.column("target_md5"))
        return
    for table in _tables(path):
        yield _md5s(table.column("query")), _md5s(table.column("target"))


def _partners(anchors: np.ndarray, first: np.ndarray, second: np.ndarray) -> list[np.ndarray]:
    """Each anchor's partners: the other side of each of its eligible pairs, sorted and distinct.

    ``first`` and ``second`` are the eligible pairs' sides as the population's places, -1 for
    a side outside it, which then leads its anchor's partners.
    """
    owner = np.concatenate([first, second])
    other = np.concatenate([second, first])
    order = np.lexsort((other, owner))
    owner, other = owner[order], other[order]
    begin = np.searchsorted(owner, anchors, "left").tolist()
    end = np.searchsorted(owner, anchors, "right").tolist()
    return [np.unique(other[b:e]) for b, e in zip(begin, end, strict=True)]


def _aligned(task: tuple[list[str], list[str], int]) -> list[float | None]:
    """The platform's global identity of each pair of the task (None: past the cell bound)."""
    from protea.core.feature_engineering import compute_nw

    firsts, seconds, cells = task
    return [
        float(compute_nw(a, b)["identity_nw"]) if len(a) * len(b) <= cells else None
        for a, b in zip(firsts, seconds, strict=True)
    ]


def _identities(
    pairs: Sequence[tuple[int, int]],
    text: Callable[[int], str],
    cells: int,
    pool: Executor | None,
) -> list[float | None]:
    """The global identity of each pair of the population's places, in order (None: past the bound).

    The first place's sequence is the alignment's first; ``pool`` (None: this process)
    aligns chunks of ``CHUNK``, and the order never depends on it.
    """
    values: list[float | None] = []
    for begin in range(0, len(pairs), CHUNK * CHUNKS_AT_ONCE):
        part = pairs[begin : begin + CHUNK * CHUNKS_AT_ONCE]
        tasks = [
            (
                [text(a) for a, _ in part[k : k + CHUNK]],
                [text(b) for _, b in part[k : k + CHUNK]],
                cells,
            )
            for k in range(0, len(part), CHUNK)
        ]
        results = pool.map(_aligned, tasks) if pool else map(_aligned, tasks)
        values.extend(x for piece in results for x in piece)
    return values


def _sequences(path: Path, wanted: set[str]) -> dict[str, str]:
    """The sequences of the ``wanted`` md5s from a population's ``sequences.parquet``."""
    found: dict[str, str] = {}
    reader = pq.ParquetFile(path)
    value_set = pa.array(sorted(wanted), pa.string())
    for group in range(reader.num_row_groups):
        table = reader.read_row_group(group, columns=["md5", "sequence"])
        table = table.filter(pc.is_in(table.column("md5"), value_set=value_set))
        found.update(zip(table["md5"].to_pylist(), table["sequence"].to_pylist(), strict=True))
    return found


def _candidates(
    anchors: np.ndarray,
    groups: tuple[np.ndarray, np.ndarray, np.ndarray],
    known: np.ndarray,
    rule: MiningRule,
    counts: dict[str, int],
) -> list[np.ndarray]:
    """Each anchor's candidates in their seeded order: same cut, neither itself nor a known homologue."""
    group, order, starts = groups
    size = len(group)
    rng = np.random.default_rng(rule.seed)
    listed = []
    for anchor in anchors.tolist():
        g = group[anchor]
        members = order[starts[g] : starts[g + 1]]
        if len(members) < 2:
            listed.append(np.zeros(0, np.int64))
            continue
        counts["anchors_with_a_group"] += 1
        take = min(rule.candidates + 1, len(members))
        drawn = members[rng.choice(len(members), size=take, replace=False)]
        drawn = drawn[drawn != anchor][: rule.candidates]
        homologue = _is_known(known, np.minimum(drawn, anchor) * size + np.maximum(drawn, anchor))
        counts["known_homologues"] += int(homologue.sum())
        listed.append(drawn[~homologue])
    return listed


def _left_out(
    partners: list[np.ndarray], candidates: list[np.ndarray], counts: dict[str, int]
) -> None:
    """Empty the candidates of each anchor with a partner outside the population: none is checked."""
    for k, held in enumerate(partners):
        if len(held) and held[0] < 0:
            counts["anchors_with_a_partner_outside_the_population"] += 1
            candidates[k] = np.zeros(0, np.int64)


def _clear_of_partners(
    below: list[tuple[int, int]],
    partners: list[np.ndarray],
    known: tuple[np.ndarray, int],
    align: Callable[[Sequence[tuple[int, int]]], list[float | None]],
    rule: MiningRule,
    counts: dict[str, int],
) -> np.ndarray:
    """Which candidates below the ceiling to their anchor are clear of its partners too.

    ``below`` holds each candidate's anchor (its place among the anchors) and its own place;
    ``known`` is the known pairs' keys and the population's size. A candidate is clear when no
    known pair joins it to a partner of its anchor and its global identity to each of them is
    below the ceiling. Each distinct (partner, candidate) pair is aligned once, partner first,
    in the order of their places.
    """
    clear = np.ones(len(below), dtype=bool)
    if not below:
        return clear
    keys, size = known
    lengths = np.array([len(partners[i]) for i, _ in below], dtype=np.int64)
    job = np.repeat(np.arange(len(below)), lengths)
    partner = np.concatenate([partners[i] for i, _ in below])
    candidate = np.repeat(np.array([c for _, c in below], dtype=np.int64), lengths)
    if (partner < 0).any():
        raise ValueError("an anchor with a partner outside the population has no candidate")
    pair = np.minimum(partner, candidate) * size + np.maximum(partner, candidate)
    joined = np.unique(job[_is_known(keys, pair)])
    clear[joined] = False
    counts["joined_to_a_partner"] += len(joined)
    rest = clear[job]
    distinct, back = np.unique(partner[rest] * size + candidate[rest], return_inverse=True)
    values = align([(int(k // size), int(k % size)) for k in distinct.tolist()])
    counts["aligned_to_a_partner"] += len(distinct)
    beyond = np.array([v is None for v in values], dtype=bool)[back]
    high = np.array([v is not None and v >= rule.max_identity for v in values], dtype=bool)[back]
    owners = job[rest]
    past = np.unique(owners[beyond])
    clear[past] = False
    counts["past_the_cell_bound_to_a_partner"] += len(past)
    too_close = np.setdiff1d(np.unique(owners[high]), past)
    clear[too_close] = False
    counts["at_or_above_max_identity_to_a_partner"] += len(too_close)
    return clear


def _align_rounds(
    drawn: tuple[np.ndarray, list[np.ndarray], list[np.ndarray]],
    known: tuple[np.ndarray, int],
    text: Callable[[int], str],
    run: MiningRun,
    counts: dict[str, int],
    say: Callable[[str], None],
) -> tuple[list[list[tuple[int, float]]], list[float]]:
    """Check each anchor's candidates in order, in rounds, until ``per_anchor`` are clear.

    ``drawn`` holds the anchors' places, each one's candidates in their seeded order and its
    partners. A round aligns each candidate to its anchor, then those below the ceiling to the
    anchor's partners (:func:`_clear_of_partners`). Returns each anchor's negatives and every
    identity to an anchor, in the order they were aligned: the result is the same whichever
    number of processes aligns.
    """
    anchors, candidates, partners = drawn
    rule = run.rule
    kept: list[list[tuple[int, float]]] = [[] for _ in anchors]
    tried = np.zeros(len(anchors), dtype=np.int64)
    every: list[float] = []
    pool = ProcessPoolExecutor(run.workers) if run.workers > 1 else None

    def align(pairs: Sequence[tuple[int, int]]) -> list[float | None]:
        return _identities(pairs, text, rule.max_alignment_cells, pool)

    try:
        while jobs := _round(kept, tried, candidates, rule.per_anchor):
            below: list[tuple[int, int]] = []
            values: list[float] = []
            identities = align([(int(anchors[i]), candidate) for i, candidate in jobs])
            for (i, candidate), value in zip(jobs, identities, strict=True):
                if value is None:
                    counts["past_the_cell_bound"] += 1
                    continue
                counts["aligned"] += 1
                every.append(value)
                if value < rule.max_identity:
                    below.append((i, candidate))
                    values.append(value)
                else:
                    counts["at_or_above_max_identity"] += 1
            clear = _clear_of_partners(below, partners, known, align, rule, counts)
            for (i, candidate), value, ok in zip(below, values, clear.tolist(), strict=True):
                if ok:
                    kept[i].append((candidate, value))
            say(
                f"alignment round: {len(jobs):,} candidates, {counts['aligned']:,} aligned to "
                f"their anchor and {counts['aligned_to_a_partner']:,} to a partner so far"
            )
    finally:
        if pool:
            pool.shutdown()
    return kept, every


def _round(
    kept: list[list[tuple[int, float]]],
    tried: np.ndarray,
    candidates: list[np.ndarray],
    per_anchor: int,
) -> list[tuple[int, int]]:
    """The next round's candidates: as many untried ones as each anchor still lacks negatives."""
    jobs: list[tuple[int, int]] = []
    for i, listed in enumerate(candidates):
        short = per_anchor - len(kept[i])
        if short > 0 and tried[i] < len(listed):
            jobs.extend(
                (i, candidate) for candidate in listed[tried[i] : tried[i] + short].tolist()
            )
            tried[i] = min(len(listed), tried[i] + short)
    return jobs


def _anchors(
    run: MiningRun,
    corpus: Corpus,
    groups: tuple[np.ndarray, np.ndarray, np.ndarray],
    say: Callable[[str], None],
) -> tuple[np.ndarray, list[np.ndarray], np.ndarray, dict[str, int]]:
    """The anchors (the population's places), their partners, the known pairs and the counts.

    Refused when no side of a pair of the anchors' bands is in the population with a segment.
    """
    position = _positions(corpus.md5)
    table = pq.read_table(run.pairs, columns=["md5_a", "md5_b", "band"])
    sides = (_md5s(table.column("md5_a")), _md5s(table.column("md5_b")))
    eligible = np.isin(table.column("band").to_numpy(), anchor_bands(run.rule.least_pair_identity))
    searches = chain([sides], *(_hit_sides(path) for path in run.homologs))
    known = _known_pairs(searches, position, len(corpus), say)
    named = np.unique(np.concatenate([sides[0][eligible], sides[1][eligible]]))
    at = position(named)
    anchors = np.sort(at[at >= 0])
    anchors = anchors[corpus.counts()[anchors] >= 1]
    if not len(anchors):
        raise CorpusRefused(f"no side of an eligible pair of {run.pairs.name} is in the population")
    partners = _partners(anchors, position(sides[0][eligible]), position(sides[1][eligible]))
    counts = {
        "population": len(corpus),
        "groups": int(len(groups[2]) - 1),
        "pairs": int(table.num_rows),
        "eligible_pairs": int(eligible.sum()),
        "eligible_sides": int(len(named)),
        "anchors": int(len(anchors)),
        "known_pairs": int(len(known)),
        "known_pairs_within_a_group": _within_a_group(known, groups[0]),
        "anchors_with_a_group": 0,
        "known_homologues": 0,
        "anchors_with_a_partner_outside_the_population": 0,
        "aligned": 0,
        "past_the_cell_bound": 0,
        "at_or_above_max_identity": 0,
        "joined_to_a_partner": 0,
        "aligned_to_a_partner": 0,
        "past_the_cell_bound_to_a_partner": 0,
        "at_or_above_max_identity_to_a_partner": 0,
    }
    return anchors, partners, known, counts


def _written(out: Path, rows: list[tuple[str, str, float, int]]) -> None:
    """The mined rows, by anchor and rank, as the parquet ``out`` (written whole, then moved)."""
    rows.sort(key=lambda row: (row[0], row[3]))
    table = pa.table(
        {
            "md5_anchor": pa.array([r[0] for r in rows], pa.string()),
            "md5_negative": pa.array([r[1] for r in rows], pa.string()),
            "identity": pa.array([r[2] for r in rows], pa.float32()),
            "rank": pa.array([r[3] for r in rows], pa.int8()),
        }
    )
    partial = out.with_name(out.name + ".partial")
    pq.write_table(table, partial, row_group_size=1 << 20)
    partial.replace(out)


def _quantiles(values: Sequence[float]) -> list[float] | None:
    return (
        np.percentile(np.asarray(values, dtype=np.float64), [10, 50, 90]).tolist()
        if len(values)
        else None
    )


def _mining_record(
    run: MiningRun,
    cut: LexiconCut,
    members: dict[str, Any],
    counts: dict[str, int],
    every: list[float],
) -> dict[str, Any]:
    """The record beside a mined file: the rule, every input's sha256, the counts, the identities."""
    kept = pq.read_table(run.out, columns=["identity"]).column("identity").to_numpy()
    return {
        "rule": {
            **asdict(run.rule),
            "key": "the exact theme sequence of the lexicon cut",
            "checked_against": CHECKED_AGAINST,
        },
        "anchor_bands": anchor_bands(run.rule.least_pair_identity),
        "band_edges": list(IDENTITY_BAND_EDGES),
        "alignment": {
            "function": "protea.core.feature_engineering.compute_nw",
            "matrix": "BLOSUM62",
            "gap_open": 10,
            "gap_extend": 1,
            "identity": "identity_nw: identical aligned positions over the alignment's length",
            "parasail": _parasail_version(),
        },
        "pairs": {"file": run.pairs.name, "sha256": file_sha256(run.pairs)},
        "population": {
            "bank_prepare_sha256": file_sha256(run.bank / "prepare.json"),
            "sequences_parquet_sha256": read_record(cut.folder / "lexicon-bank.json")[
                "sequences_parquet_sha256"
            ],
            "lexicon": {
                "name": cut.name,
                "bank_manifest_sha256": cut.manifest_sha256,
                "lexicon_sha256": cut.lexicon_sha256,
            },
            "members": members,
        },
        "homologs": [{"file": path.name, "sha256": file_sha256(path)} for path in run.homologs],
        "counts": counts,
        "identity": {
            "kept_quantiles_10_50_90": _quantiles(kept.tolist()),
            "aligned_quantiles_10_50_90": _quantiles(every),
            "aligned_share_below_max_identity": float(
                np.mean(np.asarray(every) < run.rule.max_identity)
            )
            if every
            else None,
        },
        "file": run.out.name,
        "sha256": file_sha256(run.out),
        "workers": run.workers,
        "revision": code_revision(),
    }


def mine(run: MiningRun, say: Callable[[str], None] = lambda _: None) -> dict[str, Any]:
    """Mine the hard negatives of the pairs' anchors in a population; write the parquet and its record."""
    began = time.monotonic()
    if not run.homologs:
        raise CorpusRefused("a mining reads one further search's hits or more (--homologs)")
    cut = checked_lexicon_cut(run.bank, run.lexicon)
    sequences = checked_sequences(cut)
    listed, members = _population(run.members)
    corpus = read_corpus(cut, sorted(cut.shards), listed, say)
    groups = same_cut_groups(corpus)
    anchors, partners, known, counts = _anchors(run, corpus, groups, say)
    candidates = _candidates(anchors, groups, known, run.rule, counts)
    _left_out(partners, candidates, counts)
    counts["candidates"] = int(sum(len(c) for c in candidates))
    checked = [partners[k] for k, held in enumerate(candidates) if len(held)]
    wanted = np.unique(np.concatenate([anchors, *candidates, *checked]))
    found = _sequences(sequences, {corpus.md5[int(p)] for p in wanted})
    say(
        f"{len(anchors):,} anchors, {counts['candidates']:,} candidates, {len(found):,} sequences read"
    )
    text = lambda place: found[corpus.md5[place]]  # noqa: E731
    drawn = (anchors, candidates, partners)
    kept, every = _align_rounds(drawn, (known, len(corpus)), text, run, counts, say)
    rows = [
        (corpus.md5[int(anchors[i])], corpus.md5[c], value, rank)
        for i, negatives in enumerate(kept)
        for rank, (c, value) in enumerate(negatives)
    ]
    record_path = run.out.with_suffix(".json")
    record_path.unlink(missing_ok=True)  # never an older mining's record beside the new file
    _written(run.out, rows)
    counts |= {
        "kept": len(rows),
        "anchors_with_a_negative": sum(1 for k in kept if k),
        "anchors_with_every_negative": sum(1 for k in kept if len(k) == run.rule.per_anchor),
    }
    record = _mining_record(run, cut, members, counts, every)
    record["seconds"] = round(time.monotonic() - began, 1)
    partial = record_path.with_name(record_path.name + ".partial")
    write_record(partial, record)
    partial.replace(record_path)
    return record


def _parasail_version() -> str | None:
    try:
        import parasail

        return str(parasail.__version__)
    except ImportError:  # the reader side never aligns
        return None


# Command line -----------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.own_encoder.hard_negative_mining")
    parser.add_argument("--pairs", type=Path, required=True)
    parser.add_argument("--bank", type=Path, required=True)
    parser.add_argument("--lexicon", required=True)
    parser.add_argument("--members", type=Path, required=True)
    parser.add_argument("--homologs", type=Path, action="append", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--max-identity", type=float, default=MiningRule.max_identity)
    parser.add_argument("--per-anchor", type=int, default=MiningRule.per_anchor)
    parser.add_argument("--candidates", type=int, default=MiningRule.candidates)
    parser.add_argument("--least-pair-identity", type=float, default=MiningRule.least_pair_identity)
    parser.add_argument("--max-alignment-cells", type=int, default=MiningRule.max_alignment_cells)
    parser.add_argument("--seed", type=int, default=MiningRule.seed)
    parser.add_argument("--workers", type=int, default=1)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """0 mined, 2 refused."""
    args = _parser().parse_args(argv)
    rule = MiningRule(
        args.max_identity,
        args.per_anchor,
        args.candidates,
        args.least_pair_identity,
        args.max_alignment_cells,
        args.seed,
    )
    run = MiningRun(
        args.pairs,
        args.bank,
        args.lexicon,
        args.out,
        args.members,
        tuple(args.homologs),
        rule,
        args.workers,
    )
    try:
        record = mine(run, lambda line: print(line, flush=True))
    except CorpusRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    print(json.dumps({k: record[k] for k in ("counts", "identity", "sha256", "seconds")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
