"""Mining the hard negatives of the homologous pairs, label-free, on a machine with the platform's aligner.

A hard negative of an anchor (a side of a homologous pair whose identity band starts at
``least_pair_identity`` or above) is another sequence of the same population with exactly the
anchor's theme sequence (the themes of every segment of its lexicon cut, in order) that is not
its homologue: no pair of the pairs file or of a further search joins the two, and their global
identity by the platform's own alignment (``protea.core.feature_engineering.compute_nw``:
Needleman-Wunsch, BLOSUM62, gap open 10 and extension 1) is below ``max_identity``. Why they
matter and how a training reads them: ``protea.core.own_encoder.hard_negatives``.

Each anchor's same-cut group is the population's sequences with its theme sequence; a seeded
draw orders up to ``candidates`` of them (the anchor and its known homologues left out), and they
are aligned in that order, in rounds, until ``per_anchor`` fall below ``max_identity`` or the
candidates run out. Two sequences whose lengths multiply past ``max_alignment_cells`` are not
aligned and never kept. The parquet (``md5_anchor``, ``md5_negative``, ``identity``, ``rank``)
has a record beside it with the rule, every input's sha256 and every count, and is the same
whichever number of processes aligns. Sequence and cut only: no label is read, and the
population is a declared one (for instance the member sequences of photos 160 to 211). The
aligner is not on the cluster's compute nodes, so no cluster tool imports this module; its file
is shipped.

  python -m protea.core.own_encoder.hard_negative_mining --pairs PAIRS --bank BANK \
      --lexicon LEXICON [--members MD5S] [--homologs HITS ...] --out OUT.parquet [--workers N]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from itertools import chain
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.own_encoder.corpus import (
    Corpus,
    CorpusRefused,
    LexiconCut,
    checked_lexicon_cut,
    checked_sequences,
    read_corpus,
)
from protea.core.own_encoder.hard_negatives import anchor_bands
from protea.core.own_encoder.homologous_pairs import _md5s, _tables
from protea.core.own_encoder.variants import IDENTITY_BAND_EDGES

__all__ = ["MiningRule", "MiningRun", "main", "mine", "same_cut_groups"]

#: Alignments sent to a worker process at a time, and chunks in flight at once.
CHUNK, CHUNKS_AT_ONCE = 2_000, 64


@dataclass(frozen=True)
class MiningRule:
    """How hard negatives are mined: identity ceiling, counts, the pairs that anchor, the seed.

    ``max_alignment_cells`` bounds the product of two sequences' lengths a pair is aligned at
    (the traceback's table); a longer pair is never kept.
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

    The population is ``bank``'s (its complete ``lexicon`` cut and its ``sequences.parquet``),
    or the md5s ``members`` lists; ``homologs`` are further searches' hits whose pairs are
    homologues too; ``workers`` processes align, which never changes the file.
    """

    pairs: Path
    bank: Path
    lexicon: str
    out: Path
    members: Path | None = None
    homologs: tuple[Path, ...] = ()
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


def _population(members: Path | None) -> tuple[set[str] | None, dict[str, Any] | None]:
    """The listed md5s (None: the bank's whole population) and the list's declaration."""
    if members is None:
        return None, None
    listed = {
        line.strip() for line in members.read_text(encoding="ascii").splitlines() if line.strip()
    }
    if not listed:
        raise CorpusRefused(f"{members} lists no md5")
    return listed, {"file": members.name, "sha256": file_sha256(members), "md5s": len(listed)}


def _known_pairs(
    sources: Iterable[tuple[np.ndarray, np.ndarray]],
    position: Callable[[np.ndarray], np.ndarray],
    group: np.ndarray,
    say: Callable[[str], None],
) -> np.ndarray:
    """The searches' pairs that could be drawn: both sides in the population, in one group.

    Returned as sorted int64 keys (the lower place times the population's size, plus the
    higher place); a pair across two groups is never a candidate, so it is never kept.
    """
    size = len(group)
    keys = [np.zeros(0, np.int64)]
    read = 0
    for left, right in sources:
        a, b = position(left), position(right)
        both = (a >= 0) & (b >= 0)
        a, b = a[both], b[both]
        same = group[a] == group[b]
        a, b = a[same], b[same]
        keys.append(np.unique(np.minimum(a, b) * size + np.maximum(a, b)))
        read += len(left)
        say(f"homologous pairs read: {read:,}, within a group so far: {sum(map(len, keys)):,}")
    return np.unique(np.concatenate(keys))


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


def _aligned(task: tuple[list[str], list[str], int]) -> list[float | None]:
    """The platform's global identity of each pair of the task (None: past the cell bound)."""
    from protea.core.feature_engineering import compute_nw

    firsts, seconds, cells = task
    return [
        float(compute_nw(a, b)["identity_nw"]) if len(a) * len(b) <= cells else None
        for a, b in zip(firsts, seconds, strict=True)
    ]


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
    """Each anchor's candidates in their seeded order: same cut, neither itself nor a known homologue.

    ``known`` is sorted (``_known_pairs``), so each anchor's look-up is a binary search.
    """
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
        keys = np.minimum(drawn, anchor) * size + np.maximum(drawn, anchor)
        at = np.minimum(np.searchsorted(known, keys), max(len(known) - 1, 0))
        homologue = known[at] == keys if len(known) else np.zeros(len(keys), dtype=bool)
        counts["known_homologues"] += int(homologue.sum())
        listed.append(drawn[~homologue])
    return listed


def _align_rounds(
    anchors: np.ndarray,
    candidates: list[np.ndarray],
    text: Callable[[int], str],
    run: MiningRun,
    counts: dict[str, int],
    say: Callable[[str], None],
) -> tuple[list[list[tuple[int, float]]], list[float]]:
    """Align each anchor's candidates in order, in rounds, until ``per_anchor`` fall below the ceiling.

    Each anchor's negatives and every identity aligned, in the order they were aligned: the
    result is the same whichever number of processes aligns.
    """
    rule = run.rule
    kept: list[list[tuple[int, float]]] = [[] for _ in anchors]
    tried = np.zeros(len(anchors), dtype=np.int64)
    every: list[float] = []
    pool = ProcessPoolExecutor(run.workers) if run.workers > 1 else None
    try:
        while jobs := _round(kept, tried, candidates, rule.per_anchor):
            identities: list[float | None] = []
            for begin in range(0, len(jobs), CHUNK * CHUNKS_AT_ONCE):
                part = jobs[begin : begin + CHUNK * CHUNKS_AT_ONCE]
                tasks = [
                    (
                        [text(int(anchors[i])) for i, _ in part[k : k + CHUNK]],
                        [text(c) for _, c in part[k : k + CHUNK]],
                        rule.max_alignment_cells,
                    )
                    for k in range(0, len(part), CHUNK)
                ]
                results = pool.map(_aligned, tasks) if pool else map(_aligned, tasks)
                identities.extend(x for piece in results for x in piece)
            for (i, candidate), value in zip(jobs, identities, strict=True):
                if value is None:
                    counts["past_the_cell_bound"] += 1
                    continue
                counts["aligned"] += 1
                every.append(value)
                if value < rule.max_identity:
                    kept[i].append((candidate, value))
                else:
                    counts["at_or_above_max_identity"] += 1
            say(f"alignment round: {len(jobs):,} pairs, {counts['aligned']:,} aligned so far")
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
    """The next round's alignments: as many untried candidates as each anchor still lacks negatives."""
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
) -> tuple[np.ndarray, np.ndarray, dict[str, int]]:
    """The anchors (the population's places), the known pairs within a group, and the counts.

    Refused when no side of a pair of the anchors' bands is in the population with a segment.
    """
    position = _positions(corpus.md5)
    table = pq.read_table(run.pairs, columns=["md5_a", "md5_b", "band"])
    sides = (_md5s(table.column("md5_a")), _md5s(table.column("md5_b")))
    eligible = np.isin(table.column("band").to_numpy(), anchor_bands(run.rule.least_pair_identity))
    searches = chain([sides], *(_hit_sides(path) for path in run.homologs))
    known = _known_pairs(searches, position, groups[0], say)
    named = np.unique(np.concatenate([sides[0][eligible], sides[1][eligible]]))
    at = position(named)
    anchors = np.sort(at[at >= 0])
    anchors = anchors[corpus.counts()[anchors] >= 1]
    if not len(anchors):
        raise CorpusRefused(f"no side of an eligible pair of {run.pairs.name} is in the population")
    counts = {
        "population": len(corpus),
        "groups": int(len(groups[2]) - 1),
        "pairs": int(table.num_rows),
        "eligible_pairs": int(eligible.sum()),
        "eligible_sides": int(len(named)),
        "anchors": int(len(anchors)),
        "known_pairs_within_a_group": int(len(known)),
        "anchors_with_a_group": 0,
        "known_homologues": 0,
        "aligned": 0,
        "past_the_cell_bound": 0,
        "at_or_above_max_identity": 0,
    }
    return anchors, known, counts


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
    members: dict[str, Any] | None,
    counts: dict[str, int],
    every: list[float],
) -> dict[str, Any]:
    """The record beside a mined file: the rule, every input's sha256, the counts, the identities."""
    kept = pq.read_table(run.out, columns=["identity"]).column("identity").to_numpy()
    return {
        "rule": {**asdict(run.rule), "key": "the exact theme sequence of the lexicon cut"},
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
    }


def mine(run: MiningRun, say: Callable[[str], None] = lambda _: None) -> dict[str, Any]:
    """Mine the hard negatives of the pairs' anchors in a population; write the parquet and its record."""
    began = time.monotonic()
    cut = checked_lexicon_cut(run.bank, run.lexicon)
    sequences = checked_sequences(cut)
    listed, members = _population(run.members)
    corpus = read_corpus(cut, sorted(cut.shards), listed, say)
    groups = same_cut_groups(corpus)
    anchors, known, counts = _anchors(run, corpus, groups, say)
    candidates = _candidates(anchors, groups, known, run.rule, counts)
    counts["candidates"] = int(sum(len(c) for c in candidates))
    wanted = np.unique(np.concatenate([anchors, *candidates]))
    found = _sequences(sequences, {corpus.md5[int(p)] for p in wanted})
    say(
        f"{len(anchors):,} anchors, {counts['candidates']:,} candidates, {len(found):,} sequences read"
    )
    text = lambda place: found[corpus.md5[place]]  # noqa: E731
    kept, every = _align_rounds(anchors, candidates, text, run, counts, say)
    rows = [
        (corpus.md5[int(anchors[i])], corpus.md5[c], value, rank)
        for i, negatives in enumerate(kept)
        for rank, (c, value) in enumerate(negatives)
    ]
    _written(run.out, rows)
    counts |= {
        "kept": len(rows),
        "anchors_with_a_negative": sum(1 for k in kept if k),
        "anchors_with_every_negative": sum(1 for k in kept if len(k) == run.rule.per_anchor),
    }
    record = _mining_record(run, cut, members, counts, every)
    record["seconds"] = round(time.monotonic() - began, 1)
    write_record(run.out.with_suffix(".json"), record)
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
    parser.add_argument("--members", type=Path, default=None)
    parser.add_argument("--homologs", type=Path, action="append", default=[])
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
