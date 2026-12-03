"""Label-free retrieval with one vector per segment: the sum of best segment matches.

No training. A trained residue variant's target encoder reads every protein of a pool and
of a list of targets as a bank reads them (runs of at most 64 segments, every residue
seen), and each segment keeps its own output instead of the protein's mean. Two proteins
are compared by the **sum of best segment matches**: the sum, over the query's segments,
of the best cosine against the other protein's segments (MaxSim in the late-interaction
retrieval of Khattab and Zaharia, 2020). The mean of the segment outputs, compared by
cosine, is the reference.

For every target the job writes its ``top`` nearest pool proteins by each method
(``neighbours.parquet``: ``target``, ``method``, ``pool``, ``rank``, ``neighbour``,
``score``), over the whole pool and over a listed part of it (``--members``), the target's
own sequence left out; the sequences of the targets and of their first ten neighbours
(``sequences.parquet``, for the global identity of an alignment), and, given a search's
hits (``--hits``, MMseqs2's columns with ``query_md5`` and ``target_md5``), the hits of the
targets (``target-hits.parquet``), for the recall of known homologues. No label is read.

    python -m protea.core.own_encoder.multi_vector_retrieval --bank BANK --lexicon LEXICON \\
        --encoder DIR --encoder-sha256 SHA --targets MD5S --pool MD5S [--members MD5S] \\
        [--hits HITS] --out DIR
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import torch
import torch.nn.functional as F

from protea.core.file_stage import file_sha256, write_record
from protea.core.own_encoder import residues
from protea.core.own_encoder.corpus import (
    Corpus,
    checked_lexicon_cut,
    checked_sequences,
    read_corpus,
)
from protea.core.own_encoder.model import WIDTH
from protea.core.own_encoder.variants import Variant, variant_of_record
from protea.core.own_encoder.vectors import checked_encoder

__all__ = [
    "BEST_SEGMENT_MATCH_SUM",
    "MEAN",
    "SYMMETRIC_BEST_SEGMENT_MATCH",
    "best_match_scores",
    "main",
    "segment_outputs",
]

MEAN, BEST_SEGMENT_MATCH_SUM = "mean", "best-segment-match-sum"
#: Both ways, each the mean of its best matches: (query to pool / query segments + pool to
#: query / pool segments) / 2, so a long pool protein gains nothing by its extra segments.
SYMMETRIC_BEST_SEGMENT_MATCH = "symmetric-best-segment-match"
#: Proteins read per chunk, targets per product with the pool, and the neighbours whose
#: sequences are written.
CHUNK, TARGETS_PER_PRODUCT, SEQUENCES_FOR = 50_000, 32, 10


def segment_outputs(
    encoder: Any, corpus: Corpus, device: str, budget: int, variant: Variant
) -> tuple[np.ndarray, np.ndarray]:
    """Every segment's target output (float16, protein by protein) and each protein's first row."""
    counts = corpus.counts()
    offsets = np.zeros(len(corpus) + 1, dtype=np.int64)
    np.cumsum(counts, out=offsets[1:])
    out = np.zeros((int(offsets[-1]), WIDTH), dtype=np.float16)
    rng = np.random.default_rng(0)  # never read: nothing is hidden
    encoder = encoder.to(device).eval()
    with torch.no_grad():
        for first in range(0, len(corpus), CHUNK):
            pieces = []
            for protein in range(first, min(first + CHUNK, len(corpus))):
                start, end, theme = corpus.segments(protein)
                codes = corpus.residues_of(protein)
                for run in residues.runs_of(len(theme)):
                    item = residues.residue_item(
                        (start[run], end[run], theme[run]), codes, rng, variant, hide=False
                    )
                    pieces.append((int(offsets[protein]) + run.start, item))
            for group in residues._reading_batches(pieces, budget):
                batch = residues.collate_residues([item for _, item in group], device)
                with torch.autocast(device, dtype=torch.bfloat16, enabled=device == "cuda"):
                    rows = encoder(batch).float()
                sizes = np.array([len(item["order"]) for _, item in group])
                where = residues._ranges(np.array([at for at, _ in group]), sizes)
                out[where] = rows[~batch["padding"]].cpu().numpy().astype(np.float16)
    return out, offsets


def best_match_scores(
    queries: torch.Tensor, owners: torch.Tensor, pool: torch.Tensor, lengths: torch.Tensor
) -> tuple[torch.Tensor, torch.Tensor]:
    """The sum of best segment matches of each target (rows) against each pool protein, and
    the symmetric mean of best matches.

    ``queries`` are the targets' unit segment vectors and ``owners`` the target (0 to T-1)
    of each; ``pool`` the pool's unit segment vectors, protein after protein, ``lengths``
    each pool protein's segments.
    """
    targets = int(owners.max()) + 1
    similarity = (pool @ queries.T).float()
    best = torch.segment_reduce(similarity, "max", lengths=lengths, axis=0)
    gather = F.one_hot(owners, targets).to(best.dtype)
    summed = (best @ gather).T
    back = torch.stack(
        [similarity[:, owners == t].max(dim=1).values for t in range(targets)], dim=1
    )
    returned = torch.segment_reduce(back, "sum", lengths=lengths, axis=0).T
    symmetric = (summed / gather.sum(0)[:, None] + returned / lengths[None, :]) / 2
    return summed, symmetric


def _md5_list(path: Path) -> list[str]:
    return sorted({line.strip() for line in path.read_text(encoding="ascii").split() if line})


def _top(scores: torch.Tensor, top: int) -> tuple[np.ndarray, np.ndarray]:
    values, at = torch.topk(scores, min(top, scores.shape[1]), dim=1)
    return values.cpu().numpy(), at.cpu().numpy()


def _rank_rows(
    found: dict[str, Any], targets: list[str], names: np.ndarray, method: str, pool: str
) -> list[dict[str, Any]]:
    values, at = found["values"], found["at"]
    return [
        {"target": t, "method": method, "pool": pool, "rank": r, "neighbour": str(names[a])}
        | {"score": float(v)}
        for t, row_values, row_at in zip(targets, values, at, strict=True)
        for r, (v, a) in enumerate(zip(row_values, row_at, strict=True))
        if np.isfinite(v)
    ]


def _retrieve(
    vectors: tuple[np.ndarray, np.ndarray],
    places: tuple[np.ndarray, np.ndarray, np.ndarray],
    device: str,
    top: int,
) -> dict[tuple[str, str], dict[str, np.ndarray]]:
    """Each target's ``top`` neighbours by each method, over the pool and its listed part."""
    out, offsets = vectors
    target_rows, pool_rows, listed = places
    counts = np.diff(offsets)
    unit = F.normalize(torch.from_numpy(out).to(device).float(), dim=-1).half()
    sums = torch.from_numpy(np.add.reduceat(out.astype(np.float32), offsets[:-1], axis=0))
    means = F.normalize(sums.to(device), dim=-1)
    pool_ranges = residues._ranges(offsets[pool_rows], counts[pool_rows])
    pool_segments = unit[torch.from_numpy(pool_ranges).to(device)]
    pool_means = means[torch.from_numpy(pool_rows).to(device)]
    lengths = torch.from_numpy(counts[pool_rows]).to(device)
    position = {int(row): place for place, row in enumerate(pool_rows)}
    not_listed = torch.from_numpy(~listed).to(device)
    found: dict[tuple[str, str], dict[str, list[np.ndarray]]] = {}
    for first in range(0, len(target_rows), TARGETS_PER_PRODUCT):
        rows = target_rows[first : first + TARGETS_PER_PRODUCT]
        ranges = torch.from_numpy(residues._ranges(offsets[rows], counts[rows])).to(device)
        owners = torch.from_numpy(np.repeat(np.arange(len(rows)), counts[rows])).to(device)
        summed, symmetric = best_match_scores(unit[ranges], owners, pool_segments, lengths)
        scores = {
            MEAN: means[torch.from_numpy(rows).to(device)] @ pool_means.T,
            BEST_SEGMENT_MATCH_SUM: summed,
            SYMMETRIC_BEST_SEGMENT_MATCH: symmetric,
        }
        for method, score in scores.items():
            for k, row in enumerate(rows):
                if (own := position.get(int(row))) is not None:
                    score[k, own] = float("-inf")
            for pool, masked in (
                ("all", score),
                ("members", score.masked_fill(not_listed, float("-inf"))),
            ):
                values, at = _top(masked, top)
                entry = found.setdefault((method, pool), {"values": [], "at": []})
                entry["values"].append(values)
                entry["at"].append(at)
    return {key: {k: np.concatenate(v) for k, v in entry.items()} for key, entry in found.items()}


def _hits_of(path: Path, targets: list[str]) -> pa.Table:
    reader = pq.ParquetFile(path)
    wanted = pa.array(targets)
    parts = []
    for group in range(reader.num_row_groups):
        table = reader.read_row_group(group)
        parts.append(table.filter(pc.is_in(table.column("query_md5"), value_set=wanted)))
    return pa.concat_tables(parts)


def _sequences_of(path: Path, wanted: set[str]) -> pa.Table:
    reader = pq.ParquetFile(path)
    values = pa.array(sorted(wanted))
    parts = []
    for group in range(reader.num_row_groups):
        table = reader.read_row_group(group, columns=["md5", "sequence"])
        parts.append(table.filter(pc.is_in(table.column("md5"), value_set=values)))
    return pa.concat_tables(parts)


def _write(
    args: argparse.Namespace,
    found: dict[tuple[str, str], dict[str, np.ndarray]],
    names: np.ndarray,
    rows_of: tuple[np.ndarray, np.ndarray],
    sequences: Path,
) -> None:
    """The neighbours, the sequences of the targets and their first neighbours, their hits."""
    target_rows, pool_rows = rows_of
    targets = [str(names[r]) for r in target_rows]
    args.out.mkdir(parents=True, exist_ok=True)
    rows = []
    for (method, pool_name), entry in found.items():
        hits = {"values": entry["values"], "at": pool_rows[entry["at"]]}
        rows += _rank_rows(hits, targets, names, method, pool_name)
    pq.write_table(pa.Table.from_pylist(rows), args.out / "neighbours.parquet")
    near = {r["neighbour"] for r in rows if r["rank"] < SEQUENCES_FOR} | set(targets)
    pq.write_table(_sequences_of(sequences, near), args.out / "sequences.parquet")
    if args.hits is not None:
        pq.write_table(_hits_of(args.hits, targets), args.out / "target-hits.parquet")


def run(args: argparse.Namespace) -> dict[str, Any]:
    began = time.monotonic()
    encoder, record = checked_encoder(args.encoder, args.encoder_sha256)
    variant = variant_of_record(record)
    if not variant.residues or variant.summary is not None:
        raise SystemExit(f"the variant {variant.name} has no residue segment outputs to compare")
    targets, pool, members = _md5_list(args.targets), _md5_list(args.pool), set()
    if args.members is not None:
        members = set(_md5_list(args.members))
    cut = checked_lexicon_cut(args.bank, args.lexicon)
    sequences = checked_sequences(cut)
    corpus = read_corpus(cut, sorted(cut.shards), set(targets) | set(pool), print, sequences)
    names = np.array(corpus.md5)
    row = {md5: k for k, md5 in enumerate(corpus.md5)}
    counts = corpus.counts()
    pool_rows = np.array([row[m] for m in pool if m in row and counts[row[m]] > 0], dtype=np.int64)
    target_rows = np.array(
        [row[m] for m in targets if m in row and counts[row[m]] > 0], dtype=np.int64
    )
    loaded = time.monotonic()
    vectors = segment_outputs(encoder, corpus, args.device, args.token_budget, variant)
    encoded = time.monotonic()
    listed = (
        np.array([names[r] in members for r in pool_rows])
        if members
        else np.ones(len(pool_rows), bool)
    )
    found = _retrieve(vectors, (target_rows, pool_rows, listed), args.device, args.top)
    _write(args, found, names, (target_rows, pool_rows), sequences)
    summary = {
        "encoder": {
            "folder": str(args.encoder),
            "sha256": args.encoder_sha256,
            "variant": variant.name,
        },
        "lexicon": args.lexicon,
        "targets": {
            "file": str(args.targets),
            "sha256": file_sha256(args.targets),
            "read": len(target_rows),
        },
        "pool": {"file": str(args.pool), "sha256": file_sha256(args.pool), "read": len(pool_rows)},
        "members": None
        if args.members is None
        else {"file": str(args.members), "listed_in_pool": int(listed.sum())},
        "segments": int(vectors[1][-1]),
        "top": args.top,
        "seconds": {
            "load": round(loaded - began, 1),
            "encode": round(encoded - loaded, 1),
            "total": round(time.monotonic() - began, 1),
        },
    }
    write_record(args.out / "retrieval.json", summary)
    return summary


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.own_encoder.multi_vector_retrieval"
    )
    for name in ("--bank", "--encoder", "--targets", "--pool", "--out"):
        parser.add_argument(name, type=Path, required=True)
    parser.add_argument("--lexicon", required=True)
    parser.add_argument("--encoder-sha256", required=True)
    parser.add_argument("--members", type=Path, default=None)
    parser.add_argument("--hits", type=Path, default=None)
    parser.add_argument("--top", type=int, default=100)
    parser.add_argument("--token-budget", type=int, default=32_768)
    parser.add_argument("--device", default="cuda")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    print(json.dumps(run(_parser().parse_args(argv))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
