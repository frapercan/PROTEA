"""Homologous pairs for the contrastive variant: prepared from sequence searches, read by a training.

The variant with ``pairs`` (``protea.core.own_encoder.variants``) pulls together the
summaries of two sequences a sequence search paired. Only sequence similarity is read:
no label, and nothing later than the cut of the populations searched.

- **Prepare** (``python -m protea.core.own_encoder.homologous_pairs``): each search's hits
  (MMseqs2's ``query, target, fident, alnlen, qcov, tcov, evalue, bits``, as a parquet with
  md5 columns ``query_md5`` and ``target_md5`` or as a tab-separated file of md5s without a
  header) are filtered (an e-value bound, and an alignment of ``min_length`` residues or
  more, or one that covers ``min_coverage`` of both sequences), optionally kept to a list of
  md5s on both sides, deduplicated as unordered pairs (the hit with the most bits kept),
  split into identity bands (``IDENTITY_BAND_EDGES``) and capped per source and band by a
  seeded draw. The parquet (``md5_a``, ``md5_b``, ``fident``, ``alnlen``, ``evalue``,
  ``bits``, ``band``, ``source``) has a record beside it with every input's sha256 and
  every count.
- **Read**: a training finds each side in its own corpus, or else in the cut of a second
  population (``pair_bank``, by the same lexicon); a pair is usable when both sides are
  found with a segment or more and neither is held out. The pair set draws a step's pairs
  evenly over the bands that have any. A variant with hard negatives
  (``protea.core.own_encoder.hard_negatives``) has them found in the same pass, by the same
  rule, and the pair set carries them.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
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
from protea.core.own_encoder.variants import IDENTITY_BAND_EDGES

__all__ = [
    "FoundSequences",
    "PairSet",
    "PairSources",
    "declared",
    "find_sequences",
    "identity",
    "main",
    "prepare",
    "read_pair_set",
]

COLUMNS = ("query", "target", "fident", "alnlen", "qcov", "tcov", "evalue", "bits")


@dataclass(frozen=True)
class PairSet:
    """Usable pairs: each side's corpus and protein, and the pairs of each identity band.

    ``negatives`` holds the pairs' hard negatives
    (``protea.core.own_encoder.hard_negatives.NegativeSet``) when the training reads them.
    """

    corpora: tuple[Corpus, ...]
    first: np.ndarray
    second: np.ndarray
    bands: tuple[np.ndarray, ...]
    negatives: Any = None

    def draw(self, rng: np.random.Generator, count: int) -> np.ndarray:
        """``count`` pairs, the same share from every band that has any, uniform within it."""
        bands = [band for band in self.bands if len(band)]
        shares = np.full(len(bands), count // len(bands))
        shares[: count % len(bands)] += 1
        picked = [
            band[rng.integers(0, len(band), size=n)] for band, n in zip(bands, shares, strict=True)
        ]
        return np.concatenate(picked)


# Prepare ----------------------------------------------------------------------------


def _md5s(column: pa.ChunkedArray | pa.Array) -> np.ndarray:
    """A column of 32-character md5s as fixed-width bytes, without a copy per value."""
    array = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    array = array.cast(pa.large_string())
    bounds = np.frombuffer(array.buffers()[1], dtype=np.int64)
    bounds = bounds[array.offset : array.offset + len(array) + 1]
    if len(array) and not (np.diff(bounds) == 32).all():
        raise CorpusRefused("a hit's sequence is not named by a 32-character md5")
    data = np.frombuffer(array.buffers()[2], dtype=np.uint8)[bounds[0] : bounds[-1]]
    return data.view("S32")


def _tables(path: Path) -> Any:
    """A search's hits, piece by piece, with the columns of ``COLUMNS``."""
    if path.suffix == ".parquet":
        reader = pq.ParquetFile(path)
        names = ["query_md5", "target_md5", *COLUMNS[2:]]
        for group in range(reader.num_row_groups):
            yield reader.read_row_group(group, columns=names).rename_columns(list(COLUMNS))
        return
    options = pacsv.ReadOptions(column_names=list(COLUMNS), block_size=1 << 26)
    yield pacsv.read_csv(
        path, read_options=options, parse_options=pacsv.ParseOptions(delimiter="\t")
    )


def _filtered(path: Path, rule: dict[str, float], counts: dict[str, int]) -> dict[str, np.ndarray]:
    """A search's hits that pass the rule, as arrays; ``counts`` gains the rows read and kept."""
    parts: dict[str, list[np.ndarray]] = {name: [] for name in COLUMNS if "cov" not in name}
    for table in _tables(path):
        query, target = _md5s(table.column("query")), _md5s(table.column("target"))
        number = {n: table.column(n).to_numpy() for n in ("fident", "alnlen", "qcov", "tcov")}
        evalue = table.column("evalue").to_numpy()
        keep = (evalue <= rule["max_evalue"]) & (query != target)
        covered = np.minimum(number["qcov"], number["tcov"]) >= rule["min_coverage"]
        keep &= (number["alnlen"] >= rule["min_length"]) | covered
        counts["rows"] = counts.get("rows", 0) + len(keep)
        counts["passing"] = counts.get("passing", 0) + int(keep.sum())
        bits = table.column("bits").to_numpy()
        for name, values in (("query", query), ("target", target), ("evalue", evalue)):
            parts[name].append(values[keep])
        for name, values in (("fident", number["fident"]), ("alnlen", number["alnlen"])):
            parts[name].append(values[keep])
        parts["bits"].append(bits[keep])
    return {name: np.concatenate(values) for name, values in parts.items()}


def _named(hits: dict[str, np.ndarray], members: Path | None) -> tuple[np.ndarray, np.ndarray]:
    """The md5s the hits name (sorted) and each hit's two sides as positions among them.

    With ``members`` (one md5 per line), only hits with both sides listed keep a position;
    the others get -1.
    """
    if members is None:
        names, inverse = np.unique(
            np.concatenate([hits["query"], hits["target"]]), return_inverse=True
        )
        return names, inverse.reshape(2, -1).T
    listed = np.unique(np.array(members.read_text(encoding="ascii").split(), dtype="S32"))
    sides = []
    for side in (hits["query"], hits["target"]):
        at = np.minimum(np.searchsorted(listed, side), len(listed) - 1)
        sides.append(np.where(listed[at] == side, at, -1))
    return listed, np.stack(sides, axis=1)


def _source_pairs(
    name: str, path: Path, members: Path | None, rule: dict[str, Any], rng: np.random.Generator
) -> tuple[pa.Table, dict[str, Any]]:
    """One search's usable pairs, banded and capped, and what was counted on the way."""
    counts: dict[str, Any] = {"file": str(path), "sha256": file_sha256(path)}
    hits = _filtered(path, rule, counts)
    names, sides = _named(hits, members)
    listed = (sides >= 0).all(axis=1)
    if members is not None:
        counts |= {"members": str(members), "members_sha256": file_sha256(members)}
    counts["both_sides_listed"] = int(listed.sum())
    low, high = sides[listed].min(axis=1), sides[listed].max(axis=1)
    key = low.astype(np.int64) * len(names) + high
    order = np.lexsort((-hits["bits"][listed], key))
    first = np.ones(len(order), dtype=bool)
    first[1:] = key[order][1:] != key[order][:-1]
    chosen = np.flatnonzero(listed)[order[first]]
    low, high = low[order[first]], high[order[first]]
    band = np.searchsorted(np.asarray(rule["band_edges"]), hits["fident"][chosen], side="right")
    counts["distinct_pairs"] = int(len(chosen))
    counts["distinct_pairs_by_band"] = np.bincount(
        band, minlength=len(rule["band_edges"]) + 1
    ).tolist()
    kept = []
    for value in range(len(rule["band_edges"]) + 1):
        rows = np.flatnonzero(band == value)
        if len(rows) > rule["per_band"]:
            rows = np.sort(rng.choice(rows, size=rule["per_band"], replace=False))
        kept.append(rows)
    rows = np.concatenate(kept)
    counts["kept_by_band"] = [int(len(k)) for k in kept]
    table = pa.table(
        {
            "md5_a": pa.array(names[low[rows]].astype(str)),
            "md5_b": pa.array(names[high[rows]].astype(str)),
            "fident": hits["fident"][chosen][rows].astype(np.float32),
            "alnlen": hits["alnlen"][chosen][rows].astype(np.int32),
            "evalue": hits["evalue"][chosen][rows].astype(np.float64),
            "bits": hits["bits"][chosen][rows].astype(np.float32),
            "band": band[rows].astype(np.int8),
            "source": pa.array([name] * len(rows)),
        }
    )
    return table, counts


def prepare(
    sources: Sequence[tuple[str, Path, Path | None]], out: Path, rule: dict[str, Any], seed: int
) -> dict[str, Any]:
    """The pairs of every source in one parquet at ``out``, and its record beside it."""
    rng = np.random.default_rng(seed)
    tables = []
    record: dict[str, Any] = {"rule": rule, "seed": seed, "sources": {}}
    for name, path, members in sources:
        table, counts = _source_pairs(name, path, members, rule, rng)
        tables.append(table)
        record["sources"][name] = counts
    partial = out.with_name(out.name + ".partial")
    pq.write_table(pa.concat_tables(tables), partial, row_group_size=1 << 20)
    partial.replace(out)
    record |= {
        "pairs": sum(t.num_rows for t in tables),
        "file": out.name,
        "sha256": file_sha256(out),
    }
    write_record(out.with_suffix(".json"), record)
    return record


# Read -----------------------------------------------------------------------------


def declared(path: Path | None) -> dict[str, Any]:
    """The pairs a training declares: the file, its sha256 and its record (none: nothing)."""
    if path is None:
        return {}
    beside = path.with_suffix(".json")
    block: dict[str, Any] = {"file": path.name, "sha256": file_sha256(path)}
    if beside.is_file():
        block["record"] = read_record(beside)
    return {"homologous_pairs": block}


def identity(population: dict[str, Any]) -> dict[str, Any]:
    """The pairs' part of a run's identity: their sha256, when the run reads pairs."""
    pairs = population.get("homologous_pairs")
    return {} if pairs is None else {"pairs_sha256": pairs["sha256"]}


@dataclass(frozen=True)
class PairSources:
    """Where a training finds its pairs' sequences: its own corpus, then the pair bank's cut.

    ``pair_bank`` (None: no such folder) is a second population whose cut by the same
    lexicon holds the sequences the corpus does not.
    """

    cut: LexiconCut
    corpus: Corpus
    pair_bank: Path | None = None


@dataclass(frozen=True)
class FoundSequences:
    """Where each named sequence was found and whether a training may read it.

    ``where`` holds each name's corpus (0, the training's; 1, the pair bank's) and protein,
    -1 for a sequence found nowhere; ``usable`` says it was found with a segment or more and
    is not held out.
    """

    corpora: tuple[Corpus, ...]
    where: np.ndarray
    usable: np.ndarray


def find_sequences(
    names: np.ndarray, sources: PairSources, excluded: set[str], say: Callable[[str], None]
) -> FoundSequences:
    """Each of ``names`` (sorted 32-byte md5s) in the training's corpus, else in the pair bank's cut."""
    wanted = {md5.decode(): at for at, md5 in enumerate(names)}
    where = np.full((len(names), 2), -1, dtype=np.int64)
    for index, md5 in enumerate(sources.corpus.md5):
        if (at := wanted.get(md5)) is not None:
            where[at] = (0, index)
    corpora = [sources.corpus]
    missing = {md5 for md5, at in wanted.items() if where[at, 0] < 0}
    if missing and sources.pair_bank is not None:
        other_cut = checked_lexicon_cut(sources.pair_bank, sources.cut.name)
        if other_cut.lexicon_sha256 != sources.cut.lexicon_sha256:
            raise CorpusRefused(f"the pair bank {sources.pair_bank} was cut by another lexicon")
        other = read_corpus(
            other_cut, sorted(other_cut.shards), missing, say, checked_sequences(other_cut)
        )
        for index, md5 in enumerate(other.md5):
            where[wanted[md5]] = (1, index)
        corpora.append(other)
    segments = np.zeros(len(names), dtype=np.int64)
    for corpus_id, held in enumerate(corpora):
        on = where[:, 0] == corpus_id
        segments[on] = held.counts()[where[on, 1]]
    usable = (segments >= 1) & ~np.isin(names, np.array(sorted(excluded), dtype="S32"))
    return FoundSequences(tuple(corpora), where, usable)


def read_pair_set(
    path: Path,
    sources: PairSources,
    excluded: set[str],
    say: Callable[[str], None] = lambda _: None,
    negatives: tuple[np.ndarray, np.ndarray, float] | None = None,
) -> tuple[PairSet, dict[str, Any]]:
    """The usable pairs of ``path`` over the ``sources``, and their counts.

    ``negatives``, when the variant reads hard negatives, is a mined file's anchors and
    negatives (``hard_negatives.read_negatives``) with the least identity of a pair that draws
    them: they are found with the pairs' sides, the pair set carries them, and their counts
    are the counts' ``hard_negatives``.
    """
    table = pq.read_table(path, columns=["md5_a", "md5_b", "band", "source"])
    count = table.num_rows
    every = [_md5s(table.column("md5_a")), _md5s(table.column("md5_b"))]
    if negatives is not None:
        every += [negatives[0], negatives[1]]
    names, inverse = np.unique(np.concatenate(every), return_inverse=True)
    found = find_sequences(names, sources, excluded, say)
    sides = inverse[: 2 * count].reshape(2, count)
    usable = found.usable[sides[0]] & found.usable[sides[1]]
    band = table.column("band").to_numpy()[usable]
    edges = len(IDENTITY_BAND_EDGES) + 1
    pair_set = PairSet(
        found.corpora,
        found.where[sides[0][usable]],
        found.where[sides[1][usable]],
        tuple(np.flatnonzero(band == value) for value in range(edges)),
    )
    sources_of = np.asarray(table.column("source").to_pylist())[usable]
    named = np.unique(sides)
    counts: dict[str, Any] = {
        "pairs": count,
        "usable": int(usable.sum()),
        "usable_by_band": np.bincount(band, minlength=edges).tolist(),
        "usable_by_source": {str(s): int((sources_of == s).sum()) for s in np.unique(sources_of)},
        "sequences_from_pair_bank": int((found.where[named, 0] == 1).sum()),
        "sequences_not_found": int((found.where[named, 0] < 0).sum()),
    }
    if negatives is not None:
        from protea.core.own_encoder.hard_negatives import negative_set

        mined = inverse[2 * count :].reshape(2, -1)
        pairs = (sides[0][usable], sides[1][usable], band)
        drawn, counts["hard_negatives"] = negative_set(mined, found, pairs, negatives[2])
        pair_set = replace(pair_set, negatives=drawn)
    return pair_set, counts


# Command line -----------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.own_encoder.homologous_pairs")
    parser.add_argument(
        "--search",
        nargs=3,
        action="append",
        required=True,
        metavar=("NAME", "HITS", "MEMBERS"),
        help="a source's name, its hits (.parquet or .tsv) and its md5 list (none: no list)",
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--max-evalue", type=float, default=1e-5)
    parser.add_argument("--min-length", type=int, default=50)
    parser.add_argument("--min-coverage", type=float, default=0.5)
    parser.add_argument("--per-band", type=int, default=1_000_000)
    parser.add_argument("--seed", type=int, default=0)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    rule = {
        "max_evalue": args.max_evalue,
        "min_length": args.min_length,
        "min_coverage": args.min_coverage,
        "per_band": args.per_band,
        "band_edges": list(IDENTITY_BAND_EDGES),
    }
    sources = [
        (name, Path(hits), None if members == "none" else Path(members))
        for name, hits, members in args.search
    ]
    record = prepare(sources, args.out, rule, args.seed)
    print(json.dumps(record))
    return 0


if __name__ == "__main__":
    sys.exit(main())
