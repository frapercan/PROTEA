"""A declared sample of UniRef50 representatives: the population the segment encoder learns from.

ADR-D67, decision 3 (the author, 2026-11-28): for an instance, the segment encoder
(``jepa-segments``) is pretrained on UniRef50 of the last UniProt release before the
instance's cut (2022_03 for instance 211), a population no label chooses, as the
lexicon's is, and may then be fine-tuned on the photos' members. This pass declares
that population, the second of two steps, as the laboratory took it (2026-11-02).
The first, ``deploy/cluster/uniref50_extract.sh``, streams the release's archive
once and keeps only the lines :data:`LINE_FILTER` passes (each entry's opening line
and its representative's sequence, so no property of an entry, its GO terms among
them, is kept), compressed, with a record of the archive's md5, the filter, the
lines' sha256 and the code's revision. This pass reads those lines on stdin, from the
extract whose record it is given (``--lines-record``: refused unless it names the
declared sha256, the release and this module's filter), and ranks the entries:

- every entry by ``blake2b("<seed>:<accession>", digest_size=8)`` read as a
  big-endian integer (the laboratory's sampling hash, ``muestra_uniref50.py``),
  ties by accession; the accession is the entry's id (``UniRef50_P12345``);
- the first ``held_out`` entries are the held-out sample, the proteins of the
  label-free curve; the next ``training`` entries, or every other entry, the
  training sample. The two are disjoint, and with one seed and one held-out
  size a larger training sample holds every smaller one. The smaller sample is
  then nested in the larger: the same release, lines, rule and seed
  (:data:`NESTED_KEYS`), the same held-out sample, and every training accession in
  the larger one's list (:func:`missing_accessions` counts those that are not), so
  the segment encoder can read it from the larger one's lexicon cut.

It writes, in ``--out``:

- the population as every bank reads it (``sequences.parquet``, ``shards.json``
  and ``prepare.json``), through the embedding bank's own writer, so the lexicon
  bank's cut runs over it unchanged;
- ``training-accessions.txt`` and ``held-out-accessions.txt``: each sample's
  accessions, sorted, one per line; their sha256 is the sample's declaration;
- ``accessions.parquet``: every selected accession, its representative's md5 and
  whether it is held out, the link between the lists and the population.

``prepare.json`` holds ``photos`` empty and the block ``uniref50``: the release,
its publication date, the instance's cut, the archive's md5 the extract checked its
stream against, the lines (their file, sha256 and counts, their record's name and
sha256), the seed, the rule, both samples (file, accessions, sha256 and the size
requested: a count, or ``all``) and ``accessions.parquet``'s sha256. A
representative's sequence already taken by an earlier entry of the ranking (never
seen in UniRef50, whose clusters share no sequence) is left out and counted. The source guards refuse a release published
after the cut or at the UniProt ceiling before a line is read.

The pass says how far it went on standard error: every ``progress_seconds`` (300 by
default) while the lines pass, the lines read, the entries parsed and kept and their
rate, and the same counts with the time spent at the end of each phase (ranked, split,
written), so a job its time limit stops still tells where it was and how fast.

Its command line pauses Python's cyclic garbage collector while the pass runs and
restores it after. The pass holds a few small objects for every entry, tens of millions
of them, and none can be part of a cycle: reference counting frees each one, and a
collection finds nothing to free. CPython 3.14.0's collector went through all of them
again and again, more often the more there were (python/cpython#139951, fixed in
3.14.1): with it running, the stream's rate at ten million entries was a tenth of the
rate with it paused, and at twenty million a twentieth.
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import heapq
import sys
import time
from collections.abc import Iterable, Iterator, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.embedding_bank.build import DEFAULT_SHARD_TOKENS, _md5, write_population
from protea.core.file_stage import PROGRESS_SECONDS, file_sha256, read_record
from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_dated_source,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
)

__all__ = [
    "LINE_FILTER",
    "NESTED_KEYS",
    "Uniref50Refused",
    "iter_representatives",
    "missing_accessions",
    "prepare_pass",
    "rank_key",
    "select",
]

#: The lines of UniRef's XML the extract keeps and this pass reads, as ``grep -E`` takes
#: them (in the C locale): each entry's opening line and the sequence lines (only the
#: representative member carries one). Anchored, so a kept line starts with one of the
#: two tags and no property line can be kept.
LINE_FILTER = r"^<entry id=|^<sequence "
#: The filter's alternatives as the line prefixes they are: the extract counts its lines by
#: them as they pass, and a sample counts the lines it reads the same way.
LINE_PREFIXES = tuple(alternative.removeprefix("^") for alternative in LINE_FILTER.split("|"))
#: The files the pass writes beside the population.
TRAINING_FILE, HELD_OUT_FILE = "training-accessions.txt", "held-out-accessions.txt"
ACCESSIONS_FILE = "accessions.parquet"
RULE = (
    'every entry ranked by blake2b("<seed>:<accession>", digest_size=8) read as a '
    "big-endian integer, ties by accession; the first held_out entries are the held-out "
    "sample and the next training entries (or every other entry) the training sample"
)
#: What a sample shares with every sample it is nested in, as its block declares them: the
#: release and the lines its entries were read from, and the rule and the seed that ranked
#: them. With the same held-out sample too, a smaller training sample is the larger's head.
NESTED_KEYS = ("release", "lines", "rule", "seed")
_EXAMPLES = 20
#: Every entry a sample reads is a UniRef50 cluster: its id starts so.
_CLUSTER_PREFIX = "UniRef50_"


class Uniref50Refused(RuntimeError):
    """The release or the stream cannot give the declared sample; nothing is written."""


class _Progress:
    """How far a sample went: lines read, entries parsed and kept, their rate and the time."""

    def __init__(self, every: float, size: int | None) -> None:
        self.every, self.size = every, size
        self.started = self.last = time.monotonic()
        self.lines = self.entries = 0
        self.line_counts = dict.fromkeys(LINE_PREFIXES, 0)

    def counted(self, lines: int, entries: int) -> None:
        """The counts so far; a line once ``every`` seconds have passed since the last."""
        self.lines, self.entries = lines, entries
        if time.monotonic() - self.last >= self.every:
            self.last = time.monotonic()
            self.say("streaming")

    def say(self, phase: str) -> None:
        seconds = time.monotonic() - self.started
        kept = self.entries if self.size is None else min(self.entries, self.size)
        print(
            f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {phase}: {self.lines:,} lines, "
            f"{self.entries:,} entries, {kept:,} kept, "
            f"{self.entries / max(seconds, 1e-9):,.0f} entries/s, {seconds:,.0f} s",
            file=sys.stderr,
            flush=True,
        )


def iter_representatives(
    lines: Iterable[str], progress: _Progress | None = None
) -> Iterator[tuple[str, str]]:
    """``(accession, sequence)`` of every entry: its id and its representative's sequence.

    An entry's first sequence line is its representative's (members carry none);
    an entry without one is refused, and so is an entry that is not a UniRef50
    cluster (an extract of the uniref90 or uniref100 member). ``progress`` is told
    the counts every 65,536 lines.
    """
    accession: str | None = None
    sequence: str | None = None
    count = entries = 0
    starts = dict.fromkeys(LINE_PREFIXES, 0)
    for count, line in enumerate(lines, 1):
        for prefix in LINE_PREFIXES:
            starts[prefix] += line.startswith(prefix)
        if line.startswith('<entry id="'):
            if accession is not None:
                entries += 1
                yield accession, _held(accession, sequence)
            accession, sequence = line[11 : line.index('"', 11)], None
            if not accession.startswith(_CLUSTER_PREFIX):
                raise Uniref50Refused(f"the entry {accession} is not a UniRef50 cluster")
        elif line.startswith("<sequence ") and accession is not None and sequence is None:
            sequence = line[line.index(">") + 1 : line.index("</sequence>")]
        if progress is not None and not count & 0xFFFF:
            progress.counted(count, entries)
    if accession is not None:
        entries += 1
        yield accession, _held(accession, sequence)
    if progress is not None:
        progress.lines, progress.entries, progress.line_counts = count, entries, starts


def _held(accession: str, sequence: str | None) -> str:
    if not sequence:
        raise Uniref50Refused(f"the entry {accession} has no representative sequence")
    return sequence


def rank_key(seed: int, accession: str) -> int:
    """An entry's place in the ranking of ``seed``: the laboratory's sampling hash."""
    digest = hashlib.blake2b(f"{seed}:{accession}".encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big")


def select(
    entries: Iterable[tuple[str, str]], seed: int, size: int | None
) -> tuple[list[tuple[int, str, str]], int]:
    """The first ``size`` entries of the ranking (every entry when None), and the entries read.

    Each is ``(rank key, accession, sequence)``, in rank order. A count keeps only
    that many entries in memory while the stream passes.
    """
    read = 0

    def ranked() -> Iterator[tuple[int, str, str]]:
        nonlocal read
        for accession, sequence in entries:
            read += 1
            yield rank_key(seed, accession), accession, sequence

    kept = sorted(ranked()) if size is None else heapq.nsmallest(size, ranked())
    return kept, read


def _write_list(path: Path, accessions: list[str]) -> dict[str, Any]:
    path.write_text("".join(f"{a}\n" for a in sorted(accessions)), encoding="ascii")
    return {"file": path.name, "accessions": len(accessions), "sha256": file_sha256(path)}


def missing_accessions(listed: Path, holder: Path) -> tuple[int, str | None]:
    """How many accessions of the list ``listed`` the list ``holder`` lacks, and the first.

    Both are a sample's lists, one accession per line, sorted as this pass writes them,
    so one pass over each reads them in constant memory (the training list of UniRef50
    2022_03 is 1 GB). An accession counts as held only when ``holder`` lists it, so
    lists out of order can only add to the missing, never hide one.
    """
    missing, first = 0, None
    with open(listed, encoding="ascii") as ours, open(holder, encoding="ascii") as theirs:
        held = next(theirs, None)
        for line in ours:
            while held is not None and held < line:
                held = next(theirs, None)
            if held != line:
                missing += 1
                first = first or line.strip()
    return missing, first


def _split(
    kept: list[tuple[int, str, str]], held_out: int
) -> tuple[dict[str, tuple[str, str, bool]], list[str]]:
    """Accession -> (md5, sequence, held out), in rank order; the accessions left out as repeats."""
    chosen: dict[str, tuple[str, str, bool]] = {}
    seen: set[str] = set()
    repeated: list[str] = []
    for place, (_, accession, sequence) in enumerate(kept):
        md5 = _md5(sequence)
        if md5 in seen:
            repeated.append(accession)
            continue
        seen.add(md5)
        chosen[accession] = (md5, sequence, place < held_out)
    return chosen, repeated


def _declared_lines(record_path: Path, release: str, sha256: str) -> dict[str, Any]:
    """The archive's md5 and the lines' block, from the record of the lines read.

    Refused unless the record is an extract's, of ``release``, of the archive's
    uniref50 member (both names it read start with ``uniref50``), filtered by this
    module's :data:`LINE_FILTER`, counts its lines by each of :data:`LINE_PREFIXES` and
    is of lines whose sha256 is the declared ``sha256``. The sample then refuses lines
    whose counts are not the record's (:func:`prepare_pass`).
    """
    record = read_record(record_path)
    problems = [
        f"{key} is {record.get(key)!r}, not {want!r}"
        for key, want in (
            ("pass", "extract"),
            ("release", release),
            ("filter", LINE_FILTER),
            ("sha256", sha256),
        )
        if record.get(key) != want
    ]
    problems += [
        f"{key} is {record.get(key)!r}, not the uniref50 member"
        for key in ("inner", "xml")
        if not Path(str(record.get(key, ""))).name.startswith("uniref50")
    ]
    if set(record.get("line_counts") or {}) != set(LINE_PREFIXES):
        problems.append(f"line_counts is {record.get('line_counts')!r}, not one per prefix")
    if problems:
        raise Uniref50Refused(f"the lines' record {record_path.name}: {'; '.join(problems)}")
    return {
        "archive_md5": record["archive_md5"],
        "lines": {
            "file": record["file"],
            "sha256": record["sha256"],
            "line_counts": record["line_counts"],
            "record": record_path.name,
            "record_sha256": file_sha256(record_path),
        },
    }


def _check_release(sample: dict[str, Any]) -> None:
    """The source guards: the release before the UniProt ceiling and published by the cut."""
    try:
        refuse_a_uniprot_release_at_or_after_the_ceiling(sample["release"], source="UniRef")
        refuse_a_dated_source(
            source=f"UniRef {sample['release']}",
            published=date.fromisoformat(sample["published"]),
            cut_release=int(sample["cut_release"]),
            cut_date=date.fromisoformat(sample["cut_date"]),
        )
    except SourceGuardError as exc:
        raise Uniref50Refused(str(exc)) from exc


def _write_samples(
    out: Path, chosen: dict[str, tuple[str, str, bool]], requested: tuple[int, int | None]
) -> dict[str, Any]:
    """Both accession lists and ``accessions.parquet``, each with its sha256.

    Each list's block keeps the size it was ``requested`` (held out, then training:
    a count, or None for all) beside the accessions it holds.
    """
    held = {a for a, (_, _, is_held) in chosen.items() if is_held}
    ordered = sorted(chosen)
    pq.write_table(
        pa.table(
            {
                "accession": pa.array(ordered, pa.string()),
                "md5": pa.array([chosen[a][0] for a in ordered], pa.string()),
                "held_out": pa.array([a in held for a in ordered], pa.bool_()),
            }
        ),
        out / ACCESSIONS_FILE,
        compression="zstd",
    )
    held_out, training = requested
    return {
        "held_out": {
            **_write_list(out / HELD_OUT_FILE, [a for a in ordered if a in held]),
            "requested": held_out,
        },
        "training": {
            **_write_list(out / TRAINING_FILE, [a for a in ordered if a not in held]),
            "requested": "all" if training is None else training,
        },
        "accessions": {"file": ACCESSIONS_FILE, "sha256": file_sha256(out / ACCESSIONS_FILE)},
    }


def prepare_pass(
    lines: Iterable[str],
    out: Path,
    sample: dict[str, Any],
    shard_tokens: int = DEFAULT_SHARD_TOKENS,
    progress_seconds: float = PROGRESS_SECONDS,
) -> dict[str, Any]:
    """Declare the sample and write its population, its lists and ``prepare.json``.

    ``sample`` holds ``release`` and ``published`` (the UniProt release and its
    date), ``cut_release`` and ``cut_date`` (the instance's cut), ``archive_md5`` and
    ``lines`` (the extract's lines that are read, with the lines it counted by each of
    :data:`LINE_PREFIXES`: lines read that count otherwise, or entry lines the parser
    did not take as entries, are refused before anything is written), ``seed``, ``held_out`` and ``training`` (a count, or None for every
    other entry) and ``revision``.
    """
    _check_release(sample)
    if (out / "prepare.json").exists():
        raise Uniref50Refused(f"{out} already holds a population; a sample is never rewritten")
    held_out, training = int(sample["held_out"]), sample["training"]
    if held_out < 1 or (training is not None and int(training) < 1):
        raise Uniref50Refused("both samples need at least one entry")
    size = None if training is None else held_out + int(training)
    progress = _Progress(progress_seconds, size)
    kept, read = select(iter_representatives(lines, progress), int(sample["seed"]), size)
    progress.say("ranked")
    if progress.line_counts != sample["lines"]["line_counts"]:
        raise Uniref50Refused(
            f"the lines read count {progress.line_counts} by prefix, their record "
            f"{sample['lines']['line_counts']}"
        )
    entry_lines = progress.line_counts[LINE_PREFIXES[0]]  # the filter's entry alternative
    if progress.entries != entry_lines:
        raise Uniref50Refused(
            f"{entry_lines:,} entry lines were read but {progress.entries:,} entries parsed"
        )
    if len(kept) < (size or held_out + 1):
        raise Uniref50Refused(
            f"the stream holds {read} entries, too few for {held_out} held out and "
            f"{training or 'at least one'} for training"
        )
    chosen, repeated = _split(kept, held_out)
    del kept
    progress.say("split")
    out.mkdir(parents=True, exist_ok=True)
    samples = _write_samples(out, chosen, (held_out, None if training is None else int(training)))
    block = {
        **{k: sample[k] for k in ("release", "published", "cut_release", "cut_date")},
        **{k: sample[k] for k in ("archive_md5", "lines", "seed", "revision")},
        "entries": read,
        "rule": RULE,
        **samples,
        "repeated_sequences": len(repeated),
        "repeated_examples": repeated[:_EXAMPLES],
    }
    pairs = [(md5, sequence) for md5, sequence, _ in chosen.values()]
    del chosen
    record = write_population(out, pairs, shard_tokens, {"photos": [], "uniref50": block})
    progress.say("written")
    return record


# Command line --------------------------------------------------------------------


def _training(value: str) -> int | None:
    return None if value == "all" else int(value)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m protea.core.own_encoder.uniref50",
        description="An extract's UniRef50 lines on stdin; the declared sample in --out.",
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--release", required=True)
    parser.add_argument("--published", required=True)
    parser.add_argument("--cut-release", type=int, required=True)
    parser.add_argument("--cut-date", required=True)
    parser.add_argument("--lines-record", type=Path, required=True)
    parser.add_argument("--lines-sha256", required=True)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--held-out", type=int, default=2_000)
    parser.add_argument("--training", type=_training, required=True)
    parser.add_argument("--shard-tokens", type=int, default=DEFAULT_SHARD_TOKENS)
    parser.add_argument("--progress-seconds", type=float, default=PROGRESS_SECONDS)
    parser.add_argument("--revision", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """0 written, 2 refused (nothing written); the cyclic collector is paused meanwhile."""
    args = _parser().parse_args(argv)
    sample = {
        "release": args.release,
        "published": args.published,
        "cut_release": args.cut_release,
        "cut_date": args.cut_date,
        "seed": args.seed,
        "held_out": args.held_out,
        "training": args.training,
        "revision": args.revision,
    }
    collecting = gc.isenabled()
    gc.disable()
    try:
        sample |= _declared_lines(args.lines_record, args.release, args.lines_sha256)
        record = prepare_pass(sys.stdin, args.out, sample, args.shard_tokens, args.progress_seconds)
    except Uniref50Refused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    finally:
        if collecting:
            gc.enable()
    block = record["uniref50"]
    print(
        f"entries {block['entries']:,}; held out {block['held_out']['accessions']:,}, "
        f"training {block['training']['accessions']:,}; {record['sequences']:,} sequences, "
        f"{record['residues']:,} residues in {record['shards']} shards",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
