"""The homology diagnostics of the literature ladder's toy windows, built away from the server.

Each toy window's targets are searched against the level-1 pool of the photo of the cut
that opens the window, twice, at the homology tables' scoring: with MMseqs2's defaults, as
the tables ran (``mmseqs2-defaults``: an e-value of 1e-3 and at most 300 prefilter
candidates per query, which over a whole photo can crowd a narrow pool's donors out), and
with ``-e 10 --max-seqs 500``, the BLAST-like breadth of a literal baseline
(``blast-like-breadth``). Nothing is loaded: the report is kept in the ladder's
verification record. Three passes over photos already on the cluster, with no database
and nothing sent but the targets' md5 lists:

``prepare`` reads each photo, checked against its manifest
(:func:`protea.core.homology.build.checked_photo`), and its window's targets: the
sequence md5s listed one per line in ``<cut>.md5`` of the targets folder, every line an
md5 and none twice. It writes ``<cut>/targets.fasta``, their sequences from the photo's
two sequence tables, refusing an md5 the photo lacks, and ``<cut>/pool.fasta``, the
level-1 pool: the sequences of the members the platform's level-1 declaration chooses
(``experimental`` in :data:`protea.core.cut_photo.members.BREADTH_LEVELS`, the members
entered by truth), each under the md5 the platform's photo loader gives a member (the one
``members.parquet`` records for a superset member, else its accession's in
``unreviewed_sequences.parquet``); a chosen member without one is counted and named, as
the declaration counts it. The pool's md5 list, sorted, one md5 per line, is recorded by
its sha256 and its size, so a reader can compare it with the level-1 set the platform
declared at that cut; each target list is recorded by the sha256 of the bytes received.
Nothing is written before every input has been read and accepted.

``search`` checks the MMseqs2 binary against its sha256, then runs ``easy-search`` per cut
and setting with the tables' output columns plus ``nident``, and writes
``<cut>/<setting>/hits.parquet``: ``query_md5`` (a target's sequence), ``target_md5`` (a
pool sequence), ``fident``, ``nident``, ``alnlen``, ``evalue`` and ``bits``, in the
homology table's spelling and types (``qcov`` and ``tcov``, which the tables also ask
for, are read and not kept). A target's hit with its own sequence is dropped and
counted, as the table drops it. The rows are sorted by query and then by the rank window
placement gives a hit (:meth:`protea.core.window_placement.Hit.rank`: the highest bit
score, then the highest identity, the lowest e-value and the lowest md5), so a target's
first row is its top hit.

``report`` writes ``diagnostics.json``. Per cut: the photo, the targets, the pool and, per
setting, the command line, the hits, the targets with hits, the hits per target (every
target, those without a hit included) and the top hit's identity (the targets with hits;
a percentage at the precision MMseqs2 printed, as window placement reads it), each
summarised by quantiles; and, of the targets with hits under both settings, those whose
top hit differs. Then MMseqs2's version and binary sha256, the revision and the sha256 of
every output. A quantile ``p`` is the order statistic of rank ``max(1, ceil(p n / 100))``.
The report says ``complete``, or ``refused`` when a search left no output.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import re
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.parquet as pq

from protea.core.cut_photo.members import ADMISSION_FLAGS, BREADTH_LEVELS
from protea.core.homology.build import (
    _EXAMPLES,
    MMSEQS_FORMAT,
    HomologyRefused,
    _file_sha256,
    _read_record,
    _write_fasta,
    _write_record,
    checked_photo,
)

#: The report, at the top of the output folder.
REPORT = "diagnostics.json"
#: What each search writes into ``<cut>/<setting>/``, and the report hashes.
OUTPUTS: tuple[str, ...] = ("hits.parquet",)
#: The two settings, by the options each adds to the homology tables' search.
SETTINGS: dict[str, tuple[str, ...]] = {
    "mmseqs2-defaults": (),
    "blast-like-breadth": ("-e", "10", "--max-seqs", "500"),
}
#: The breadth level whose members are the pool (``BREADTH_LEVELS``, the ladder's level 1).
POOL_BREADTH = "experimental"
#: The columns of ``hits.parquet``: the homology table's, as a transfer reads them, plus nident.
HIT_COLUMNS: tuple[str, ...] = (
    "query_md5",
    "target_md5",
    "fident",
    "nident",
    "alnlen",
    "evalue",
    "bits",
)
#: What a cut's folder holds besides its searches: the two FASTA files the searches read.
TARGETS_FASTA = "targets.fasta"
POOL_FASTA = "pool.fasta"
_SEARCH_FORMAT = f"{MMSEQS_FORMAT},nident"
_M8_COLUMNS: tuple[str, ...] = tuple(_SEARCH_FORMAT.split(","))
#: The homology table's types (``protea.core.homology.build``), and nident's.
_M8_TYPES = {
    "query": pa.large_string(),
    "target": pa.large_string(),
    "fident": pa.float32(),
    "alnlen": pa.int32(),
    "qcov": pa.float32(),
    "tcov": pa.float32(),
    "evalue": pa.float64(),
    "bits": pa.float32(),
    "nident": pa.int32(),
}
#: The quantiles a summary gives, by name and percentage.
_QUANTILES: tuple[tuple[str, int], ...] = (
    ("min", 0),
    ("p10", 10),
    ("p25", 25),
    ("p50", 50),
    ("p75", 75),
    ("p90", 90),
    ("max", 100),
)
_MD5 = re.compile(r"[0-9a-f]{32}")
#: MMseqs2's names for the two md5 columns, and the homology table's.
_RENAMED = {"query": "query_md5", "target": "target_md5"}


class _SearchFailed(RuntimeError):
    """A search MMseqs2 did not finish, or whose hits cannot be read."""


def md5_list_sha256(md5s: Iterable[str]) -> str:
    """The sha256 of the md5s sorted, one per line: how a list of sequences is compared."""
    return hashlib.sha256("".join(f"{md5}\n" for md5 in sorted(md5s)).encode("ascii")).hexdigest()


# Prepare -------------------------------------------------------------------------


def target_md5s(path: Path) -> tuple[list[str], str]:
    """A window's target md5s, sorted, and the sha256 of the list's bytes as received."""
    data = path.read_bytes()
    try:
        lines = data.decode("ascii").splitlines()
    except UnicodeDecodeError as error:
        raise HomologyRefused(f"{path} is not an ASCII list of md5s") from error
    bad = [line for line in lines if not _MD5.fullmatch(line)]
    if bad:
        raise HomologyRefused(f"{path} has {len(bad)} lines that are not an md5, first {bad[0]!r}")
    if not lines:
        raise HomologyRefused(f"{path} lists no target")
    if len(set(lines)) != len(lines):
        raise HomologyRefused(f"{path} lists {len(lines) - len(set(lines))} md5s twice")
    return sorted(lines), hashlib.sha256(data).hexdigest()


def _trembl_md5s(photo: Path, accessions: Sequence[str]) -> dict[str, str]:
    """Each accession's md5 in the photo's TrEMBL table, for the accessions asked about."""
    table = pq.read_table(photo / "unreviewed_sequences.parquet", columns=["accession", "md5"])
    wanted = pa.array(accessions, table.schema.field("accession").type)
    kept = table.filter(pc.is_in(table["accession"], value_set=wanted))
    md5_of: dict[str, str] = {}
    for accession, md5 in zip(kept["accession"].to_pylist(), kept["md5"].to_pylist(), strict=True):
        if md5_of.setdefault(accession, md5) != md5:
            raise HomologyRefused(f"{accession} has two md5s in {photo}'s TrEMBL table")
    return md5_of


def pool_md5s(photo: Path) -> tuple[list[str], int, list[str]]:
    """The level-1 pool of a photo: its sequence md5s, sorted; how many members the level
    chooses; and the chosen members without a sequence, sorted.

    The members are chosen by the platform's own rule (:data:`POOL_BREADTH` in
    ``BREADTH_LEVELS``), and a member's md5 is the one ``load_cut_photo`` stores: the
    superset's from ``members.parquet``, else the TrEMBL table's for its accession.
    """
    rule = BREADTH_LEVELS[POOL_BREADTH]
    members = pq.read_table(
        photo / "members.parquet", columns=["accession", *ADMISSION_FLAGS, "md5"]
    )
    carried = list(zip(*(members[flag].to_pylist() for flag in ADMISSION_FLAGS), strict=True))
    # The rule's verdict on each combination of flags the photo holds, read once per combination.
    admits = {
        flags: rule.admits({flag: on for flag, on in zip(ADMISSION_FLAGS, flags, strict=True)})
        for flags in set(carried)
    }
    chosen = [
        (accession, md5)
        for accession, md5, flags in zip(
            members["accession"].to_pylist(), members["md5"].to_pylist(), carried, strict=True
        )
        if admits[flags]
    ]
    trembl = _trembl_md5s(photo, sorted({a for a, md5 in chosen if md5 is None}))
    pool: set[str] = set()
    without: list[str] = []
    for accession, md5 in chosen:
        paired = md5 or trembl.get(accession)
        if paired is None:
            without.append(accession)
        else:
            pool.add(paired)
    return sorted(pool), len(chosen), sorted(without)


def _sequences_by_md5(photo: Path, wanted: set[str]) -> dict[str, str]:
    """The sequences of the md5s asked about, from the photo's two sequence tables.

    Every md5 is recomputed from its sequence; a pair that disagrees refuses.
    """
    found: dict[str, str] = {}
    for name in ("sequences.parquet", "unreviewed_sequences.parquet"):
        table = pq.read_table(photo / name, columns=["accession", "md5", "sequence"])
        asked = pa.array(sorted(wanted), table.schema.field("md5").type)
        kept = table.filter(pc.is_in(table["md5"], value_set=asked))
        for accession, md5, sequence in zip(
            *(kept[column].to_pylist() for column in ("accession", "md5", "sequence")), strict=True
        ):
            if hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest() != md5:
                raise HomologyRefused(f"the sequence of {accession} does not hash to {md5}")
            found[md5] = sequence
    return found


def _checked_photos(photos: Sequence[Path], targets_dir: Path) -> list[tuple[Path, dict[str, Any]]]:
    """Each photo, checked, with its source; refuses two photos of a cut and an unread list."""
    if not targets_dir.is_dir():
        raise FileNotFoundError(errno.ENOENT, "no targets folder", str(targets_dir))
    checked = [(photo, checked_photo(photo)) for photo in photos]
    cuts = [int(source["cut_release"]) for _, source in checked]
    if len(set(cuts)) != len(cuts):
        raise HomologyRefused(f"two photos of one cut: {sorted(cuts)}")
    unread = sorted({p.name for p in targets_dir.glob("*.md5")} - {f"{c}.md5" for c in cuts})
    if unread:
        raise HomologyRefused(f"{targets_dir} holds {unread}, which no photo given reads")
    return checked


def _read_cut(photo: Path, source: dict[str, Any], targets_dir: Path) -> dict[str, Any]:
    """One cut's targets and pool, every md5 checked against the photo's sequences."""
    cut = int(source["cut_release"])
    targets, list_sha256 = target_md5s(targets_dir / f"{cut}.md5")
    pool, members, without = pool_md5s(photo)
    sequence_of = _sequences_by_md5(photo, set(targets) | set(pool))
    for what, md5s in (("target", targets), ("level-1 member", pool)):
        lacking = [md5 for md5 in md5s if md5 not in sequence_of]
        if lacking:
            raise HomologyRefused(
                f"the photo of cut {cut} has no sequence for {len(lacking)} {what} md5s, "
                f"first {lacking[0]}"
            )
    return {
        "cut": cut,
        "source": source,
        "targets": targets,
        "list_sha256": list_sha256,
        "pool": pool,
        "members": members,
        "without": without,
        "sequence_of": sequence_of,
    }


def prepare_pass(photos: Sequence[Path], targets_dir: Path, out: Path) -> dict[str, Any]:
    """Write each cut's :data:`TARGETS_FASTA` and :data:`POOL_FASTA`, and ``prepare.json``."""
    if out.exists() and any(out.iterdir()):
        raise HomologyRefused(f"{out} already holds a run")
    checked = _checked_photos(photos, targets_dir)
    read = [_read_cut(photo, source, targets_dir) for photo, source in checked]
    cuts: list[dict[str, Any]] = []
    for one in read:
        folder = out / str(one["cut"])
        folder.mkdir(parents=True)
        _write_fasta(folder / TARGETS_FASTA, one["targets"], one["sequence_of"])
        _write_fasta(folder / POOL_FASTA, one["pool"], one["sequence_of"])
        cuts.append(
            {
                "photo": one["source"],
                "targets": len(one["targets"]),
                "targets_md5_list_sha256": one["list_sha256"],
                "targets_fasta_sha256": _file_sha256(folder / TARGETS_FASTA),
                "pool": {
                    "breadth_level": POOL_BREADTH,
                    "members": one["members"],
                    "members_without_sequence": len(one["without"]),
                    "members_without_sequence_examples": one["without"][:_EXAMPLES],
                    "sequences": len(one["pool"]),
                    "md5_list_sha256": md5_list_sha256(one["pool"]),
                    "fasta_sha256": _file_sha256(folder / POOL_FASTA),
                },
            }
        )
    record = {"pass": "prepare", "cuts": cuts}
    _write_record(out / "prepare.json", record)
    return record


# Search --------------------------------------------------------------------------


def search_command(
    mmseqs: Path, folder: Path, setting: str, tmp: Path, run: Mapping[str, Any]
) -> list[str]:
    """One cut's ``easy-search`` under ``setting``: the tables' search, plus its options.

    ``run`` holds the resources, ``threads`` and ``split_memory_limit``, which are not
    results; the output columns are the tables' and ``nident``.
    """
    command = [
        str(mmseqs),
        "easy-search",
        str(folder / TARGETS_FASTA),
        str(folder / POOL_FASTA),
        str(folder / setting / "hits.m8"),
        str(tmp),
        "--threads",
        str(run["threads"]),
        "--format-output",
        _SEARCH_FORMAT,
        *SETTINGS[setting],
    ]
    if run.get("split_memory_limit"):
        command += ["--split-memory-limit", str(run["split_memory_limit"])]
    return command


def hits_table(m8: Path) -> tuple[pa.Table, int]:
    """A search's hits in :data:`HIT_COLUMNS`, self hits dropped, sorted; and how many dropped."""
    if not m8.stat().st_size:
        table = pa.table({name: pa.array([], _M8_TYPES[name]) for name in _M8_COLUMNS})
    else:
        table = pcsv.read_csv(
            m8,
            read_options=pcsv.ReadOptions(column_names=list(_M8_COLUMNS)),
            parse_options=pcsv.ParseOptions(delimiter="\t"),
            convert_options=pcsv.ConvertOptions(column_types=_M8_TYPES),
        )
    table = table.rename_columns([_RENAMED.get(column, column) for column in _M8_COLUMNS])
    kept = table.filter(pc.invert(pc.equal(table["query_md5"], table["target_md5"])))
    order = pc.sort_indices(
        kept,
        sort_keys=[
            ("query_md5", "ascending"),
            ("bits", "descending"),
            ("fident", "descending"),
            ("evalue", "ascending"),
            ("target_md5", "ascending"),
        ],
    )
    return kept.take(order).select(list(HIT_COLUMNS)), table.num_rows - kept.num_rows


def _named(command: Sequence[str]) -> list[str]:
    """A command line as a record keeps it: each path by its name."""
    return [Path(part).name if "/" in part else part for part in command]


def _search(command: list[str], folder: Path, tmp: Path, log: Path) -> dict[str, Any]:
    """Run one search and write its ``hits.parquet``; what the search record keeps of it.

    Each search has its own fresh temporary folder, so none reads another's intermediates.
    """
    folder.mkdir(parents=True)
    tmp.mkdir(parents=True)
    started = time.monotonic()
    with open(log, "a", encoding="utf-8") as handle:
        ran = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT, check=False)
    if ran.returncode != 0:
        raise _SearchFailed(f"{' '.join(_named(command))} exited {ran.returncode} (see {log.name})")
    try:
        hits, self_hits = hits_table(folder / "hits.m8")
    except (OSError, pa.ArrowInvalid) as unreadable:
        raise _SearchFailed(f"{folder / 'hits.m8'} cannot be read: {unreadable}") from unreadable
    pq.write_table(hits, folder / "hits.parquet", compression="zstd")
    (folder / "hits.m8").unlink()
    return {
        "command": _named(command),
        "seconds": round(time.monotonic() - started),
        "hits": hits.num_rows,
        "self_hits_dropped": self_hits,
    }


def search_pass(
    out: Path, mmseqs: Path, expected_sha256: str, run: dict[str, Any]
) -> dict[str, Any]:
    """Run every cut's searches and write ``search.json``.

    ``run`` holds the resources: ``threads``, ``split_memory_limit`` and ``tmp``.
    """
    prepare = _read_record(out / "prepare.json")
    binary_sha256 = _file_sha256(mmseqs)
    if binary_sha256 != expected_sha256:
        raise HomologyRefused(f"{mmseqs} hashes to {binary_sha256}, not {expected_sha256}")
    asked = subprocess.run([str(mmseqs), "version"], capture_output=True, text=True, timeout=60)
    if asked.returncode != 0:
        raise _SearchFailed(f"{mmseqs} version exited {asked.returncode}")
    searches: dict[str, dict[str, Any]] = {}
    for cut in (str(one["photo"]["cut_release"]) for one in prepare["cuts"]):
        for setting in SETTINGS:
            tmp = Path(run["tmp"]) / f"{cut}-{setting}"
            command = search_command(mmseqs, out / cut, setting, tmp, run)
            searches.setdefault(cut, {})[setting] = _search(
                command, out / cut / setting, tmp, out / "mmseqs.log"
            )
    record = {
        "pass": "search",
        "mmseqs": {"version": asked.stdout.strip(), "binary_sha256": binary_sha256},
        "threads": int(run["threads"]),
        "split_memory_limit": run.get("split_memory_limit"),
        "searches": searches,
    }
    _write_record(out / "search.json", record)
    return record


# Report --------------------------------------------------------------------------


def _rank(bits: float, fident: float, evalue: float, target_md5: str) -> tuple[Any, ...]:
    """Smaller is closer: the rank window placement gives a hit, from its four columns."""
    return (-bits, -fident, evalue, target_md5)


def _identity_percent(fident: float) -> float:
    """``fident`` as a percentage at the precision MMseqs2 printed, as window placement reads it."""
    return round(float(fident) * 100.0, 1)


def _quantiles(values: Iterable[float]) -> dict[str, float | None]:
    """The quantiles of :data:`_QUANTILES`: order statistics, None for no value."""
    ordered = sorted(values)
    n = len(ordered)
    return {
        name: ordered[max(1, -(-percent * n // 100)) - 1] if n else None
        for name, percent in _QUANTILES
    }


def _summary(hits: pa.Table, targets: Sequence[str]) -> tuple[dict[str, Any], dict[str, str]]:
    """What the report says of one search, and each target's top hit by md5."""
    columns = [hits[c].to_pylist() for c in ("query_md5", "target_md5", "fident", "evalue", "bits")]
    best: dict[str, tuple[tuple[Any, ...], str, float]] = {}
    for query, target, fident, evalue, bits in zip(*columns, strict=True):
        rank = _rank(bits, fident, evalue, target)
        if query not in best or rank < best[query][0]:
            best[query] = (rank, target, fident)
    per_target = Counter(columns[0])
    summary = {
        "hits": hits.num_rows,
        "targets_with_hits": len(best),
        "hits_per_target": _quantiles(per_target.get(md5, 0) for md5 in targets),
        "top_hit_identity": _quantiles(_identity_percent(f) for _, _, f in best.values()),
    }
    return summary, {query: target for query, (_, target, _) in best.items()}


def _fasta_names(path: Path) -> list[str]:
    return [line[1:].strip() for line in path.read_text().splitlines() if line[:1] == ">"]


def _report_cut(
    out: Path, one: dict[str, Any], searches: Mapping[str, Any], outputs: dict[str, str]
) -> tuple[dict[str, Any], list[str]]:
    """One cut's part of the report, the sha256 of its outputs, and the outputs it lacks."""
    cut = str(one["photo"]["cut_release"])
    targets = _fasta_names(out / cut / TARGETS_FASTA)
    summaries: dict[str, Any] = {}
    tops: dict[str, dict[str, str]] = {}
    missing: list[str] = []
    for setting in SETTINGS:
        name = f"{cut}/{setting}/{OUTPUTS[0]}"
        ran = searches.get(cut, {}).get(setting)
        if ran is None or not (out / name).exists():
            missing.append(name)
            summaries[setting] = None
            continue
        outputs[name] = _file_sha256(out / name)
        summary, tops[setting] = _summary(pq.read_table(out / name), targets)
        summaries[setting] = {**ran, **summary}
    both: list[str] | None = None
    differs: int | None = None
    if len(tops) == len(SETTINGS):
        first, second = (tops[setting] for setting in SETTINGS)
        both = [md5 for md5 in targets if md5 in first and md5 in second]
        differs = sum(first[md5] != second[md5] for md5 in both)
    part = {
        **one,
        "searches": summaries,
        "targets_with_hits_in_both_settings": None if both is None else len(both),
        "targets_whose_top_hit_differs": differs,
    }
    return part, missing


def report_pass(out: Path, revision: str) -> dict[str, Any]:
    """Write ``diagnostics.json`` from the two pass records and the outputs."""
    prepare = _read_record(out / "prepare.json")
    search = _read_record(out / "search.json") if (out / "search.json").exists() else {}
    cuts: dict[str, Any] = {}
    outputs: dict[str, str] = {}
    missing: list[str] = []
    for one in prepare["cuts"]:
        part, lacking = _report_cut(out, one, search.get("searches") or {}, outputs)
        cuts[str(one["photo"]["cut_release"])] = part
        missing += lacking
    report = {
        "status": "refused" if missing or not search else "complete",
        "revision": revision,
        "mmseqs": search.get("mmseqs"),
        "settings": {setting: list(options) for setting, options in SETTINGS.items()},
        "cuts": cuts,
        "outputs": outputs,
        "refusals": {"missing_outputs": missing, "search_ran": bool(search)},
    }
    _write_record(out / REPORT, report)
    return report


# Command line --------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.homology.diagnostics")
    sub = parser.add_subparsers(dest="pass_name", required=True)
    p_prep = sub.add_parser("prepare")
    p_prep.add_argument("--photo", type=Path, action="append", required=True)
    p_prep.add_argument("--targets", type=Path, required=True)
    p_prep.add_argument("--out", type=Path, required=True)
    p_search = sub.add_parser("search")
    p_search.add_argument("--out", type=Path, required=True)
    p_search.add_argument("--mmseqs", type=Path, required=True)
    p_search.add_argument("--mmseqs-sha256", required=True)
    p_search.add_argument("--threads", type=int, required=True)
    p_search.add_argument("--split-memory-limit", default=None)
    p_search.add_argument("--tmp", type=Path, required=True)
    p_report = sub.add_parser("report")
    p_report.add_argument("--out", type=Path, required=True)
    p_report.add_argument("--revision", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run one pass: 0 done, 1 an input missing, 2 an input refused, 3 a search failed or
    the report refused."""
    args = _parser().parse_args(argv)
    try:
        if args.pass_name == "prepare":
            prepare_pass(args.photo, args.targets, args.out)
        elif args.pass_name == "search":
            run = {
                "threads": args.threads,
                "split_memory_limit": args.split_memory_limit,
                "tmp": args.tmp,
            }
            search_pass(args.out, args.mmseqs, args.mmseqs_sha256, run)
        else:
            return 0 if report_pass(args.out, args.revision)["status"] == "complete" else 3
    except FileNotFoundError as missing:
        print(f"MISSING {missing.filename or missing}", file=sys.stderr)
        return 1
    except HomologyRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    except _SearchFailed as failed:
        print(f"the search failed: {failed}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
