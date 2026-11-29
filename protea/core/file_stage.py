"""What the cluster's file stages share: hashes, records and the environment a pass ran in.

A file stage (ADR-D60, decision 4) reads files placed beforehand and writes files
with records; the platform's ingest verifies them. The embedding bank (ADR-D62)
and the lexicon bank (ADR-D63) write their records and name their software and
card the same way, through these helpers. Standard library only, but for the
optional torch the environment asks about the card.

A stage that streams a large source through a pipe (a UniRef archive of 190 GB)
reads it with :func:`metered_copy` (``python -m protea.core.file_stage metered-copy``),
which hashes it as it passes and says every few minutes how far it went, so a job
its time limit stops still tells its rate.
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import os
import socket
import sys
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

#: Seconds between two progress lines of a long copy.
PROGRESS_SECONDS = 300.0
#: Bytes read at a time: large reads keep a parallel file system's prefetch busy.
_COPY_BLOCK = 1 << 24
#: The digests a metered copy takes.
_DIGESTS = ("md5", "sha256")


def file_sha256(path: Path) -> str:
    """The sha256 of a file, read in blocks."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


def write_record(path: Path, record: dict[str, Any]) -> None:
    """A record as sorted, indented JSON with a final newline."""
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def read_record(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def environment(device: str, packages: Sequence[str]) -> dict[str, Any]:
    """The packages' versions (and the commit of a package installed from git), the card and the host."""
    from importlib.metadata import PackageNotFoundError, distribution

    software: dict[str, Any] = {}
    for name in packages:
        try:
            dist = distribution(name)
        except PackageNotFoundError:
            continue
        software[name] = dist.version
        direct = dist.read_text("direct_url.json")
        if direct and "vcs_info" in direct:
            software[f"{name}_commit"] = json.loads(direct)["vcs_info"].get("commit_id")
    card = "cpu"
    try:
        import torch

        software["cuda"] = torch.version.cuda
        if device.startswith("cuda") and torch.cuda.is_available():
            card = torch.cuda.get_device_name(torch.device(device))
    except ImportError:
        pass
    return {"software": software, "card": card, "host": socket.gethostname()}


@contextmanager
def one_job_at_a_time(
    folder: Path, name: str, holder: str, refused: type[Exception]
) -> Iterator[None]:
    """A folder's lock, held while one job works in it: a second job gets ``refused``.

    A POSIX record lock on ``folder/name`` (a cluster file system that keeps such
    locks across its nodes, as the scratch's GPFS does, holds it for every node). The
    kernel releases it when the job ends, however it ends, so no lock outlives its
    job; the file stays, naming the last job that held it (``holder`` and its host).
    """
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    handle = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        try:
            fcntl.lockf(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as held:
            if held.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            other = path.read_text(encoding="utf-8").strip() or "another job"
            raise refused(f"{folder} is held by {other}: one job at a time in a folder") from None
        os.ftruncate(handle, 0)
        os.write(handle, f"{holder} on {socket.gethostname()}\n".encode())
        yield
    finally:
        os.close(handle)


# A metered copy ----------------------------------------------------------------------


def _write_all(out: int, chunk: memoryview) -> None:
    while chunk:
        chunk = chunk[os.write(out, chunk) :]


def _progress(label: str, total: int, seconds: float, done: bool = False) -> None:
    rate = total / 1e6 / max(seconds, 1e-9)
    end = ", done" if done else ""
    print(
        f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {label}: {total / 1e9:,.2f} GB in "
        f"{seconds:,.0f} s, {rate:,.1f} MB/s{end}",
        file=sys.stderr,
        flush=True,
    )


class _LineStarts:
    """The lines of a stream that start with each prefix, counted chunk by chunk.

    A line starts after a newline (or at the stream's start), so each prefix is
    searched as a newline followed by it, in the chunk and across its boundary
    with the previous one; no line is read twice and none is missed.
    """

    def __init__(self, prefixes: Sequence[str]) -> None:
        self.patterns = {prefix: b"\n" + prefix.encode() for prefix in prefixes}
        self.counts = dict.fromkeys(prefixes, 0)
        self.width = max((len(pattern) for pattern in self.patterns.values()), default=1) - 1
        self.tail = b"\n"  # the stream starts a line

    def feed(self, block: bytearray, count: int) -> None:
        """The first ``count`` bytes of ``block``, the next chunk of the stream."""
        for prefix, pattern in self.patterns.items():
            reach = len(pattern) - 1  # an occurrence across the boundary starts in the tail
            edge = self.tail[-reach:] + bytes(block[: min(reach, count)])
            self.counts[prefix] += block.count(pattern, 0, count) + edge.count(pattern)
        if count >= self.width:
            self.tail = bytes(block[count - self.width : count])
        else:
            self.tail = (self.tail + bytes(block[:count]))[-self.width :]


def metered_copy(
    sources: Sequence[Path],
    label: str,
    progress_seconds: float = PROGRESS_SECONDS,
    digests: Mapping[str, Path] | None = None,
    line_prefixes: Sequence[str] = (),
    line_counts: Path | None = None,
) -> dict[str, Any]:
    """Copy ``sources`` in order (standard input when there is none) to standard output.

    Every byte is counted and hashed with each of ``digests`` (``md5``, ``sha256``),
    whose hexadecimal value is written to its file once the last byte has passed,
    and the lines that start with each of ``line_prefixes`` are counted, the counts
    written as JSON to ``line_counts`` at the same moment: a copy cut short writes
    none of them. ``label``'s bytes and rate go to standard error every
    ``progress_seconds`` and at the end. Returns the bytes, the seconds, the digests and
    the counts.
    """
    hashes = {name: hashlib.new(name, usedforsecurity=False) for name in digests or {}}
    starts = _LineStarts(line_prefixes)
    block = bytearray(_COPY_BLOCK)
    view = memoryview(block)
    started = last = time.monotonic()
    total = 0
    inputs: Sequence[Path | None] = sources or [None]  # None: standard input
    for source in inputs:
        handle = (
            open(source, "rb", buffering=0)
            if source is not None
            else open(0, "rb", buffering=0, closefd=False)
        )
        with handle:
            while count := handle.readinto(block):
                chunk = view[:count]
                for digest in hashes.values():
                    digest.update(chunk)
                if starts.patterns:
                    starts.feed(block, count)
                _write_all(1, chunk)
                total += count
                if time.monotonic() - last >= progress_seconds:
                    last = time.monotonic()
                    _progress(label, total, last - started)
    seconds = time.monotonic() - started
    _progress(label, total, seconds, done=True)
    values = {name: digest.hexdigest() for name, digest in hashes.items()}
    for name, path in (digests or {}).items():
        path.write_text(values[name] + "\n", encoding="ascii")
    if line_counts is not None:
        write_record(line_counts, starts.counts)
    return {"bytes": total, "seconds": round(seconds, 1), **values, "line_counts": starts.counts}


def main(argv: Sequence[str] | None = None) -> int:
    """``metered-copy``: 0 copied, 1 a source could not be read, 141 the reader stopped first."""
    parser = argparse.ArgumentParser(prog="python -m protea.core.file_stage")
    sub = parser.add_subparsers(dest="command", required=True)
    copy = sub.add_parser("metered-copy", help="copy files (or stdin) to stdout, metered")
    copy.add_argument("sources", nargs="*", type=Path)
    copy.add_argument("--label", required=True)
    copy.add_argument("--progress-seconds", type=float, default=PROGRESS_SECONDS)
    for name in _DIGESTS:
        copy.add_argument(f"--{name}", type=Path, default=None, help=f"where the {name} goes")
    copy.add_argument("--count-lines-starting", action="append", default=[], metavar="PREFIX")
    copy.add_argument("--line-counts", type=Path, default=None, help="where the counts go")
    args = parser.parse_args(argv)
    digests = {name: path for name in _DIGESTS if (path := getattr(args, name)) is not None}
    try:
        metered_copy(
            args.sources,
            args.label,
            args.progress_seconds,
            digests,
            args.count_lines_starting,
            args.line_counts,
        )
    except BrokenPipeError:
        # The reader stopped before the end (a refusal): no digest, the status of a SIGPIPE.
        return 141
    except OSError as failed:
        print(f"{args.label}: {failed}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
