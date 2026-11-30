"""The metered copy of ``protea.core.file_stage``: what a long stream passes through on a cluster.

It copies its sources in order to standard output, hashes every byte, writes each digest
once the last byte has passed and says at an interval how far it went; a reader that stops
first leaves no digest.
"""

from __future__ import annotations

import hashlib
import json
import random
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _copy(*args: str, stdin: bytes = b"") -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [sys.executable, "-m", "protea.core.file_stage", "metered-copy", *args],
        input=stdin,
        capture_output=True,
        timeout=60,
        check=False,
        cwd=ROOT,
    )


def _parts(tmp_path: Path) -> list[Path]:
    parts = [tmp_path / "file.part0", tmp_path / "file.part1"]
    parts[0].write_bytes(b"first part\n" * 1000)
    parts[1].write_bytes(b"second part\n" * 1000)
    return parts


def test_the_copy_passes_its_sources_in_order_and_writes_their_digests(tmp_path: Path) -> None:
    parts = _parts(tmp_path)
    whole = parts[0].read_bytes() + parts[1].read_bytes()
    md5, sha = tmp_path / "stream.md5", tmp_path / "stream.sha256"
    done = _copy("--label", "archive", "--md5", str(md5), "--sha256", str(sha), *map(str, parts))
    assert done.returncode == 0, done.stderr
    assert done.stdout == whole
    assert md5.read_text() == hashlib.md5(whole, usedforsecurity=False).hexdigest() + "\n"
    assert sha.read_text() == hashlib.sha256(whole).hexdigest() + "\n"
    assert b"archive: 0.00 GB in" in done.stderr and done.stderr.rstrip().endswith(b"done")


def test_the_copy_reads_standard_input_and_says_how_far_it_went_at_its_interval() -> None:
    data = b"x" * (3 << 20)
    done = _copy("--label", "member", "--progress-seconds", "0", stdin=data)
    assert done.returncode == 0 and done.stdout == data
    # At interval 0 every read is followed by a line, and the end by one more.
    lines = done.stderr.decode().splitlines()
    assert len(lines) >= 2 and all(" member: " in line and " MB/s" in line for line in lines)
    assert lines[-1].endswith("done") and not lines[0].endswith("done")


def test_a_reader_that_stops_first_or_a_missing_source_leaves_no_digest(tmp_path: Path) -> None:
    parts = _parts(tmp_path)
    big = tmp_path / "big"
    big.write_bytes(b"y" * (1 << 26))
    md5 = tmp_path / "stream.md5"
    command = [sys.executable, "-m", "protea.core.file_stage", "metered-copy", "--label", "a"]
    script = '"$@" | head -c 10 > /dev/null; echo "${PIPESTATUS[0]}"'
    stopped = subprocess.run(
        ["bash", "-c", script, "copy", *command, "--md5", str(md5), str(big)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        cwd=ROOT,
    )
    assert stopped.stdout.strip() == "141" and not md5.exists()
    missing = _copy("--label", "a", "--md5", str(md5), str(parts[0]), str(tmp_path / "nowhere"))
    assert missing.returncode == 1 and b"nowhere" in missing.stderr and not md5.exists()


def test_the_lines_that_start_with_each_prefix_are_counted_whatever_the_chunks() -> None:
    from protea.core.file_stage import _LineStarts

    rng = random.Random(3)
    lines = [
        rng.choice(["<entry id=", "<sequence ", "<member>", "x<entry id="]) + "a" * rng.randrange(9)
        for _ in range(500)
    ]
    data = ("\n".join(lines) + "\n").encode()
    want = {p: sum(line.startswith(p) for line in lines) for p in ("<entry id=", "<sequence ")}
    for _ in range(50):  # the same stream cut at random places, down to one byte a chunk
        starts = _LineStarts(list(want))
        cuts = sorted(rng.sample(range(1, len(data)), rng.randrange(1, 200)))
        for begin, end in zip([0, *cuts], [*cuts, len(data)], strict=True):
            chunk = bytearray(data[begin:end])
            starts.feed(chunk, len(chunk))
        assert starts.counts == want


def test_the_copy_writes_its_line_counts_once_every_line_has_passed(tmp_path: Path) -> None:
    data = b'<entry id="A">\n<sequence n="1">MK</sequence>\n<member>\n<entry id="B">\n'
    counts = tmp_path / "counts.json"
    args = ["--label", "lines", "--count-lines-starting", "<entry id=", "--line-counts"]
    done = _copy(*args, str(counts), "--count-lines-starting", "<sequence ", stdin=data)
    assert done.returncode == 0 and done.stdout == data
    assert json.loads(counts.read_text()) == {"<entry id=": 2, "<sequence ": 1}
