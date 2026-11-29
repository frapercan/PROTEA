"""The declared UniRef50 sample the segment encoder is pretrained on (ADR-D67, decision 3).

A small UniRef50 XML is written the way UniProt writes it (one element per line, GO
properties on every entry, the representative's sequence on one line), filtered by
the module's line filter as grep does on the cluster, and declared as a sample: its
ranking, its two disjoint lists, the population every bank reads, and its refusals.
The cluster stage runs over a real archive of tar, tar and gzip in two parts.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core.file_stage import file_sha256, read_record
from protea.core.lexicon import decode, model
from protea.core.lexicon_bank.build import decode_pass, lexicon_dir
from protea.core.own_encoder import uniref50
from protea.core.own_encoder.uniref50 import (
    LINE_FILTER,
    Uniref50Refused,
    iter_representatives,
    prepare_pass,
    rank_key,
    select,
)

ROOT = Path(__file__).resolve().parents[1]
ALPHABET = np.array(list("ACDEFGHIKLMNPQRSTVWY"))
#: Instance 211 and the release paired with it.
SAMPLE = {
    "release": "2022_03",
    "published": "2022-08-03",
    "cut_release": 211,
    "cut_date": "2022-09-16",
    "archive_md5": "0" * 32,
    "seed": 0,
    "held_out": 3,
    "training": 10,
    "revision": "test-revision",
}


def _entries(count: int = 30) -> dict[str, str]:
    rng = np.random.default_rng(1)
    return {
        f"UniRef50_A{i:05d}": "".join(rng.choice(ALPHABET, size=int(rng.integers(20, 400))))
        for i in range(count)
    }


ENTRIES = _entries()


def _xml(entries: dict[str, str]) -> str:
    """UniRef's XML as UniProt writes it: annotations on every entry, members without sequence."""
    lines = ['<?xml version="1.0" encoding="ISO-8859-1" ?>', "<UniRef50>"]
    for accession, sequence in entries.items():
        protein = accession.split("_", 1)[1]
        lines += [
            f'<entry id="{accession}" updated="2022-05-25">',
            "<name>Cluster: Uncharacterized protein</name>",
            '<property type="member count" value="2"/>',
            '<property type="GO Molecular Function" value="GO:0003824"/>',
            '<property type="GO Biological Process" value="GO:0008152"/>',
            "<representativeMember>",
            f'<dbReference type="UniProtKB ID" id="{protein}_HUMAN">',
            f'<property type="UniProtKB accession" value="{protein}"/>',
            "</dbReference>",
            f'<sequence length="{len(sequence)}" checksum="0">{sequence}</sequence>',
            "</representativeMember>",
            "<member>",
            '<dbReference type="UniProtKB ID" id="X_MOUSE">',
            '<property type="UniProtKB accession" value="Q00001"/>',
            "</dbReference>",
            "</member>",
            "</entry>",
        ]
    return "\n".join([*lines, "</UniRef50>"]) + "\n"


def _filtered(entries: dict[str, str] = ENTRIES) -> list[str]:
    """The lines grep -E LINE_FILTER passes on, with their newlines."""
    pattern = re.compile(LINE_FILTER)
    return [line for line in _xml(entries).splitlines(keepends=True) if pattern.search(line)]


def _ranked(seed: int = 0) -> list[str]:
    return sorted(ENTRIES, key=lambda a: (rank_key(seed, a), a))


# ---------------------------------------------------------------- reading the stream


def test_the_filter_passes_each_entry_and_its_representative_and_no_annotation() -> None:
    lines = _filtered()
    assert len(lines) == 2 * len(ENTRIES)
    assert not any("GO:" in line or "property" in line for line in lines)
    assert list(iter_representatives(lines)) == list(ENTRIES.items())


def test_an_entry_without_a_representative_sequence_is_refused() -> None:
    lines = _filtered()
    del lines[3]
    with pytest.raises(Uniref50Refused, match=r"UniRef50_A00001 has no representative"):
        list(iter_representatives(lines))


def test_the_ranking_is_the_laboratorys_hash_and_a_count_keeps_its_head() -> None:
    expected = int.from_bytes(hashlib.blake2b(b"0:UniRef50_A00000", digest_size=8).digest(), "big")
    assert rank_key(0, "UniRef50_A00000") == expected
    every, read = select(ENTRIES.items(), 0, None)
    assert read == len(ENTRIES) and [a for _, a, _ in every] == _ranked()
    head, read = select(ENTRIES.items(), 0, 7)
    assert read == len(ENTRIES) and head == every[:7]
    assert [a for _, a, _ in select(ENTRIES.items(), 5, None)[0]] == _ranked(5)


# ---------------------------------------------------------------- the declared sample


def test_the_sample_declares_two_disjoint_lists_and_a_population_every_bank_reads(
    tmp_path: Path,
) -> None:
    out = tmp_path / "uniref50"
    record = prepare_pass(_filtered(), out, SAMPLE, shard_tokens=2_000)
    block = record["uniref50"]
    ranked = _ranked()
    held, training = sorted(ranked[:3]), sorted(ranked[3:13])
    assert (out / "held-out-accessions.txt").read_text() == "".join(f"{a}\n" for a in held)
    assert (out / "training-accessions.txt").read_text() == "".join(f"{a}\n" for a in training)
    for name in ("held_out", "training"):
        assert block[name]["sha256"] == file_sha256(out / block[name]["file"])
    assert block["held_out"]["accessions"] == 3 and block["training"]["accessions"] == 10
    assert block["entries"] == len(ENTRIES) and block["seed"] == 0
    assert block["release"] == "2022_03" and block["cut_release"] == 211
    assert block["accessions"]["sha256"] == file_sha256(out / "accessions.parquet")
    assert record["photos"] == [] and record["sequences"] == 13
    assert read_record(out / "prepare.json") == record
    table = pq.read_table(out / "accessions.parquet").to_pylist()
    assert [r["accession"] for r in table] == sorted(held + training)
    assert {r["accession"] for r in table if r["held_out"]} == set(held)
    md5_of = {
        a: hashlib.md5(s.encode(), usedforsecurity=False).hexdigest() for a, s in ENTRIES.items()
    }
    assert all(r["md5"] == md5_of[r["accession"]] for r in table)
    population = pq.read_table(out / "sequences.parquet", columns=["md5", "length"])
    assert sorted(population.column("md5").to_pylist()) == sorted(
        md5_of[a] for a in held + training
    )
    lengths = population.column("length").to_pylist()
    assert (
        lengths == sorted(lengths)
        and len(json.loads((out / "shards.json").read_text())["shards"]) > 1
    )


def test_one_seed_nests_the_training_samples_and_keeps_the_held_out_one(tmp_path: Path) -> None:
    small = prepare_pass(_filtered(), tmp_path / "small", SAMPLE)
    every = prepare_pass(_filtered(), tmp_path / "every", {**SAMPLE, "training": None})
    for name in ("held-out-accessions.txt",):
        assert (tmp_path / "small" / name).read_bytes() == (tmp_path / "every" / name).read_bytes()
    small_training = set((tmp_path / "small" / "training-accessions.txt").read_text().split())
    every_training = set((tmp_path / "every" / "training-accessions.txt").read_text().split())
    assert small_training < every_training
    assert every_training == set(ENTRIES) - set(_ranked()[:3])
    assert every["sequences"] == len(ENTRIES) and small["sequences"] == 13
    other = prepare_pass(_filtered(), tmp_path / "other-seed", {**SAMPLE, "seed": 1})
    assert other["uniref50"]["held_out"]["sha256"] != small["uniref50"]["held_out"]["sha256"]


def test_a_sequence_two_entries_share_is_taken_once_and_counted(tmp_path: Path) -> None:
    twin = dict(ENTRIES)
    ranked = _ranked()
    twin[ranked[5]] = twin[ranked[4]]
    record = prepare_pass(_filtered(twin), tmp_path / "twin", SAMPLE)
    assert record["uniref50"]["repeated_sequences"] == 1
    assert record["uniref50"]["repeated_examples"] == [ranked[5]]
    assert record["uniref50"]["training"]["accessions"] == 9 and record["sequences"] == 12


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"release": "2025_04"}, "at or after 2025_04"),
        ({"published": "2022-10-12"}, "after the cut it serves"),
        ({"cut_release": 228}, "after the mark 227"),
        ({"training": 100}, "too few"),
        ({"training": None, "held_out": 30}, "too few"),
        ({"held_out": 0}, "at least one entry"),
    ],
)
def test_a_sample_the_rules_do_not_allow_is_refused_before_anything_is_written(
    tmp_path: Path, change: dict[str, Any], message: str
) -> None:
    with pytest.raises(Uniref50Refused, match=message):
        prepare_pass(_filtered(), tmp_path / "out", {**SAMPLE, **change})
    assert not (tmp_path / "out").exists()


def test_a_population_is_never_rewritten(tmp_path: Path) -> None:
    prepare_pass(_filtered(), tmp_path / "out", SAMPLE)
    with pytest.raises(Uniref50Refused, match="never rewritten"):
        prepare_pass(_filtered(), tmp_path / "out", {**SAMPLE, "seed": 3})


def test_the_lexicon_cut_runs_over_the_sample_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def cut(lex: Any, seqs: list[str], device: str, budget: Any) -> list[dict]:
        return [
            {"segments": [(0, len(s), 1)], "columns": np.zeros(len(s), np.int16), "best_bits": 1.0}
            for s in seqs
        ]

    monkeypatch.setattr(decode, "cut", cut)
    monkeypatch.setattr(model, "load_lexicon", lambda path, device: object())
    out = tmp_path / "uniref50"
    prepare_pass(_filtered(), out, SAMPLE, shard_tokens=2_000)
    weights = tmp_path / "lexicon.pt"
    weights.write_bytes(b"weights")
    run = {"pass": "cut", "lexicon": str(weights), "first": 0, "last": 99, "device": "cpu"}
    run |= {"lexicon_sha256": hashlib.sha256(b"weights").hexdigest(), "run_id": "job-1"}
    record = decode_pass(out, "lexico-test", run)
    assert not record["shards_left"]
    cut_rows = sum(
        pq.read_metadata(
            lexicon_dir(out, "lexico-test") / "cut" / f"shard-{k:05d}.parquet"
        ).num_rows
        for k in record["shards_done"]
    )
    assert cut_rows == 13


def test_the_command_line_reads_the_stream_on_stdin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    args = ["--release", "2022_03", "--published", "2022-08-03", "--cut-release", "211"]
    args += ["--cut-date", "2022-09-16", "--archive-md5", "0" * 32, "--held-out", "3"]
    args += ["--revision", "r"]
    monkeypatch.setattr(sys, "stdin", io.StringIO("".join(_filtered())))
    assert uniref50.main(["--out", str(tmp_path / "a"), "--training", "all", *args]) == 0
    assert "held out 3, training 27" in capsys.readouterr().out
    monkeypatch.setattr(sys, "stdin", io.StringIO("".join(_filtered())))
    assert uniref50.main(["--out", str(tmp_path / "a"), "--training", "5", *args]) == 2


def test_the_pass_says_how_far_it_went_while_streaming_and_after_each_phase(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Enough lines for the stream's progress line, which is checked every 65,536 lines.
    many = _entries(40_000)
    prepare_pass(_filtered(many), tmp_path / "s", {**SAMPLE, "training": 5}, 2_000, 0.0)
    said = capsys.readouterr().err.splitlines()
    phases = [line.split()[1] for line in said]
    assert phases[0] == "streaming:" and phases[-3:] == ["ranked:", "split:", "written:"]
    assert "80,000 lines, 40,000 entries, 8 kept" in said[-1]  # 3 held out and 5 for training
    assert all(" entries/s, " in line for line in said)


# ---------------------------------------------------------------- the cluster stage


def _member(name: str, payload: bytes) -> tuple[tarfile.TarInfo, io.BytesIO]:
    info = tarfile.TarInfo(name)
    info.size = len(payload)
    return info, io.BytesIO(payload)


def _archive(folder: Path, entries: dict[str, str]) -> tuple[Path, str]:
    """A UniRef archive as UniProt ships it, in two parts as fetch_source.sh leaves it."""
    inner = io.BytesIO()
    with tarfile.open(fileobj=inner, mode="w") as tar:
        tar.addfile(*_member("README", b"UniRef50\n"))
        tar.addfile(*_member("uniref50.xml.gz", gzip.compress(_xml(entries).encode())))
    outer = io.BytesIO()
    with tarfile.open(fileobj=outer, mode="w:gz") as tar:
        tar.addfile(*_member("uniref100.tar", b"\0" * 4096))
        tar.addfile(*_member("uniref50.tar", inner.getvalue()))
    data = outer.getvalue()
    folder.mkdir(parents=True)
    archive = folder / "uniref2022_03.tar.gz"
    half = len(data) // 2
    (folder / "uniref2022_03.tar.gz.part0").write_bytes(data[:half])
    (folder / "uniref2022_03.tar.gz.part1").write_bytes(data[half:])
    return archive, hashlib.md5(data, usedforsecurity=False).hexdigest()


def _stage(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(ROOT / "deploy" / "cluster" / "uniref50_prepare.sh"), *args],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _stage_args(archive: Path, md5: str, out: Path, cut: str = "211") -> list[str]:
    head = [sys.executable, str(ROOT), cut, "2022-09-16", "2022_03", "2022-08-03"]
    return [*head, str(archive), md5, str(out), "0", "3", "10", "2000", "rev"]


def test_the_stage_streams_the_archive_and_places_the_sample_once_its_md5_matches(
    tmp_path: Path,
) -> None:
    archive, md5 = _archive(tmp_path / "sources", ENTRIES)
    out = tmp_path / "uniref50"
    done = _stage(*_stage_args(archive, md5, out))
    assert done.returncode == 0, done.stdout + done.stderr
    digest = file_sha256(out / "prepare.json")
    assert f"UNIREF50_SAMPLE_PREPARED {out} prepare.json sha256 {digest}" in done.stdout
    assert read_record(out / "prepare.json")["uniref50"]["archive_md5"] == md5
    assert (out / "held-out-accessions.txt").read_text().split() == sorted(_ranked()[:3])
    again = _stage(*_stage_args(archive, md5, out))
    assert again.returncode == 2 and "already holds a population" in again.stdout


def test_the_stage_keeps_a_sample_whose_stream_does_not_match_out_of_use(tmp_path: Path) -> None:
    archive, _ = _archive(tmp_path / "sources", ENTRIES)
    out = tmp_path / "uniref50"
    done = _stage(*_stage_args(archive, "f" * 32, out))
    assert done.returncode == 1 and "UNIREF STREAM MD5 MISMATCH" in done.stdout
    assert not out.exists() and (tmp_path / "uniref50.partial" / "prepare.json").exists()


def test_the_stage_refuses_a_cut_after_the_mark_and_a_missing_archive(tmp_path: Path) -> None:
    archive, md5 = _archive(tmp_path / "sources", ENTRIES)
    late = _stage(*_stage_args(archive, md5, tmp_path / "out", cut="228"))
    assert late.returncode == 2 and "after the mark 227" in late.stdout
    missing = _stage(*_stage_args(tmp_path / "nowhere.tar.gz", md5, tmp_path / "out"))
    assert missing.returncode == 1 and "MISSING the parts" in missing.stdout


def _stream(*args: str) -> subprocess.CompletedProcess[str]:
    """The shared stream (``uniref50_stream.sh``), sourced as the jobs source it."""
    script = 'set -euo pipefail; log() { echo "$*"; }; source "$0"; rc=0; uniref50_stream "$@" || rc=$?; echo "status $rc"'
    stream = ROOT / "deploy" / "cluster" / "uniref50_stream.sh"
    env = {**os.environ, "PY": sys.executable, "PYTHONPATH": str(ROOT), "PROGRESS_SECONDS": "0"}
    return subprocess.run(
        ["bash", "-c", script, str(stream), *args],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
        env=env,
    )


def _archive_args(archive: Path, md5: str) -> list[str]:
    """ARCHIVE MD5 MD5_FILE INNER XML FILTER of the archive and extract streams."""
    md5_file = str(archive.parent / "stream.md5")
    return [str(archive), md5, md5_file, "uniref50.tar", "uniref50.xml.gz", LINE_FILTER]


def test_the_archive_stream_checks_every_step_and_the_published_md5(tmp_path: Path) -> None:
    archive, md5 = _archive(tmp_path / "sources", ENTRIES)
    read = _stream("archive", *_archive_args(archive, md5), "grep", "-c", "^<entry id=")
    assert read.stdout.splitlines()[0] == str(len(ENTRIES)) and "status 0" in read.stdout
    assert (archive.parent / "stream.md5").read_text().strip() == md5
    assert " archive: " in read.stderr and " MB/s, done" in read.stderr  # the metered parts
    # The command's own status comes back; the stream's steps are logged.
    refused = _stream(
        "archive", *_archive_args(archive, md5), "bash", "-c", "cat >/dev/null; exit 2"
    )
    assert "status 2" in refused.stdout and "exited 0 0 0 0 0 0 2" in refused.stdout
    mismatch = _stream("archive", *_archive_args(archive, "f" * 32), "wc", "-l")
    assert "UNIREF STREAM MD5 MISMATCH" in mismatch.stdout and "status 1" in mismatch.stdout
    # A part cut short: the command reads what came and succeeds, but the stream failed.
    part = archive.parent / f"{archive.name}.part1"
    part.write_bytes(part.read_bytes()[:-50])
    broken = _stream("archive", *_archive_args(archive, md5), "wc", "-l")
    assert "THE STREAM FAILED" in broken.stdout and "status 1" in broken.stdout
    missing = _stream("archive", *_archive_args(tmp_path / "nowhere.tar.gz", md5), "wc", "-l")
    assert "MISSING the parts" in missing.stdout and "status 1" in missing.stdout
    assert "status 2" in _stream("unknown").stdout


def test_an_extract_keeps_only_the_filtered_lines_and_the_lines_stream_checks_them(
    tmp_path: Path,
) -> None:
    archive, md5 = _archive(tmp_path / "sources", ENTRIES)
    lines, sha_file = tmp_path / "uniref50.lines.gz", tmp_path / "lines.sha256"
    done = _stream("extract", *_archive_args(archive, md5), str(lines), str(sha_file))
    assert "status 0" in done.stdout, done.stdout + done.stderr
    # Only the entry and sequence lines are kept: no property (GO terms among them) stays.
    assert gzip.decompress(lines.read_bytes()).decode() == "".join(_filtered())
    sha = hashlib.sha256(lines.read_bytes()).hexdigest()
    assert sha_file.read_text().strip() == sha and " written: " in done.stderr
    assert "status 2" in _stream("extract", *_archive_args(archive, md5), str(lines)).stdout
    read = _stream("lines", str(lines), sha, str(tmp_path / "read.sha256"), "grep", "-c", "<entry")
    assert read.stdout.splitlines()[0] == str(len(ENTRIES)) and "status 0" in read.stdout
    assert " lines: " in read.stderr
    wrong = _stream("lines", str(lines), "0" * 64, str(tmp_path / "read.sha256"), "wc", "-l")
    assert "UNIREF50 LINES SHA256 MISMATCH" in wrong.stdout and "status 1" in wrong.stdout
    missing = _stream("lines", str(tmp_path / "nowhere.gz"), sha, str(tmp_path / "x"), "wc")
    assert "MISSING" in missing.stdout and "status 1" in missing.stdout
