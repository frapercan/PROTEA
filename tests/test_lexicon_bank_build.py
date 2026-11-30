"""The lexicon bank's file stage (ADR-D63): what it writes, resumes and refuses.

The population is prepared by the embedding bank's own pass over two small photos,
and the decoder is replaced by one whose cut and theme mass of a sequence depend on
that sequence alone, so the stage runs here without a card. The decoder itself is
tested in ``tests/test_lexicon_decoder.py``.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core.embedding_bank.build import prepare_pass
from protea.core.lexicon import decode, model
from protea.core.lexicon_bank import build
from protea.core.lexicon_bank.build import decode_pass, lexicon_dir, manifest_pass
from tests.test_embedding_bank_build import _photos


@pytest.fixture
def fake_decoder(monkeypatch: pytest.MonkeyPatch) -> None:
    def cut(lex: Any, seqs: list[str], device: str, budget: Any) -> list[dict]:
        return [
            {
                "segments": [(0, len(s), len(s) % 5)],
                "columns": np.arange(len(s), dtype=np.int16),
                "best_bits": float(len(s)),
            }
            for s in seqs
        ]

    def theme_mass(lex: Any, seqs: list[str], device: str, budget: Any) -> list[tuple]:
        return [(np.array([len(s) % 5], np.int32), np.array([0.5], np.float16)) for s in seqs]

    monkeypatch.setattr(decode, "cut", cut)
    monkeypatch.setattr(decode, "theme_mass", theme_mass)
    monkeypatch.setattr(model, "load_lexicon", lambda path, device: object())


def _setup(tmp_path: Path) -> tuple[Path, Path, str]:
    bank = tmp_path / "bank"
    prepare_pass(_photos(tmp_path), bank, 12)
    lexicon = tmp_path / "lexico.pt"
    lexicon.write_bytes(b"weights")
    return bank, lexicon, hashlib.sha256(b"weights").hexdigest()


def _run(lexicon: Path, sha: str, **over: Any) -> dict[str, Any]:
    run = {
        "pass": "cut",
        "lexicon": str(lexicon),
        "lexicon_sha256": sha,
        "first": 0,
        "last": 999,
        "device": "cpu",
        "run_id": "job-1",
        "stop_after": None,
    }
    return {**run, **over}


def test_the_cut_writes_every_shard_with_its_record(tmp_path: Path, fake_decoder: None) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    record = decode_pass(bank, "lexico-test", _run(lexicon, sha))
    shards = json.loads((bank / "shards.json").read_text())["shards"]
    assert record["shards_done"] == [s["shard"] for s in shards] and not record["shards_left"]
    out = lexicon_dir(bank, "lexico-test") / "cut"
    order = pq.read_table(bank / "sequences.parquet", columns=["md5", "sequence"])
    length_of = dict(
        zip(
            order.column("md5").to_pylist(),
            map(len, order.column("sequence").to_pylist()),
            strict=True,
        )
    )
    for shard in shards:
        table = pq.read_table(out / f"shard-{shard['shard']:05d}.parquet")
        assert table.num_rows == shard["rows"]
        for row in table.to_pylist():
            n = length_of[row["md5"]]
            assert row["seg_start"] == [0] and row["seg_end"] == [n] and row["seg_theme"] == [n % 5]
            assert row["columns"] == list(range(n)) and row["best_bits"] == float(n)
    assert (out / "runs" / "job-1.json").exists()


def test_a_rerun_skips_the_shards_already_written(tmp_path: Path, fake_decoder: None) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    assert decode_pass(bank, "lexico-test", _run(lexicon, sha, first=0, last=0))["shards_done"] == [
        0
    ]
    again = decode_pass(bank, "lexico-test", _run(lexicon, sha, first=0, last=1, run_id="job-2"))
    assert again["shards_done"] == [1]


def test_a_lexicon_that_is_not_the_one_named_is_refused(tmp_path: Path, fake_decoder: None) -> None:
    bank, lexicon, _ = _setup(tmp_path)
    args = [
        "cut",
        "--bank",
        str(bank),
        "--name",
        "x",
        "--lexicon",
        str(lexicon),
        "--lexicon-sha256",
        "0" * 64,
    ]
    assert (
        build.main([*args, "--first", "0", "--last", "9", "--device", "cpu", "--run-id", "j"]) == 2
    )
    assert not (lexicon_dir(bank, "x") / "cut" / "shard-00000.parquet").exists()


def _both_passes(tmp_path: Path) -> tuple[Path, str, Path]:
    bank, lexicon, sha = _setup(tmp_path)
    decode_pass(bank, "lexico-test", _run(lexicon, sha))
    decode_pass(bank, "lexico-test", _run(lexicon, sha, **{"pass": "mass"}))
    parity = tmp_path / "parity.json"
    parity.write_text(json.dumps({"cut_identical": 94, "proteins": 94}))
    return bank, sha, parity


def test_the_manifest_is_complete_with_both_passes_and_the_parity(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, sha, parity = _both_passes(tmp_path)
    manifest = manifest_pass(bank, "lexico-test", {"sha256": sha, "parity": parity}, "rev")
    assert manifest["status"] == "complete", manifest["refusals"]
    assert manifest["parity"] == {"cut_identical": 94, "proteins": 94}
    assert manifest["passes"]["mass"]["card"] == "cpu"
    rows = sum(s["rows"] for s in manifest["passes"]["cut"]["shards"])
    assert rows == manifest["sequences"] == 5


def test_the_manifest_refuses_without_parity_or_with_a_changed_shard(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, sha, parity = _both_passes(tmp_path)
    assert (
        "no parity record"
        in manifest_pass(bank, "lexico-test", {"sha256": sha}, "rev")["refusals"][0]
    )
    shard = lexicon_dir(bank, "lexico-test") / "mass" / "shard-00000.parquet"
    pq.write_table(pq.read_table(shard).slice(1), shard)
    refused = manifest_pass(bank, "lexico-test", {"sha256": sha, "parity": parity}, "rev")
    assert refused["status"] == "refused"
    assert "mass/shard-00000 does not hash to its record" in refused["refusals"]


def test_the_manifest_refuses_shards_computed_with_another_lexicon(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, sha, parity = _both_passes(tmp_path)
    refused = manifest_pass(bank, "lexico-test", {"sha256": "f" * 64, "parity": parity}, "rev")
    assert "cut was computed with another lexicon" in refused["refusals"]


def test_the_manifest_counts_the_segments_of_the_cut(tmp_path: Path, fake_decoder: None) -> None:
    bank, sha, parity = _both_passes(tmp_path)
    manifest = manifest_pass(bank, "lexico-test", {"sha256": sha, "parity": parity}, "rev")
    # The fake decoder gives every sequence one segment.
    assert manifest["passes"]["cut"]["segments"] == manifest["sequences"] == 5
    assert "segments" not in manifest["passes"]["mass"]


def test_a_population_read_by_the_segment_encoder_alone_has_its_cut_alone(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    decode_pass(bank, "lexico-test", _run(lexicon, sha))
    parity = tmp_path / "parity.json"
    parity.write_text(json.dumps({"cut_identical": 94}))
    lexicon_record = {"sha256": sha, "parity": parity}
    both = manifest_pass(bank, "lexico-test", lexicon_record, "rev")
    assert both["status"] == "refused" and "mass/shard-00000 missing" in both["refusals"]
    alone = manifest_pass(bank, "lexico-test", lexicon_record, "rev", ("cut",))
    assert alone["status"] == "complete", alone["refusals"]
    assert set(alone["passes"]) == {"cut"} and alone["passes"]["cut"]["segments"] == 5
    with pytest.raises(build.LexiconBankRefused, match="holds the cut"):
        manifest_pass(bank, "lexico-test", lexicon_record, "rev", ("mass",))
    args = ["manifest", "--bank", str(bank), "--name", "lexico-test", "--lexicon-sha256", sha]
    args += ["--parity", str(parity), "--revision", "rev"]
    assert build.main([*args, "--passes", "cut"]) == 0
    assert build.main(args) == 3


def test_the_pilot_spreads_its_slices_from_the_first_shard_to_the_last() -> None:
    assert build.spread(10, 3) == [0, 4, 9]
    assert build.spread(4, 8) == [0, 1, 2, 3]
    assert build.spread(7, 1) == [3]
    assert build.spread(100, 5) == [0, 25, 50, 74, 99]


def test_the_projection_reads_each_shard_at_the_rate_of_its_length() -> None:
    shards = [
        {"shard": 0, "rows": 100, "residues": 10_000},  # length 100: measured
        {"shard": 1, "rows": 10, "residues": 4_000},  # length 400: between, in log-log
        {"shard": 2, "rows": 10, "residues": 16_000},  # length 1,600: measured
        {"shard": 3, "rows": 1, "residues": 6_400},  # length 6,400: held at the last slice
    ]
    measured = [
        {"mean_length": 100.0, "residues_per_second": 1_000},
        {"mean_length": 1_600.0, "residues_per_second": 250},
    ]
    projection = build.project(shards, measured, job_minutes=1.0)
    # rate ~ length^-0.5 between the slices: 500 residues per second at length 400.
    assert projection["shard_seconds"] == [10.0, 8.0, 64.0, 25.6]
    assert projection["hours"] == round(107.6 / 3600, 2)
    # 10 + 8 s fit a one-minute job; 64 s is a job of its own; 25.6 s starts the next.
    assert [(r["first"], r["last"]) for r in projection["ranges"]] == [(0, 1), (2, 2), (3, 3)]


def test_the_pilot_cuts_slices_writes_nothing_into_the_cut_and_projects(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    run = {"lexicon": str(lexicon), "lexicon_sha256": sha, "device": "cpu", "run_id": "job-7"}
    record = build.pilot_pass(bank, "lexico-test", {**run, "shards": 2, "job_minutes": 50.0})
    shards = json.loads((bank / "shards.json").read_text())["shards"]
    assert [m["shard"] for m in record["measured"]] == build.spread(len(shards), 2)
    assert all(m["sequences"] > 0 and m["residues_per_second"] > 0 for m in record["measured"])
    assert all(m["segments"] == m["sequences"] for m in record["measured"])
    assert len(record["projection"]["shard_seconds"]) == len(shards)
    assert record["population"]["sequences"] == 5 and record["lexicon_sha256"] == sha
    stored = json.loads((lexicon_dir(bank, "lexico-test") / "pilot-job-7.json").read_text())
    assert stored == record
    assert not (lexicon_dir(bank, "lexico-test") / "cut").exists()
    with pytest.raises(build.LexiconBankRefused, match="not to"):
        build.pilot_pass(
            bank, "lexico-test", {**run, "lexicon_sha256": "0" * 64, "shards": 2, "job_minutes": 5}
        )


def test_the_pilot_answers_on_the_command_line(
    tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    args = ["pilot", "--bank", str(bank), "--name", "lexico-test", "--lexicon", str(lexicon)]
    args += ["--lexicon-sha256", sha, "--shards", "3", "--job-minutes", "100"]
    assert build.main([*args, "--device", "cpu", "--run-id", "job-8"]) == 0
    assert "projected cut:" in capsys.readouterr().out


def _stage(*args: str) -> subprocess.CompletedProcess[str]:
    root = Path(__file__).resolve().parents[1]
    script = root / "deploy" / "cluster" / "lexicon_bank.sh"
    return subprocess.run(
        ["bash", str(script), sys.executable, str(root), *args],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_the_stage_writes_a_cut_alone_manifest_and_says_so_in_one_line(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    decode_pass(bank, "lexico-test", _run(lexicon, sha))
    parity = tmp_path / "parity.json"
    parity.write_text(json.dumps({"cut_identical": 94}))
    common = [str(bank), str(lexicon), sha, "lexico-test", "rev", "manifest", str(parity)]
    done = _stage(*common, "cut")
    assert done.returncode == 0, done.stdout + done.stderr
    manifest = lexicon_dir(bank, "lexico-test") / "lexicon-bank.json"
    digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
    # The success line comes last, after the job's exit line; a refused bank ends with its 3.
    success = f" LEXICON_BANK_COMPLETE lexico-test sha256 {digest}"
    assert done.stdout.splitlines()[-1].endswith(success), done.stdout
    refused = _stage(*common)
    assert refused.returncode == 3 and "LEXICON_BANK_COMPLETE" not in refused.stdout
    assert "s (refused)" in refused.stdout
    assert refused.stdout.splitlines()[-1].endswith(" LEXICON_MANIFEST_EXIT 3")
    wrong = _stage(*common, "mass")
    assert wrong.returncode == 2 and "REFUSED: a bank holds both passes" in wrong.stdout
