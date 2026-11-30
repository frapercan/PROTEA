"""The lexicon bank's file stage (ADR-D63): what it writes, resumes and refuses.

The population is prepared by the embedding bank's own pass over two small photos,
and the decoder is replaced by one whose cut and theme mass of a sequence depend on
that sequence alone, so the stage runs here without a card. The decoder itself is
tested in ``tests/test_lexicon_decoder.py``.
"""

from __future__ import annotations

import hashlib
import json
import math
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core.embedding_bank.build import prepare_pass
from protea.core.lexicon import decode, model
from protea.core.lexicon_bank import build, plan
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


def _setup(tmp_path: Path, shard_tokens: int = 12) -> tuple[Path, Path, str]:
    """Two shards; with ``shard_tokens`` 4, five of one sequence each (lengths 2, 5, 5, 7, 10)."""
    bank = tmp_path / "bank"
    prepare_pass(_photos(tmp_path), bank, shard_tokens)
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


def _pilot(bank: Path, lexicon: Path, sha: str, **over: Any) -> dict[str, Any]:
    run = {"lexicon": str(lexicon), "lexicon_sha256": sha, "device": "cpu", "run_id": "job-7"}
    return build.pilot_pass(bank, "lexico-test", {**run, "shards": 2, "job_minutes": 50.0, **over})


def _shards(bank: Path) -> list[dict[str, Any]]:
    return json.loads((bank / "shards.json").read_text())["shards"]


def test_the_pilot_cuts_slices_writes_nothing_into_the_cut_and_projects(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path, 4)
    record = _pilot(bank, lexicon, sha)
    shards = _shards(bank)
    # Two slices: the first shard and the last, which bound every shard's mean length.
    assert [m["shard"] for m in record["measured"]] == [0, len(shards) - 1] == [0, 4]
    assert [m["placement"]["rule"] for m in record["measured"]] == ["first shard", "last shard"]
    assert record["placement"] == {"slices": 2, "rules": {"first shard": 1, "last shard": 1}}
    assert record["stopped_for_time"] is False
    assert all(m["sequences"] > 0 and m["residues_per_second"] > 0 for m in record["measured"])
    assert all(m["segments"] == m["sequences"] for m in record["measured"])
    assert len(record["projection"]["shard_seconds"]) == len(shards)
    assert record["population"]["sequences"] == 5 and record["lexicon_sha256"] == sha
    stored = json.loads((lexicon_dir(bank, "lexico-test") / "pilot-job-7.json").read_text())
    assert stored == record
    ranges = lexicon_dir(bank, "lexico-test") / "ranges-job-7.txt"
    assert ranges.read_text() == plan.ranges_text(record["projection"]["ranges"])
    assert record["ranges_file"] == {
        "file": "ranges-job-7.txt",
        "sha256": hashlib.sha256(ranges.read_bytes()).hexdigest(),
        "ranges": len(record["projection"]["ranges"]),
    }
    assert not (lexicon_dir(bank, "lexico-test") / "cut").exists()
    with pytest.raises(build.LexiconBankRefused, match="not to"):
        _pilot(bank, lexicon, "0" * 64)
    with pytest.raises(build.LexiconBankRefused, match="two slices at least"):
        _pilot(bank, lexicon, sha, shards=1)


def test_the_pilot_refines_between_its_grid_and_measures_every_shard_when_asked(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path, 4)
    record = _pilot(bank, lexicon, sha, shards=3)
    rules = [m["placement"]["rule"] for m in record["measured"]]
    assert rules == ["first shard", "last shard", "largest projected stretch"]
    refinement = record["measured"][2]["placement"]
    assert refinement["stretch"] == [0, 4] and 0 < record["measured"][2]["shard"] < 4
    every = _pilot(bank, lexicon, sha, shards=8, run_id="job-8")
    assert [m["shard"] for m in every["measured"]] == [0, 1, 2, 3, 4]
    assert every["placement"]["rules"] == {"every shard": 5}


def test_the_pilot_starts_no_slice_past_the_grid_it_could_not_finish(
    tmp_path: Path, fake_decoder: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    bank, lexicon, sha = _setup(tmp_path, 4)
    measure = build._measure

    def ten_seconds(ctx: dict[str, Any], shard: int, sequences: list[str]) -> dict[str, Any]:
        return {**measure(ctx, shard, sequences), "seconds": 10.0}

    monkeypatch.setattr(build, "_measure", ten_seconds)
    # The grid of four slices is the first and the last shard, measured whatever the
    # clock says; no refinement starts once 1.25 times the slowest slice passes 5 s.
    record = _pilot(bank, lexicon, sha, shards=4, stop_after=5)
    assert [m["shard"] for m in record["measured"]] == [0, 4]
    assert record["stopped_for_time"] is True
    roomy = _pilot(bank, lexicon, sha, shards=4, stop_after=600, run_id="job-8")
    assert len(roomy["measured"]) == 4 and roomy["stopped_for_time"] is False


def _snapshot(folder: Path) -> dict[str, str]:
    return {
        str(path.relative_to(folder)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }


def _replan_run(plan_path: Path, sha: str, **over: Any) -> dict[str, Any]:
    run = {"plan": str(plan_path), "lexicon_sha256": sha, "job_minutes": 2.0, "run_id": "job-9"}
    return {**run, **over}


def test_the_pilot_and_the_replan_leave_the_cut_byte_for_byte(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path, 4)
    decode_pass(bank, "lexico-test", _run(lexicon, sha, first=0, last=1))
    cut = lexicon_dir(bank, "lexico-test") / "cut"
    before = _snapshot(cut)
    assert {"shard-00000.parquet", "shard-00001.parquet", "runs/job-1.json"} <= set(before)
    tables = {name: pq.read_table(cut / name) for name in before if name.endswith(".parquet")}
    _pilot(bank, lexicon, sha, shards=3, run_id="job-8")
    plan_path = lexicon_dir(bank, "lexico-test") / "pilot-job-8.json"
    replan = build.replan_pass(bank, "lexico-test", _replan_run(plan_path, sha))
    assert replan["shards_written"] == [0, 1]
    assert _snapshot(cut) == before
    assert all(pq.read_table(cut / name).equals(table) for name, table in tables.items())
    top = sorted(p.name for p in lexicon_dir(bank, "lexico-test").iterdir() if p.is_file())
    assert top == ["pilot-job-8.json", "ranges-job-8.txt", "ranges-job-9.txt", "replan-job-9.json"]
    # The rest of the cut, after the pilot and the replan, has the bytes of a cut alone.
    decode_pass(bank, "lexico-test", _run(lexicon, sha, run_id="job-2"))
    decode_pass(bank, "lexico-alone", _run(lexicon, sha, run_id="job-3"))
    alone = lexicon_dir(bank, "lexico-alone") / "cut"
    for shard in _shards(bank):
        name = f"shard-{shard['shard']:05d}.parquet"
        assert (cut / name).read_bytes() == (alone / name).read_bytes()


def _plan_record(bank: Path, sha: str) -> Path:
    """A pilot's record with known slices: a flat 0.1 residues per second at lengths 2 and 10."""
    prepare = json.loads((bank / "prepare.json").read_text())
    slices = [
        {"shard": 0, "mean_length": 2.0, "residues_per_second": 0.1},
        {"shard": 4, "mean_length": 10.0, "residues_per_second": 0.1},
    ]
    record = {
        "pass": "pilot",
        "lexicon_sha256": sha,
        "run_id": "job-7",
        "population": {k: prepare[k] for k in ("sequences", "residues", "shards")},
        "measured": slices,
        "projection": plan.project(_shards(bank), slices, 2.0),
    }
    path = lexicon_dir(bank, "lexico-test") / "pilot-job-7.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record))
    return path


def _shard_record(bank: Path, shard: int, seconds: float, run: str) -> None:
    """A cut shard's record as a pass writes it, with no table: the replan reads records only."""
    out = lexicon_dir(bank, "lexico-test") / "cut"
    out.mkdir(parents=True, exist_ok=True)
    record = {"rows": 1, "run": run, "seconds": seconds, "sha256": "0" * 64, "shard": shard}
    (out / f"shard-{shard:05d}.json").write_text(json.dumps(record))


def test_the_replan_regroups_the_shards_left_and_compares_the_plan(tmp_path: Path) -> None:
    bank, _, sha = _setup(tmp_path, 4)
    plan_path = _plan_record(bank, sha)
    pilot = json.loads(plan_path.read_text())
    # Lengths 2, 5, 5, 7 and 10 at 0.1 residues per second: 20, 50, 50, 70 and 100 s, in
    # ranges of two minutes: 0 to 2, 3, 4.
    assert pilot["projection"]["shard_seconds"] == [20.0, 50.0, 50.0, 70.0, 100.0]
    assert [(r["first"], r["last"]) for r in pilot["projection"]["ranges"]] == [
        (0, 2),
        (3, 3),
        (4, 4),
    ]
    # Shard 0 took three times its projection, shard 3 (length 7) four times.
    _shard_record(bank, 0, 60.0, "job-a")
    _shard_record(bank, 3, 280.0, "job-b")
    record = build.replan_pass(bank, "lexico-test", _replan_run(plan_path, sha))
    assert record["pass"] == "replan" and record["lexicon_sha256"] == sha
    assert record["plan"] == {
        "file": "pilot-job-7.json",
        "sha256": hashlib.sha256(plan_path.read_bytes()).hexdigest(),
        "pass": "pilot",
        "run_id": "job-7",
    }
    assert (record["shards_written"], record["shards_left"]) == ([0, 3], [1, 2, 4])
    # Shard 0's record replaces its slice; the slice of shard 4 stays.
    assert record["rate_points"] == {"slices": 1, "shards": 2}
    ratios = [r["actual_over_projected"] for r in record["plan_ranges"]]
    assert ratios == [3.0, 4.0, None]
    assert [r["runs"] for r in record["plan_ranges"]] == [["job-a"], ["job-b"], []]
    assert record["plan_actual_over_projected"] == round(340 / 90, 3)
    # Length 5 sits between the shards written at lengths 2 and 7, in log-log.
    at_five = (2 / 60) * ((7 / 280) / (2 / 60)) ** (math.log(5 / 2) / math.log(7 / 2))
    seconds = record["projection"]["shard_seconds"]
    assert seconds[0] is None and seconds[3] is None
    assert seconds[1] == seconds[2] == round(5 / at_five, 1) and seconds[4] == 100.0
    # Each shard left needs more than two minutes alone: one range each.
    ranges = record["projection"]["ranges"]
    assert [(r["first"], r["last"]) for r in ranges] == [(1, 1), (2, 2), (4, 4)]
    stored = json.loads((lexicon_dir(bank, "lexico-test") / "replan-job-9.json").read_text())
    assert stored == record and record["measured"] == pilot["measured"]
    lines = (lexicon_dir(bank, "lexico-test") / "ranges-job-9.txt").read_text().splitlines()
    assert lines == [f"{r['first']} {r['last']} {r['minutes']}" for r in ranges]
    # A replan replaces a replan in turn, from the slices the first one carried.
    replan_path = lexicon_dir(bank, "lexico-test") / "replan-job-9.json"
    _shard_record(bank, 1, 200.0, "job-c")
    again = build.replan_pass(bank, "lexico-test", _replan_run(replan_path, sha, run_id="job-10"))
    assert again["plan"]["pass"] == "replan" and again["shards_left"] == [2, 4]
    assert [(r["first"], r["shards"], r["written"]) for r in again["plan_ranges"]] == [
        (1, 1, 1),
        (2, 1, 0),
        (4, 1, 0),
    ]


def test_the_replan_refuses_a_plan_that_is_not_this_cuts(tmp_path: Path) -> None:
    bank, _, sha = _setup(tmp_path, 4)
    plan_path = _plan_record(bank, sha)
    with pytest.raises(build.LexiconBankRefused, match="another lexicon"):
        build.replan_pass(bank, "lexico-test", _replan_run(plan_path, "f" * 64))
    other = json.loads(plan_path.read_text())
    other["population"] = {**other["population"], "sequences": 6}
    other_path = tmp_path / "other-pilot.json"
    other_path.write_text(json.dumps(other))
    with pytest.raises(build.LexiconBankRefused, match="another population's"):
        build.replan_pass(bank, "lexico-test", _replan_run(other_path, sha))
    run_record = tmp_path / "run.json"
    run_record.write_text(json.dumps({"pass": "cut", "run_id": "j"}))
    with pytest.raises(build.LexiconBankRefused, match="not a pilot's or a replan's"):
        build.replan_pass(bank, "lexico-test", _replan_run(run_record, sha))
    assert not list(lexicon_dir(bank, "lexico-test").glob("replan-*.json"))


def test_the_pilot_and_the_replan_answer_on_the_command_line(
    tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    args = ["pilot", "--bank", str(bank), "--name", "lexico-test", "--lexicon", str(lexicon)]
    args += ["--lexicon-sha256", sha, "--shards", "3", "--job-minutes", "100"]
    assert build.main([*args, "--device", "cpu", "--run-id", "job-8"]) == 0
    out = capsys.readouterr().out
    assert "projected cut:" in out and "ranges-job-8.txt" in out
    plan_path = lexicon_dir(bank, "lexico-test") / "pilot-job-8.json"

    def replan(lexicon_sha256: str, run_id: str) -> int:
        args = ["replan", "--bank", str(bank), "--name", "lexico-test"]
        args += ["--lexicon-sha256", lexicon_sha256, "--plan", str(plan_path)]
        return build.main([*args, "--job-minutes", "100", "--run-id", run_id])

    assert replan(sha, "job-11") == 0
    out = capsys.readouterr().out
    assert "left: 2 of 2 shards" in out and "ranges-job-11.txt" in out
    assert replan("0" * 64, "job-12") == 2
    assert "REFUSED: " in capsys.readouterr().err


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


def test_the_stage_replans_from_the_records_and_names_its_ranges(
    tmp_path: Path, fake_decoder: None
) -> None:
    bank, lexicon, sha = _setup(tmp_path)
    _pilot(bank, lexicon, sha)
    _shard_record(bank, 0, 1.0, "job-a")
    plan_path = lexicon_dir(bank, "lexico-test") / "pilot-job-7.json"
    done = _stage(
        str(bank), str(lexicon), sha, "lexico-test", "rev", "replan", str(plan_path), "50"
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "LEXICON_REPLAN_EXIT 0" in done.stdout and "ranges-" in done.stdout
    replans = sorted(lexicon_dir(bank, "lexico-test").glob("replan-*.json"))
    assert len(replans) == 1
    missing = _stage(str(bank), str(lexicon), sha, "lexico-test", "rev", "replan")
    assert missing.returncode != 0 and "plan json" in missing.stderr
