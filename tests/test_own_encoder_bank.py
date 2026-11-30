"""The own segment encoder's cluster stage: its training, its vectors and its bank.

A small photo is written on disk the way the photo builder writes it, its population
prepared by the embedding bank's own pass, and a lexicon cut is written for it the way
the lexicon bank writes one (segments derived from each sequence's md5, one protein
with more than 64); a small UniRef50 sample is declared the same way. The encoder then
trains for a step or two on the CPU (from scratch, pretrained on the sample, resumed
or fine-tuned), writes its vectors and its manifest, and the platform's loader checks
them: with Postgres, it loads them under the configuration the encoder's weights name.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
import torch
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from protea.core import own_encoder
from protea.core.embedding_bank.build import prepare_pass
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.lexicon_bank import build as lexicon_bank
from protea.core.operations import load_embedding_bank as loader
from protea.core.own_encoder import steps, train, uniref50, vectors
from protea.core.own_encoder.corpus import CorpusRefused, checked_lexicon_cut, read_corpus
from protea.core.own_encoder.model import MAX_SEGMENTS, encoder_from_bytes
from tests.test_embedding_bank_build import _photo
from tests.test_load_cut_photo import pg_session  # noqa: F401  (the Postgres fixture)
from tests.test_own_encoder_uniref50 import SAMPLE, _filtered

LEXICON = "lexico-test"
ROOT = Path(__file__).resolve().parents[1]
ALPHABET = np.array(list("ACDEFGHIKLMNPQRSTVWY"))


def _md5(sequence: str) -> str:
    return hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()


def _sequences() -> dict[str, str]:
    rng = np.random.default_rng(0)
    return {
        f"P{i:02d}": "".join(rng.choice(ALPHABET, size=int(rng.integers(80, 300))))
        for i in range(40)
    }


SEQUENCES = _sequences()
#: The protein whose cut has more segments than the encoder reads.
LONG = _md5(SEQUENCES["P07"])


def _segments(md5: str, length: int) -> list[tuple[int, int, int]]:
    """1 to 4 segments from the md5 (70 for the long protein), tiling the sequence."""
    n = 70 if md5 == LONG else 1 + int(md5[:2], 16) % 4
    edges = np.linspace(0, length, n + 1).astype(int)
    themes = [int(md5[8 + (k % 12) : 12 + (k % 12)], 16) % 32_768 for k in range(n)]
    return [(int(edges[k]), int(edges[k + 1]), themes[k]) for k in range(n)]


def _bank_rows(bank: Path, shard: int) -> tuple[list[str], list[str]]:
    table = pq.ParquetFile(bank / "sequences.parquet").read_row_group(shard)
    return table.column("md5").to_pylist(), table.column("sequence").to_pylist()


def write_lexicon_cut(bank: Path, segments: Any = _segments) -> Path:
    """A complete lexicon bank's cut of the bank's population, one shard per bank shard."""
    folder = bank / "lexicon" / LEXICON
    (folder / "cut").mkdir(parents=True, exist_ok=True)
    records = []
    for shard in read_record(bank / "shards.json")["shards"]:
        md5s, sequences = _bank_rows(bank, int(shard["shard"]))
        cut = [
            {"best_bits": 1.0, "segments": segments(m, len(s)), "columns": [0] * len(s)}
            for m, s in zip(md5s, sequences, strict=True)
        ]
        table = lexicon_bank.cut_table(md5s, cut)
        records.append(
            lexicon_bank.write_shard(folder / "cut", int(shard["shard"]), table, {"run": "test"})
        )
    write_record(
        folder / "lexicon-bank.json",
        {
            "table": "lexicon_bank",
            "name": LEXICON,
            "lexicon_sha256": "e" * 64,
            "sequences_parquet_sha256": read_record(bank / "prepare.json")[
                "sequences_parquet_sha256"
            ],
            "status": "complete",
            "passes": {
                "cut": {"shards": [{k: r[k] for k in ("shard", "rows", "sha256")} for r in records]}
            },
        },
    )
    return folder


def _bank(root: Path) -> Path:
    spec = {
        "sequences": {a: s for a, s in SEQUENCES.items() if int(a[1:]) < 36},
        "unreviewed_sequences": {a: s for a, s in SEQUENCES.items() if int(a[1:]) >= 36},
        "members": sorted(SEQUENCES),
    }
    photo = _photo(root, 211, spec)
    bank = root / "bank"
    prepare_pass([photo], bank, 2_000)
    write_lexicon_cut(bank)
    return bank


def _members(root: Path, accessions: list[str]) -> Path:
    path = root / "members.txt"
    path.write_text("".join(f"{_md5(SEQUENCES[a])}\n" for a in accessions), encoding="ascii")
    return path


def _run(root: Path, bank: Path, out: str, **settings: Any) -> train.TrainRun:
    fields = {
        "bank": bank,
        "lexicon": LEXICON,
        "members": _members(root, [a for a in SEQUENCES if a != "P39"]),
        "out": root / out,
        "plan_steps": 10,
        "wall_minutes": 5.0,
        "device": "cpu",
        "tokens_per_batch": 256,
        "revision": "test-revision",
        "run_id": "job-1",
        "draw_workers": 0,
    }
    return train.TrainRun(**{**fields, **settings})


def _quiet(*_: Any) -> None:
    return None


@pytest.fixture(scope="module")
def trained(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, dict[str, Any]]:
    """A bank with its lexicon cut and an encoder whose plan is spent: (bank, encoder, record)."""
    root = tmp_path_factory.mktemp("own-encoder")
    bank = _bank(root)
    run = _run(root, bank, "encoder", plan_steps=1)
    return bank, run.out, train.train_pass(run, _quiet)


# ---------------------------------------------------------------- training


def test_a_complete_training_names_its_weights_and_declares_its_population(
    trained: tuple[Path, Path, dict[str, Any]],
) -> None:
    bank, out, record = trained
    sha = file_sha256(out / "encoder.npz")
    assert record["status"] == "complete" and record["progress"]["complete"]
    assert record["encoder"]["sha256"] == sha and record["family"] == "world-model"
    assert record["model_name"] == f"jepa-segments/{sha}"
    assert record["config_id"] == str(own_encoder.configuration_id(sha))
    members = (out.parent / "members.txt").read_bytes()
    assert record["members"] == {
        "file": "members.txt",
        "sha256": hashlib.sha256(members).hexdigest(),
        "md5s": 39,
    }
    assert record["corpus"]["proteins"] == 39 and record["corpus"]["over_max_segments"] == 1
    assert record["corpus"]["pool"] + record["corpus"]["held_out"] <= 39
    assert (
        record["lexicon"]["bank_manifest_sha256"]
        == checked_lexicon_cut(bank, LEXICON).manifest_sha256
    )
    assert record["held_out_curve"][0]["step"] == 0 and len(record["held_out_curve"]) == 2
    assert record["plan"]["held_out"] == train.HELD_OUT  # the laboratory's draw
    assert [json.loads(line)["kind"] for line in (out / "metrics.jsonl").read_text().splitlines()][
        -1
    ] == "done"


def test_a_measured_first_job_trains_records_its_curve_and_gives_no_bank(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "sample", measurement=True, max_steps=3, eval_minutes=0.0)
    record = train.train_pass(run, _quiet)
    assert record["status"] == "measurement" and record["progress"]["steps"] == 3
    assert [point["step"] for point in record["held_out_curve"]] == [0, 1, 2, 3]
    assert record["progress"]["tokens"] > 0 and record["progress"]["tokens_per_second"] > 0
    assert record["progress"]["steps_per_minute"] > 0 and record["host_peak_gb"] > 0
    assert "profile" not in record  # profiled only when asked
    assert record["encoder"]["sha256"] != record["initial_encoder"]["sha256"]
    with pytest.raises(CorpusRefused, match="measurement"):
        vectors.checked_encoder(run.out, record["encoder"]["sha256"])


def test_a_stopped_job_resumes_where_it_stopped(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    first = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=1), _quiet)
    assert first["status"] == "stopped" and first["progress"]["steps"] == 1
    again = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2), _quiet)
    assert again["progress"]["steps"] == 2 and len(again["held_out_curve"]) == 3
    assert again["initial_encoder"] == first["initial_encoder"]
    with pytest.raises(CorpusRefused, match="keep its plan"):
        train.train_pass(_run(tmp_path, bank, "encoder", plan_steps=11), _quiet)


def test_the_plan_warms_up_then_falls_by_a_cosine_and_the_momentum_rises() -> None:
    assert steps.schedule(5e-4, 0.0) == (0.0, pytest.approx(0.996))
    assert steps.schedule(5e-4, 0.03)[0] == pytest.approx(5e-4)
    rate, momentum = steps.schedule(5e-4, 1.0)
    assert rate == pytest.approx(5e-6) and momentum == pytest.approx(1.0)


def test_the_held_out_proteins_are_drawn_once_and_one_segment_proteins_never_train(
    tmp_path: Path,
) -> None:
    bank = _bank(tmp_path)
    cut = checked_lexicon_cut(bank, LEXICON)
    corpus = read_corpus(cut, sorted(cut.shards))
    pool, held = train.split(corpus)
    counts = corpus.counts()
    assert set(pool).isdisjoint(held) and (counts[pool] >= 2).all() and (counts[held] >= 2).all()
    assert np.array_equal(train.split(corpus)[1], held)


def test_members_the_bank_does_not_hold_are_refused(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "encoder")
    run.members.write_text("0" * 32 + "\n", encoding="ascii")
    with pytest.raises(CorpusRefused, match="no cut in the lexicon bank"):
        train.train_pass(run, _quiet)
    run.members.write_text("not an md5\n", encoding="ascii")
    with pytest.raises(CorpusRefused, match="not a list of sequence md5s"):
        train.train_pass(run, _quiet)


def test_a_cut_shard_that_changed_is_refused(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    path = bank / "lexicon" / LEXICON / "cut" / "shard-00000.parquet"
    pq.write_table(pq.read_table(path).slice(1), path)
    with pytest.raises(CorpusRefused, match="does not hash as recorded"):
        train.train_pass(_run(tmp_path, bank, "encoder"), _quiet)


# ---------------------------------------------------------------- the corpus, the jobs, the start


def _uniref_bank(root: Path) -> Path:
    """A declared UniRef50 sample (4 held out, the 26 others for training) and its cut."""
    out = root / "uniref50"
    declared = {**SAMPLE, "held_out": 4, "training": None}
    uniref50.prepare_pass(_filtered(), out, declared, shard_tokens=2_000)
    write_lexicon_cut(out)
    return out


def _uniref_run(root: Path, bank: Path, out: str, **settings: Any) -> train.TrainRun:
    return _run(root, bank, out, **{"members": None, "corpus": "uniref50", **settings})


def _held_out_md5s(bank: Path) -> set[str]:
    table = pq.read_table(bank / "accessions.parquet", filters=[("held_out", "=", True)])
    return set(table.column("md5").to_pylist())


def test_the_encoder_pretrains_on_a_uniref50_sample_and_holds_out_its_held_out_sample(
    tmp_path: Path,
) -> None:
    bank = _uniref_bank(tmp_path)
    record = train.train_pass(_uniref_run(tmp_path, bank, "pretrained", plan_steps=1), _quiet)
    sample = read_record(bank / "prepare.json")["uniref50"]
    assert record["status"] == "complete" and record["corpus"]["source"] == "uniref50"
    assert "members" not in record and record["uniref50"]["training"] == sample["training"]
    assert record["uniref50"]["seed"] == 0 and record["uniref50"]["held_out"]["accessions"] == 4
    assert record["plan"]["held_out"] is None  # the sample declares its held-out sample
    assert record["uniref50"]["prepare_sha256"] == file_sha256(bank / "prepare.json")
    assert record["lexicon"]["lexicon_sha256"] == "e" * 64
    cut = checked_lexicon_cut(bank, LEXICON)
    corpus = read_corpus(cut, sorted(cut.shards))
    held_md5s = _held_out_md5s(bank)
    pool, held = train.split_declared(corpus, held_md5s)
    assert {corpus.md5[p] for p in held} <= held_md5s
    assert not {corpus.md5[p] for p in pool} & held_md5s
    assert record["corpus"]["pool"] == len(pool) and record["corpus"]["held_out"] == len(held)
    assert record["corpus"]["proteins"] == 30 and record["jobs"][0]["ended_by"] == "plan"
    body = own_encoder.configuration(record["encoder"]["sha256"], record)
    assert (
        "pretrained on the lexicon lexico-test's cut of 26 UniRef50 2022_03" in body["description"]
    )


def test_a_uniref50_corpus_needs_its_declared_sample_intact(tmp_path: Path) -> None:
    photos = _bank(tmp_path / "photos")
    with pytest.raises(CorpusRefused, match="holds no UniRef50 sample"):
        train.train_pass(_uniref_run(tmp_path, photos, "a"), _quiet)
    bank = _uniref_bank(tmp_path / "sample")
    with pytest.raises(CorpusRefused, match="whole population: no list"):
        train.train_pass(_run(tmp_path, bank, "b", corpus="uniref50"), _quiet)
    manifest = bank / "lexicon" / LEXICON / "lexicon-bank.json"
    other = {**read_record(manifest), "sequences_parquet_sha256": "0" * 64}
    write_record(manifest, other)
    with pytest.raises(CorpusRefused, match="cut of another population"):
        train.train_pass(_uniref_run(tmp_path, bank, "c"), _quiet)
    write_lexicon_cut(bank)
    (bank / "held-out-accessions.txt").write_text("UniRef50_X\n", encoding="ascii")
    with pytest.raises(CorpusRefused, match="does not hash to the sample's declaration"):
        train.train_pass(_uniref_run(tmp_path, bank, "d"), _quiet)


def test_the_photo_members_corpus_needs_its_list(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    with pytest.raises(CorpusRefused, match="photo-members needs a list"):
        train.train_pass(_run(tmp_path, bank, "encoder", members=None), _quiet)
    args = ["--bank", str(bank), "--lexicon", LEXICON, "--out", str(tmp_path / "x")]
    args += ["--plan-steps", "1", "--wall-minutes", "1", "--device", "cpu"]
    assert train.main([*args, "--revision", "r", "--run-id", "j"]) == 2
    assert train.main([*args, "--corpus", "uniref50", "--revision", "r", "--run-id", "j"]) == 2


def test_each_job_records_its_progress_and_each_point_of_the_curve_its_job(
    tmp_path: Path,
) -> None:
    bank = _bank(tmp_path)
    train.train_pass(_run(tmp_path, bank, "encoder", max_steps=1), _quiet)
    again = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2, run_id="job-2"), _quiet)
    jobs = [(j["run_id"], j["first_step"], j["last_step"], j["ended_by"]) for j in again["jobs"]]
    assert jobs == [("job-1", 0, 1, "max_steps"), ("job-2", 1, 2, "max_steps")]
    assert all(j["card"] == "cpu" and j["tokens"] > 0 for j in again["jobs"])
    assert sum(j["tokens"] for j in again["jobs"]) == again["progress"]["tokens"]
    curve = [(p["step"], p["run_id"]) for p in again["held_out_curve"]]
    assert curve == [(0, "job-1"), (1, "job-1"), (2, "job-2")]
    assert again["plan"]["save_minutes"] == 20.0 and again["corpus"]["source"] == "photo-members"


def test_a_resumed_run_keeps_its_corpus(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    train.train_pass(_run(tmp_path, bank, "encoder", max_steps=1), _quiet)
    fewer = tmp_path / "fewer.txt"
    fewer.write_text("".join(f"{_md5(SEQUENCES[a])}\n" for a in sorted(SEQUENCES)[:30]))
    with pytest.raises(CorpusRefused, match="keep its plan, its seed, its corpus"):
        train.train_pass(_run(tmp_path, bank, "encoder", members=fewer), _quiet)


def test_a_sigterm_ends_the_job_at_the_next_step_with_its_state_saved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bank = _bank(tmp_path)
    step = train._step
    previous = signal.getsignal(signal.SIGTERM)

    def step_then_sigterm(*args: Any) -> dict[str, Any]:
        record = step(*args)
        os.kill(os.getpid(), signal.SIGTERM)
        return record

    monkeypatch.setattr(train, "_step", step_then_sigterm)
    record = train.train_pass(_run(tmp_path, bank, "encoder"), _quiet)
    assert record["status"] == "stopped" and record["progress"]["steps"] == 1
    assert record["jobs"][-1]["ended_by"] == "signal"
    state = torch.load(tmp_path / "encoder" / "state.pt", weights_only=False)
    assert state["progress"]["step"] == 1 and state["progress"]["jobs"] == record["jobs"]
    assert state["identity"]["lexicon_sha256"] == record["lexicon"]["lexicon_sha256"]
    assert signal.getsignal(signal.SIGTERM) == previous


#: Another job, on another node, holding an encoder folder's lock until its stdin closes.
_HOLD_THE_LOCK = """
import fcntl, os, sys
handle = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT)
fcntl.lockf(handle, fcntl.LOCK_EX)
os.write(handle, b"job 7 on another-node")
print("held", flush=True)
sys.stdin.read()
"""
_TAKE_THE_LOCK = """
import fcntl, os, sys
fcntl.lockf(os.open(sys.argv[1], os.O_RDWR), fcntl.LOCK_EX | fcntl.LOCK_NB)
"""


def _lock_is_free(path: Path) -> bool:
    command = [sys.executable, "-c", _TAKE_THE_LOCK, str(path)]
    return subprocess.run(command, capture_output=True, timeout=30, check=False).returncode == 0


def test_a_second_job_on_an_encoder_folder_is_refused_while_the_first_holds_it(
    tmp_path: Path,
) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "encoder", max_steps=1)
    lock = run.out / train.LOCK_FILE
    run.out.mkdir()
    holder = subprocess.Popen(
        [sys.executable, "-c", _HOLD_THE_LOCK, str(lock)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
        with pytest.raises(CorpusRefused, match="held by job 7 on another-node: one job at a"):
            train.train_pass(run, _quiet)
        assert not (run.out / "own-encoder.json").exists() and not (run.out / "state.pt").exists()
    finally:
        holder.communicate("", timeout=30)
    assert train.train_pass(run, _quiet)["progress"]["steps"] == 1
    assert _lock_is_free(lock) and lock.read_text().startswith("job job-1 on ")
    # A job refused before it reads its corpus neither takes the lock nor names itself in it.
    with pytest.raises(CorpusRefused, match="keep its plan"):
        refused = _run(tmp_path, bank, "encoder", max_steps=2, plan_steps=11, run_id="job-9")
        train.train_pass(refused, _quiet)
    assert _lock_is_free(lock) and lock.read_text().startswith("job job-1 on ")
    # One refused on its corpus (in a fresh folder) took the lock, and lets it go.
    fresh = _run(tmp_path, bank, "fresh", run_id="job-8")
    fresh.members.write_text("0" * 32 + "\n", encoding="ascii")
    with pytest.raises(CorpusRefused, match="no cut in the lexicon bank"):
        train.train_pass(fresh, _quiet)
    assert _lock_is_free(fresh.out / train.LOCK_FILE) and not (fresh.out / "state.pt").exists()


def test_a_job_killed_while_it_writes_leaves_the_last_weights_and_record_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bank = _bank(tmp_path)
    first = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=1), _quiet)
    folder = tmp_path / "encoder"
    weights = (folder / "encoder.npz").read_bytes()

    def killed_halfway(path: Path, record: dict[str, Any]) -> None:
        path.write_text(json.dumps(record)[:100], encoding="utf-8")
        raise SystemExit(143)

    monkeypatch.setattr(train, "write_record", killed_halfway)
    with pytest.raises(SystemExit):
        train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2, run_id="job-2"), _quiet)
    assert read_record(folder / "own-encoder.json") == first
    assert (folder / "encoder.npz").read_bytes() == weights
    monkeypatch.undo()
    again = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2, run_id="job-3"), _quiet)
    assert again["progress"]["steps"] == 2
    assert again["encoder"]["sha256"] == file_sha256(folder / "encoder.npz")
    assert not [p.name for p in folder.iterdir() if p.name.endswith(".partial")]


def test_a_fine_tune_starts_from_the_pretrained_encoder_and_is_a_configuration_of_its_own(
    tmp_path: Path,
) -> None:
    uniref = _uniref_bank(tmp_path / "sample")
    pretrained = train.train_pass(_uniref_run(tmp_path, uniref, "pretrained", plan_steps=1), _quiet)
    photos = _bank(tmp_path / "photos")
    start = tmp_path / "pretrained"
    tuned = train.train_pass(
        _run(tmp_path, photos, "tuned", plan_steps=1, initial_encoder=start), _quiet
    )
    assert tuned["initial_encoder"] == {
        "file": "initial-encoder.npz",
        "sha256": pretrained["encoder"]["sha256"],
        "model_name": pretrained["model_name"],
        "training_record_sha256": file_sha256(start / "own-encoder.json"),
        "corpus": pretrained["corpus"],
        "uniref50": pretrained["uniref50"],
    }
    # The fine-tune's bank names both corpora: its own and its start's.
    sha = tuned["encoder"]["sha256"]
    vectors.vectors_pass(_vectors_run(photos, tmp_path / "tuned", sha))
    own = vectors.manifest_pass(photos, LEXICON, tmp_path / "tuned", "rev")["own_encoder"]
    assert own["members"] == tuned["members"] and own["initial_encoder"] == tuned["initial_encoder"]
    assert own["initial_encoder"]["corpus"]["source"] == "uniref50"
    initial = (tmp_path / "tuned" / "initial-encoder.npz").read_bytes()
    assert initial == (start / "encoder.npz").read_bytes()
    assert tuned["encoder"]["sha256"] != pretrained["encoder"]["sha256"]
    assert tuned["config_id"] != pretrained["config_id"]
    assert tuned["corpus"]["source"] == "photo-members" and tuned["held_out_curve"][0]["step"] == 0
    body = own_encoder.configuration(tuned["encoder"]["sha256"], tuned)
    assert f"fine-tuned from {pretrained['model_name']} on the lexicon" in body["description"]
    with pytest.raises(CorpusRefused, match="is complete: its record is final"):
        train.train_pass(
            _run(tmp_path, photos, "tuned", plan_steps=1, initial_encoder=start), _quiet
        )
    stopped = train.train_pass(
        _run(tmp_path, photos, "halfway", max_steps=1, initial_encoder=start), _quiet
    )
    assert stopped["status"] == "stopped"
    with pytest.raises(CorpusRefused, match="its corpus, its lexicon and its initial encoder"):
        train.train_pass(_run(tmp_path, photos, "halfway", max_steps=2), _quiet)


def test_a_fine_tune_refuses_a_start_trained_on_another_lexicons_themes(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    pretrained = _run(tmp_path, bank, "pretrained", plan_steps=1)
    train.train_pass(pretrained, _quiet)
    # A second lexicon's cut of the same population: the same shards, another lexicon.
    other = bank / "lexicon" / "lexico-other"
    shutil.copytree(bank / "lexicon" / LEXICON, other)
    manifest = read_record(other / "lexicon-bank.json")
    write_record(
        other / "lexicon-bank.json",
        {**manifest, "name": "lexico-other", "lexicon_sha256": "f" * 64},
    )
    tune = _run(
        tmp_path,
        bank,
        "tuned",
        lexicon="lexico-other",
        plan_steps=1,
        initial_encoder=pretrained.out,
    )
    with pytest.raises(CorpusRefused, match="another lexicon's themes than lexico-other's"):
        train.train_pass(tune, _quiet)
    assert not tune.out.exists()  # refused before the folder, its lock or its record


def test_a_state_saved_between_the_checks_and_the_lock_is_refused_before_any_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A job of another plan finds no state.pt, and the first job runs and saves its state
    # before the second takes the lock: the second is refused inside the lock, unwritten.
    bank = _bank(tmp_path)
    first = _run(tmp_path, bank, "encoder", max_steps=1)
    second = _run(tmp_path, bank, "encoder", max_steps=1, plan_steps=11, run_id="job-2")
    lock = train.one_job_at_a_time

    @contextmanager
    def the_first_job_runs_first(*args: Any) -> Iterator[None]:
        monkeypatch.setattr(train, "one_job_at_a_time", lock)
        train.train_pass(first, _quiet)
        with lock(*args):
            yield

    monkeypatch.setattr(train, "one_job_at_a_time", the_first_job_runs_first)
    with pytest.raises(CorpusRefused, match="keep its plan"):
        train.train_pass(second, _quiet)
    lines = [json.loads(line) for line in (first.out / "metrics.jsonl").read_text().splitlines()]
    assert [line["run_id"] for line in lines if line["kind"] == "start"] == ["job-1"]
    assert read_record(first.out / "own-encoder.json")["run_id"] == "job-1"


def test_what_needs_no_corpus_is_refused_before_the_corpus_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bank = _bank(tmp_path)
    train.train_pass(_run(tmp_path, bank, "pretrained", plan_steps=1), _quiet)
    train.train_pass(_run(tmp_path, bank, "stopped", max_steps=1), _quiet)
    start = tmp_path / "pretrained"
    write_record(
        start / "own-encoder.json", {**read_record(start / "own-encoder.json"), "status": "stopped"}
    )

    def read_corpus(*_: Any) -> None:
        raise AssertionError("the corpus was read before a refusal that needs none")

    monkeypatch.setattr(train, "read_corpus", read_corpus)
    refusals = [
        (_run(tmp_path, bank, "a", initial_encoder=start), "only a complete training"),
        (_run(tmp_path, bank, "stopped", plan_steps=11), "keep its plan"),
        (_run(tmp_path, bank, "b", members=tmp_path / "nowhere.txt"), "nowhere.txt"),
        (_run(tmp_path, bank, "c", corpus="uniref50", members=None), "holds no UniRef50 sample"),
    ]
    for run, says in refusals:
        with pytest.raises((CorpusRefused, FileNotFoundError), match=says):
            train.train_pass(run, _quiet)
    # The refused sample-like folders were never made: no lock and no folder left behind.
    assert not (tmp_path / "a").exists() and not (tmp_path / "b").exists()
    assert not (tmp_path / "c").exists()


def test_a_fine_tune_needs_a_complete_encoder_and_the_state_that_wrote_it(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    train.train_pass(_run(tmp_path, bank, "sample", measurement=True, max_steps=1), _quiet)
    with pytest.raises(CorpusRefused, match="only a complete training is fine-tuned"):
        train.train_pass(_run(tmp_path, bank, "a", initial_encoder=tmp_path / "sample"), _quiet)
    train.train_pass(_run(tmp_path, bank, "pretrained", plan_steps=1), _quiet)
    train.train_pass(_run(tmp_path, bank, "other", plan_steps=1, seed=3), _quiet)
    shutil.copy(tmp_path / "other" / "state.pt", tmp_path / "pretrained" / "state.pt")
    with pytest.raises(CorpusRefused, match="not the state that wrote its encoder.npz"):
        train.train_pass(_run(tmp_path, bank, "b", initial_encoder=tmp_path / "pretrained"), _quiet)


# ---------------------------------------------------------------- vectors and the bank


def _vectors_run(
    bank: Path, out: Path, sha: str, first: int = 0, last: int = 999
) -> vectors.VectorsRun:
    return vectors.VectorsRun(
        bank=bank,
        lexicon=LEXICON,
        encoder=out,
        encoder_sha256=sha,
        first=first,
        last=last,
        device="cpu",
    )


def test_the_vectors_are_a_bank_the_loader_reads(
    trained: tuple[Path, Path, dict[str, Any]],
) -> None:
    bank, out, record = trained
    sha = record["encoder"]["sha256"]
    done = vectors.vectors_pass(_vectors_run(bank, out, sha))
    manifest = vectors.manifest_pass(bank, LEXICON, out, "builder-revision")
    config = own_encoder.configuration_id(sha)
    assert manifest["status"] == "complete", manifest["refusals"]
    assert done["config_id"] == manifest["config_id"] == str(config)
    assert derive_embedding_config_id(manifest["recipe"]) == config
    assert (
        manifest["model_revision"] == sha and manifest["card"] == "cpu" and manifest["dim"] == 256
    )
    assert manifest["own_encoder"]["over_max_segments"] == 1
    assert manifest["own_encoder"]["max_segments"] == MAX_SEGMENTS
    assert "encoder_sha256" not in manifest["own_encoder"]  # the weights' sha256 is model_revision
    # How the weights came to be, copied from the training record.
    for key in ("plan", "jobs", "held_out_curve", "corpus", "members", "initial_encoder"):
        assert manifest["own_encoder"][key] == record[key], key
    assert manifest["own_encoder"]["jobs"][0]["ended_by"] == "plan"
    sha_manifest = file_sha256(bank / f"bank-{config}.json")
    assert loader.read_bank_manifest(bank, config, sha_manifest)["sequences"] == 40
    loader.check_shards(bank, manifest)
    short, long = loader.descriptors(manifest)
    assert short == f"bank-jepa-segments-{sha[:12]}-cuts-211"
    assert "world-model" in long and "lexico-test" in long and "first 64 segments" in long
    assert f"weights sha256 {sha[:12]}" in long


def test_a_vector_is_the_target_encoders_mean_over_the_first_segments(
    trained: tuple[Path, Path, dict[str, Any]],
) -> None:
    bank, out, record = trained
    sha = record["encoder"]["sha256"]
    vectors.vectors_pass(_vectors_run(bank, out, sha))
    encoder = encoder_from_bytes((out / "encoder.npz").read_bytes())
    cut = checked_lexicon_cut(bank, LEXICON)
    folder = bank / "vectors" / str(own_encoder.configuration_id(sha))
    for shard in sorted(cut.shards):
        corpus = read_corpus(cut, [shard])
        table = pq.read_table(folder / f"shard-{shard:05d}.parquet")
        assert table.column("md5").to_pylist() == corpus.md5
        stored = table.column("vector").combine_chunks().flatten().to_numpy()
        stored = stored.reshape(table.num_rows, -1)
        assert np.array_equal(stored, vectors.encode(encoder, corpus, "cpu").astype(np.float16))
        # Another batching changes nothing but the rounding of the sums.
        one_by_one = vectors.encode(encoder, corpus, "cpu", budget=1).astype(np.float32)
        assert np.allclose(stored.astype(np.float32), one_by_one, atol=2e-2, rtol=1e-2)
    long = read_corpus(cut, sorted(cut.shards), {LONG})
    first = (long.start[:MAX_SEGMENTS], long.end[:MAX_SEGMENTS], long.theme[:MAX_SEGMENTS])
    alone = vectors.Corpus(long.md5, np.array([0, MAX_SEGMENTS]), *first)
    assert len(long.theme) == 70
    assert np.array_equal(
        vectors.encode(encoder, long, "cpu"), vectors.encode(encoder, alone, "cpu")
    )


def test_an_encoder_pretrained_on_uniref50_gives_the_photos_bank(tmp_path: Path) -> None:
    uniref = _uniref_bank(tmp_path / "sample")
    record = train.train_pass(_uniref_run(tmp_path, uniref, "pretrained", plan_steps=1), _quiet)
    photos = _bank(tmp_path / "photos")
    sha = record["encoder"]["sha256"]
    vectors.vectors_pass(_vectors_run(photos, tmp_path / "pretrained", sha))
    manifest = vectors.manifest_pass(photos, LEXICON, tmp_path / "pretrained", "rev")
    assert manifest["status"] == "complete", manifest["refusals"]
    own = manifest["own_encoder"]
    assert own["corpus"]["source"] == "uniref50" and "members" not in own
    assert own["uniref50"]["training"] == record["uniref50"]["training"]
    photos_cut = checked_lexicon_cut(photos, LEXICON).manifest_sha256
    assert own["lexicon"]["bank_manifest_sha256"] == photos_cut
    assert record["lexicon"]["bank_manifest_sha256"] != photos_cut
    _, long = loader.descriptors(manifest)
    assert "The encoder was pretrained on the lexicon lexico-test's cut of 26 UniRef50" in long


def test_an_encoder_of_another_lexicons_themes_gives_no_bank(
    trained: tuple[Path, Path, dict[str, Any]], tmp_path: Path
) -> None:
    _, out, record = trained
    bank = _bank(tmp_path)
    path = bank / "lexicon" / LEXICON / "lexicon-bank.json"
    write_record(path, {**read_record(path), "lexicon_sha256": "f" * 64})
    vectors.vectors_pass(_vectors_run(bank, out, record["encoder"]["sha256"]))
    manifest = vectors.manifest_pass(bank, LEXICON, out, "rev")
    assert manifest["status"] == "refused"
    assert (
        "the encoder was trained on another lexicon's themes than lexico-test's"
        in (manifest["refusals"])
    )


def test_a_pilot_shard_leaves_the_manifest_for_the_last_job(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "encoder", plan_steps=1)
    sha = train.train_pass(run, _quiet)["encoder"]["sha256"]
    args = ["--bank", str(bank), "--lexicon", LEXICON, "--encoder", str(run.out)]
    args += ["--encoder-sha256", sha, "--device", "cpu", "--run-id", "job-2", "--revision", "r"]
    config = own_encoder.configuration_id(sha)
    assert vectors.main([*args, "--first", "0", "--last", "0"]) == 0
    assert not (bank / f"bank-{config}.json").exists()
    assert vectors.main([*args, "--first", "0", "--last", "999"]) == 0
    assert read_record(bank / f"bank-{config}.json")["status"] == "complete"
    wrong = [*args[:6], "--encoder-sha256", "0" * 64, *args[8:], "--first", "0", "--last", "0"]
    assert vectors.main(wrong) == 2


def test_a_cut_that_is_not_its_bank_shard_is_refused(
    trained: tuple[Path, Path, dict[str, Any]], tmp_path: Path
) -> None:
    _, out, record = trained
    bank = _bank(tmp_path)
    folder = bank / "lexicon" / LEXICON
    path = folder / "cut" / "shard-00000.parquet"
    table = pq.read_table(path)
    pq.write_table(table.take(list(reversed(range(table.num_rows)))), path)
    manifest = read_record(folder / "lexicon-bank.json")
    manifest["passes"]["cut"]["shards"][0]["sha256"] = file_sha256(path)
    write_record(folder / "lexicon-bank.json", manifest)
    with pytest.raises(CorpusRefused, match="does not hold bank shard 0"):
        vectors.vectors_pass(_vectors_run(bank, out, record["encoder"]["sha256"], 0, 0))


def test_a_sequence_without_segments_refuses_the_manifest(
    trained: tuple[Path, Path, dict[str, Any]], tmp_path: Path
) -> None:
    _, out, record = trained
    bank = _bank(tmp_path)
    empty = _md5(SEQUENCES["P03"])

    def no_segment_for_one(md5: str, length: int) -> list[tuple[int, int, int]]:
        return [] if md5 == empty else _segments(md5, length)

    write_lexicon_cut(bank, no_segment_for_one)
    sha = record["encoder"]["sha256"]
    vectors.vectors_pass(_vectors_run(bank, out, sha))
    manifest = vectors.manifest_pass(bank, LEXICON, out, "builder-revision")
    assert manifest["status"] == "refused"
    assert any("1 sequences without a segment" in r for r in manifest["refusals"])


def _stage(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(ROOT / "deploy" / "cluster" / "own_encoder_bank.sh"), *args],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_the_stage_refuses_an_unknown_mode_and_a_bank_it_cannot_read(
    trained: tuple[Path, Path, dict[str, Any]], tmp_path: Path
) -> None:
    bank, out, _ = trained
    done = _stage("python3", str(ROOT), str(bank), LEXICON, str(out), "rev", "nothing")
    assert done.returncode == 2 and "REFUSED: unknown mode nothing" in done.stdout
    done = _stage("python3", str(ROOT), str(tmp_path), LEXICON, str(out), "rev", "vectors")
    assert done.returncode == 1 and "MISSING" in done.stdout


def test_the_stage_takes_a_corpus_and_a_pretrained_start(
    trained: tuple[Path, Path, dict[str, Any]], tmp_path: Path
) -> None:
    bank, out, _ = trained
    common = (sys.executable, str(ROOT), str(bank), LEXICON, str(tmp_path / "encoder"), "rev")
    done = _stage(*common, "train", str(tmp_path / "no-list.txt"), "1", "1")
    assert done.returncode == 1 and "MISSING" in done.stdout
    done = _stage(*common, "train", "uniref50", "1", "1", str(tmp_path / "nowhere"))
    assert done.returncode == 1 and "MISSING the pretrained encoder" in done.stdout
    done = _stage(*common, "sample", "uniref50", "1", "1", str(out))
    assert done.returncode == 2 and "holds no UniRef50 sample" in done.stderr
    assert "OWN_ENCODER_SAMPLE_EXIT 2" in done.stdout


# ---------------------------------------------------------------- the platform loads it


@pytest.mark.integration
def test_the_platform_loads_the_bank_under_the_encoders_configuration(
    pg_session: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
    from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
    from tests.test_load_cut_photo import _load, build_photo

    monkeypatch.setattr(
        loader, "store_manifest", lambda _d, cfg, sha: f"memory://{loader.bank_key_for(cfg, sha)}"
    )
    photo, photo_sha = build_photo(tmp_path)
    _load(pg_session, photo, photo_sha)
    bank = tmp_path / "bank"
    prepare_pass([photo], bank, 8)
    write_lexicon_cut(bank, _two_or_more)
    members = tmp_path / "members.txt"
    members.write_text("".join(f"{m}\n" for m in _all_md5s(bank)), encoding="ascii")
    run = train.TrainRun(
        bank=bank,
        lexicon=LEXICON,
        members=members,
        out=tmp_path / "encoder",
        plan_steps=1,
        wall_minutes=5.0,
        device="cpu",
        tokens_per_batch=256,
        revision="r",
        run_id="job-1",
        draw_workers=0,
    )
    record = train.train_pass(run, _quiet)
    sha = record["encoder"]["sha256"]
    vectors.vectors_pass(_vectors_run(bank, run.out, sha))
    manifest = vectors.manifest_pass(bank, LEXICON, run.out, "builder-revision")
    body = own_encoder.configuration(sha, record)
    pg_session.add(EmbeddingConfig(**{k: v for k, v in body.items()}))
    pg_session.commit()
    config = own_encoder.configuration_id(sha)
    payload = {
        "bank_dir": str(bank),
        "embedding_config_id": str(config),
        "manifest_sha256": file_sha256(bank / f"bank-{config}.json"),
    }
    result = loader.LoadEmbeddingBankOperation().execute(
        pg_session, payload, emit=lambda *a, **k: None
    )
    pg_session.commit()
    row = pg_session.execute(select(EmbeddingBank)).scalar_one()
    assert row.status == "loaded" and row.embedding_config_id == config
    assert row.short_name == f"bank-jepa-segments-{sha[:12]}-cuts-211"
    assert result.result["rows_inserted"] == manifest["sequences"] == row.sequences
    count = pg_session.execute(
        select(func.count(SequenceEmbedding.id)).where(
            SequenceEmbedding.embedding_config_id == config
        )
    ).scalar_one()
    assert count == row.sequences


def _all_md5s(bank: Path) -> list[str]:
    return pq.read_table(bank / "sequences.parquet", columns=["md5"]).column("md5").to_pylist()


def _two_or_more(md5: str, length: int) -> list[tuple[int, int, int]]:
    """Two segments or more for every protein, so the photo's few proteins all train."""
    return _segments(md5, length) + [(length, length + 1, 7)]
