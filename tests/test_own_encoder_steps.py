"""The segment encoder's steps (``protea.core.own_encoder.steps``): a plan of steps, drawn ahead.

The schedule is a function of the step; a step's draw is the same whether the
training process or a worker process draws it, and its counts are the ones the
laboratory read back from the card; the update is the laboratory's step, bit for bit
on the CPU; a run stopped and resumed ends with the weights one job would have
written; a resumed job of another plan is refused; a SIGTERM sent to every process of
the job saves the state and the job ends its workers itself; a measured job profiles
its steps. Everything runs on the CPU.
"""

from __future__ import annotations

import gzip
import hashlib
import multiprocessing
import os
import signal
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import torch

from protea.core.own_encoder import steps, train
from protea.core.own_encoder.corpus import Corpus, CorpusRefused
from protea.core.own_encoder.model import (
    THEMES,
    Model,
    build,
    collate,
    draw,
    encoder_bytes,
    masked_segment_loss,
)
from tests.test_own_encoder_bank import _bank, _quiet, _run


def _synthetic(seed: int = 3, proteins: int = 60) -> Corpus:
    """Proteins of 1 to 80 segments with random lengths and themes, as a corpus."""
    rng = np.random.default_rng(seed)
    counts = rng.integers(1, 81, size=proteins)
    offsets = np.concatenate([[0], np.cumsum(counts)]).astype(np.int64)
    lengths = rng.integers(1, 3_000, size=int(counts.sum())).astype(np.int64)
    themes = rng.integers(0, THEMES, size=int(counts.sum())).astype(np.int64)
    md5s = [f"{protein:032x}" for protein in range(proteins)]
    return Corpus(md5s, offsets, np.zeros_like(lengths), lengths, themes)


def _pool(corpus: Corpus) -> np.ndarray:
    return np.flatnonzero(corpus.counts() >= 2)


# ---------------------------------------------------------------- the schedule


def test_the_schedule_is_a_function_of_the_step() -> None:
    plan = 1_000
    pairs = [steps.step_schedule(5e-4, step, plan) for step in range(plan + 1)]
    rates, momenta = [rate for rate, _ in pairs], [momentum for _, momentum in pairs]
    assert rates[0] == 0.0 and rates[30] == pytest.approx(5e-4)  # the warm-up: 3 % of the plan
    assert all(a < b for a, b in zip(rates[:30], rates[1:31], strict=True))
    assert all(a >= b for a, b in zip(rates[30:], rates[31:], strict=False))
    assert rates[plan] == pytest.approx(5e-6) and momenta[0] == pytest.approx(0.996)
    assert all(a <= b for a, b in zip(momenta, momenta[1:], strict=False))
    assert momenta[plan] == pytest.approx(1.0)
    assert steps.step_schedule(5e-4, plan + 7, plan) == steps.step_schedule(5e-4, plan, plan)
    assert steps.step_schedule(5e-4, 250, plan) == steps.schedule(5e-4, 0.25)


def test_each_training_step_takes_the_schedule_of_its_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bank = _bank(tmp_path)
    taken: list[tuple[float, float]] = []
    step = train._step

    def recorded(*args: Any) -> dict[str, Any]:
        record = step(*args)
        taken.append((record["lr"], record["momentum"]))
        return record

    monkeypatch.setattr(train, "_step", recorded)
    record = train.train_pass(_run(tmp_path, bank, "encoder", plan_steps=6, max_steps=4), _quiet)
    assert taken == [steps.step_schedule(5e-4, k, 6) for k in range(4)]
    assert record["plan"]["plan_steps"] == 6 and "plan_minutes" not in record["plan"]


# ---------------------------------------------------------------- the draws


@pytest.mark.parametrize("workers", [0, 2])
def test_a_step_draws_the_same_batches_whichever_process_draws_it(workers: int) -> None:
    corpus = _synthetic()
    pool = _pool(corpus)
    before = set(multiprocessing.active_children())
    drawn = list(steps.drawn_steps(steps.StepDraws(corpus, pool, 5, 512), 3, 9, workers))
    assert [d.step for d in drawn] == list(range(3, 9))
    for step in drawn:
        groups = draw(corpus.segments, pool, np.random.default_rng([5, step.step]), 512)
        assert len(step.batches) == len(groups) > 0
        for arrays, group, tokens, hidden in zip(
            step.batches, groups, step.tokens, step.hidden, strict=True
        ):
            batch = collate(group, "cpu")  # what the laboratory's step put on its card
            moved = steps.on_card(arrays, "cpu")
            assert list(moved) == list(batch)
            assert all(
                torch.equal(moved[k], v) and moved[k].dtype == v.dtype for k, v in batch.items()
            )
            assert tokens == int((~batch["padding"]).sum())
            assert hidden == int((batch["hidden"] & ~batch["padding"]).sum())
    assert set(multiprocessing.active_children()) == before  # the workers ended with their steps


# ---------------------------------------------------------------- the update


def _laboratory_step(
    model: Model, optimizer: torch.optim.Optimizer, groups: list[Any], schedule: tuple[float, float]
) -> float:
    """A step as the laboratory's loop took it, as this stage took it before its plan was in steps."""
    rate, momentum = schedule
    for group in optimizer.param_groups:
        group["lr"] = rate
    batches = [collate(g, "cpu") for g in groups]
    optimizer.zero_grad(set_to_none=True)
    counts = [int((b["hidden"] & ~b["padding"]).sum()) for b in batches]
    loss = 0.0
    for batch, count in zip(batches, counts, strict=True):
        if count:
            value = masked_segment_loss(model, batch) * (count / max(sum(counts), 1))
            value.backward()
            loss += float(value.detach())
    torch.nn.utils.clip_grad_norm_(model.trained_parameters(), steps.CLIP)
    optimizer.step()
    with torch.no_grad():
        for target, context in zip(
            model.target.parameters(), model.encoder.parameters(), strict=True
        ):
            target.mul_(momentum).add_(context.detach(), alpha=1 - momentum)
    return loss


def _tensors(model: Model) -> dict[str, torch.Tensor]:
    modules = {"encoder": model.encoder, "predictor": model.predictor, "target": model.target}
    return {f"{n}.{k}": v for n, m in modules.items() for k, v in m.state_dict().items()}


def test_the_update_is_the_laboratorys_step_bit_for_bit() -> None:
    corpus = _synthetic()
    pool = _pool(corpus)
    draws = steps.StepDraws(corpus, pool, 0, 256)
    laboratory, stage = build(0), build(0)
    lab_optimizer, stage_optimizer = steps.adamw(laboratory, 5e-4), steps.adamw(stage, 5e-4)
    for step in range(3):
        schedule = steps.step_schedule(5e-4, step + 1, 10)  # a rate above 0 from the first
        groups = draw(corpus.segments, pool, np.random.default_rng([0, step]), 256)
        expected = _laboratory_step(laboratory, lab_optimizer, groups, schedule)
        loss = steps.update(stage, stage_optimizer, draws[step], schedule, "cpu")
        assert float(loss) == expected
    lab, got = _tensors(laboratory), _tensors(stage)
    assert list(lab) == list(got) and all(torch.equal(lab[k], got[k]) for k in lab)
    start = hashlib.sha256(encoder_bytes(build(0).target)).hexdigest()
    assert hashlib.sha256(encoder_bytes(stage.target)).hexdigest() != start  # it trained


# ---------------------------------------------------------------- jobs: resume, refusals, signals


def _state(folder: Path) -> dict[str, Any]:
    return torch.load(folder / "state.pt", map_location="cpu", weights_only=False)


def test_a_run_stopped_and_resumed_ends_with_the_weights_of_one_job(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    whole = train.train_pass(_run(tmp_path, bank, "whole", plan_steps=4, draw_workers=2), _quiet)
    first = train.train_pass(_run(tmp_path, bank, "halves", plan_steps=4, max_steps=2), _quiet)
    assert first["status"] == "stopped" and first["progress"]["steps"] == 2
    second = train.train_pass(_run(tmp_path, bank, "halves", plan_steps=4, run_id="job-2"), _quiet)
    assert whole["status"] == second["status"] == "complete"
    assert whole["encoder"]["sha256"] == second["encoder"]["sha256"]
    assert whole["progress"]["tokens"] == second["progress"]["tokens"]
    one, two = _state(tmp_path / "whole"), _state(tmp_path / "halves")
    for part in ("encoder", "predictor", "target"):
        assert all(torch.equal(one[part][k], two[part][k]) for k in one[part])
    moments = zip(
        one["optimizer"]["state"].values(), two["optimizer"]["state"].values(), strict=True
    )
    assert all(torch.equal(a[k], b[k]) for a, b in moments for k in a)
    curve = {point["step"]: point["loss"] for point in second["held_out_curve"]}
    assert sorted(curve) == [0, 2, 4] and curve[4] == whole["held_out_curve"][-1]["loss"]
    job = whole["jobs"][0]
    assert job["draw_workers"] == 2 and job["draw_wait_seconds"] >= 0
    assert [j["draw_workers"] for j in second["jobs"]] == [0, 0]


def test_a_resumed_job_keeps_the_plan_and_every_setting_that_decides_the_weights(
    tmp_path: Path,
) -> None:
    bank = _bank(tmp_path)
    train.train_pass(_run(tmp_path, bank, "encoder", max_steps=1), _quiet)
    for changed in ({"plan_steps": 11}, {"learning_rate": 1e-3}, {"tokens_per_batch": 512}):
        with pytest.raises(CorpusRefused, match="keep its plan"):
            train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2, **changed), _quiet)
    # How fast a job goes and how often it measures are not the plan.
    paced = {"draw_workers": 2, "eval_minutes": 1.0, "run_id": "job-2"}
    resumed = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2, **paced), _quiet)
    assert resumed["progress"]["steps"] == 2
    for wrong, says in (({"plan_steps": 0}, "a step or more"), ({"draw_workers": -1}, "negative")):
        with pytest.raises(CorpusRefused, match=says):
            train.train_pass(_run(tmp_path, bank, "other", **wrong), _quiet)
    assert not (tmp_path / "other").exists()


def test_a_sigterm_to_every_process_of_the_job_saves_the_state_and_the_job_ends_its_workers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bank = _bank(tmp_path)
    before = set(multiprocessing.active_children())
    signalled: list[int] = []
    step = train._step

    def step_then_sigterm_to_all(*args: Any) -> dict[str, Any]:
        record = step(*args)
        workers = [c.pid for c in set(multiprocessing.active_children()) - before]
        for pid in [os.getpid(), *workers]:
            assert pid is not None
            os.kill(pid, signal.SIGTERM)
            signalled.append(pid)
        return record

    monkeypatch.setattr(train, "_step", step_then_sigterm_to_all)
    record = train.train_pass(_run(tmp_path, bank, "encoder", draw_workers=2), _quiet)
    assert record["status"] == "stopped" and record["jobs"][-1]["ended_by"] == "signal"
    assert record["progress"]["steps"] == 1 and len(signalled) == 3  # itself and two workers
    assert set(multiprocessing.active_children()) == before
    assert _state(tmp_path / "encoder")["progress"]["step"] == 1
    monkeypatch.undo()
    again = train.train_pass(_run(tmp_path, bank, "encoder", max_steps=2, run_id="job-2"), _quiet)
    assert again["progress"]["steps"] == 2


# ---------------------------------------------------------------- the profile


def test_a_measured_job_profiles_its_steps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bank = _bank(tmp_path)
    monkeypatch.setattr(steps, "PROFILE_AFTER", 1)
    run = _run(tmp_path, bank, "sample", measurement=True, max_steps=5, profile_steps=2)
    profile = train.train_pass(run, _quiet)["profile"]
    assert profile["steps"] == 2 and profile["first_step"] == 2
    assert profile["wall_ms_per_step"] > 0 and profile["card_ms_per_step"] is None
    assert "Self CPU" in (run.out / profile["table"]).read_text(encoding="utf-8")
    with gzip.open(run.out / profile["trace"], "rt", encoding="utf-8") as trace:
        assert "traceEvents" in trace.read()
    with pytest.raises(CorpusRefused, match="only a measured job"):
        train.train_pass(_run(tmp_path, bank, "encoder", profile_steps=2), _quiet)
