"""The world model's staged fit: optimisers, schedules, validation, checkpoints and exact resume.

Ported from the laboratory's ``world_fit`` and ``world_validate`` (``fit/world_loop.py``, with
``param_groups`` from ``fit/loop.py``, sf-jepa ``e2ea695``), with the same arithmetic and draws:

- each stage (:mod:`~protea.core.world_model.stages`) has its own AdamW (decay on the weights,
  none on biases, embeddings and layer norms) and one-cycle schedule over its bound, and trains
  only its parts; each optimiser step averages ``accumulation`` micro-batches, the builder's
  batches ``g * accumulation`` to ``g * accumulation + accumulation - 1`` of global step g;
- the losses' draws use a generator seeded by (seed + :data:`LOSS_SEED`, cut, micro-batch), so a
  step is a pure function of its number; with the sequence regulariser the step's loss is
  ``w * regulariser + (1 - w) * weighted losses``; gradients are clipped to norm 1;
- every ``validate_every`` steps and at a stage's end :func:`validate` scores the fixed
  validation set (every component on its own, the effective rank of z and of the slots, the
  slots' mean pairwise cosine and the collapse alarm) and :func:`stage_scalars` adds the
  stages' derived criteria;
- ``last.pt`` holds the model, the optimiser, the schedule, the stage, the step, the best values
  and the random states, written atomically; a resumed fit is the uninterrupted one, and a
  checkpoint of another configuration is refused.

The selection follows block design 3.4. Each stage's schedule spans its bound in every fit. A
stage without a chosen length keeps the weights of the step
:data:`~protea.core.world_model.stages.SELECTION_RULE` chooses on its criterion
(``best-<stage>.pt``, the step :func:`~protea.core.world_model.stages.chosen_steps` reads from
the log) and the next stage starts from them (``continue_from_choice``); with ``patience`` it
ends early there. A stage with a chosen length (``stop_at``) runs to it and keeps the weights
there, so a fit whose every stage has its length needs no validation set (the full model).
``model.pt`` holds the last stage's chosen weights: at its ``stop_at``, or at its argmin. The
laboratory's fit kept a new best only below the previous one by 1e-4, started each stage from
the previous stage's last weights and copied the last stage's best to ``model.pt``; its port
check passes ``continue_from_choice=False`` and the laboratory's criteria.

Metrics go to a :class:`MetricsSink` as ``<stage>/<name>``.
"""

from __future__ import annotations

import hashlib
import json
import math
import shutil
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol

import numpy as np
import torch
from torch import nn

from protea.core.world_model.examples.batches import make_generator, seed_for
from protea.core.world_model.fusion import TokenBatch
from protea.core.world_model.losses import (
    chunked_gaussianity,
    effective_rank,
    mean_pairwise_cosine,
)
from protea.core.world_model.network import KIND_NAMES, LossDraws, WorldModel
from protea.core.world_model.stages import (
    MASKED_CRITERION,
    SELECTION_RULE,
    SETS_CRITERION,
    Stage,
)

#: The loss draws' stream, apart from the examples'.
LOSS_SEED = 7_919
#: Rows of z and of the slots kept for the effective rank at validation.
RANK_ROWS = 8192
#: The collapse alarm: the slots' mean pairwise cosine above, or their effective rank below.
ALARM_MEAN_COSINE = 0.95
ALARM_EFFECTIVE_RANK = 32.0
#: Statistics summed, not averaged, and so left out of validation.
COUNT_STATISTICS = ("decoding_positives", "decoding_negatives")


class MetricsSink(Protocol):
    def log_metrics(self, metrics: Mapping[str, float], step: int) -> None: ...

    def log_params(self, params: Mapping[str, Any]) -> None: ...


class BatchSource(Protocol):
    device: torch.device

    def batch(self, step: int) -> TokenBatch: ...


@dataclass(frozen=True)
class FitConfig:
    """The fit's settings (the laboratory's ``WorldFitConfig``).

    ``continue_from_choice``: each stage after the first starts from the previous stage's
    chosen weights (block design 3.4); False starts it from the previous stage's last weights,
    as the laboratory's fit did. ``patience``: validations without a new smallest criterion
    that end a stage early, at its chosen weights (None: off; refused beside a ``stop_at``).
    """

    batch: int = 512
    weight_decay: float = 1e-4
    pct_start: float = 0.05
    clip: float = 1.0
    bf16: bool = True
    sequence_regulariser_weight: float = 0.05
    regulariser_chunk: int = 512
    validate_every: int = 1_000
    log_every: int = 50
    checkpoint_every: int = 1_000
    accumulation: int = 1
    patience: int | None = None
    continue_from_choice: bool = True
    term_validation_draws: int = 4
    seed: int = 0
    max_steps: int | None = None


class ValidationBatches(Protocol):
    """A fixed validation set as a fit reads it: its length and its batches, in order (a list,
    or :class:`~protea.core.world_model.examples.batches.ValidationSet`, which rebuilds each
    batch from its seed when read)."""

    def __len__(self) -> int: ...

    def __iter__(self) -> Iterator[TokenBatch]: ...


@dataclass
class FitPlan:
    """What a fit reads: the stages, the batches, the fixed validation set and the cut.

    ``validation`` None: no validation set, for a fit whose every stage has its length (a fold
    or the full model). ``identity``: what the checkpoints are bound to beside the
    configurations (the export's digest, the fold); ``kind_weights``: the calibrated kind shares
    that weigh the decoding loss per kind in the criterion ``decoding_by_kind``, by kind name
    (None: the batch source's configured shares).
    """

    stages: Sequence[Stage]
    source: BatchSource
    validation: ValidationBatches | None
    cut: int
    identity: Mapping[str, Any] = field(default_factory=dict)
    kind_weights: Mapping[str, float] | None = None
    resume: bool = True


def parameter_groups(model: nn.Module, weight_decay: float) -> list[dict]:
    """AdamW groups: decay on weights, none on biases, embeddings and layer norms."""
    no_decay: set[int] = set()
    for module in model.modules():
        if isinstance(module, (nn.Embedding, nn.LayerNorm)):
            no_decay.update(id(p) for p in module.parameters(recurse=False))
    decay: list[nn.Parameter] = []
    rest: list[nn.Parameter] = []
    for p in model.parameters():
        if not p.requires_grad:
            continue
        (rest if id(p) in no_decay or p.ndim < 2 else decay).append(p)
    return [
        {"params": decay, "weight_decay": float(weight_decay)},
        {"params": rest, "weight_decay": 0.0},
    ]


def active_losses(stage: Stage, model: WorldModel) -> tuple[str, ...]:
    use = tuple(stage.losses)
    if model.cfg.centroid_loss_weight > 0 and "decoding" in use:
        use += ("centroid",)
    return use


def needs_trunk(use: Sequence[str]) -> bool:
    return any(k in use for k in ("decoding", "latent", "centroid", "readback"))


def canonical_sha256(value: Any) -> str:
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode()).hexdigest()


class _Averages:
    def __init__(self) -> None:
        self.sums: dict[str, list[float]] = {}

    def add(self, name: str, value: float, weight: float) -> None:
        if math.isfinite(value):
            s = self.sums.setdefault(name, [0.0, 0.0])
            s[0] += value * weight
            s[1] += weight

    def means(self) -> dict[str, float]:
        return {k: s / w for k, (s, w) in self.sums.items() if w > 0}


def _collapse(z: list[torch.Tensor], slots: list[torch.Tensor]) -> dict[str, float]:
    res = {"effective_rank_z": effective_rank(torch.cat(z))}
    s = torch.cat(slots)
    res["effective_rank_slots"] = effective_rank(s.reshape(-1, s.shape[-1]))
    cos = [mean_pairwise_cosine(s[:, a].reshape(len(s), -1)) for a in range(s.shape[1])]
    res["slots_mean_cosine"] = float(np.mean(cos)) if all(np.isfinite(cos)) else float("nan")
    alarm = (
        res["slots_mean_cosine"] > ALARM_MEAN_COSINE
        or res["effective_rank_slots"] < ALARM_EFFECTIVE_RANK
    )
    res["alarm"] = float(bool(alarm))
    return res


@torch.no_grad()
def validate(
    model: WorldModel,
    validation: ValidationBatches | None,
    use: Sequence[str],
    seed: int = 0,
    term_draws: int = 4,
) -> dict[str, float]:
    """Every component's validation figure on fixed draws: the same set gives the same figures."""
    was = model.training
    model.eval()
    device = next(model.parameters()).device
    averages, zs, slots, kept = _Averages(), [], [], 0
    with_batches = validation is not None and any(k != "term_codec" for k in use)
    batches: list[TokenBatch | None] = (
        list(validation) if validation is not None and with_batches else [None] * term_draws
    )
    for i, batch in enumerate(batches):
        generator = make_generator(device, seed_for(seed + LOSS_SEED, 0, i))
        output = model(batch) if batch is not None and needs_trunk(use) else None
        draws = LossDraws(tuple(use), generator, i, True)
        parts, stats = model.losses(batch, output, draws)
        w = float(batch.size) if batch is not None else 1.0
        for k, v in parts.items():
            averages.add(k, float(v), w)
        for k, v in stats.items():
            if k in COUNT_STATISTICS or k.startswith("decoding_count_"):
                continue
            averages.add(k, float(v), w)
        if output is not None and batch is not None and kept < RANK_ROWS:
            take = min(batch.size, RANK_ROWS - kept)
            zs.append(output.fusion.z[:take].float())
            slots.append(output.slots[:take].float())
            kept += take
    res = averages.means()
    if zs:
        res.update(_collapse(zs, slots))
    model.train(was)
    return res


def by_kind(figures: Mapping[str, float], weights: Mapping[str, float]) -> float:
    """The decoding loss per kind weighed by the kinds' shares (over the kinds validated)."""
    pairs = [
        (w, figures[f"decoding_loss_{k}"])
        for k, w in weights.items()
        if f"decoding_loss_{k}" in figures
    ]
    total = sum(w for w, _ in pairs)
    return sum(w * v for w, v in pairs) / total if total > 0 else float("nan")


def stage_scalars(
    figures: Mapping[str, float], model: WorldModel, kind_weights: Mapping[str, float] | None
) -> dict[str, float]:
    """The stages' derived criteria from one validation's figures (block design 3.4): the
    reconstruction and term codec losses under their training weights, and the decoding loss per
    kind weighed by the kind shares, each where its figures were validated."""
    out, weight = {}, model.cfg.weight
    if "reconstruction" in figures and "term_codec" in figures:
        out[SETS_CRITERION] = (
            weight("reconstruction") * figures["reconstruction"]
            + weight("term_codec") * figures["term_codec"]
        )
    if kind_weights and any(f"decoding_loss_{k}" in figures for k in kind_weights):
        out[MASKED_CRITERION] = by_kind(figures, kind_weights)
    return out


def configured_kind_weights(source: BatchSource) -> dict[str, float] | None:
    """The batch source's configured kind shares by kind name, None when it holds none."""
    shares = getattr(getattr(source, "config", None), "shares", None)
    if shares is None:
        return None
    return {name: float(w) for (name, _), w in zip(KIND_NAMES, shares, strict=True)}


def _random_state() -> dict:
    out: dict[str, torch.Tensor | list[torch.Tensor]] = {"torch": torch.get_rng_state()}
    if torch.cuda.is_available():
        out["cuda"] = torch.cuda.get_rng_state_all()
    return out


def _set_random_state(state: dict) -> None:
    torch.set_rng_state(state["torch"].cpu())
    if "cuda" in state and torch.cuda.is_available():
        torch.cuda.set_rng_state_all([s.cpu() for s in state["cuda"]])


def _save(path: Path, obj: dict) -> None:
    tmp = path.with_name(path.name + ".part")
    torch.save(obj, tmp)
    tmp.replace(path)


def _write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")


@dataclass
class _Run:
    """The fit's mutable state between stages, saved in ``last.pt``."""

    model: WorldModel
    plan: FitPlan
    config: FitConfig
    sink: MetricsSink
    out_dir: Path
    state: dict
    meta_sha256: str
    offsets: list[int]
    ran: int = 0
    stopped: str = "stages"
    started: float = field(default_factory=time.monotonic)
    seconds_before: float = 0.0
    checkpoint_in: dict | None = None
    kind_weights: dict[str, float] | None = None

    @property
    def device(self) -> torch.device:
        return self.plan.source.device

    def checkpoint(self, stage_index: int, step: int, optimisers: tuple | None) -> None:
        self.state.update(
            stage=stage_index,
            stage_step=step,
            seconds=self.seconds_before + (time.monotonic() - self.started),
        )
        optimiser, schedule = optimisers if optimisers else (None, None)
        _save(
            self.out_dir / "ckpt" / "last.pt",
            {
                "model": self.model.state_dict(),
                "optimiser": optimiser.state_dict() if optimiser else None,
                "schedule": schedule.state_dict() if schedule else None,
                "state": self.state,
                "random": _random_state(),
            },
        )


def _checked_plan(plan: FitPlan, config: FitConfig) -> dict[str, float] | None:
    """Refuse a plan the fit cannot run; the kind shares its criteria weigh (None without a
    validation set)."""
    source_config = getattr(plan.source, "config", None)
    if source_config is not None and source_config.batch != config.batch:
        raise ValueError(f"the batches hold {source_config.batch} examples, the fit {config.batch}")
    empty = [s.name for s in plan.stages if s.last_step < 1]
    if empty:
        raise ValueError(f"the stages {empty} run no step")
    lengths = [s.stop_at is not None for s in plan.stages]
    if plan.validation is None and not all(lengths):
        raise ValueError("a fit without a validation set needs every stage's length (stop_at)")
    if plan.validation is not None and len(plan.validation) == 0:
        raise ValueError("the validation set is empty")
    if config.patience is not None and any(lengths):
        raise ValueError("patience chooses a stage's length; a stage with stop_at runs to it")
    if plan.validation is None:
        return None
    if plan.kind_weights is not None:
        return dict(plan.kind_weights)
    kind_weights = configured_kind_weights(plan.source)
    if kind_weights is None and any(s.criterion == MASKED_CRITERION for s in plan.stages):
        raise ValueError(
            f"the criterion {MASKED_CRITERION} needs the calibrated kind shares; the plan and "
            "its batch source hold none"
        )
    return kind_weights


def _start(
    model: WorldModel, plan: FitPlan, config: FitConfig, sink: MetricsSink, out_dir: Path
) -> _Run:
    kind_weights = _checked_plan(plan, config)
    (out_dir / "ckpt").mkdir(parents=True, exist_ok=True)
    model.to(plan.source.device)
    meta = {
        "fit": asdict(config) | {"max_steps": None},
        "stages": [asdict(s) for s in plan.stages],
        "model": asdict(model.cfg),
        "fusion": asdict(model.fusion.cfg),
        "identity": dict(plan.identity),
        "validation": plan.validation is not None,
        "kind_weights": kind_weights,
        "selection_rule": SELECTION_RULE,
    }
    meta_sha = canonical_sha256(meta)
    state: dict[str, Any] = {
        "stage": 0,
        "stage_step": 0,
        "best": {},
        "log": [],
        "meta_sha256": meta_sha,
        "seconds": 0.0,
    }
    state |= {"bad": {}, "early_stopped": {}, "chosen": {}}
    last = out_dir / "ckpt" / "last.pt"
    checkpoint = None
    if plan.resume and last.exists():
        checkpoint = torch.load(last, map_location=plan.source.device, weights_only=False)
        if checkpoint["state"]["meta_sha256"] != meta_sha:
            raise ValueError(
                f"{last} was written by another configuration; move it away to start over"
            )
        model.load_state_dict(checkpoint["model"])
        state = checkpoint["state"]
        _set_random_state(checkpoint["random"])
    elif last.exists():
        last.unlink()
    offsets = np.concatenate([[0], np.cumsum([s.steps for s in plan.stages])]).astype(int).tolist()
    _write_json(out_dir / "config.json", meta)
    sink.log_params({"meta_sha256": meta_sha, "parameters": model.n_params()})
    run = _Run(model, plan, config, sink, out_dir, state, meta_sha, offsets)
    run.seconds_before, run.checkpoint_in = float(state["seconds"]), checkpoint
    run.kind_weights = kind_weights
    return run


def _optimisers(run: _Run, index: int, stage: Stage) -> tuple:
    for name, part in run.model.parts().items():
        part.requires_grad_(name in stage.train)
    groups = parameter_groups(run.model, run.config.weight_decay)
    optimiser = torch.optim.AdamW(groups, lr=stage.lr, weight_decay=run.config.weight_decay)
    schedule = torch.optim.lr_scheduler.OneCycleLR(
        optimiser, max_lr=stage.lr, total_steps=max(stage.steps, 1), pct_start=run.config.pct_start
    )
    checkpoint = run.checkpoint_in
    if (
        checkpoint is not None
        and checkpoint["state"]["stage"] == index
        and checkpoint["optimiser"] is not None
    ):
        optimiser.load_state_dict(checkpoint["optimiser"])
        schedule.load_state_dict(checkpoint["schedule"])
    run.checkpoint_in = None
    return optimiser, schedule


def _step(run: _Run, stage: Stage, global_step: int, use: tuple[str, ...]) -> dict[str, float]:
    """One optimiser step's micro-batches, forward and backward: the mean losses."""
    config, model, device = run.config, run.model, run.device
    autocast = config.bf16 and device.type == "cuda"
    means: dict[str, float] = {}
    for j in range(config.accumulation):
        micro = global_step * config.accumulation + j
        batch = run.plan.source.batch(micro) if stage.batches else None
        generator = make_generator(device, seed_for(config.seed + LOSS_SEED, run.plan.cut, micro))
        with torch.autocast(device_type=device.type, dtype=torch.bfloat16, enabled=autocast):
            output = model(batch) if batch is not None and needs_trunk(use) else None
            parts, _ = model.losses(batch, output, LossDraws(use, generator, micro))
            loss = model.total(parts)
            w = config.sequence_regulariser_weight
            if stage.sequence_regulariser and output is not None and w > 0:
                regulariser = chunked_gaussianity(
                    output.fusion.z.float(), micro, config.regulariser_chunk
                )
                loss = w * regulariser + (1 - w) * loss
                parts["sequence_regulariser"] = regulariser
        if not torch.isfinite(loss):
            values = {n: float(v) for n, v in parts.items()}
            raise FloatingPointError(
                f"non-finite loss at {stage.name}, micro-batch {micro}: {values}"
            )
        (loss / config.accumulation).backward()
        for name, value in parts.items():
            means[name] = means.get(name, 0.0) + float(value.detach()) / config.accumulation
        means["loss"] = means.get("loss", 0.0) + float(loss.detach()) / config.accumulation
    return means


def _keep_best(run: _Run, stage: Stage, figures: dict[str, float], steps: tuple[int, int]) -> bool:
    """Record a validation under :data:`SELECTION_RULE` (a new smallest criterion keeps its
    weights, a tie keeps the earlier); True when the stage stops early (its best weights
    loaded)."""
    k, g = steps
    criterion = figures.get(stage.criterion, float("nan"))
    if not math.isfinite(criterion):
        raise FloatingPointError(
            f"the criterion {stage.criterion} is {criterion} at {stage.name} step {k}"
        )
    best, ckdir = run.state["best"].get(stage.name), run.out_dir / "ckpt"
    if best is None or criterion < best["value"]:
        run.state["best"][stage.name] = {
            "value": criterion,
            "stage_step": k,
            "step": g,
            "criterion": stage.criterion,
        }
        _save(
            ckdir / f"best-{stage.name}.pt",
            {
                "model": run.model.state_dict(),
                "step": g,
                "value": criterion,
                "meta_sha256": run.meta_sha256,
            },
        )
        run.state["bad"][stage.name] = 0
        return False
    run.state["bad"][stage.name] = run.state["bad"].get(stage.name, 0) + 1
    if run.config.patience is None or run.state["bad"][stage.name] < run.config.patience:
        return False
    run.state["early_stopped"][stage.name] = {"stage_step": k, "step": g}
    best_file = torch.load(
        ckdir / f"best-{stage.name}.pt", map_location=run.device, weights_only=False
    )
    run.model.load_state_dict(best_file["model"])
    return True


def _validation(run: _Run, stage: Stage, use: tuple[str, ...], steps: tuple[int, int]) -> bool:
    k, g = steps
    figures = validate(
        run.model, run.plan.validation, use, run.config.seed, run.config.term_validation_draws
    )
    figures |= stage_scalars(figures, run.model, run.kind_weights)
    run.state["log"].append({"stage": stage.name, "stage_step": k, "step": g, **figures})
    run.sink.log_metrics(
        {f"{stage.name}/validation_{n}": x for n, x in figures.items() if math.isfinite(x)}, g
    )
    return _keep_best(run, stage, figures, steps)


def _stage(run: _Run, index: int, stage: Stage) -> bool:
    """Run one stage from its saved step; False when ``max_steps`` stopped the call."""
    use = active_losses(stage, run.model)
    optimisers = _optimisers(run, index, stage)
    optimiser, schedule = optimisers
    config, k = run.config, run.state["stage_step"]
    for k in range(run.state["stage_step"], stage.last_step):
        if config.max_steps is not None and run.ran >= config.max_steps:
            run.stopped = "max_steps"
            run.checkpoint(index, k, optimisers)
            return False
        g = run.offsets[index] + k
        run.model.train()
        optimiser.zero_grad(set_to_none=True)
        means = _step(run, stage, g, use)
        trained = [p for p in run.model.parameters() if p.requires_grad]
        means["gradient_norm"] = float(torch.nn.utils.clip_grad_norm_(trained, config.clip))
        optimiser.step()
        schedule.step()
        run.ran += 1
        if (k + 1) % config.log_every == 0 or k + 1 == stage.last_step:
            means["learning_rate"] = schedule.get_last_lr()[0]
            metrics = {f"{stage.name}/train_{n}": v for n, v in means.items() if math.isfinite(v)}
            run.sink.log_metrics(metrics, g + 1)
        validating = run.plan.validation is not None
        if validating and ((k + 1) % config.validate_every == 0 or k + 1 == stage.last_step):
            if _validation(run, stage, use, (k + 1, g + 1)):
                break
        if (k + 1) % config.checkpoint_every == 0:
            run.checkpoint(index, k + 1, optimisers)
    _choose(run, index, stage)
    run.checkpoint(index + 1, 0, None)
    return True


def _choose(run: _Run, index: int, stage: Stage) -> None:
    """Record the stage's chosen step and, without a ``stop_at``, go on from its weights."""
    if stage.stop_at is not None:
        k, rule = stage.last_step, "stop_at"
    else:
        best = run.state["best"][stage.name]
        k, rule = int(best["stage_step"]), "argmin"
        if run.config.continue_from_choice:
            kept = torch.load(
                run.out_dir / "ckpt" / f"best-{stage.name}.pt",
                map_location=run.device,
                weights_only=False,
            )
            run.model.load_state_dict(kept["model"])
    run.state["chosen"][stage.name] = {
        "stage_step": k,
        "step": run.offsets[index] + k,
        "rule": rule,
        "at_bound": k == stage.steps,
    }


def fit(
    model: WorldModel,
    plan: FitPlan,
    config: FitConfig,
    sink: MetricsSink,
    out_dir: Path,
) -> dict:
    """Train ``model`` through the plan's stages; the summary is also ``world_fit.json``."""
    out_dir = Path(out_dir)
    run = _start(model, plan, config, sink, out_dir)
    for index in range(run.state["stage"], len(plan.stages)):
        if not _stage(run, index, plan.stages[index]):
            break
    done = run.state["stage"] >= len(plan.stages)
    final = plan.stages[-1] if plan.stages else None
    model_from = None
    if done and final is not None:
        model_from = {"stage": final.name, **run.state["chosen"][final.name]}
        if final.stop_at is None:
            shutil.copyfile(out_dir / "ckpt" / f"best-{final.name}.pt", out_dir / "model.pt")
        else:
            kept = {"model": run.model.state_dict(), "meta_sha256": run.meta_sha256}
            _save(out_dir / "model.pt", kept | model_from)
    summary = {
        "done": done,
        "stopped": run.stopped,
        "steps_this_call": run.ran,
        "stage": run.state["stage"],
        "stage_step": run.state["stage_step"],
        "selection_rule": SELECTION_RULE,
        "kind_weights": run.kind_weights,
        "early_stopped": run.state["early_stopped"],
        "best": run.state["best"],
        "chosen": run.state["chosen"],
        "model_from": model_from,
        "seconds": round(run.state["seconds"], 1),
        "meta_sha256": run.meta_sha256,
        "log": run.state["log"],
    }
    _write_json(out_dir / "world_fit.json", summary)
    return summary


class NullSink:
    """A sink that keeps the metrics in memory (tests, the port check)."""

    def __init__(self) -> None:
        self.metrics: list[tuple[int, dict[str, float]]] = []
        self.params: dict[str, Any] = {}

    def log_metrics(self, metrics: Mapping[str, float], step: int) -> None:
        self.metrics.append((int(step), dict(metrics)))

    def log_params(self, params: Mapping[str, Any]) -> None:
        self.params.update(params)


__all__ = [
    "ALARM_EFFECTIVE_RANK",
    "ALARM_MEAN_COSINE",
    "LOSS_SEED",
    "RANK_ROWS",
    "BatchSource",
    "FitConfig",
    "FitPlan",
    "MetricsSink",
    "NullSink",
    "active_losses",
    "by_kind",
    "canonical_sha256",
    "configured_kind_weights",
    "fit",
    "needs_trunk",
    "parameter_groups",
    "stage_scalars",
    "validate",
]
