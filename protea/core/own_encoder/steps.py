"""One training step of the segment encoder: its schedule, its draw, its update, its profile.

The laboratory built each step in the training process, protein by protein, while
the card waited, and ran its schedules on the seconds its steps had taken, which no
record can replay. Here:

- **The schedule is a function of the step.** The learning rate rises over the first
  3 % of the planned steps and falls by a cosine to 1 % of its peak; the target
  encoder's momentum rises from 0.996 to 1 over the plan: the laboratory's shapes, on
  steps instead of seconds, so the weights of any step are regenerated from the plan,
  the seed and the data.
- **The draws come ahead.** Step ``s`` draws from a generator seeded by (seed, s), so
  any process draws it identically: worker processes, forked so that they share the
  corpus with the training process, draw and pad the coming steps' micro-batches while
  the card trains on the current one, and count each micro-batch's tokens and hidden
  tokens from its items.
- **The update waits for the card only where the loss itself does** (its selection of
  the hidden tokens, once per micro-batch): the host arrays go to the card without a
  synchronisation, the loss is summed on the card and read only when it is logged, and
  the target encoder moves with two fused operations over all its tensors.
- **A SIGTERM ends the job after its current step.** The cluster sends it to every
  process of the job: the training process stops stepping, saves its state and then
  ends its draw workers, which ignore the signal.
- **A measured job can say where the time goes:** ``torch.profiler`` over a few of its
  steps, after the first ones settle.
- **A variant draws its own items** (``protea.core.own_encoder.variants``): one that reads
  the residues inside each segment draws them with their hidden spans
  (``protea.core.own_encoder.residues``), and its momentum runs between its own start and
  end; one with homologous pairs draws a step's pairs after its proteins
  (``protea.core.own_encoder.summary``); the laboratory's arm draws and schedules as before.

The batches, the loss and the update are the laboratory's, in its order; only the
schedule's clock departs from its run.
"""

from __future__ import annotations

import gc
import math
import signal
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import torch
import torch.profiler
from torch.autograd import DeviceType
from torch.utils.data import DataLoader, Dataset

from protea.core.own_encoder import residues, summary
from protea.core.own_encoder.corpus import Corpus
from protea.core.own_encoder.model import Model, collate_arrays, draw, masked_segment_loss
from protea.core.own_encoder.variants import Variant

__all__ = [
    "BETAS",
    "CLIP",
    "DRAW_WORKERS",
    "FINAL_SHARE",
    "MOMENTUM",
    "WARMUP_SHARE",
    "WEIGHT_DECAY",
    "DrawnStep",
    "StepDraws",
    "adamw",
    "drawn_steps",
    "on_card",
    "profiled",
    "schedule",
    "step_schedule",
    "stop_at_sigterm",
    "update",
]

#: AdamW's betas and weight decay, and the norm the gradient is clipped at.
WEIGHT_DECAY, BETAS, CLIP = 0.05, (0.9, 0.95), 1.0
#: The schedule's shapes: the warm-up's share of the plan, the last rate's share of the
#: peak, and the target encoder's first momentum.
WARMUP_SHARE, FINAL_SHARE, MOMENTUM = 0.03, 0.01, 0.996
#: The worker processes that draw the coming steps, and the steps each keeps ready.
DRAW_WORKERS, DRAWS_AHEAD = 4, 2
#: A measured job's steps before the profiled ones (the allocator and the kernels settle,
#: and one more step warms the profiler up), and the files its profile writes.
PROFILE_AFTER = 10
PROFILE_TABLE, PROFILE_TRACE = "profile-table.txt", "profile-trace.json.gz"


def schedule(
    learning_rate: float, fraction: float, momentum: tuple[float, float] = (MOMENTUM, 1.0)
) -> tuple[float, float]:
    """The learning rate and the target's momentum at ``fraction`` of the plan.

    The momentum rises by a cosine from ``momentum[0]`` to ``momentum[1]`` (the
    laboratory's 0.996 and 1, the same operations in the same order for them).
    """
    if fraction < WARMUP_SHARE:
        rate = learning_rate * fraction / WARMUP_SHARE
    else:
        cosine = 0.5 * (1 + math.cos(math.pi * (fraction - WARMUP_SHARE) / (1 - WARMUP_SHARE)))
        rate = learning_rate * (FINAL_SHARE + (1 - FINAL_SHARE) * cosine)
    first, last = momentum
    return rate, last - (last - first) * 0.5 * (1 + math.cos(math.pi * fraction))


def step_schedule(
    learning_rate: float,
    step: int,
    plan_steps: int,
    momentum: tuple[float, float] = (MOMENTUM, 1.0),
) -> tuple[float, float]:
    """The learning rate and the target's momentum of step ``step`` (from 0) of the plan.

    The fraction of the plan is the steps taken before this one over ``plan_steps``, so
    the first step's rate is 0, as the laboratory's first step's was.
    """
    return schedule(learning_rate, min(step / plan_steps, 1.0), momentum)


@dataclass(frozen=True)
class DrawnStep:
    """One step's micro-batches as host arrays, with each one's tokens and hidden tokens."""

    step: int
    batches: tuple[dict[str, np.ndarray], ...]
    tokens: tuple[int, ...]
    hidden: tuple[int, ...]
    pairs: tuple[dict[str, np.ndarray], ...] = ()


class StepDraws(Dataset[DrawnStep]):
    """Every step's draw by its number, from the generator seeded by (seed, step).

    A worker process draws a step as the training process would, and a resumed job's
    first step is the draw the stopped job would have taken next. A micro-batch's
    tokens are its items' lengths and its hidden tokens their hidden marks, which
    padding never carries: the counts the laboratory read back from the card. A
    variant that reads residues draws its items with their residues, and its hidden
    tokens are the tokens its loss reads: the hidden segments and those with a span.
    """

    def __init__(
        self,
        corpus: Corpus,
        pool: np.ndarray,
        seed: int,
        budget: int,
        variant: Variant | None = None,
    ) -> None:
        self.segments, self.pool, self.seed, self.budget = corpus.segments, pool, seed, budget
        self.variant = variant if variant is not None and variant.residues else None
        self.corpus = corpus if self.variant is not None else None
        #: The homologous pairs a variant with pairs draws after its proteins (set by its run).
        self.pair_set: Any = None

    def __getitem__(self, step: int) -> DrawnStep:
        rng = np.random.default_rng([self.seed, step])
        if self.variant is not None:
            return self._with_residues(step, rng)
        groups = draw(self.segments, self.pool, rng, self.budget)
        return DrawnStep(
            step,
            tuple(collate_arrays(group) for group in groups),
            tuple(sum(len(item["order"]) for item in group) for group in groups),
            tuple(sum(int(item["hidden"].sum()) for item in group) for group in groups),
        )

    def _with_residues(self, step: int, rng: np.random.Generator) -> DrawnStep:
        assert self.variant is not None
        groups = residues.draw_with_residues(self.corpus, self.pool, rng, self.budget, self.variant)
        pairs: tuple[dict[str, np.ndarray], ...] = ()
        if self.pair_set is not None:
            pairs = summary.draw_pairs(self.pair_set, rng, self.variant, self.budget)
        return DrawnStep(
            step,
            tuple(residues.collate_residue_arrays(group) for group in groups),
            tuple(sum(len(item["order"]) for item in group) for group in groups),
            tuple(
                sum(int((item["hidden"] | item["spanned"]).sum()) for item in group)
                for group in groups
            ),
            pairs,
        )


def _as_drawn(drawn: Any) -> Any:
    """The loader's collation: a step is drawn whole, so it passes as it came."""
    return drawn


def _worker_starts(_worker: int) -> None:
    """A draw worker's start: it ignores SIGTERM and leaves its inherited objects alone.

    The cluster sends SIGTERM to every process of the job; the training process stops
    at its next step, saves its state and then ends its workers itself. The objects the
    worker inherited go to the collector's permanent generation, so no collection writes
    to their pages and they stay shared with the training process.
    """
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    gc.freeze()


def drawn_steps(draws: StepDraws, first: int, last: int, workers: int) -> Iterator[DrawnStep]:
    """Steps ``first`` to ``last`` (excluded), in order, drawn ahead by ``workers`` processes.

    The workers are forked, whatever the interpreter's default start method, so they
    share the corpus with the training process instead of copying it; each keeps
    ``DRAWS_AHEAD`` steps ready. With no worker the training process draws each step
    when it takes it. The loader seeds itself from a generator of its own, so torch's
    global generator is left as it was.
    """
    loader = DataLoader(
        draws,
        batch_size=None,
        sampler=range(first, max(first, last)),
        num_workers=workers,
        collate_fn=_as_drawn,
        worker_init_fn=_worker_starts if workers else None,
        multiprocessing_context="fork" if workers else None,
        prefetch_factor=DRAWS_AHEAD if workers else None,
        generator=torch.Generator(),
    )
    return iter(loader)


def adamw(model: Model, learning_rate: float) -> torch.optim.AdamW:
    """The laboratory's optimizer over the context encoder and the predictor."""
    parameters = model.trained_parameters()
    return torch.optim.AdamW(parameters, lr=learning_rate, weight_decay=WEIGHT_DECAY, betas=BETAS)


@contextmanager
def stop_at_sigterm() -> Iterator[list[bool]]:
    """A flag SIGTERM sets (the cluster's time limit, or a cancel), so the steps end and save.

    The training process takes no further step once it is set; its draw workers ignore
    the signal (``_worker_starts``). Outside the main thread no handler can be set: the
    job's minutes still end it.
    """
    flag = [False]

    def stop(_signum: int, _frame: Any) -> None:
        flag[0] = True

    try:
        previous = signal.signal(signal.SIGTERM, stop)
    except ValueError:
        yield flag
        return
    try:
        yield flag
    finally:
        signal.signal(signal.SIGTERM, previous)


def on_card(arrays: dict[str, np.ndarray], device: str) -> dict[str, torch.Tensor]:
    """A micro-batch's host arrays on the device, copied without waiting for the card."""
    return {key: torch.from_numpy(a).to(device, non_blocking=True) for key, a in arrays.items()}


def update(
    model: Model,
    optimizer: torch.optim.Optimizer,
    drawn: DrawnStep,
    rate_and_momentum: tuple[float, float],
    device: str,
) -> torch.Tensor:
    """Train on one drawn step and move the target encoder; the step's loss, on the device.

    The laboratory's update, in its order: each micro-batch's loss, weighted by its share
    of the step's hidden tokens, back-propagated; the gradient clipped; AdamW's step; the
    target encoder's moving average, as two fused operations over all its tensors (the
    same products and sums as one operation per tensor). The loss is summed in double
    precision on the device, as the laboratory summed its floats on the host.
    """
    rate, momentum = rate_and_momentum
    for group in optimizer.param_groups:
        group["lr"] = rate
    optimizer.zero_grad(set_to_none=True)
    total = max(sum(drawn.hidden), 1)
    loss = torch.zeros((), dtype=torch.float64, device=device)
    for arrays, count in zip(drawn.batches, drawn.hidden, strict=True):
        if count:
            value = masked_segment_loss(model, on_card(arrays, device)) * (count / total)
            value.backward()
            loss += value.detach().double()
    torch.nn.utils.clip_grad_norm_(model.trained_parameters(), CLIP)
    optimizer.step()
    target: list[torch.Tensor] = list(model.target.parameters())
    context: list[torch.Tensor] = list(model.encoder.parameters())
    with torch.no_grad():
        torch._foreach_mul_(target, momentum)
        torch._foreach_add_(target, context, alpha=1 - momentum)
    return loss


def _card_microseconds(events: Any) -> float:
    """The card's time in the profiled steps: its kernels' own time, as torch's table sums it.

    Only the events on the card count (an operator on the host carries its kernels' time
    too, so summing every event would count it twice).
    """
    total = 0.0
    for event in events:
        if event.device_type == DeviceType.CUDA and not getattr(event, "is_user_annotation", False):
            own = getattr(event, "self_device_time_total", None)
            total += float(own if own is not None else event.self_cuda_time_total)
    return total


@contextmanager
def profiled(
    steps: int, out: Path, card: bool, first: int, summary: dict[str, Any]
) -> Iterator[Callable[[float], None]]:
    """What a job calls after each of its steps, with the step's seconds.

    With ``steps``, ``torch.profiler`` records that many of the job's steps after
    ``PROFILE_AFTER`` steps and one warm-up step, on the host and, when ``card``, on the
    card: ``out/profile-table.txt`` gets the operators by their own time on the card and
    on the host, ``out/profile-trace.json.gz`` the timeline (Perfetto reads it), and
    ``summary`` the steps profiled, the first one (``first`` is the job's first step) and
    their milliseconds per step, on the wall and on the card. Without ``steps`` nothing
    is recorded.
    """
    if not steps:
        yield lambda _seconds: None
        return
    begin, taken = PROFILE_AFTER + 1, [0]
    seconds: list[float] = []
    activities = [torch.profiler.ProfilerActivity.CPU]
    if card:
        activities.append(torch.profiler.ProfilerActivity.CUDA)

    def written(profiler: torch.profiler.profile) -> None:
        events = profiler.key_averages()
        on_device = card and bool(events) and hasattr(events[0], "self_device_time_total")
        keys = ["self_cpu_time_total"]
        if card:
            keys.insert(0, "self_device_time_total" if on_device else "self_cuda_time_total")
        tables = [f"By {key}:\n{events.table(sort_by=key, row_limit=40)}" for key in keys]
        (out / PROFILE_TABLE).write_text("\n".join(tables), encoding="utf-8")
        profiler.export_chrome_trace(str(out / PROFILE_TRACE))
        each = max(len(seconds), 1)
        card_ms = _card_microseconds(events) / 1000 / each
        summary.update(
            steps=len(seconds),
            first_step=first + begin,
            wall_ms_per_step=round(1000 * sum(seconds) / each, 2),
            card_ms_per_step=round(card_ms, 2) if card else None,
            table=PROFILE_TABLE,
            trace=PROFILE_TRACE,
        )

    window = torch.profiler.schedule(
        skip_first=PROFILE_AFTER, wait=0, warmup=1, active=steps, repeat=1
    )
    with torch.profiler.profile(
        activities=activities, schedule=window, on_trace_ready=written
    ) as profiler:

        def stepped(step_seconds: float) -> None:
            if begin <= taken[0] < begin + steps:
                seconds.append(step_seconds)
            taken[0] += 1
            profiler.step()

        yield stepped
