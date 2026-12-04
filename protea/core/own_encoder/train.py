"""Train the segment encoder on a cluster card, away from the server (the toy's P3).

The input is a lexicon cut read from a complete lexicon bank on the cluster
(``protea.core.own_encoder.corpus``), from one of two declared corpus sources:

- ``photo-members``: the cut of a declared list of member sequences (one md5 per
  line; the list decides the population: for instance 211, the members of photos
  160 to 211, so nothing later than 211). 2,000 proteins (or a tenth of the
  corpus if smaller) drawn with seed 7 are kept out for the label-free learning
  curve, as the laboratory drew them;
- ``uniref50``: every sequence of the declared UniRef50 sample whose population
  the bank directory holds (``protea.core.own_encoder.uniref50``, ADR-D67,
  decision 3); its held-out sample is the curve's proteins. The sample's lists
  must still hash to their declaration and the cut must be of its population or,
  given ``parent_bank``, of a parent population the sample is nested in, from
  which only the sample's sequences are read, in its own population's order.

No label is read at all. A run may start from a complete pretrained encoder
(``initial_encoder``: its folder's last state, which must be the state that wrote
its ``encoder.npz``) and is then a fine-tune, whose weights get a configuration of
their own. The run is the laboratory's (``jepa_lexico.py train --arm tramos``),
ported, with its schedules on steps (``protea.core.own_encoder.steps``):

- proteins with one segment do not train;
- each step draws proteins uniformly from the pool until ``tokens_per_batch / 8``
  tokens, from a generator seeded by (seed, step), so a resumed run draws the same
  batches; ``draw_workers`` worker processes draw the coming steps while the card
  trains (with none, the training process draws each step: the same batches);
- AdamW (betas 0.9 and 0.95, weight decay 0.05), the learning rate rising over the
  first 3 % of the planned steps and falling by a cosine to 1 % of its peak, the
  gradient clipped at norm 1; the target encoder's momentum rises from 0.996 to 1
  over the plan. Both are functions of the step alone, so the weights of every step
  are regenerated from the record (the laboratory ran them on the seconds its steps
  had taken, which no record can replay);
- a declared variant (``--variant``, ``protea.core.own_encoder.variants``) may read the
  residues inside each segment, hide residue spans so every protein trains, weigh spread
  terms and set its momentum; the default, the laboratory's arm, states no variant; one
  with homologous pairs reads them (``--pairs``), and one with hard negatives also reads the
  file mined for those pairs (``--hard-negatives``,
  ``protea.core.own_encoder.hard_negatives``);
- each held-out point adds the probe's label-free statistics
  (``protea.core.own_encoder.held_out``);
- the plan is in steps (``plan_steps``), declared by the first job and kept, with
  every setting that decides the weights, by every job that resumes it; a job's
  minutes only limit it. The held-out loss is written every ``eval_minutes``, the
  state every ``SAVE_SECONDS`` and when a job ends: its plan spent, its minutes run
  out, or a SIGTERM (the cluster's time limit, or a cancel), after which it stops at
  the next step. A resumed job takes the step the stopped one would have taken next.

Outputs in ``--out``: ``state.pt`` (the state a resumed job continues from),
``metrics.jsonl``, ``initial-encoder.npz`` (the untrained twin, or the pretrained
encoder a fine-tune starts from), ``encoder.npz`` (the target encoder: the weights
the vectors read, the same bytes for the same weights) and ``own-encoder.json``, the
record: ``complete`` when the plan was spent (final: a job submitted again is
refused), ``stopped`` when the job ended first (exit 4: submit it again and it
resumes), or ``measurement`` for the sampled first job (``--measurement``), whose
weights no bank may use and which may profile a few of its steps
(``--profile-steps``: ``profile-table.txt`` and ``profile-trace.json.gz``). The
record names the corpus source and its declaration, the lexicon, the plan, every
job's progress (its steps, their seconds, the seconds they waited for their draws)
and the held-out curve, each point with the job that measured it. Inputs it refuses (exit 2)
leave no record, and those it can refuse without reading its corpus (a final record,
the lexicon bank, the declared corpus, the start, a state of another run) are refused
before the folder is touched. One job trains in a folder at a time: it holds the lock
of ``training.lock`` while it reads its corpus and runs, and a second job is refused
(exit 2) until it ends.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any, TextIO

import numpy as np
import torch

from protea.core import file_stage
from protea.core.file_stage import file_sha256, one_job_at_a_time, read_record, write_record
from protea.core.own_encoder import (
    CORPUS_SOURCES,
    FAMILY,
    NAME,
    PHOTO_MEMBERS,
    UNIREF50,
    configuration_id,
    hard_negatives,
    homologous_pairs,
    model_name,
    residues,
    steps,
    summary,
)
from protea.core.own_encoder.corpus import (
    Corpus,
    CorpusRefused,
    LexiconCut,
    checked_lexicon_cut,
    checked_sequences,
    read_corpus,
    uniref50_sample,
)
from protea.core.own_encoder.held_out import (
    HELD_OUT,
    held_out_loss,
    select,
    split,
    split_declared,
)
from protea.core.own_encoder.model import (
    HIDDEN_SHARE,
    MAX_SEGMENTS,
    WIDTH,
    Model,
    build,
    encoder_bytes,
)
from protea.core.own_encoder.pretrained import load_modules, pretrained_start
from protea.core.own_encoder.variants import (
    SEGMENTS,
    VARIANTS,
    Variant,
    VariantRefused,
    variant_named,
)

__all__ = [
    "TrainRun",
    "main",
    "read_members",
    "split",
    "split_declared",
    "train_pass",
]

SAVE_SECONDS, LOG_EVERY = 20 * 60, 50
#: The plan's settings that pace the job, not its weights: a resumed job may change them.
CADENCES = ("eval_minutes", "save_minutes")
#: The file in an encoder folder whose lock the job training in it holds.
LOCK_FILE = "training.lock"
_SOFTWARE = ("torch", "numpy", "pyarrow")


@dataclass(frozen=True)
class TrainRun:
    """One training job: its inputs, its plan and its limits.

    ``members`` is the member list of the ``photo-members`` corpus, None for the
    ``uniref50`` one; ``parent_bank`` the folder of a parent population whose cut a
    nested ``uniref50`` sample is read from (None: the bank's own cut);
    ``initial_encoder`` the folder of a complete pretrained encoder a fine-tune
    starts from. ``plan_steps`` is the run's plan, ``wall_minutes`` this
    job's limit; ``draw_workers`` and ``profile_steps`` change how fast a job goes and
    what it measures, never its weights. ``hard_negatives`` is the file mined for the
    run's ``pairs`` (a variant with hard negatives only).
    """

    bank: Path
    lexicon: str
    members: Path | None
    out: Path
    plan_steps: int
    wall_minutes: float
    measurement: bool = False
    device: str = "cuda"
    seed: int = 0
    tokens_per_batch: int = 65_536
    learning_rate: float = 5e-4
    eval_minutes: float = 10.0
    max_steps: int | None = None
    revision: str = "unknown"
    run_id: str = "local"
    corpus: str = PHOTO_MEMBERS
    initial_encoder: Path | None = None
    draw_workers: int = steps.DRAW_WORKERS
    profile_steps: int = 0
    parent_bank: Path | None = None
    variant: str = SEGMENTS.name
    pairs: Path | None = None
    pair_bank: Path | None = None
    hard_negatives: Path | None = None

    @property
    def budget(self) -> int:
        """Tokens per step: the laboratory gave the segment arm an eighth of the batch."""
        return self.tokens_per_batch // 8

    @property
    def declared_variant(self) -> Variant:
        """The declared variant the run names (``protea.core.own_encoder.variants``)."""
        return variant_named(self.variant)


@dataclass
class Progress:
    """Steps taken, seconds spent on them, tokens read, the held-out curve and the jobs so far.

    The seconds are a measure (the record's rates); the schedule reads only the step.
    """

    step: int = 0
    spent: float = 0.0
    tokens: int = 0
    held: list[dict[str, Any]] = field(default_factory=list)
    jobs: list[dict[str, Any]] = field(default_factory=list)


def read_members(path: Path) -> tuple[list[str], str]:
    """The declared member md5s, sorted and distinct, and the list file's sha256."""
    md5s = sorted(
        {line.strip() for line in path.read_text(encoding="ascii").splitlines() if line.strip()}
    )
    bad = [m for m in md5s if len(m) != 32 or any(c not in "0123456789abcdef" for c in m)]
    if not md5s or bad:
        raise CorpusRefused(f"{path} is not a list of sequence md5s ({len(bad)} malformed lines)")
    return md5s, file_sha256(path)


def _step(
    model: Model,
    optimizer: torch.optim.Optimizer,
    drawn: steps.DrawnStep,
    run: TrainRun,
    progress: Progress,
) -> dict[str, Any]:
    """One step of the plan, on its draw; the progress gains the step and its tokens.

    The step's rate and momentum are the schedule's at this step of the plan; its loss
    stays on the card until it is logged.
    """
    if drawn.step != progress.step:
        raise RuntimeError(f"step {progress.step} was given the draw of step {drawn.step}")
    variant = run.declared_variant
    rate, momentum = steps.step_schedule(
        run.learning_rate, progress.step, run.plan_steps, variant.momentum
    )
    terms: dict[str, Any] = {}
    if variant.residues:
        update = summary.update_with_summary if variant.summary else residues.update_with_residues
        loss, terms = update(model, optimizer, drawn, (rate, momentum), run.device, variant)
    else:
        loss = steps.update(model, optimizer, drawn, (rate, momentum), run.device)
    progress.step += 1
    progress.tokens += sum(drawn.tokens)
    return {
        "loss": loss,
        "lr": rate,
        "momentum": momentum,
        "micro_batches": len(drawn.batches),
        "tokens": sum(drawn.tokens),
        **terms,
    }


def _state_path(run: TrainRun) -> Path:
    return run.out / "state.pt"


def save_state(
    run: TrainRun,
    model: Model,
    optimizer: torch.optim.Optimizer,
    progress: Progress,
    identity: dict[str, Any],
) -> None:
    """Everything a resumed job needs, written whole and then moved into place."""
    partial = run.out / "state.pt.partial"
    torch.save(
        {
            "arm": "segments",
            "seed": run.seed,
            "plan_steps": run.plan_steps,
            "identity": identity,
            "encoder": model.encoder.state_dict(),
            "predictor": model.predictor.state_dict(),
            "target": model.target.state_dict(),
            "optimizer": optimizer.state_dict(),
            "progress": asdict(progress),
        },
        partial,
    )
    os.replace(partial, _state_path(run))


def _same_run(state: dict[str, Any], identity: dict[str, Any]) -> None:
    if state.get("identity") != identity:
        raise CorpusRefused(
            "a resumed run must keep its plan, its seed, its corpus, its lexicon and its "
            "initial encoder"
        )


def resume_or_start(
    run: TrainRun, model: Model, optimizer: torch.optim.Optimizer, identity: dict[str, Any]
) -> Progress:
    """The saved progress of an earlier job of this run, or a start with its initial encoder.

    A start writes the encoder it starts from: the untrained twin, or the
    pretrained target encoder a fine-tune continues. A resumed job must keep the
    first job's plan, seed, corpus, lexicon and start (``identity``).
    """
    path = _state_path(run)
    if not path.exists():
        start = model.target if run.initial_encoder is not None else model.encoder
        (run.out / "initial-encoder.npz").write_bytes(encoder_bytes(start))
        return Progress()
    state = torch.load(path, map_location=run.device, weights_only=False)
    _same_run(state, identity)
    load_modules(model, state)
    optimizer.load_state_dict(state["optimizer"])
    return Progress(**state["progress"])


def _log(handle: TextIO, record: dict[str, Any]) -> None:
    handle.write(json.dumps(record) + "\n")
    handle.flush()


def _record_held_out(
    progress: Progress,
    model: Model,
    data: tuple[Corpus, np.ndarray, np.ndarray],
    run: TrainRun,
    log: TextIO,
) -> None:
    """The held-out loss and the probe now, added to the curve the record and the state keep."""
    corpus, held, probe = data
    point = {"step": progress.step, "spent": round(progress.spent, 1), "run_id": run.run_id}
    reading = (run.declared_variant, run.budget, run.device)
    progress.held.append({**point, **held_out_loss(model, corpus, held, reading, probe)})
    _log(log, {"kind": "held", **progress.held[-1]})


def _ended_by(run: TrainRun, progress: Progress, started: float, stop: list[bool]) -> str | None:
    """Why no further step is taken (None while one may be)."""
    if stop[0]:
        return "signal"
    if run.max_steps is not None and progress.step >= run.max_steps:
        return "max_steps"
    if progress.step >= run.plan_steps:
        return "plan"
    if (time.monotonic() - started) / 60 >= run.wall_minutes:
        return "wall_minutes"
    return None


def _job(
    run: TrainRun, before: Progress, after: Progress, seconds: tuple[float, float], ended_by: str
) -> dict:
    """What one job did: its steps, its training time and tokens, its card and why it ended.

    ``seconds`` are the job's own (from its first step to its last) and those its steps
    waited for their draws.
    """
    wall, waited = seconds
    return {
        "run_id": run.run_id,
        "revision": run.revision,
        "first_step": before.step,
        "last_step": after.step,
        "spent_seconds": round(after.spent - before.spent, 1),
        "draw_wait_seconds": round(waited, 1),
        "draw_workers": run.draw_workers,
        "tokens": after.tokens - before.tokens,
        "seconds": round(wall, 1),
        "ended_by": ended_by,
        "card": file_stage.environment(run.device, ())["card"],
    }


def _log_step(log: TextIO, run: TrainRun, progress: Progress, record: dict[str, Any]) -> None:
    """Every ``LOG_EVERY`` steps, the step's line: the one moment its loss is read back."""
    if progress.step % LOG_EVERY:
        return
    peak = torch.cuda.max_memory_allocated() / 2**30 if run.device.startswith("cuda") else None
    step = {"step": progress.step, "spent": round(progress.spent, 1), "gpu_peak_gb": peak}
    read = {k: float(v) for k, v in record.items() if isinstance(v, torch.Tensor)}
    _log(log, {"kind": "train", **step, **record, **read})


def _loop(
    model: Model,
    data: tuple[Corpus, np.ndarray, np.ndarray, np.ndarray, Any],
    run: TrainRun,
    log: TextIO,
    identity: dict[str, Any],
    profile: dict[str, Any],
) -> Progress:
    """Steps until the plan is spent, the job's minutes run out, a SIGTERM or ``max_steps``.

    The steps come drawn ahead (``draw_workers``); each step's seconds include its wait
    for its draw. ``profile`` gets a measured job's profile when it has one.
    """
    corpus, pool, held, probe, pair_set = data
    optimizer = steps.adamw(model, run.learning_rate)
    progress = resume_or_start(run, model, optimizer, identity)
    before = Progress(progress.step, progress.spent, progress.tokens)
    if progress.step == 0:
        _record_held_out(progress, model, (corpus, held, probe), run, log)
    card = run.device.startswith("cuda")
    started = last_eval = last_save = time.monotonic()
    waited = 0.0
    last = run.plan_steps if run.max_steps is None else min(run.plan_steps, run.max_steps)
    with (
        steps.stop_at_sigterm() as stop,
        steps.profiled(run.profile_steps, run.out, card, progress.step, profile) as stepped,
    ):
        draws = steps.StepDraws(corpus, pool, run.seed, run.budget, run.declared_variant)
        draws.pair_set = pair_set
        coming = steps.drawn_steps(draws, progress.step, last, run.draw_workers)
        while (ended_by := _ended_by(run, progress, started, stop)) is None:
            began = time.monotonic()
            drawn = next(coming)
            waited += time.monotonic() - began
            record = _step(model, optimizer, drawn, run, progress)
            seconds = time.monotonic() - began
            progress.spent += seconds
            stepped(seconds)
            _log_step(log, run, progress, record)
            if time.monotonic() - last_eval > run.eval_minutes * 60:
                _record_held_out(progress, model, (corpus, held, probe), run, log)
                last_eval = time.monotonic()
            if time.monotonic() - last_save > SAVE_SECONDS:
                save_state(run, model, optimizer, progress, identity)
                last_save = time.monotonic()
        del coming  # its draw workers end before the last held-out loss and the state
        if progress.held[-1]["step"] != progress.step:
            _record_held_out(progress, model, (corpus, held, probe), run, log)
        wall = time.monotonic() - started
        progress.jobs.append(_job(run, before, progress, (wall, waited), ended_by))
        save_state(run, model, optimizer, progress, identity)
    return progress


def _settings_refused(run: TrainRun) -> None:
    """Refuse the settings that need nothing read to be refused.

    A plan without a step, a negative count, a profile outside a measured job, a parent's cut for
    a corpus that is not a UniRef50 sample, pairs or hard negatives that do not match the variant,
    and a variant with hard negatives given no trained encoder to continue.
    """
    if run.plan_steps < 1 or run.draw_workers < 0 or run.profile_steps < 0:
        raise CorpusRefused("the plan needs a step or more, and no count may be negative")
    if run.profile_steps and not run.measurement:
        raise CorpusRefused("only a measured job (--measurement) profiles its steps")
    if run.parent_bank is not None and run.corpus != UNIREF50:
        raise CorpusRefused("only a uniref50 sample is read through a parent's cut")
    variant = variant_named(run.variant)  # a variant nobody declared is refused here
    if (run.pairs is None) != (variant.pairs is None) or (run.pair_bank and not run.pairs):
        raise CorpusRefused("homologous pairs (and their bank) are read by a variant with pairs")
    if (run.hard_negatives is None) != (variant.hard_negatives is None):
        raise CorpusRefused(
            "hard negatives are read by a variant with hard negatives, which needs them"
        )
    if variant.hard_negatives is not None and run.initial_encoder is None:
        raise CorpusRefused(
            f"{variant.name} continues a trained encoder: give it one (--initial-encoder)"
        )


def _final(run: TrainRun, identity: dict[str, Any] | None = None) -> None:
    """Refuse a final record and, given the run's identity, a state of another run."""
    finished = run.out / "own-encoder.json"
    if finished.exists() and read_record(finished).get("status") == "complete":
        raise CorpusRefused(f"the training in {run.out} is complete: its record is final")
    if identity is not None and _state_path(run).exists():
        _same_run(torch.load(_state_path(run), map_location="cpu", weights_only=False), identity)


def _declared(
    run: TrainRun, cut: LexiconCut
) -> tuple[dict[str, Any], set[str] | None, list[str] | None]:
    """What the run declares of its corpus, checked before any of it is read.

    The record's block (the member list or the UniRef50 sample), the sample's
    held-out md5s and the md5s the cut is read for: the listed members, or the
    population of a sample read through its parent's cut (None: the whole cut).
    """
    if run.corpus == UNIREF50:
        if run.members is not None:
            raise CorpusRefused("the uniref50 corpus is the sample's whole population: no list")
        sample, held, md5s = uniref50_sample(run.bank, cut, run.parent_bank)
        return {"uniref50": sample}, held, md5s
    if run.corpus != PHOTO_MEMBERS or run.members is None:
        raise CorpusRefused(
            f"the corpus is one of {', '.join(CORPUS_SOURCES)}, and photo-members needs a list"
        )
    members, members_sha256 = read_members(run.members)
    listed = {"file": run.members.name, "sha256": members_sha256, "md5s": len(members)}
    return {"members": listed}, None, members


def _read_declared(
    run: TrainRun, cut: LexiconCut, population: dict[str, Any], members: list[str] | None, say: Any
) -> Corpus:
    """The declared corpus's cut, refused unless it holds every declared sequence.

    A sample read through its parent's cut (``members``: its population's md5s, in its
    order) must find each one once, in that order: the corpus a cut of its own population
    gives, which then keeps that list (one copy of the md5s, not two).
    """
    wanted = None if members is None else set(members)
    sequences = checked_sequences(cut) if run.declared_variant.residues else None
    corpus = read_corpus(cut, sorted(cut.shards), wanted, say, sequences)
    if run.parent_bank is not None and members is not None:
        if corpus.md5 != members:
            short = len(members) - len(corpus)
            raise CorpusRefused(
                f"the cut in {cut.folder} has no row for {short:,} of the sample's "
                f"{len(members):,} sequences"
                if short > 0
                else f"the cut in {cut.folder} does not hold the sample's sequences once each, "
                "in the sample's order"
            )
        return replace(corpus, md5=members)
    if members is None and len(corpus) != population["uniref50"]["sequences"]:
        raise CorpusRefused(f"the cut holds {len(corpus)} of the sample's sequences")
    if members is not None and len(corpus) != len(members):
        raise CorpusRefused(
            f"{len(members) - len(corpus)} of the {len(members)} listed md5s have no cut in the "
            f"lexicon bank {run.lexicon}: the list is not of the bank's population"
        )
    return corpus


def _record(
    run: TrainRun, cut: LexiconCut, population: dict[str, Any], corpus: Corpus
) -> dict[str, Any]:
    """What the record says of the inputs: the lexicon's cut, the corpus and its declaration."""
    counts = corpus.counts()
    return {
        "lexicon": {
            "name": cut.name,
            "bank_manifest_sha256": cut.manifest_sha256,
            "lexicon_sha256": cut.lexicon_sha256,
        },
        **population,
        "corpus": {
            "source": run.corpus,
            "proteins": len(corpus),
            "segments": int(counts.sum()),
            "two_or_more_segments": int((counts >= 2).sum()),
            "over_max_segments": int((counts > MAX_SEGMENTS).sum()),
            **({} if corpus.residues is None else {"residues": len(corpus.residues)}),
        },
    }


def _identity(
    run: TrainRun, cut: LexiconCut, population: dict[str, Any], start: dict[str, Any] | None
) -> dict:
    """What every job of one run must share: its plan, seed, corpus, lexicon and start.

    The plan is its steps and every setting that decides the weights (the record's
    ``plan`` without its cadences), so a job of another revision that changed one of
    them is refused rather than resumed under a plan the record would misstate.
    """
    declared = population.get("members") or population["uniref50"]["training"]
    return {
        "plan": {k: v for k, v in _plan(run).items() if k not in CADENCES},
        "seed": run.seed,
        "corpus": run.corpus,
        "corpus_sha256": declared["sha256"],
        "lexicon_bank_manifest_sha256": cut.manifest_sha256,
        "lexicon_sha256": cut.lexicon_sha256,
        "initial_encoder_sha256": start["sha256"] if start else None,
        **homologous_pairs.identity(population),
        **hard_negatives.identity(population),
    }


def _plan(run: TrainRun) -> dict[str, Any]:
    """The plan the record states: the run's settings and the encoder's shape.

    ``held_out`` is the size of the laboratory's held-out draw, which only the
    ``photo-members`` corpus makes; a UniRef50 sample declares its own held-out
    sample (the record's ``uniref50.held_out``), so it is null there.
    """
    variant = run.declared_variant
    return {
        "plan_steps": run.plan_steps,
        "seed": run.seed,
        "tokens_per_batch": run.tokens_per_batch,
        "tokens_per_step": run.budget,
        "learning_rate": run.learning_rate,
        "weight_decay": steps.WEIGHT_DECAY,
        "betas": list(steps.BETAS),
        "gradient_clip": steps.CLIP,
        "warmup_share": steps.WARMUP_SHARE,
        "final_share": steps.FINAL_SHARE,
        "momentum": list(variant.momentum),
        "hidden_share": HIDDEN_SHARE,
        "max_segments": MAX_SEGMENTS,
        "width": WIDTH,
        "held_out": HELD_OUT if run.corpus == PHOTO_MEMBERS else None,
        "eval_minutes": run.eval_minutes,
        "save_minutes": SAVE_SECONDS / 60,
        **({} if variant == SEGMENTS else {"variant": variant.declared()}),
    }


def _status(run: TrainRun, progress: Progress) -> str:
    if run.measurement:
        return "measurement"
    return "complete" if progress.step >= run.plan_steps else "stopped"


def _progress(run: TrainRun, progress: Progress) -> dict[str, Any]:
    """The record's progress: steps, their seconds and tokens, and the rates they give.

    ``steps_per_minute`` is the steps' own rate (the held-out losses and the saves
    excluded): a training pilot's rate turns a budget of minutes into a plan of steps.
    """
    spent = max(progress.spent, 1e-9)
    return {
        "steps": progress.step,
        "spent_seconds": round(progress.spent, 1),
        "steps_per_minute": round(60 * progress.step / spent, 1),
        "tokens": progress.tokens,
        "tokens_per_second": round(progress.tokens / spent),
        "complete": progress.step >= run.plan_steps,
    }


def _finish(
    run: TrainRun,
    model: Model,
    progress: Progress,
    record: dict[str, Any],
    start: dict[str, Any] | None,
    profile: dict[str, Any],
) -> dict[str, Any]:
    """``encoder.npz`` and ``own-encoder.json``, the record of the encoder these weights are.

    Each is written whole beside its name and then moved into place, as ``save_state``
    writes the state: the weights first, the record that names them last. A job killed
    here (a SIGKILL, or a SIGTERM once the loop's handler is restored) leaves the last
    weights and record whole, or new weights that the last record does not name, which
    every reader refuses; the job submitted again resumes and writes both. A measured
    job's ``profile``, when it has one, joins the record.
    """
    blob = encoder_bytes(model.target)
    sha = hashlib.sha256(blob).hexdigest()
    initial = {
        "file": "initial-encoder.npz",
        "sha256": file_sha256(run.out / "initial-encoder.npz"),
    }
    if start is not None:
        initial |= {k: v for k, v in start.items() if k != "sha256"}
    manifest = {
        "name": NAME,
        "family": FAMILY,
        "arm": run.declared_variant.arm,
        "status": _status(run, progress),
        "encoder": {"file": "encoder.npz", "sha256": sha, "bytes": len(blob)},
        "initial_encoder": initial,
        "model_name": model_name(sha),
        "config_id": str(configuration_id(sha)),
        **record,
        "plan": _plan(run),
        "progress": _progress(run, progress),
        "jobs": progress.jobs,
        "held_out_curve": progress.held,
        **({"profile": profile} if profile else {}),
        "environment": file_stage.environment(run.device, _SOFTWARE),
        "gpu_peak_gb": torch.cuda.max_memory_allocated() / 2**30
        if run.device.startswith("cuda")
        else None,
        # The training process's own peak (its corpus, its model): the draw workers share
        # its pages, which a sum of the processes' resident sets counts once per worker.
        "host_peak_gb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20,
        "run_id": run.run_id,
        "revision": run.revision,
    }
    partial = {name: run.out / f"{name}.partial" for name in ("encoder.npz", "own-encoder.json")}
    partial["encoder.npz"].write_bytes(blob)
    write_record(partial["own-encoder.json"], manifest)
    for name, path in partial.items():  # the weights, then the record that names them
        os.replace(path, run.out / name)
    return manifest


def _mined(run: TrainRun) -> tuple[np.ndarray, np.ndarray, float] | None:
    """The run's mined hard negatives and the least identity of a pair that draws them (None: none)."""
    settings = run.declared_variant.hard_negatives
    if run.hard_negatives is None or settings is None:
        return None
    anchors, negatives = hard_negatives.read_negatives(run.hard_negatives)
    return anchors, negatives, settings.least_pair_identity


def train_pass(run: TrainRun, say: Any = print) -> dict[str, Any]:
    """Train (or resume, or fine-tune) the segment encoder; write its weights and its record.

    Every refusal that needs no corpus comes first, before the folder is touched: a
    final record, the lexicon bank, the declared corpus, the start and a state of
    another run. Then the job takes the folder's lock (two jobs never train in one
    folder at once) and reads the corpus, whose own refusals come before any write.
    """
    loaded = time.monotonic()
    _settings_refused(run)
    _final(run)
    cut = checked_lexicon_cut(run.parent_bank or run.bank, run.lexicon)
    population, held_md5s, members = _declared(run, cut)
    population |= homologous_pairs.declared(run.pairs)
    variant = run.declared_variant
    if variant.hard_negatives is not None:
        pairs_sha256 = population["homologous_pairs"]["sha256"]
        settings = (pairs_sha256, cut.lexicon_sha256, variant.hard_negatives.least_pair_identity)
        population |= hard_negatives.declared(run.hard_negatives, *settings)
    model = residues.build_variant(run.seed, variant) if variant.residues else build(run.seed)
    model = model.to(run.device)
    start = pretrained_start(run, model, cut.lexicon_sha256)
    identity = _identity(run, cut, population, start)
    _final(run, identity)
    with one_job_at_a_time(run.out, LOCK_FILE, f"job {run.run_id}", CorpusRefused):
        _final(run, identity)  # a job that completed, or saved another run's state, since
        corpus = _read_declared(run, cut, population, members, say)
        pool, held = select(corpus, held_md5s, variant.least_segments)
        if not len(pool):
            raise CorpusRefused(
                f"no listed protein has {variant.least_segments} segments or more: nothing "
                "to train on"
            )
        probe = select(corpus, held_md5s, 1)[1]
        record = _record(run, cut, population, corpus)
        record["corpus"].update(pool=len(pool), held_out=len(held), probe=len(probe))
        pair_set = None
        if run.pairs is not None:
            excluded = {corpus.md5[int(p)] for p in held}
            sources = homologous_pairs.PairSources(cut, corpus, run.pair_bank)
            mined = _mined(run)
            read = (run.pairs, sources, excluded, say, mined)
            pair_set, counts = homologous_pairs.read_pair_set(*read)
            if mined is not None:
                record["hard_negatives"]["read"] = counts.pop("hard_negatives")
            record["homologous_pairs"]["read"] = counts
        record["load_seconds"] = round(time.monotonic() - loaded, 1)
        with open(run.out / "metrics.jsonl", "a", encoding="utf-8") as log:
            begin = {"run_id": run.run_id, "plan_steps": run.plan_steps}
            _log(log, {"kind": "start", **begin, **record["corpus"]})
            profile: dict[str, Any] = {}
            data = (corpus, pool, held, probe, pair_set)
            progress = _loop(model, data, run, log, identity, profile)
            manifest = _finish(run, model, progress, record, start, profile)
            _log(log, {"kind": "done", "step": progress.step, "status": manifest["status"]})
    say(json.dumps({k: manifest[k] for k in ("status", "model_name", "progress")}))
    return manifest


# Command line --------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.own_encoder.train")
    parser.add_argument("--bank", type=Path, required=True)
    parser.add_argument("--lexicon", required=True)
    parser.add_argument("--corpus", choices=CORPUS_SOURCES, default=PHOTO_MEMBERS)
    parser.add_argument("--members", type=Path, default=None)
    parser.add_argument("--initial-encoder", type=Path, default=None)
    parser.add_argument("--parent-bank", type=Path, default=None)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--plan-steps", type=int, required=True)
    parser.add_argument("--wall-minutes", type=float, required=True)
    parser.add_argument("--measurement", action="store_true")
    parser.add_argument("--profile-steps", type=int, default=0)
    parser.add_argument("--draw-workers", type=int, default=steps.DRAW_WORKERS)
    parser.add_argument("--device", default="cuda")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--eval-minutes", type=float, default=10.0)
    parser.add_argument("--variant", choices=sorted(VARIANTS), default=SEGMENTS.name)
    parser.add_argument("--pairs", type=Path, default=None)
    parser.add_argument("--pair-bank", type=Path, default=None)
    parser.add_argument("--hard-negatives", type=Path, default=None)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--run-id", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """0 complete or measured, 2 refused, 4 stopped before the plan was spent (resubmit)."""
    run = TrainRun(**vars(_parser().parse_args(argv)))  # each option is the run's field
    try:
        manifest = train_pass(run)
    except (CorpusRefused, VariantRefused) as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    return 4 if manifest["status"] == "stopped" else 0


if __name__ == "__main__":
    raise SystemExit(main())
