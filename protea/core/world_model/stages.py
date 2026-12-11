"""The world model's training stages, their budgets and the choice of each stage's length.

Ported from the laboratory's ``Stage`` and ``default_stages`` (``fit/world_loop.py``, sf-jepa
``e2ea695``). The stages run in order, each with its own optimiser and one-cycle schedule over
its own bound, training only its parts on its losses:

==================  ===========================================  ==============================
stage               losses                                       parts trained
==================  ===========================================  ==============================
``terms``           term codec                                   term codec (no batches)
``sets``            reconstruction, term codec                   term codec, set codec
``masked``          decoding, latent, reconstruction, term       every part
                    codec, read-back, the sequence regulariser
``masked_continued``  the same                                   every part
==================  ===========================================  ==============================

The laboratory's fourth stage, ``transitions``, mixed in examples of real transitions; the holes
arm has none, so its fourth stage continues the masked examples under its own schedule. The
centroid loss joins every stage with decoding when its weight is not 0.

Nested cross-fitting chooses each stage's length on validation curves
(:func:`chosen_steps`): an inner fit keeps, per stage, the validation step of the smallest
criterion; the full model takes, per stage, the argmin of the inner curves summed over the
outer folds (:func:`pooled_steps`). Standard library only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

#: The trained parts of the model, by their names in ``WorldModel.parts``.
PARTS: tuple[str, ...] = ("terms", "sets", "fusion", "head", "probe")
#: The losses of the masked stages.
MASKED_LOSSES: tuple[str, ...] = ("decoding", "latent", "reconstruction", "term_codec", "readback")
#: The stages in order.
STAGE_NAMES: tuple[str, ...] = ("terms", "sets", "masked", "masked_continued")
#: The laboratory's budgets of the world model's run, in steps.
LABORATORY_BUDGETS: dict[str, int] = {
    "terms": 300,
    "sets": 600,
    "masked": 1_500,
    "masked_continued": 1_500,
}


@dataclass(frozen=True)
class Stage:
    """One stage: its bound in steps, its losses, its parts, its learning rate and criterion.

    ``stop_at``: the step a fold or full model stops at (the chosen length); the one-cycle
    schedule still spans ``steps``, so the model follows the trajectory that chose its length.
    """

    name: str
    steps: int
    losses: tuple[str, ...]
    train: tuple[str, ...]
    batches: bool = True
    lr: float = 1e-3
    sequence_regulariser: bool = True
    criterion: str = "decoding"
    stop_at: int | None = None

    @property
    def last_step(self) -> int:
        return self.steps if self.stop_at is None else min(int(self.stop_at), self.steps)


def default_stages(
    budgets: Mapping[str, int] | None = None, lr: float = 1e-3, masked_criterion: str = "decoding"
) -> tuple[Stage, ...]:
    """The four stages with the given budgets (the laboratory's by default)."""
    s = {**LABORATORY_BUDGETS, **(budgets or {})}
    return (
        Stage(
            "terms",
            s["terms"],
            ("term_codec",),
            ("terms",),
            batches=False,
            sequence_regulariser=False,
            lr=lr,
            criterion="term_codec",
        ),
        Stage(
            "sets",
            s["sets"],
            ("reconstruction", "term_codec"),
            ("terms", "sets"),
            sequence_regulariser=False,
            lr=lr,
            criterion="reconstruction",
        ),
        Stage("masked", s["masked"], MASKED_LOSSES, PARTS, lr=lr, criterion=masked_criterion),
        Stage(
            "masked_continued",
            s["masked_continued"],
            MASKED_LOSSES,
            PARTS,
            lr=lr,
            criterion=masked_criterion,
        ),
    )


def curves(log: Sequence[Mapping[str, object]], stage: Stage) -> dict[int, float]:
    """The stage's criterion by stage step, from a fit's validation log."""
    return {
        int(entry["stage_step"]): float(entry[stage.criterion])
        for entry in log
        if entry["stage"] == stage.name and stage.criterion in entry
    }


def chosen_steps(log: Sequence[Mapping[str, object]], stages: Sequence[Stage]) -> dict[str, int]:
    """Per stage the validation step of the smallest criterion (the earliest on ties)."""
    out = {}
    for stage in stages:
        curve = curves(log, stage)
        if curve:
            out[stage.name] = min(sorted(curve), key=lambda k: curve[k])
    return out


def pooled_steps(
    logs: Sequence[Sequence[Mapping[str, object]]], stages: Sequence[Stage]
) -> dict[str, int]:
    """Per stage the step of the smallest criterion summed over the fits that validated it."""
    out = {}
    for stage in stages:
        each = [curves(log, stage) for log in logs]
        common = set.intersection(*(set(c) for c in each)) if each and all(each) else set()
        if common:
            out[stage.name] = min(sorted(common), key=lambda k: sum(c[k] for c in each))
    return out


def with_lengths(stages: Sequence[Stage], lengths: Mapping[str, int]) -> tuple[Stage, ...]:
    """The stages with each chosen length as its stopping step."""
    return tuple(Stage(**{**s.__dict__, "stop_at": lengths.get(s.name, s.stop_at)}) for s in stages)


__all__ = [
    "LABORATORY_BUDGETS",
    "MASKED_LOSSES",
    "PARTS",
    "STAGE_NAMES",
    "Stage",
    "chosen_steps",
    "curves",
    "default_stages",
    "pooled_steps",
    "with_lengths",
]
