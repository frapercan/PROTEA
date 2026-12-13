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

Each stage's length is chosen on a named validation scalar, its criterion (block design 3.4,
:data:`CRITERIA`): ``terms``, the term codec's loss; ``sets``, the reconstruction and term codec
losses under their training weights (:data:`SETS_CRITERION`); ``masked`` and
``masked_continued``, the decoding loss per example kind weighted by the calibrated kind shares
(:data:`MASKED_CRITERION`). The laboratory's fit chose on the term codec's loss, the
reconstruction loss and the decoding loss (:data:`LABORATORY_CRITERIA`).

One selection rule serves every fit (:data:`SELECTION_RULE`): a stage's chosen step is the
validated step of the smallest criterion, the earliest on ties. An inner fit keeps those
weights and continues the next stage from them (:func:`chosen_steps` reads the same step from
its log); a fold model stops each stage at its inner fit's choice; the full model stops at the
argmin of the inner curves summed over the outer folds (:func:`pooled_steps`), and needs no
validation set. Standard library only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

#: The trained parts of the model, by their names in ``WorldModel.parts``.
PARTS: tuple[str, ...] = ("terms", "sets", "fusion", "head", "probe")
#: The losses of the masked stages.
MASKED_LOSSES: tuple[str, ...] = ("decoding", "latent", "reconstruction", "term_codec", "readback")
#: The stages in order.
STAGE_NAMES: tuple[str, ...] = ("terms", "sets", "masked", "masked_continued")
#: The sets stage's scalar: the reconstruction and term codec losses under their training weights.
SETS_CRITERION = "reconstruction_and_term_codec"
#: The masked stages' scalar: the decoding loss per example kind, weighted by the kind shares.
MASKED_CRITERION = "decoding_by_kind"
#: Each stage's validation scalar (block design 3.4).
CRITERIA: dict[str, str] = {
    "terms": "term_codec",
    "sets": SETS_CRITERION,
    "masked": MASKED_CRITERION,
    "masked_continued": MASKED_CRITERION,
}
#: The laboratory's validation scalars, which its port check passes.
LABORATORY_CRITERIA: dict[str, str] = {
    "terms": "term_codec",
    "sets": "reconstruction",
    "masked": "decoding",
    "masked_continued": "decoding",
}
#: How a fit chooses a stage's step on its curve, recorded with every fit.
SELECTION_RULE = "argmin: the validated step of the smallest criterion, the earliest on ties"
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
    criterion: str = MASKED_CRITERION
    stop_at: int | None = None

    @property
    def last_step(self) -> int:
        return self.steps if self.stop_at is None else min(int(self.stop_at), self.steps)


def default_stages(
    budgets: Mapping[str, int] | None = None,
    lr: float = 1e-3,
    criteria: Mapping[str, str] | None = None,
) -> tuple[Stage, ...]:
    """The four stages with the given budgets (the laboratory's by default) and criteria
    (block design 3.4's by default, :data:`CRITERIA`)."""
    s = {**LABORATORY_BUDGETS, **(budgets or {})}
    c = {**CRITERIA, **(criteria or {})}
    return (
        Stage(
            "terms",
            s["terms"],
            ("term_codec",),
            ("terms",),
            batches=False,
            sequence_regulariser=False,
            lr=lr,
            criterion=c["terms"],
        ),
        Stage(
            "sets",
            s["sets"],
            ("reconstruction", "term_codec"),
            ("terms", "sets"),
            sequence_regulariser=False,
            lr=lr,
            criterion=c["sets"],
        ),
        Stage("masked", s["masked"], MASKED_LOSSES, PARTS, lr=lr, criterion=c["masked"]),
        Stage(
            "masked_continued",
            s["masked_continued"],
            MASKED_LOSSES,
            PARTS,
            lr=lr,
            criterion=c["masked_continued"],
        ),
    )


def curves(log: Sequence[Mapping[str, Any]], stage: Stage) -> dict[int, float]:
    """The stage's criterion by stage step, from a fit's validation log."""
    return {
        int(entry["stage_step"]): float(entry[stage.criterion])
        for entry in log
        if entry["stage"] == stage.name and stage.criterion in entry
    }


def argmin_step(curve: Mapping[int, float]) -> int:
    """:data:`SELECTION_RULE` on one curve: the step of the smallest value, the earliest on ties."""
    return min(sorted(curve), key=lambda k: curve[k])


def chosen_steps(log: Sequence[Mapping[str, object]], stages: Sequence[Stage]) -> dict[str, int]:
    """Per stage the step :data:`SELECTION_RULE` chooses on the stage's validation curve: the
    step whose weights the fit kept."""
    out = {}
    for stage in stages:
        curve = curves(log, stage)
        if curve:
            out[stage.name] = argmin_step(curve)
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
            out[stage.name] = argmin_step({k: sum(c[k] for c in each) for k in common})
    return out


def with_lengths(stages: Sequence[Stage], lengths: Mapping[str, int]) -> tuple[Stage, ...]:
    """The stages with each chosen length as its stopping step."""
    return tuple(Stage(**{**s.__dict__, "stop_at": lengths.get(s.name, s.stop_at)}) for s in stages)


__all__ = [
    "CRITERIA",
    "LABORATORY_BUDGETS",
    "LABORATORY_CRITERIA",
    "MASKED_CRITERION",
    "MASKED_LOSSES",
    "PARTS",
    "SELECTION_RULE",
    "SETS_CRITERION",
    "STAGE_NAMES",
    "Stage",
    "argmin_step",
    "chosen_steps",
    "curves",
    "default_stages",
    "pooled_steps",
    "with_lengths",
]
