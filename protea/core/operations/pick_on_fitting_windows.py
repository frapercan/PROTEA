"""Pick among a choice's declared candidates on the fitting windows (decision 10, step 3).

The job's payload is the choice's declaration, written before anything is read: the
choice's name (the label its confirmation declares), the candidates (each a label and
the weights its image is read from, with the label inside them when the weights hold
several sources), the reference and the order, reference first. The result records
the declaration and its digest (``choice_digest``), which the confirmation's "once
per choice" keys on. Each candidate's fitting-window image is read from its weights: the
pooled out-of-fold calibrated ``f_micro_w`` at its own declared threshold, per
evaluator cell, rendered to four decimals (an unfitted candidate's reading, a fitted
candidate's own fit). Every candidate must have been fitted on the same fitting
windows under the same fold assignment, weighted by the same information-accretion
set per window, or their images are not comparable. The pick
(:func:`protea.core.operating_point.choice.pick_on_images`) and its table are the
job's result.

**The calibration identity** of a regime calibration of several sources is picked once,
on the out-of-fold image of rung 8's calibrated maximum fitted under each identity
(the author's rule, 2026-11-29), never on one sub-source's image and never once per
sub-source: each candidate's weights are a calibrated maximum whose sub-sources were
all calibrated under one identity, the candidates differ in that identity and in
nothing else, and the result records, per candidate, the rung-8 fit its image came
from (``image_from``: its weights, name, rule, out-of-fold artifact, identity and the
calibration of each sub-source).

**The members of a stratum mixture** (``mixture_members``, rung 13's one choice) are
picked on the mixtures' own out-of-fold images, which their fits record as every other
candidate's fit does. Each candidate's weights are a stratum mixture with weights on the
simplex (the one-member-per-stratum selector, a diagnostic never applied to the
selection window, is refused); no two candidates take the same members; and the
candidates differ in their members and in nothing else: the rest of their recipes (the
combination rule and its version, the objective, the weighting, the levels of the
strata, the folds and the fitting windows) is the same in every candidate, and a key
that differs is named. The result records each candidate's members (``members``). The
choice reads stratum mixtures only, and a stratum mixture is a candidate of no other
choice.

The pick is confirmed once on the selection window by ``compare_paired_panels``, whose
ladder declaration has the role ``choice_confirmation`` and names this job; when the
reference stays there is nothing to confirm.

Picks among a choice's declared candidates on the fitting windows, the fitting-window
image of the adoption rule. A job on ``protea.jobs``. Its payload is the declaration, written
before anything is read: the ``choice`` (the label its confirmation declares, one of
:data:`protea.core.ladder_declaration.CHOICE_RUNGS`), ``candidates`` (each ``label``,
``weights_id`` and, for weights of several sources, ``label_in_weights``), the
``reference`` and the ``order``, reference first. Each candidate's image is its pooled
out-of-fold calibrated ``f_micro_w`` per cell, rendered to four decimals, read from its
weights; candidates fitted on other windows, under another fold assignment or another
information-accretion set per window are refused. Out on a loss of 0.01 or more in some
cell; then the most cells gaining 0.01 or more, the largest smallest gain and the
declared order; the reference stays when nothing gains
(:mod:`protea.core.operating_point.choice`). The table, the pick, the declaration and its
digest (``choice_digest``) are the job's result.

The calibration identity (``calibration_identity``) of a regime calibration of several
sources is picked once, on the out-of-fold image of rung 8's calibrated maximum fitted
under each identity: every candidate is a calibrated maximum whose sub-sources were all
calibrated under one identity, the candidates differ in that identity alone, and the
result records the rung-8 fit each image came from (``image_from``).

The members of a stratum mixture (``mixture_members``) are picked on the mixtures' own
images: every candidate is a stratum mixture with weights on the simplex, the candidates
differ in their members alone and no two take the same members, and the result records
each candidate's members (``members``). A stratum mixture is a candidate of no other
choice.

The pick is confirmed once by ``compare_paired_panels`` with the role
``choice_confirmation``, naming this job: on the selection window (role ``validation``),
the picked candidate's set against the reference's, each applied from its weights under
the label its image was read at, once per choice. Which comparisons count as a read of the selection window: every other
``compare_paired_panels`` job that is queued, running or done (QUEUED, RUNNING,
SUCCEEDED) whose ladder declaration has an adoption role (``against_reference``,
``choice_confirmation``, ``sub_source_calibration``, ``comparator``,
``against_previous_stack_version``). A confirmation is refused when one of them read the
same pair either way round (the same two declared-threshold weights or the same two
evaluation results), when another confirmation confirms the same choice on the same
selection window, or when another confirmation names a pick of the same declaration
(its ``choice_digest``, over the canonical declaration: the reference first, the other
candidates sorted, the declared order kept). Once a pair is confirmed, every later
comparison of an adoption role of it, either way round, is refused.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.ladder_declaration import CHOICE_RUNGS
from protea.core.operating_point.choice import CandidateImage, pick_on_images
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import (
    ChoiceCandidate,
    PickOnFittingWindowsPayload,
)
from protea.core.operations.fit_stratum_mixture import KIND as MIXTURE_KIND
from protea.core.stratum_mixture import SIMPLEX
from protea.core.utils import contract_payload

#: The weights kinds whose document holds an out-of-fold image per cell: the calibrations,
#: the identity gate, the trees over the sources (whose objective is picked here) and the
#: stratum mixture (whose members are picked here, and nothing else of it).
IMAGE_KINDS: tuple[str, ...] = (
    "regime_calibration",
    "calibrated_maximum",
    "reranker_over_sources",
    "stratum_mixture_weights",
)


def image_entry(
    document: dict[str, Any], candidate: ChoiceCandidate
) -> tuple[dict[str, Any], str | None]:
    """The entry a candidate's image is read from, and the label its sets apply.

    A regime calibration's source (named by ``label_in_weights``, or its only one), whose
    applied sets apply that label; or the identity gate's one output, whose sets apply
    no single label.
    """
    if "sources" not in document:
        if candidate.label_in_weights is not None:
            raise CalibrationRefused(
                f"candidate {candidate.label!r}: weights {candidate.weights_id} hold one output, "
                f"not sources; it names no label_in_weights ({candidate.label_in_weights!r})"
            )
        return dict(document), None
    sources = document.get("sources") or {}
    label = candidate.label_in_weights
    if label is None:
        if len(sources) != 1:
            raise CalibrationRefused(
                f"candidate {candidate.label!r}: weights {candidate.weights_id} hold sources "
                f"{sorted(sources)}; name the one its image is read from (label_in_weights)"
            )
        label = next(iter(sources))
    if label not in sources:
        raise CalibrationRefused(
            f"candidate {candidate.label!r}: weights {candidate.weights_id} hold no source "
            f"{label!r}; they hold {sorted(sources)}"
        )
    return dict(sources[label]), label


@dataclass(frozen=True)
class Imaged:
    """A candidate's image, what makes two images comparable, and what its sets apply."""

    image: CandidateImage
    frame: dict[str, Any]
    record: dict[str, Any]


def candidate_image(session: Session, store: Any, candidate: ChoiceCandidate) -> Imaged:
    """A candidate's image per cell, its comparability frame, and the record of its weights."""
    registered = records.read_fit(session, store, candidate.weights_id, IMAGE_KINDS)
    entry, label = image_entry(registered.document, candidate)
    cells = {cell: float(v["f_micro_w_rendered"]) for cell, v in (entry.get("cells") or {}).items()}
    document = registered.document
    frame = {
        "fitting_windows": sorted(document.get("fitting_windows") or []),
        "fold_assignment_digest": (document.get("fold_assignment") or {}).get("digest"),
        "th_step": document.get("th_step"),
        "information_accretion_sets": {
            window: found.get("id")
            for window, found in sorted((document.get("information_accretion_sets") or {}).items())
        },
    }
    record = {
        "weights_id": str(registered.weights.id),
        "kind": registered.weights.kind,
        "label_in_weights": label,
    }
    return Imaged(CandidateImage(candidate.label, cells), frame, record)


#: The choice made once on the calibrated maximum's image, for every sub-source at once.
IDENTITY_CHOICE = "calibration_identity"


def identity_image(session: Session, store: Any, candidate: ChoiceCandidate) -> dict[str, Any]:
    """The rung-8 fit a calibration-identity candidate's image comes from, and its identity.

    The identity of a regime calibration of several sources is picked once, on the
    out-of-fold image of rung 8's calibrated maximum fitted under each identity (the
    author's rule, 2026-11-29): a candidate's weights are a calibrated maximum whose
    every sub-source was read from a regime calibration fitted under one identity, the
    candidate's. A sub-source's own image is refused, as is a maximum whose sub-sources
    mix identities.
    """
    registered = records.read_fit(session, store, candidate.weights_id, IMAGE_KINDS)
    document = registered.document
    if registered.weights.kind != "calibrated_maximum":
        raise CalibrationRefused(
            f"candidate {candidate.label!r}: the calibration identity is picked once, on the "
            "out-of-fold image of rung 8's calibrated maximum fitted under each identity; weights "
            f"{candidate.weights_id} are {registered.weights.kind!r}, one sub-source's image"
        )
    subs: dict[str, dict[str, Any]] = {}
    alike: dict[str, Any] = {"rule": document.get("rule"), "sub_sources": {}}
    recipe = document.get("recipe") or {}
    for label, sub in sorted((recipe.get("sub_sources") or {}).items()):
        lower = records.read_fit(
            session, store, str(sub["out_of_fold_weights_id"]), ("regime_calibration",)
        )
        recipe = dict(lower.document.get("recipe") or {})
        subs[label] = {
            "weights_id": str(lower.weights.id),
            "label_in_weights": sub.get("label_in_weights"),
            "identity": recipe.pop("identity", None),
        }
        alike["sub_sources"][label] = {
            "kind": sub.get("kind"),
            "label_in_weights": sub.get("label_in_weights"),
            "recipe": recipe,
        }
    identities = sorted({str(sub["identity"]) for sub in subs.values()})
    if len(identities) != 1:
        raise CalibrationRefused(
            f"candidate {candidate.label!r}: the sub-sources of maximum {candidate.weights_id} "
            f"were calibrated under identities {identities}; a candidate is one identity"
        )
    return {
        "weights_id": str(registered.weights.id),
        "name": document.get("name"),
        "rule": document.get("rule"),
        "out_of_fold_artifact": document.get("out_of_fold_artifact"),
        "identity": identities[0],
        "sub_sources": subs,
        "alike": alike,
    }


def refuse_unless_one_identity_apart(images: dict[str, dict[str, Any]]) -> None:
    """The candidates' maxima differ in the identity of their calibrations, and in nothing else."""
    identities = [image["identity"] for image in images.values()]
    if len(set(identities)) != len(identities):
        raise CalibrationRefused(
            f"the candidates' identities are {identities}: each candidate is one identity, "
            "named once"
        )
    distinct = {repr(image["alike"]) for image in images.values()}
    if len(distinct) > 1:
        raise CalibrationRefused(
            "the candidates' maxima differ in more than the calibration identity (their rule, "
            "their sub-sources or their calibrations' other recipe keys); the choice compares "
            "the identity alone"
        )


#: The stratum mixture's one choice: which members a mixture takes, picked once on the
#: images of mixtures that differ in their members alone.
MEMBERS_CHOICE = "mixture_members"


def refuse_kinds_outside_the_choice(choice: str, imaged: dict[str, Imaged]) -> None:
    """Under the members choice every candidate is a stratum mixture, and under no other.

    A choice of another rung picks a setting of that rung's method, which a mixture's image,
    read after every member it mixes, does not isolate; the members choice compares a
    mixture with mixtures only.
    """
    kinds = {label: str(found.record["kind"]) for label, found in imaged.items()}
    mixtures = sorted(label for label, kind in kinds.items() if kind == MIXTURE_KIND)
    if choice == MEMBERS_CHOICE and len(mixtures) < len(kinds):
        others = {label: kind for label, kind in kinds.items() if kind != MIXTURE_KIND}
        raise CalibrationRefused(
            f"the choice {MEMBERS_CHOICE!r} picks among stratum mixtures that differ in their "
            f"members alone; candidates {others} are not stratum mixtures ({MIXTURE_KIND!r})"
        )
    if choice != MEMBERS_CHOICE and mixtures:
        raise CalibrationRefused(
            f"candidates {mixtures} are stratum mixtures, whose one choice is {MEMBERS_CHOICE!r}; "
            f"{choice!r} is a choice of rung {CHOICE_RUNGS[choice]!r}"
        )


def members_image(session: Session, store: Any, candidate: ChoiceCandidate) -> dict[str, Any]:
    """The mixture a members candidate's image is read from: its members and the rest of its recipe.

    A stratum mixture's recipe names its members (each by its label, with the calibration
    whose out-of-fold artifact it is read through and its label there) beside what the
    candidates of the choice share: the combination rule and its version, the objective,
    the weighting, the levels of the strata, the folds and the fitting windows. A mixture
    weighted other than on the simplex is refused: the one-member-per-stratum selector is a
    diagnostic read on the fitting windows only, never applied to the selection window,
    where the pick is confirmed.
    """
    registered = records.read_fit(session, store, candidate.weights_id, (MIXTURE_KIND,))
    recipe = dict(registered.document.get("recipe") or {})
    if recipe.get("weighting") != SIMPLEX:
        raise CalibrationRefused(
            f"candidate {candidate.label!r}: weights {candidate.weights_id} are a stratum mixture "
            f"weighted {recipe.get('weighting')!r}; the choice {MEMBERS_CHOICE!r} picks among "
            f"mixtures weighted {SIMPLEX!r}, which its confirmation applies to the selection "
            "window (the one-member-per-stratum selector is a diagnostic of the fitting windows)"
        )
    members = dict(recipe.pop("members", None) or {})
    return {"members": members, "alike": recipe}


def refuse_unless_members_apart(mixtures: dict[str, dict[str, Any]]) -> None:
    """The candidates' mixtures differ in their members, and in nothing else.

    A candidate's membership is the set of its members' images (each member's calibration
    and the label inside it, whatever the member is called): two candidates of one
    membership are one candidate named twice. Every other key of the mixtures' recipes is
    the same in every candidate; a key that differs is named, with each candidate's value.
    """
    named: dict[frozenset[tuple[str, str]], str] = {}
    for label, found in mixtures.items():
        membership = frozenset(
            (str(member["out_of_fold_weights_id"]), str(member["label_in_weights"]))
            for member in found["members"].values()
        )
        if membership in named:
            shared = ", ".join(
                f"{inner!r} of weights {weights}" for weights, inner in sorted(membership)
            )
            raise CalibrationRefused(
                f"candidates {named[membership]!r} and {label!r} take the same members "
                f"({shared}: each member's calibration and the label inside it); each candidate "
                "is one membership, named once"
            )
        named[membership] = label
    keys = sorted({key for found in mixtures.values() for key in found["alike"]})
    values = {key: {label: m["alike"].get(key) for label, m in mixtures.items()} for key in keys}
    differ = {
        f"recipe.{key}": by_label
        for key, by_label in values.items()
        if len({json.dumps(value, sort_keys=True) for value in by_label.values()}) > 1
    }
    if differ:
        raise CalibrationRefused(
            f"the candidates' mixtures differ in more than their members, in {sorted(differ)} "
            f"({differ}); the choice {MEMBERS_CHOICE!r} compares the members alone"
        )


def refuse_incomparable(frames: dict[str, dict[str, Any]]) -> None:
    """Every candidate fitted on the same windows, folds, grid and accretion set per window."""
    distinct = {repr(sorted(f.items())) for f in frames.values()}
    if len(distinct) > 1:
        raise CalibrationRefused(
            f"the candidates were fitted on different windows, folds, grids or accretion sets "
            f"({frames}); their fitting-window images are not comparable"
        )


class PickOnFittingWindowsOperation:
    """The fitting-window image of the adoption rule over a choice's candidates."""

    name = "pick_on_fitting_windows"
    description = (
        "Pick among a choice's declared candidates on the fitting windows: from each candidate's "
        "pooled out-of-fold calibrated f_micro_w per cell, out on a loss of 0.01 or more in some "
        "cell; then the most cells gaining 0.01 or more, the largest smallest gain and the "
        "declared order; the reference stays when none gains. Writes the table and the pick. "
        "Stratum mixtures are candidates of mixture_members only, and differ in their members "
        "alone."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        candidates = payload.get("candidates") or []
        return (
            f"{payload.get('choice', '?')}: pick among {len(candidates)} candidate(s), "
            f"reference {payload.get('reference')!r}"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = PickOnFittingWindowsPayload.model_validate(contract_payload(payload))
        store = records.calibration_store()
        imaged = {c.label: candidate_image(session, store, c) for c in p.candidates}
        refuse_kinds_outside_the_choice(p.choice, imaged)
        if p.choice == MEMBERS_CHOICE:
            # Before the frames: a mixture fitted on other windows or folds is refused by
            # the recipe key it differs in.
            mixtures = {c.label: members_image(session, store, c) for c in p.candidates}
            refuse_unless_members_apart(mixtures)
            for label, found in mixtures.items():
                imaged[label].record["members"] = found["members"]
        frames = {label: found.frame for label, found in imaged.items()}
        refuse_incomparable(frames)
        if p.choice == IDENTITY_CHOICE:
            images_from = {c.label: identity_image(session, store, c) for c in p.candidates}
            refuse_unless_one_identity_apart(images_from)
            for label, found in images_from.items():
                found.pop("alike")
                imaged[label].record["image_from"] = found
        images = [found.image for found in imaged.values()]
        pick = pick_on_images(images, p.reference, p.order)
        result = {
            "choice": p.choice,
            "choice_digest": p.choice_digest(),
            "choice_declaration": p.choice_declaration(),
            "pick": pick.document(),
            "candidates": {label: found.record for label, found in imaged.items()},
            "images": {image.label: dict(image.cells) for image in images},
            "fitting": next(iter(frames.values())),
        }
        emit("pick_on_fitting_windows.picked", pick.reason, {"picked": pick.picked}, "info")
        return OperationResult(result=result)


__all__ = [
    "IDENTITY_CHOICE",
    "IMAGE_KINDS",
    "MEMBERS_CHOICE",
    "Imaged",
    "PickOnFittingWindowsOperation",
    "candidate_image",
    "identity_image",
    "image_entry",
    "members_image",
    "refuse_incomparable",
    "refuse_kinds_outside_the_choice",
    "refuse_unless_members_apart",
    "refuse_unless_one_identity_apart",
]
