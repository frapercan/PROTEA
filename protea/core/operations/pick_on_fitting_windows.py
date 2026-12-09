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

from dataclasses import dataclass
from typing import Any

from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operating_point.choice import CandidateImage, pick_on_images
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_payload import (
    ChoiceCandidate,
    PickOnFittingWindowsPayload,
)
from protea.core.utils import contract_payload

#: The weights kinds whose document holds an out-of-fold image per cell: the calibrations,
#: the identity gate and the trees over the sources (whose objective is picked here).
IMAGE_KINDS: tuple[str, ...] = ("regime_calibration", "calibrated_maximum", "reranker_over_sources")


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
        "declared order; the reference stays when none gains. Writes the table and the pick."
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
    "Imaged",
    "PickOnFittingWindowsOperation",
    "candidate_image",
    "identity_image",
    "image_entry",
    "refuse_incomparable",
    "refuse_unless_one_identity_apart",
]
