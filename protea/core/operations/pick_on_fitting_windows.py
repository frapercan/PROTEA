"""Pick among a choice's declared candidates on the fitting windows (decision 10, step 3).

The job's payload is the choice's declaration, written before anything is read: the
candidates (each a label and the weights its image is read from, with the label
inside them when the weights hold several sources), the reference and the order,
reference first. Each candidate's fitting-window image is read from its weights: the
pooled out-of-fold calibrated ``f_micro_w`` at its own declared threshold, per
evaluator cell, rendered to four decimals (an unfitted candidate's reading, a fitted
candidate's own fit). Every candidate must have been fitted on the same fitting
windows under the same fold assignment, weighted by the same information-accretion
set per window, or their images are not comparable. The pick
(:func:`protea.core.operating_point.choice.pick_on_images`) and its table are the
job's result.

The pick is confirmed once on the selection window by ``compare_paired_panels``, whose
ladder declaration has the role ``choice_confirmation`` and names this job; when the
reference stays there is nothing to confirm.
"""

from __future__ import annotations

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

#: The weights kinds whose document holds an out-of-fold image per cell.
IMAGE_KINDS: tuple[str, ...] = ("regime_calibration", "calibrated_maximum")


def image_entry(document: dict[str, Any], candidate: ChoiceCandidate) -> dict[str, Any]:
    """The entry a candidate's image is read from: a source of a regime calibration, or the
    identity gate's one output."""
    if "sources" not in document:
        return dict(document)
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
    return dict(sources[label])


def candidate_image(
    session: Session, store: Any, candidate: ChoiceCandidate
) -> tuple[CandidateImage, dict[str, Any]]:
    """A candidate's image per cell, and what makes two images comparable."""
    registered = records.read_fit(session, store, candidate.weights_id, IMAGE_KINDS)
    entry = image_entry(registered.document, candidate)
    cells = {cell: float(v["f_micro_w_rendered"]) for cell, v in (entry.get("cells") or {}).items()}
    document = registered.document
    frame = {
        "fit_windows": sorted(document.get("fit_windows") or []),
        "fold_digest": (document.get("fold_assignment") or {}).get("digest"),
        "th_step": document.get("th_step"),
        "information_accretion_sets": {
            window: found.get("id")
            for window, found in sorted((document.get("information_accretion_sets") or {}).items())
        },
    }
    return CandidateImage(candidate.label, cells), frame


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
        return f"pick among {len(candidates)} candidate(s), reference {payload.get('reference')!r}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = PickOnFittingWindowsPayload.model_validate(contract_payload(payload))
        store = records.calibration_store()
        images: list[CandidateImage] = []
        frames: dict[str, dict[str, Any]] = {}
        for candidate in p.candidates:
            image, frames[candidate.label] = candidate_image(session, store, candidate)
            images.append(image)
        refuse_incomparable(frames)
        pick = pick_on_images(images, p.reference, p.order)
        result = {
            "pick": pick.document(),
            "candidates": {
                c.label: {"weights_id": c.weights_id, "label_in_weights": c.label_in_weights}
                for c in p.candidates
            },
            "images": {image.label: dict(image.cells) for image in images},
            "fitting": next(iter(frames.values())),
        }
        emit("pick_on_fitting_windows.picked", pick.reason, {"picked": pick.picked}, "info")
        return OperationResult(result=result)


__all__ = [
    "IMAGE_KINDS",
    "PickOnFittingWindowsOperation",
    "candidate_image",
    "image_entry",
    "refuse_incomparable",
]
