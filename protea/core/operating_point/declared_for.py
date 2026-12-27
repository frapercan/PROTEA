"""Whose threshold a set is read at, and on which window it may be read there.

A set is read at a declared threshold by a reading (``read_operating_point``), by a
comparison at a fixed point (``compare_paired_panels``) and by the coverage guarantee,
always on a window. The threshold must be the set's own:

- a fit's weights (``regime_calibration``, ``calibrated_maximum``,
  ``own_annotation_ranker``, ``reranker_over_sources``, ``stratum_mixture_weights``)
  declare the thresholds of the sets applied from them, so the set's method must pin
  them as the weights it applied (:data:`APPLIED_PIN_ROLES`): the fit it was applied
  from, or the threshold the coverage guarantee completed it at. A pin a fit keeps of a
  lower level it read (``calibration-input``) is not one: the maximum's set is not read
  at a sub-source's thresholds;
- a transport diagnostic's weights (``operating_threshold``) were declared on one arm's
  raw sets at the fitting windows, so the set must be that arm at its own window
  (:func:`~protea.core.operating_point.window_fields.assert_one_arm`).

The weights were fitted on the labels of their fitting windows, so they are refused on
a window that starts before those labels end
(:func:`protea.core._evaluation_leakage.refuse_late_weights`): the threshold would have
seen what the window scores.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

    from protea.core.operating_point import ReadAt

#: The pin roles by which a set's method names the weights it applied: a regime
#: calibration's, the calibrated maximum's, the threshold the guarantee completed
#: a set at, the own-annotation ranker's, whose model the image-run method's bundle
#: holds (``build_method_bundle`` pins it), the trees over the sources', and the
#: stratum mixture's table and the router's boosters. A fitted method pins its
#: weights under its kind's name
#: (``method_name_of_kind``), so each kind that declares thresholds and is applied
#: through its fitted method has its role here.
APPLIED_PIN_ROLES: tuple[str, ...] = (
    "regime-calibration",
    "calibrated-maximum",
    "declared-threshold",
    "own-annotation-ranker",
    "reranker-over-sources",
    "stratum-mixture",
    "stratum-router",
)


def applied_weights(session: Session, method_id: Any) -> set[str]:
    """The weights a method applied, by id: its pins of :data:`APPLIED_PIN_ROLES`."""
    from protea.infrastructure.orm.models.method.method import Method

    if method_id is None:
        return set()
    method = session.get(Method, uuid.UUID(str(method_id)))
    if method is None:
        return set()
    return {
        ref.partition(":")[2]
        for pin in method.pins
        if pin.role in APPLIED_PIN_ROLES
        for ref in (pin.refs or ())
        if ref.startswith("model_weights:")
    }


def _refuse_another_arm(session: Session, document: Mapping[str, Any], read: ReadAt) -> None:
    """A transport diagnostic is read on the arm it was declared on, at its own window."""
    from protea.core.operating_point.window_fields import arm_at_window, assert_one_arm

    arms = {
        str(entry["evaluation_set_id"]): arm_at_window(session, entry["prediction_set_id"])
        for entry in document.get("windows") or ()
    }
    arms[f"{read.window_id}:read"] = arm_at_window(session, read.row["id"])
    assert_one_arm(arms)


def refuse_unless_declared_for(
    session: Session, weights: Any, document: dict[str, Any], read: ReadAt
) -> None:
    """Refuse a threshold that is not the set's own, or was fitted past the window's start."""
    from protea.core._evaluation_leakage import refuse_late_weights
    from protea.core.operating_point import DeclaredThresholdUnreadable
    from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

    window = session.get(EvaluationSet, uuid.UUID(str(read.window_id)))
    if window is None:
        raise DeclaredThresholdUnreadable(
            f"window {read.window_id} is not stored, so weights {weights.id} cannot be dated "
            "against it"
        )
    refuse_late_weights(session, weights.id, window)
    if weights.kind == "operating_threshold":
        _refuse_another_arm(session, document, read)
        return
    if str(weights.id) not in applied_weights(session, read.row.get("method_id")):
        raise DeclaredThresholdUnreadable(
            f"set {read.row['id']} was not applied from weights {weights.id} ({weights.kind}): "
            "its method does not pin them as the weights it applied, so their thresholds "
            "are not its own"
        )


__all__ = ["APPLIED_PIN_ROLES", "applied_weights", "refuse_unless_declared_for"]
