"""Which arm and which weights a calibration's sets belong to: refused when they cross.

**One arm.** A fit pools one source's sets at the fitting windows, so they must be one
arm at several windows (:func:`~protea.core.operating_point.window_fields.assert_one_arm`):
a set id transposed from another arm would pool two. An apply reads that same arm at
its own window, so the set it is given joins the fit's sets in the same check: a
reading fitted on one arm is not applied to another's set.

**One calibration.** A source read through a lower level's out-of-fold artifact is
applied from that lower level's calibrated set: the set's method pins those weights as
the weights it applied (:func:`~protea.core.operating_point.declared_for.applied_weights`)
and, for a regime calibration, applies the label the fit read
(:func:`~protea.core.operating_point.applied_label`).
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from typing import Any

from sqlalchemy.orm import Session

from protea.core.operating_point import applied_label
from protea.core.operating_point.declared_for import applied_weights
from protea.core.operating_point.window_fields import (
    WindowArmsDiffer,
    arm_at_window,
    assert_one_arm,
)
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights


def refuse_other_arms(session: Session, sets: Mapping[str, str], *, what: str) -> None:
    """Refuse unless ``sets`` (by window, or window and use) are one arm, naming each field."""
    try:
        assert_one_arm({key: arm_at_window(session, set_id) for key, set_id in sets.items()})
    except WindowArmsDiffer as exc:
        raise CalibrationRefused(f"{what}: {exc}") from exc


def refuse_unless_applied_from(
    session: Session, row: Mapping[str, Any], weights_id: str, label: str | None, *, what: str
) -> None:
    """Refuse a set not applied from ``weights_id`` (under ``label`` for a regime calibration)."""
    weights = session.get(ModelWeights, uuid.UUID(str(weights_id)))
    if weights is None:
        raise CalibrationRefused(f"{what}: weights {weights_id} are not stored")
    if str(weights.id) not in applied_weights(session, row.get("method_id")):
        raise CalibrationRefused(
            f"{what} ({row['id']}) was not applied from weights {weights_id}, whose out-of-fold "
            "artifact the fit read for it; a calibration combines the calibrations it was "
            "fitted on"
        )
    found = applied_label(row.get("meta"))
    if weights.kind == "regime_calibration" and found != label:
        raise CalibrationRefused(
            f"{what} ({row['id']}) applies weights {weights_id} to {found!r}, and the fit read "
            f"them for {label!r}"
        )


__all__ = ["refuse_other_arms", "refuse_unless_applied_from"]
