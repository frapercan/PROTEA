"""Whose threshold a set is read at, and on which window it may be read there.

A set is read at a declared threshold by a reading (``read_operating_point``), by a
comparison at a fixed point (``compare_paired_panels``) and by the coverage guarantee,
always on a window. The weights that declare the threshold were fitted on the labels of
their fitting windows, so they are refused on a window that starts before those labels
end (:func:`protea.core._evaluation_leakage.refuse_late_weights`): the threshold would
have seen what the window scores.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

    from protea.core.operating_point import ReadAt


def refuse_unless_declared_for(
    session: Session, weights: Any, document: dict[str, Any], read: ReadAt
) -> None:
    """Refuse weights fitted on labels that end after the start of the window the set is read on."""
    from protea.core._evaluation_leakage import refuse_late_weights
    from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

    window = session.get(EvaluationSet, uuid.UUID(str(read.window_id)))
    if window is None:
        from protea.core.operating_point import DeclaredThresholdUnreadable

        raise DeclaredThresholdUnreadable(
            f"window {read.window_id} is not stored, so weights {weights.id} cannot be dated "
            "against it"
        )
    refuse_late_weights(session, weights.id, window)


__all__ = ["refuse_unless_declared_for"]
