"""Shared helper for child operations that report progress to a parent job.

Used by ``store_embeddings``, ``store_predictions`` and
``export_segment_encoder_inputs``: each child batch increments the parent's
``progress_current`` and, if it was the last batch, transitions the parent
from RUNNING to SUCCEEDED.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, and_, func, or_, select
from sqlalchemy import update as sa_update
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus

#: The ``error_code`` ``stale_job_reaper`` leaves on a job it gave up on.
#:
#: A parent carrying it did not fail. A deferred coordinator clears its lease
#: once its own work is done, and the reaper marks it FAILED when its children
#: stop emitting for longer than its window; the children can and do arrive
#: afterwards. Measured: ``b185a6d0`` was failed this way at exactly six hours,
#: with progress ``0/7``. Any OTHER code on a FAILED parent is a real failure,
#: and the work of its children is not wanted.
REAPED = "lease_expired"

#: A parent whose children's progress still counts: it is running, or the reaper
#: giving up is the only reason it is not.
_STILL_COUNTS = or_(
    Job.status == JobStatus.RUNNING,
    and_(Job.status == JobStatus.FAILED, Job.error_code == REAPED),
)

#: The same predicate under a public name, for the modules outside this contract that
#: need it.
STILL_COUNTS = _STILL_COUNTS


def in_flight(now: datetime) -> ColumnElement[bool]:
    """A coordinator whose children are still in flight, as of ``now``.

    RUNNING, whatever its count: a waiting coordinator stays RUNNING until its last child
    is stored, and the reaper is what decides a RUNNING row is dead.

    Or failed by the reaper while its children STILL ARRIVE: its count short of its total
    AND a job event within the reaper's own liveness window
    (``worker.reaper_event_grace_seconds``), the signal #1096 judges a waiting
    coordinator by. Without the time bound a reaped coordinator whose children were
    discarded stays incomplete forever: ``b185a6d0`` (compute_embeddings, reaped on
    2026-10-30 at 0 of 7, its seven batches skipped the next day) matched, and would have
    held the card for good.

    ``coalesce`` because a count never advanced is NULL, and NULL < total reads as false.
    Built from ``STILL_COUNTS``, so a change in what the reaper's FAILED means reaches every
    reader: the card guard (``protea.core.operations._card_guard``) and the GPU
    availability endpoint.
    """
    from protea.config.tuning import get_tuning

    grace = timedelta(seconds=get_tuning().worker.reaper_event_grace_seconds)
    recent = (
        select(JobEvent.id).where(JobEvent.job_id == Job.id, JobEvent.ts >= now - grace).exists()
    )
    return and_(
        _STILL_COUNTS,
        or_(
            Job.status == JobStatus.RUNNING,
            and_(func.coalesce(Job.progress_current, 0) < Job.progress_total, recent),
        ),
    )


# WHY THE INCREMENT COALESCES, and why the fix is here rather than only in the
# callers. ``update_parent_progress`` used to increment with
# ``Job.progress_current + 1``, and in SQL **NULL + 1 is NULL**. A coordinator
# that dispatched without initialising its counter could therefore never
# advance it: every child incremented NULL to NULL, the equality that closes
# the parent was never true, and the job stayed RUNNING for ever over work that
# had fully landed.
#
# Measured on 2026-11-08 on job ``608af098``: both children encoded and stored
# their shards, 128 and 33 sequences and 537 MB between them, nothing was left
# uncoded and nothing died, and the parent never closed. Two of the five
# deferred coordinators were missing ``progress_current=0``, so the guard lives
# in the mechanism: a rule that depends on the next caller remembering produces
# a third one that forgets.
#
# The reaper does not rescue it either. A deferred coordinator is recognised by
# its ``job.dispatched`` event and gets a six hour silence window, after which
# it is marked FAILED: a failed job over verified work, which is the mirror of
# the job that reports success over work that never landed.
def update_parent_progress(
    session: Session,
    parent_job_id: UUID,
    emit: EmitFn,
    *,
    event_name: str,
    result: Mapping[str, Any] | None = None,
) -> None:
    """Atomically increment parent progress; mark SUCCEEDED if last batch.

    Returns silently if the parent has not yet seen all its batches
    (``progress_current < progress_total``) or if no longer RUNNING.

    The ``event_name`` is the operation-specific suffix used in the
    ``emit`` call when the parent transitions to SUCCEEDED, e.g.
    ``"store_embeddings.parent_succeeded"`` or
    ``"store_predictions.parent_succeeded"``. The DB-level event row is
    always written as ``job.succeeded`` so downstream consumers see a
    uniform name regardless of which child closed the parent.

    ``result``, when the last child computes the parent's result, goes on the
    ``job.succeeded`` row under ``result``, where a job closed by its own run
    carries its own (``export_segment_encoder_inputs``).
    """
    row = session.execute(
        sa_update(Job)
        .where(Job.id == parent_job_id, _STILL_COUNTS)
        .values(progress_current=func.coalesce(Job.progress_current, 0) + 1)
        .returning(Job.progress_current, Job.progress_total, Job.status)
    ).fetchone()

    if row is None or row.progress_current != row.progress_total:
        return

    # ``returning`` gave the status as it WAS, because that statement does not
    # touch it. FAILED here can only be the reaper: ``_STILL_COUNTS`` admits no
    # other failure.
    recovered = row.status == JobStatus.FAILED
    closed = session.execute(
        sa_update(Job)
        .where(Job.id == parent_job_id, _STILL_COUNTS)
        .values(status=JobStatus.SUCCEEDED, finished_at=func.now(), error_code=None)
        .returning(Job.id)
    ).fetchone()

    if closed:
        session.add(
            JobEvent(
                job_id=parent_job_id,
                event="job.succeeded",
                fields=_succeeded_fields(recovered, result),
                level="info",
            )
        )
        reported = {"parent_job_id": str(parent_job_id)}
        if recovered:
            reported["recovered_from"] = REAPED
        emit(event_name, None, reported, "info")


def _succeeded_fields(recovered: bool, result: Mapping[str, Any] | None) -> dict[str, object]:
    """The fields of the ``job.succeeded`` row the last child writes for its parent."""
    fields: dict[str, object] = {"via": "last_batch_stored"}
    if result is not None:
        fields["result"] = dict(result)
    if recovered:
        # Cleared on the ROW, because a SUCCEEDED job carrying the reason it
        # failed contradicts itself and anything reading ``error_code`` as
        # "why this failed" would be wrong about it. Kept HERE so the
        # recovery stays on the record.
        fields |= {"recovered_from": REAPED, "was": JobStatus.FAILED.value}
    return fields
