"""What a published number was measured with, in words.

A prediction set records how it was produced, and until now nothing could
show it. The columns name the inputs as identifiers and the receipt names
the decisions, and both are unreadable: a reader looking at a score could
see a UUID for the embedding config and nothing at all for the search
backend, the distance metric or which evidence a donor needed to vote.

This joins the receipt to the human names and returns the run in the terms
someone would describe it in. It computes nothing and stores nothing: a
field missing here is missing in the record, and the fix is to record it
rather than to infer it.
"""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from protea.api.deps import get_session_factory

router = APIRouter(prefix="/receipts", tags=["receipts"])

#: One row: the set, its receipt, and the names behind its identifiers.
#:
#: The producer is joined OUTER, the configuration and the method alike. A set
#: produced by a method has no embedding configuration (ADR-D60, decision 3),
#: and the inner join this replaced answered 404 for a set that exists, which is
#: the one confusion this endpoint refuses to make.
_RECEIPT = text(
    """
    SELECT ps.id                     AS prediction_set_id,
           ps.limit_per_entry        AS k,
           ps.distance_threshold     AS distance_threshold,
           ps.created_at             AS created_at,
           ps.meta                   AS receipt,
           ec.model_name             AS model_name,
           ec.display_name           AS model_display_name,
           ec.family                 AS model_family,
           ec.pooling                AS pooling,
           ec.max_length             AS max_length,
           ps.method_id              AS method_id,
           m.family                  AS method_family,
           m.code                    AS method_code,
           m.instance_release        AS method_instance_release,
           m.runtime                 AS method_runtime,
           m.explains                AS method_explains,
           a.source_version          AS bank_release,
           a.source_published_at     AS bank_published_at,
           os.obo_url                AS ontology_url
    FROM prediction_set ps
    LEFT JOIN embedding_config ec ON ec.id = ps.embedding_config_id
    LEFT JOIN method m       ON m.id = ps.method_id
    JOIN annotation_set a    ON a.id = ps.annotation_set_id
    JOIN ontology_snapshot os ON os.id = ps.ontology_snapshot_id
    WHERE ps.id = :psid
    """
)

#: The campaign a job declared, and whether the job finished.
#:
#: The completion state lives on the JOB, never on the prediction set. A
#: cancelled run leaves its written batches behind and the set it wrote
#: carries no mark saying it is partial, so a receipt read without this
#: describes a half-written run in exactly the words it would use for a
#: finished one. 131 of 258 predict jobs in this database left such a set.
_CAMPAIGN = text(
    """
    SELECT meta ->> 'rung'   AS rung,
           meta ->> 'window' AS window,
           meta ->> 'axis'   AS axis,
           meta ->> 'scorer' AS scorer,
           status::text      AS status,
           operation         AS operation,
           progress_current  AS batches_done,
           progress_total    AS batches_total
    FROM job WHERE id = :jid
    """
)


#: Operations that split into batches and record how many when they split: their
#: completion is the count. Any other operation's success is its completion.
_BATCHED = frozenset({"predict_go_terms", "compute_embeddings"})

#: The run behind a scored set's candidates, the one that could have stopped short.
_CANDIDATES_JOB = text("SELECT meta ->> 'job_id' FROM prediction_set WHERE id = CAST(:sid AS uuid)")


def _completion_job_id(session: Session, receipt: dict[str, Any]) -> str | None:
    """The job whose completion the set inherits.

    A scored set is as complete as the candidates it scored: scoring a remnant
    succeeds, so the scorer's own success says nothing about the candidates. Any
    other set answers for its own job.
    """
    scored_from = receipt.get("scored_from")
    if scored_from:
        candidates_job = session.execute(_CANDIDATES_JOB, {"sid": str(scored_from)}).scalar()
        if candidates_job:
            return str(candidates_job)
    return receipt.get("job_id")


def _finished(job: dict[str, Any] | None) -> bool | None:
    """Did the run that wrote this set complete?

    None when there is no job to ask, which is a third state: a set from
    before the receipt existed is not unfinished, it is unattributed, and
    reporting False would accuse it of something the record cannot say.

    Both conditions, and the total explicitly not null. Comparing two
    missing counts and finding them equal is how a gate passes the thing
    it was written to stop.
    """
    if job is None:
        return None
    if job.get("status") != "SUCCEEDED":
        return False
    operation = job.get("operation")
    if operation is not None and operation not in _BATCHED:
        # Scoring, an ingest, the own annotations: nothing to count, and a job that
        # succeeded is done. Reading their missing counts as unfinished drew every
        # scored set of the public ablation as "did not finish" (2026-11-25).
        return True
    done, total = job.get("batches_done"), job.get("batches_total")
    return total is not None and done == total


def _donors(policy: dict[str, Any] | None) -> dict[str, Any]:
    """Which donors were allowed to vote, said rather than listed.

    The evidence list is thirteen codes long and nobody reads it as a list.
    What a reader wants is whether electronic annotations were in, because
    that is the difference between two entirely different claims.
    """
    policy = policy or {}
    # Absent on every policy recorded before the fields existed, which is the
    # unrestricted pool: the dump leaves each key out at None. The donor set and
    # the channels are the corpus at the photo's cut and the channel each row had
    # there (protea.core.operations._donor_admission).
    channels = policy.get("evidence_channels")
    membership = {
        "reviewed_only": bool(policy.get("reviewed_only")),
        "admitted_by_release": policy.get("admitted_by_release"),
        "donor_set_id": policy.get("donor_set_id"),
        "evidence_channels": channels,
    }
    through = "the channels " + ", ".join(channels) + " at the cut" if channels else None
    # An empty code list admits every code, as an unset one does: every reader of
    # the policy, and the pool's cache key, read it so.
    codes = policy.get("evidence_codes") or None
    if codes is None and channels:
        return {"regime": f"the annotations of {through}", "evidence_codes": None, **membership}
    if codes is None:
        return {"regime": "every annotation in the bank", "evidence_codes": None, **membership}
    codes = list(codes)
    electronic = "IEA" in codes
    regime = (
        "experimental and curated, electronic included"
        if electronic
        else "experimental and curated only, no electronic"
    )
    return {
        # Both restrictions apply, so the regime names both.
        "regime": regime if not channels else f"{regime}; through {through}",
        "evidence_codes": codes,
        **membership,
    }


def _method(row: Any) -> dict[str, Any] | None:
    """The method row that produced the set, or None when no method row did.

    None is every set written before methods had rows of their own, whose
    ``model`` block names the configuration as it always did. A method's set
    without a configuration carries None in every field of that block.
    """
    if row["method_id"] is None:
        return None
    return {
        "id": str(row["method_id"]),
        "family": row["method_family"],
        "code": row["method_code"],
        "instance_release": row["method_instance_release"],
        "runtime": row["method_runtime"],
        "explains": row["method_explains"],
    }


def _payload(
    row: Any, receipt: dict[str, Any], campaign: dict[str, Any] | None, job: dict[str, Any] | None
) -> dict[str, Any]:
    """The run, in the terms someone would describe it in.

    Split from the endpoint because the endpoint's job is to fetch and
    refuse, and this one's is to decide what a reader is told. The second
    keeps growing and the first does not.
    """
    return {
        "prediction_set_id": str(row["prediction_set_id"]),
        # Absent rather than guessed. A set written before the receipt
        # existed says so, instead of reporting defaults it never used.
        "has_receipt": bool(receipt),
        "model": {
            "name": row["model_name"],
            "display_name": row["model_display_name"] or row["model_name"],
            "family": row["model_family"],
            "pooling": row["pooling"],
            "max_length": row["max_length"],
        },
        "method": _method(row),
        "search": {
            "neighbours": row["k"],
            "metric": receipt.get("metric"),
            "backend": receipt.get("search_backend"),
            "distance_threshold": row["distance_threshold"],
            "aspect_separated": receipt.get("aspect_separated_knn"),
            # Whether the query was excluded from its own neighbourhood, and by
            # which rule when the run named one; absent on older receipts.
            "exclude_self_neighbour": receipt.get("exclude_self_neighbour"),
            "self_exclusion": receipt.get("self_exclusion"),
            # The space the search ran in: the transform, and the statistics row
            # that defines it by id and sha256. Absent when the search ran in the
            # configuration's own space, as on every receipt before it existed.
            "search_space": receipt.get("embedding_transform"),
        },
        "donors": {
            "bank_release": row["bank_release"],
            "bank_published_at": (
                row["bank_published_at"].date().isoformat() if row["bank_published_at"] else None
            ),
            **_donors(receipt.get("donor_policy")),
        },
        "ontology": {"obo_url": row["ontology_url"]},
        "features": receipt.get("features") or [],
        "campaign": campaign,
        # The first thing a reader needs and the last thing the set can
        # say about itself.
        "run": {
            "finished": _finished(job),
            "status": (job or {}).get("status"),
            "batches_done": (job or {}).get("batches_done"),
            "batches_total": (job or {}).get("batches_total"),
        },
        "job_id": receipt.get("job_id"),
        "created_at": row["created_at"].isoformat(),
    }


@router.get("/prediction-set/{prediction_set_id}", summary="How a prediction set was produced")
def get_receipt(
    prediction_set_id: uuid.UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
) -> dict[str, Any]:
    """The run behind a set of predictions, in readable terms.

    404 rather than an empty body when the set is unknown, because a set
    that does not exist and one that recorded nothing must not look alike.
    """
    with factory() as session:
        row = session.execute(_RECEIPT, {"psid": prediction_set_id}).mappings().first()
        if row is None:
            raise HTTPException(status_code=404, detail=f"no prediction set {prediction_set_id}")
        receipt = dict(row["receipt"] or {})
        job = None
        if receipt.get("job_id"):
            c = session.execute(_CAMPAIGN, {"jid": receipt["job_id"]}).mappings().first()
            job = dict(c) if c else None
        campaign = {k: job[k] for k in ("rung", "window", "axis", "scorer")} if job else None
        run_job = job
        completion_id = _completion_job_id(session, receipt)
        if completion_id and completion_id != receipt.get("job_id"):
            c = session.execute(_CAMPAIGN, {"jid": completion_id}).mappings().first()
            run_job = dict(c) if c else None

    return _payload(row, receipt, campaign, run_job)
