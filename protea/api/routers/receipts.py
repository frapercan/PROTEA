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
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from protea.api.deps import get_operation_registry, get_session_factory
from protea.core import earlier_names
from protea.core.contracts.registry import OperationRegistry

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
           os.obo_url                AS ontology_url,
           ps.job_id                 AS set_job_id
    FROM prediction_set ps
    LEFT JOIN embedding_config ec ON ec.id = ps.embedding_config_id
    LEFT JOIN method m       ON m.id = ps.method_id
    JOIN annotation_set a    ON a.id = ps.annotation_set_id
    JOIN ontology_snapshot os ON os.id = ps.ontology_snapshot_id
    WHERE ps.id = :psid
    """
)

#: The job that wrote a set: the campaign it declared, and what its record says
#: about whether it finished.
#:
#: The completion state lives on the JOB, never on the prediction set. A
#: cancelled run leaves its written batches behind and the set it wrote
#: carries no mark saying it is partial, so a receipt read without this
#: describes a half-written run in exactly the words it would use for a
#: finished one. 131 of 258 predict jobs in this database left such a set.
#:
#: The batch counts are written by a coordinator only: it stamps the total
#: when it splits its queries and each batch adds one when it lands. A job
#: that never splits records no count, and its child jobs, when it hands work
#: to jobs of its own, are counted here instead.
_JOB = text(
    """
    SELECT j.id::text          AS job_id,
           j.operation         AS operation,
           j.meta ->> 'rung'   AS rung,
           j.meta ->> 'window' AS window,
           j.meta ->> 'axis'   AS axis,
           j.meta ->> 'scorer' AS scorer,
           j.status::text      AS status,
           j.progress_current  AS batches_done,
           j.progress_total    AS batches_total,
           (SELECT count(*) FROM job c WHERE c.parent_job_id = j.id) AS child_jobs,
           (SELECT count(*) FROM job c
             WHERE c.parent_job_id = j.id AND c.status = 'SUCCEEDED') AS child_jobs_succeeded
    FROM job j WHERE j.id = :jid
    """
)

#: What a set this one was derived from says about the run that wrote it.
_SOURCE = text(
    """
    SELECT COALESCE(meta ->> 'job_id', job_id::text) AS job_id,
           meta ->> 'scored_from'                   AS scored_from,
           meta -> 'input_sets'                     AS input_sets
    FROM prediction_set WHERE id = :sid
    """
)

#: How many sets deep a derivation is followed. The deepest the platform writes
#: is three (a calibration of a scored set of a search); a record naming more
#: is read as one the receipt cannot tell about.
_DERIVATION_DEPTH = 6


def _finished(job: dict[str, Any] | None, *, completes_in_its_own_run: bool = False) -> bool | None:
    """Did the run this job made complete, as far as its record says?

    Three answers, each on evidence only:

    - False on evidence of a partial run: a status other than SUCCEEDED, a
      batch count short of its total, or a child job that did not succeed.
    - True on positive evidence of completion: the batch count reached its
      total, every child job succeeded, or the job did all its work in its
      own run (``completes_in_its_own_run``), so its success is its completion.
    - None when the record cannot tell. No job at all is the first case: a set
      from before the receipt existed is not unfinished, it is unattributed,
      and False would accuse it of something the record cannot say. A
      coordinator that succeeded without counts is the second.

    Two missing counts are not two counts that agree, and they are not a count
    that fell short either: they are no evidence. Reading them as unfinished
    drew every scored set of the public window as a run that did not finish,
    179 of 192 receipts on 2026-11-30, because the scoring job never splits
    and so never counts.
    """
    if job is None:
        return None
    if job.get("status") != "SUCCEEDED":
        return False
    done, total = job.get("batches_done"), job.get("batches_total")
    if total is not None and (done is None or done < total):
        return False
    children = job.get("child_jobs") or 0
    if (job.get("child_jobs_succeeded") or 0) < children:
        return False
    if total is not None or children or completes_in_its_own_run:
        return True
    return None


def _completes_in_its_own_run(registry: OperationRegistry, operation: str | None) -> bool:
    """Whether a job of ``operation`` does all its work before its status turns SUCCEEDED.

    A ``job`` that hands no work on (its spec publishes to no queue) runs to the
    end in one worker before the worker records its success, so the success is
    the completion: the scoring, the native methods, an ingest, a calibration.
    A coordinator hands its work to batches that land after it returns, and an
    operation the registry does not know says nothing either way.
    """
    try:
        spec = registry.spec(operation or "")
    except KeyError:
        return False
    return spec.kind == "job" and not spec.publishes_to


def _derived_from(meta: Mapping[str, Any]) -> list[str]:
    """The sets a set's rows were derived from, as its record names them.

    A scored set names the candidates it scored (``scored_from``) and an applied
    calibration the sets it read (``input_sets``). Either covers the proteins
    its sources covered and no more, so it is as complete as they are. A set
    cut at depth 20 from a search to depth 30 is such a set: its own job is
    the scoring, which runs in one transaction and succeeds over a remnant as
    readily as over a whole run, so the run that could have stopped short is
    the search behind its candidates.
    """
    named = [meta.get("scored_from")]
    inputs = meta.get("input_sets")
    if isinstance(inputs, Mapping):
        named += [inputs[label] for label in sorted(inputs)]
    return [str(n) for n in named if n]


def _as_id(value: Any) -> uuid.UUID | None:
    """``value`` as an id, or None when it is not one: a record is read, not trusted."""
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None


@dataclass(frozen=True)
class _Run:
    """One run behind a set: the set it wrote, its job's record, and the verdict."""

    prediction_set_id: str
    job: dict[str, Any] | None
    finished: bool | None


@dataclass
class _RunReader:
    """Reads the runs behind a set: its own, then those of every set it was derived from.

    ``completes`` says whether a job of an operation does all its work in its own
    run (:func:`_completes_in_its_own_run`, over the registry the API holds).
    """

    session: Session
    completes: Callable[[str | None], bool]
    seen: set[str] = field(default_factory=set)

    def job(self, job_id: Any) -> dict[str, Any] | None:
        jid = _as_id(job_id) if job_id else None
        found = self.session.execute(_JOB, {"jid": jid}).mappings().first() if jid else None
        return dict(found) if found else None

    def runs(self, set_id: str, job_id: Any, meta: Mapping[str, Any], depth: int = 0) -> list[_Run]:
        """The run that wrote ``set_id``, then the runs of every set it was derived from.

        A source the store no longer holds, and one deeper than
        :data:`_DERIVATION_DEPTH`, is a run nobody can tell about.
        """
        self.seen.add(set_id)
        job = self.job(job_id)
        completes = self.completes(job["operation"] if job else None)
        runs = [_Run(set_id, job, _finished(job, completes_in_its_own_run=completes))]
        for source in _derived_from(meta):
            if source in self.seen:
                continue
            sid = _as_id(source) if depth < _DERIVATION_DEPTH else None
            row = self.session.execute(_SOURCE, {"sid": sid}).mappings().first() if sid else None
            if row is None:
                self.seen.add(source)
                runs.append(_Run(source, None, None))
                continue
            runs += self.runs(source, row["job_id"], row, depth + 1)
        return runs


def _completion(runs: Iterable[_Run]) -> dict[str, Any]:
    """Whether the set's run finished, and the job that answer rests on.

    Finished when every run behind the set finished, not when any did not, and
    unknown otherwise. The job described is the first that stopped short, which
    may have written a set this one was derived from (``prediction_set_id``
    names it), and otherwise the set's own.
    """
    runs = list(runs)
    verdicts = [r.finished for r in runs]
    finished = False if False in verdicts else (True if verdicts and all(verdicts) else None)
    told = next((r for r in runs if r.finished is False), runs[0] if runs else None)
    job = (told.job if told else None) or {}
    return {
        "finished": finished,
        "status": job.get("status"),
        "batches_done": job.get("batches_done"),
        "batches_total": job.get("batches_total"),
        "child_jobs": job.get("child_jobs"),
        "child_jobs_succeeded": job.get("child_jobs_succeeded"),
        "job_id": job.get("job_id"),
        "prediction_set_id": told.prediction_set_id if told else None,
    }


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
        # The current code that replaces it, when the method was registered under a code
        # renamed by its content (protea.core.earlier_names); None otherwise.
        "successor_code": earlier_names.method_code_successor(row["method_code"]),
        "instance_release": row["method_instance_release"],
        "runtime": row["method_runtime"],
        "explains": row["method_explains"],
    }


#: The cuts a scoring records in ``scoring.depth``: a depth in neighbours or in
#: distinct sequences (never both, ``_depth_unit_guard``) and a donor distance.
_SCORING_CUTS: tuple[str, ...] = ("max_k_position", "max_sequence_rank", "max_distance")


def _scoring_depth(receipt: Mapping[str, Any]) -> dict[str, Any] | None:
    """The depth a scored set read its candidates at, as its scoring recorded it.

    A scored set keeps its candidates' ``limit_per_entry``, the depth the search
    returned, so a set cut at 20 neighbours from a search to 30 said "K = 30":
    the line the author read on the public window for Ankh base, vote_fraction,
    k = 20 (2026-11-30). The cut is in ``scoring.depth``, which
    ``score_prediction_set`` writes and nothing else does. None for a set that
    was not scored, which read what its search returned.
    """
    scoring = receipt.get("scoring")
    depth = scoring.get("depth") if isinstance(scoring, Mapping) else None
    if not isinstance(depth, Mapping):
        return None
    return {cut: depth.get(cut) for cut in _SCORING_CUTS}


def _payload(
    row: Any, receipt: dict[str, Any], campaign: dict[str, Any] | None, run: dict[str, Any] | None
) -> dict[str, Any]:
    """The run, in the terms someone would describe it in.

    Split from the endpoint because the endpoint's job is to fetch and
    refuse, and this one's is to decide what a reader is told. The second
    keeps growing and the first does not. ``run`` is :func:`_completion`'s
    answer; None is a set with no run to ask about.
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
            # The depth the search returned. What a scored set read of it is
            # ``scoring_depth``; a set that was not scored read all of it.
            "neighbours": row["k"],
            "scoring_depth": _scoring_depth(receipt),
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
        "run": run or _completion([]),
        # The job that wrote the set: its receipt's, or the column every writer
        # fills when the receipt names none (a native method's set).
        "job_id": receipt.get("job_id") or _text(row.get("set_job_id")),
        "created_at": row["created_at"].isoformat(),
    }


def _text(value: Any) -> str | None:
    return str(value) if value is not None else None


@router.get("/prediction-set/{prediction_set_id}", summary="How a prediction set was produced")
def get_receipt(
    prediction_set_id: uuid.UUID,
    factory: sessionmaker[Session] = Depends(get_session_factory),
    registry: OperationRegistry = Depends(get_operation_registry),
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
        reader = _RunReader(session, lambda op: _completes_in_its_own_run(registry, op))
        runs = reader.runs(
            str(row["prediction_set_id"]), receipt.get("job_id") or row["set_job_id"], receipt
        )
    job = runs[0].job
    campaign = {k: job[k] for k in ("rung", "window", "axis", "scorer")} if job else None
    return _payload(row, receipt, campaign, _completion(runs))
