# protea/core/operations/seal_evaluation_frames.py
"""Stamp each stored result with the frame it was produced under.

WHY THIS EXISTS. ``evaluation_result.frame`` is nullable, has no default, and
nothing in the platform writes it. Every result of this campaign carries null,
and so did every result of the one before: the census in
``audit_evaluation_frames`` found the column empty across the board and 396 rows
of 1,296 whose producing job was gone, which made them unattributable for ever.

A number that cannot be attributed cannot be compared. That is not a slogan
about tidiness: two results differing only in which accretion table weighted
their terms move by up to 0.0185 of weighted micro F, which is more than the
distance cap moves them and as much as layer depth. Reading them side by side is
reading two quantities under one name.

WHY A DIGEST AND NOT A LABEL. The column was introduced to hold a harness label,
``parity`` (``lafa`` until 2026-11-30) or ``internal``, and the audit operation says
in its own docstring why that is not enough: it marks which harness, not which
parameters, so two rows both labelled ``parity`` can still be incomparable. Writing a harness name into eight rows would
turn the surface green while changing nothing about what the numbers mean. So
the seal is a digest of the fields that have to match for two results to be
comparable, and the fields it covers are named in the emitted event rather than
left for a reader to infer.

WHAT IT REFUSES. A row whose frame cannot be recovered is not sealed, and the
operation says how many it left alone. A row already sealed under a different
digest is not overwritten, because a seal that changes silently is worse than no
seal: it would let a reader trust an attribution that had moved underneath them.
Both refusals are counted and reported.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Annotated, Any

from pydantic import Field
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, Operation, OperationResult, ProteaPayload
from protea.core.provenance import capture_provenance
from protea.core.utils import contract_payload

PositiveInt = Annotated[int, Field(gt=0)]

#: The fields that must match for two results to be measuring the same thing.
#:
#: The window fixes which annotations count as gained. The pivot fixes the graph
#: they are expressed in, and it is not implied by the window: the same window
#: reconciled under a different pivot moves whole panels, which is what the
#: phantom gap turned out to be. The accretion set fixes what weights the terms.
#: The excluded-known base fixes whether a prior-knowledge cell scores what the
#: protein already had.
#:
#: The scoring preset is deliberately NOT here. It is a level, not a frame: the
#: frame is what is held still while levels vary, and folding a level into it
#: would give every level its own frame and make the seal say nothing.
#:
#: The last three were missing, and their absence was not hypothetical. Three
#: stored results share all six of the fields above -- one window, one pivot,
#: one accretion set, all three caps null -- and sealed to one digest,
#: ``f-2ccee8875ed1f2869baea769``. One of them ran with
#: ``restrict_gt_to_predicted`` at its default and the other two with it off,
#: so one scored the predicted cohort and two scored the whole ground truth.
#: Two of those rows carry 107 proteins. The seal called all three comparable.
#:
#: Each of the three changes the number without being any part of the method:
#:
#: * ``restrict_gt_to_predicted`` decides the population. It is the cohort, and
#:   a cohort difference read through a seal that cannot see it is published as
#:   a method difference.
#: * ``th_step`` is the threshold grid cafaeval sweeps. A finer grid optimises
#:   over more candidate thresholds and reports a higher Fmax, which the
#:   payload's own field documentation says breaks numeric parity with LAFA.
#: * ``toi_file`` decides which terms count toward precision and recall at all.
#:   Null means the terms were derived from the pivot snapshot, which is a
#:   different frame from any supplied file.
#: * ``toi_rule`` decides HOW they are derived when no file is given, and the
#:   two rules are not a near thing: on the 211 -> 227 window ``pivot_terms``
#:   yields 43,558 terms and ``live_in_both_ends`` 39,028.
#:
#: Since 2026-11-20 neither is the request's. The window's gain rule names the
#: terms (``SCORED_TERMS``) and the evaluator records the rule it applied on
#: the result, as ``results.terms_of_interest.rule``, which the material reads
#: first; a result from before reads its producing request, where an absent
#: rule meant ``pivot_terms``. ``toi_file`` is retired, and stays in the
#: material for the results that were scored with one.
#:
#: The population went the same way. Every result since scores all the
#: window's targets and records ``results.population.rule = all_targets``,
#: which the material reads as ``restrict_gt_to_predicted`` false: a request
#: from before that turned the restriction off scored the same population, so
#: the two seal alike. A result from before reads its request, where an absent
#: value meant true.
#:
#: ``toi_file`` is sealed as the PATH, which is weaker than the thing that
#: matters: two different files written to one path seal alike, and one file
#: copied to two paths seals twice. That is the same weakness ``ia_file`` has
#: and the reason ``information_accretion_set_id`` is preferred over it, so the
#: terms of interest want the same treatment -- a row with a content hash --
#: rather than a better string. Until then the path is recorded, because a
#: field that changes the number and is absent from the seal is worse than one
#: recorded imperfectly.
_FRAME_FIELDS: tuple[str, ...] = (
    "evaluation_set_id",
    "pivot_snapshot_id",
    "information_accretion_set_id",
    "temporal_window",
    "max_terms",
    "max_distance",
    "restrict_gt_to_predicted",
    "th_step",
    "toi_file",
    "toi_rule",
)

#: Fields whose absence from a payload means the payload's default VALUE, not
#: the absence of a choice.
#:
#: The caps are the other case and must keep their current treatment: a payload
#: with no ``max_distance`` did not cap at some default distance, it did not cap
#: at all, so null is the honest material and the docstring of
#: :func:`frame_digest` says why. But a payload with no ``restrict_gt_to_predicted``
#: ran with it true, and scored exactly what a payload passing ``true``
#: explicitly scored. Encoding that as null would split one frame in two over
#: how the request happened to be spelled, which is the mirror image of the
#: defect this field list exists to close.
_PAYLOAD_DEFAULTS: dict[str, Any] = {
    "restrict_gt_to_predicted": True,
    "th_step": 0.01,
    "toi_rule": "pivot_terms",
    "score_reading": "raw",
}

#: Fields that joined the frame after results had already been sealed, with the
#: one value every earlier result had.
#:
#: ``score_reading`` decides where cafaeval's grid falls on the scores
#: (ADR-D55), so it changes the number exactly as ``th_step`` does: a result
#: read by percentile rank and one read raw are not measurements of the same
#: thing, and the paired comparison trusts this digest to say so. Every result
#: before the field existed was read raw.
#:
#: At that value the field is LEFT OUT of the material, so no seal minted before
#: it existed moves and the frames already filed under those seals stay true.
#: At any other value it is in, so a result read another way seals apart. The
#: alternative, adding it to :data:`_FRAME_FIELDS`, would have moved every seal
#: on record to say nothing new about any of them.
_LATER_FRAME_FIELDS: dict[str, Any] = {"score_reading": "raw"}

#: Fields read out of JSONB as text that name a number.
#:
#: ``j.payload ->> 'th_step'`` is text, so ``0.01`` and ``0.010`` arrive as two
#: strings and would seal as two frames although cafaeval swept one grid. These
#: are canonicalised through ``float`` before they reach the digest. The caps
#: are here for the same reason; they were always read as text and the hazard
#: predates this change.
_NUMERIC_FRAME_FIELDS: frozenset[str] = frozenset({"max_terms", "max_distance", "th_step"})

#: Fields naming a truth value that arrives from JSONB as text.
_BOOLEAN_FRAME_FIELDS: frozenset[str] = frozenset({"restrict_gt_to_predicted"})

#: Rows and the provenance each one can reach. ``information_accretion_set_id``
#: lives only in the producing job's payload: no column records it, which is why
#: a row without a job cannot be sealed however much else survives.
#: The frame material, as one SELECT so the bulk seal and the self seal cannot
#: read different fields. A content address whose two producers can drift is
#: not an address.
_ROW_MATERIAL = """
    SELECT r.id::text                                     AS id,
           r.frame_digest                                 AS frame,
           r.evaluation_set_id::text                       AS evaluation_set_id,
           r.temporal_window                              AS temporal_window,
           es.stats ->> 'pivot_ontology_snapshot_id'      AS pivot_snapshot_id,
           j.payload ->> 'information_accretion_set_id'   AS information_accretion_set_id,
           j.payload ->> 'max_terms'                      AS max_terms,
           j.payload ->> 'max_distance'                   AS max_distance,
           CASE WHEN r.results -> 'population' ->> 'rule' = 'all_targets' THEN 'false'
                ELSE j.payload ->> 'restrict_gt_to_predicted' END
                                                          AS restrict_gt_to_predicted,
           j.payload ->> 'th_step'                        AS th_step,
           j.payload ->> 'toi_file'                       AS toi_file,
           COALESCE(r.results -> 'terms_of_interest' ->> 'rule',
                    j.payload ->> 'toi_rule')             AS toi_rule,
           j.payload ->> 'score_reading'                  AS score_reading,
           (j.id IS NOT NULL)                             AS has_job
    FROM evaluation_result r
    LEFT JOIN evaluation_set es ON es.id = r.evaluation_set_id
    LEFT JOIN job j             ON j.id = r.job_id
"""

_ROWS = text(_ROW_MATERIAL + "\n    ORDER BY r.created_at\n")

#: The same material for one row, which is what an evaluation sealing the row
#: it just created needs.
_ONE_ROW = text(_ROW_MATERIAL + "\n    WHERE r.id = CAST(:id AS uuid)\n")

#: The same material for the rows a reader asks about, which is what resolving a
#: seal back to its frame needs (:func:`frame_materials`).
_SOME_ROWS = text(_ROW_MATERIAL + "\n    WHERE r.id = ANY(CAST(:ids AS uuid[]))\n")

#: Width of the seal.
#:
#: The seal goes in ``frame_digest`` and not in ``frame``. ``frame`` is
#: ``varchar(8)`` under a check constraint admitting exactly ``parity`` (and its
#: earlier spelling) or ``internal``: the schema settles what that column is for,
#: and it is a harness label. Writing one of its permitted values into every row
#: would turn the surface green while changing nothing about what the numbers mean,
#: which is the failure this operation exists to end rather than to commit.
_DIGEST_WIDTH = 24

_SEAL = text("UPDATE evaluation_result SET frame_digest = :frame WHERE id = CAST(:id AS uuid)")

#: Store the material beside the address.
#:
#: A digest answers whether two results are comparable and nothing else. Given
#: one alone, nobody can say which window or which accretion table it stands
#: for, and recovering it means recomputing from rows that may be gone. The
#: address without its contents is the same defect the address was introduced to
#: fix, one level along.
#:
#: ON CONFLICT DO NOTHING and not an update: the key is derived from the
#: material, so a second write of different material under one key is a
#: collision or a producer bug. Silently overwriting would make a frame mean
#: something new while every row already sealed under it kept pointing there.
_RECORD_FRAME = text("""
    INSERT INTO evaluation_frame (digest, material, fields, provenance)
    VALUES (:digest, CAST(:material AS jsonb), CAST(:fields AS jsonb),
            CAST(:provenance AS jsonb))
    ON CONFLICT (digest) DO NOTHING
""")


def _frame_value(field: str, raw: Any) -> Any:
    """One field's material: resolved to its default, then canonicalised.

    Two spellings of one run must not seal as two frames. A payload omitting
    ``th_step`` swept the same grid as one passing ``0.01``, and ``0.01`` read
    out of JSONB as text is the same grid as ``0.010``. Both collapse here, so
    the digest is a function of what cafaeval did rather than of how the
    request was written.

    A field in neither map keeps its raw value, which is how the caps stay
    null when absent: see :data:`_PAYLOAD_DEFAULTS` for why they must.
    """
    if raw is None and field in _PAYLOAD_DEFAULTS:
        raw = _PAYLOAD_DEFAULTS[field]
    if raw is None:
        return None
    if field in _BOOLEAN_FRAME_FIELDS:
        return raw if isinstance(raw, bool) else str(raw).strip().lower() == "true"
    if field in _NUMERIC_FRAME_FIELDS:
        try:
            return float(raw)
        except (TypeError, ValueError):
            # Unparseable is not the default and not absent. Keeping the raw
            # string seals it apart from every well-formed value rather than
            # quietly joining one of their frames.
            return str(raw)
    return raw


def frame_material(row: dict[str, Any]) -> dict[str, Any]:
    """The frame's fields, resolved and canonicalised: what the digest is of.

    Exists so the material stored beside the digest is the same material the
    digest was taken over. Recording the raw row instead would put a frame in
    ``evaluation_frame`` whose fields do not hash to the key they are filed
    under, and the address and its contents disagreeing is the defect storing
    the contents was meant to fix.
    """
    material = {field: _frame_value(field, row.get(field)) for field in _FRAME_FIELDS}
    for later, historical in _LATER_FRAME_FIELDS.items():
        value = _frame_value(later, row.get(later))
        if value != historical:
            material[later] = value
    return material


def frame_digest(row: dict[str, Any]) -> str | None:
    """The seal for one row, or nothing when its frame cannot be recovered.

    Content addressed, so the same frame always yields the same seal and two
    results can be compared by string equality without anyone having to know
    which fields the frame is made of. A cap absent from the payload is encoded
    as null rather than skipped, so a run that omitted it and a run that set it
    to the same value the default happens to take do not collide. Fields whose
    absence means a default VALUE are resolved to it first; :func:`_frame_value`
    draws that line and :data:`_PAYLOAD_DEFAULTS` says which side each is on.

    Returns nothing when a field that changes the meaning of the number is
    missing. That is the evaluation set alone: without it the population is
    unknown and there is nothing to seal.

    THE ACCRETION SET USED TO BE REQUIRED TOO, on the reasoning that without
    it "the weighting is unknown". That reasoning does not hold, and it is the
    mirror of the rule two lines up: an absent accretion set does not make the
    weighting unknown, it makes it known and equal to none. Null is a value
    here exactly as it is for the caps -- "a cap absent from the payload is
    encoded as null rather than skipped" -- and an unweighted frame is a
    different frame from any weighted one, which is what the digest is for.

    Measured 2026-10-27 over the seven stored results: five sealed into four
    frames and two were reported unattributable, and those two were precisely
    the runs with no ``information_accretion_set_id``. So an unweighted run
    could never carry a seal, and two unweighted runs under different caps or
    a different threshold grid were indistinguishable by the one column that
    exists to distinguish them.

    Nothing already sealed moves: ``information_accretion_set_id`` is in
    :data:`_FRAME_FIELDS` either way, so a row that carried a set id hashes the
    same material as before. The only rows that change are the ones that had
    no digest at all.
    """
    if not row.get("evaluation_set_id"):
        return None
    canonical = json.dumps(frame_material(row), sort_keys=True, separators=(",", ":"))
    return "f-" + hashlib.sha256(canonical.encode()).hexdigest()[:_DIGEST_WIDTH]


#: The material a bulk seal stored under each digest (:data:`_RECORD_FRAME`). The
#: table is a migration's and no model's, so a reader asks whether it is there.
_STORED_FRAMES = text("SELECT digest, material FROM evaluation_frame WHERE digest = ANY(:digests)")
_HAS_STORED_FRAMES = text("SELECT to_regclass('evaluation_frame') IS NOT NULL")


def frame_materials(session: Session, result_ids: Iterable[Any]) -> dict[str, dict[str, Any]]:
    """What each result's seal stands for, by result id, where the code can say.

    A seal alone names no window, no accretion table and no threshold grid. Two
    ways lead back to the fields it was taken over:

    - the row's own material, read as the seal reads it, when it still hashes
      to the stored seal. Every row its evaluation sealed (:func:`seal_one`)
      does while its producing job is kept, and :func:`seal_one` records the
      material nowhere else;
    - the material the bulk seal stored beside the digest in ``evaluation_frame``,
      for a row whose own fields no longer hash to it.

    A row with no seal, and one whose seal resolves neither way, is left out:
    its frame is unknown, which is not the same as a frame of nothing.
    """
    ids = sorted({str(i) for i in result_ids})
    if not ids:
        return {}
    resolved: dict[str, dict[str, Any]] = {}
    pending: dict[str, str] = {}
    for row in session.execute(_SOME_ROWS, {"ids": ids}).mappings():
        seal = row["frame"]
        if not seal:
            continue
        try:
            recomputed = frame_digest(row)
        except Exception:  # noqa: BLE001  (a reader never fails over a provenance column)
            recomputed = None
        if recomputed == seal:
            resolved[row["id"]] = frame_material(row)
        else:
            pending[row["id"]] = seal
    if pending and session.execute(_HAS_STORED_FRAMES).scalar():
        digests = sorted(set(pending.values()))
        stored = dict(session.execute(_STORED_FRAMES, {"digests": digests}).tuples().all())
        resolved |= {rid: stored[seal] for rid, seal in pending.items() if seal in stored}
    return resolved


def _sealable_digest(row: Any, result_id: Any, emit: EmitFn) -> str | None:
    """The seal this row takes, or nothing with the reason already reported.

    Three ways to have none and not one of them fails the caller, which is the
    whole contract: the evaluation this runs inside has already scored, and its
    numbers are not discarded because a provenance column could not be filled.
    """
    try:
        digest = frame_digest(row)
    except Exception as exc:  # noqa: BLE001  (the contract above is the point)
        # Every value here came out of the database as text or null, so nothing
        # in the digest should raise. If something does, this still must not be
        # what discards a run that scored: leave the column null, which the
        # comparability gate already reads as "not comparable yet".
        emit("seal.one_failed", None, {"id": str(result_id), "error": str(exc)}, "warning")
        return None
    if digest is None:
        emit(
            "seal.one_unattributable",
            None,
            {"id": str(result_id), "why": _why_unsealable(row)},
            "warning",
        )
        return None
    if row["frame"] is not None and row["frame"] != digest:
        emit(
            "seal.one_conflict",
            None,
            {"id": str(result_id), "stored": row["frame"], "computed": digest},
            "warning",
        )
        return None
    return digest


def seal_one(session: Session, result_id: Any, emit: EmitFn) -> str | None:
    """Seal the row an evaluation has just created, and say so.

    Called from ``evaluate_prediction_set`` rather than left to this module's bulk
    operation, because a result with no seal cannot be compared against
    anything: the comparability gate refuses an ABSENT digest, and that
    absence is not waivable by ``allow_frame_mismatch``, which waives a
    disagreement and not an absence. So an unsealed result is a run whose
    numbers cannot be used until somebody remembers to go back and stamp it.

    Read back through :data:`_ROW_MATERIAL` rather than hashed from the values
    the caller has in hand. The seal is a content address, so a row this path
    sealed and a row the bulk operation sealed have to be byte equal for the
    same frame; hashing one of them from memory and the other from the table
    is how the two drift.

    NO DRY RUN, and that is the whole reason this exists.
    :class:`SealEvaluationFramesPayload` asks to be run twice because it
    rewrites a provenance column on rows it did not make, and the first answer
    is a report of what the second would write. Here the row was created a few
    statements ago in this same transaction: the column is null, there is
    nothing to overwrite, and nothing to report before overwriting it. Asking
    twice for it is what left results unsealed until somebody remembered.
    """
    row = session.execute(_ONE_ROW, {"id": str(result_id)}).mappings().one_or_none()
    if row is None:
        emit("seal.one_missing", None, {"id": str(result_id)}, "warning")
        return None
    digest = _sealable_digest(row, result_id, emit)
    if digest is None:
        return None
    session.execute(_SEAL, {"frame": digest, "id": str(result_id)})
    emit("seal.one_done", None, {"id": str(result_id), "frame_digest": digest}, "info")
    return digest


def _why_unsealable(row: Any) -> str:
    """Which of the two missing things left this frame unrecoverable.

    One place, because the bulk seal and the self seal both report it and two
    copies of a reason drift into two different reasons for one condition.
    """
    if not row["has_job"]:
        return "no producing job, so the frame is unrecoverable"
    return "the evaluation set is missing, so the population is unknown"


class SealEvaluationFramesPayload(ProteaPayload, frozen=True):
    """Inputs for the seal.

    ``dry_run`` defaults to true. An operation that rewrites a provenance column
    should have to be asked twice, and the first answer is a report of exactly
    what the second would write.
    """

    dry_run: bool = True
    max_examples: PositiveInt = 20


@dataclass
class _Tally:
    """What one pass over the stored results found, before anything is said."""

    sealed: int = 0
    already: int = 0
    conflicts: list[dict[str, str]] = field(default_factory=list)
    unattributable: list[dict[str, str]] = field(default_factory=list)
    digests: dict[str, int] = field(default_factory=dict)


def _walk(session: Session, rows: list[dict[str, Any]], p: Any) -> _Tally:
    """Classify every row and, unless this is a dry run, write what it implies.

    Separated from ``execute`` so the method stays inside its size budget and,
    more usefully, so the classification reads as one thing: each row is
    unattributable, already correct, in conflict, or ready to seal, and those
    four are the whole vocabulary.
    """
    t = _Tally()

    for row in rows:
        digest = frame_digest(row)
        if digest is None:
            if len(t.unattributable) < p.max_examples:
                t.unattributable.append({"id": row["id"], "why": _why_unsealable(row)})
            continue

        t.digests[digest] = t.digests.get(digest, 0) + 1
        # Recorded for every row whose frame is computable, not only for
        # rows that still need the stamp. A first version wrote it inside
        # the branch that seals, so a re-run over rows already sealed
        # reported success and left the expansion empty: the operation had
        # nothing left to stamp and therefore never reached the insert. An
        # artefact that appears only on the first run of an idempotent
        # operation is one nobody will have when they need it.
        if not p.dry_run:
            session.execute(
                _RECORD_FRAME,
                {
                    "digest": digest,
                    "material": json.dumps(frame_material(row), sort_keys=True),
                    "fields": json.dumps(list(_FRAME_FIELDS)),
                    "provenance": json.dumps(capture_provenance()),
                },
            )
        current = row.get("frame")
        if current == digest:
            t.already += 1
            continue
        if current:
            if len(t.conflicts) < p.max_examples:
                t.conflicts.append({"id": row["id"], "held": current, "computed": digest})
            continue
        if not p.dry_run:
            session.execute(_SEAL, {"frame": digest, "id": row["id"]})
        t.sealed += 1

    return t


class SealEvaluationFramesOperation(Operation):
    name = "seal_evaluation_frames"
    description = (
        "Stamp evaluation_result.frame_digest with a content digest of the window, "
        "pivot, accretion set and evaluation caps each result was produced under. "
        "Leaves the frame harness label alone. Refuses rows whose provenance is "
        "unrecoverable and never overwrites a differing seal. Defaults to a dry run."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        """Say which of the two runs this is, because they differ in kind.

        The dry run reports what a stamping run would write and touches
        nothing; the second writes a provenance column. A reader scanning a job
        list has to tell them apart without opening the payload, which is the
        whole reason the operation asks to be called twice.
        """
        if payload.get("dry_run", True):
            return "dry run: report the frame digest each result would be stamped with"
        return "stamp evaluation_result.frame_digest with the digest of its window, pivot and caps"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = SealEvaluationFramesPayload.model_validate(contract_payload(payload))
        rows = [dict(r) for r in session.execute(_ROWS).mappings().all()]
        emit(
            "seal.start",
            f"{len(rows)} stored results, sealing over {len(_FRAME_FIELDS)} frame fields",
            {"rows": len(rows), "fields": list(_FRAME_FIELDS), "dry_run": p.dry_run},
            "info",
        )

        t = _walk(session, rows, p)
        sealed, already = t.sealed, t.already
        conflicts, unattributable, digests = t.conflicts, t.unattributable, t.digests

        if not p.dry_run:
            session.commit()

        n_unattributable = sum(1 for r in rows if frame_digest(r) is None)
        if n_unattributable:
            emit(
                "seal.unattributable",
                f"{n_unattributable} results cannot be sealed and were left alone",
                {"count": n_unattributable, "examples": unattributable},
                "warning",
            )
        if conflicts:
            emit(
                "seal.conflict",
                f"{len(conflicts)} results hold a different seal and were not overwritten",
                {"examples": conflicts},
                "warning",
            )
        emit(
            "seal.done",
            (
                f"{sealed} {'would be' if p.dry_run else ''} sealed, {already} already correct, "
                f"{len(digests)} distinct frames"
            ),
            {"sealed": sealed, "already": already, "frames": digests},
            "info",
        )
        return OperationResult(
            result={
                "dry_run": p.dry_run,
                "rows": len(rows),
                "sealed": sealed,
                "already_sealed": already,
                "unattributable": n_unattributable,
                "conflicts": len(conflicts),
                "distinct_frames": len(digests),
                "frame_fields": list(_FRAME_FIELDS),
            }
        )
