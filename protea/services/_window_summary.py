"""A window's results as its panel reads them: each arm's factors, its nine cells, its profiles.

The page that listed a window's results downloaded every result's whole row,
artefact keys and digests included, to show nine numbers a row: about 11 KB a
result, 4.5 MB at the 420 results of a batch. The panel needs less and needs it
side by side: what each arm is (model, scoring, method, how many neighbours it
read, whether a target's own sequence could vote, who could donate and through
which evidence channels, the space its search ran in, how its scores were read),
the f_micro_w of each cell with the threshold it peaks at and whether that
threshold is the grid's edge, and the strata profiles the stratification left
on the result (``results["strata"]``). One query gives all of it.

Each arm also says whether it may be read on the window at all: the release it
was fitted at against the window's t0, by the rule the dispatch guard refuses on
(:func:`protea.core.leakage_guard.training_cut_verdict`). A fitted encoder's cut
is the annotation set its configuration declares; a native method's is the
release its instance lives at, since it read the annotations of that release; a
pretrained backbone fitted on none of ours is ``not_fitted``. The verdict is a
mark and not a filter: a contaminated arm stays in the summary, saying what it is.
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import encoding_training_cut
from protea.core.declared_coverage import (
    LABEL_OUTSIDE_THE_DECLARED_COVERAGE,
    OUTSIDE_THE_DECLARED_COVERAGE,
    cells_outside_the_declared_coverage,
)
from protea.core.ia_regimes import STRICT_EXPERIMENTAL_EVIDENCE
from protea.core.leakage_guard import (
    Frame,
    LeakageRefusal,
    release_ordinal,
    training_cut_verdict,
)

#: The cells of a result, as the evaluator stores them: ``results[setting][aspect]``.
SETTINGS = ("NK", "LK", "PK")

_SUMMARY = text(
    """
    SELECT r.id::text AS id,
           r.created_at,
           r.prediction_set_id::text AS prediction_set_id,
           r.job_id::text AS job_id,
           jsonb_build_object(
               'NK', r.results -> 'NK', 'LK', r.results -> 'LK', 'PK', r.results -> 'PK',
               'reading', r.results -> 'reading', 'strata', r.results -> 'strata',
               'outside', r.results -> CAST(:outside AS text)
           ) AS results,
           ec.model_name AS model,
           ec.id::text AS embedding_config_id,
           ec.model_backend AS backend,
           trained.source_version AS config_release,
           m.instance_release AS method_release,
           sc.name AS scoring,
           -- An ingested set (ingest_method_predictions) has no method row: its
           -- producer's record names the method, and it read no neighbours.
           coalesce(m.short_name, ps.meta -> 'producer' ->> 'name') AS method,
           ps.meta -> 'scoring' -> 'depth' ->> 'max_k_position' AS depth_cut,
           coalesce(cand.limit_per_entry, ps.limit_per_entry) AS depth_retrieved,
           coalesce(cand.meta ->> 'exclude_self_neighbour',
                    ps.meta ->> 'exclude_self_neighbour') AS exclude_self,
           coalesce(cand.meta ->> 'self_exclusion',
                    ps.meta ->> 'self_exclusion') AS self_exclusion,
           coalesce(cand.meta -> 'donor_policy' -> 'evidence_codes',
                    ps.meta -> 'donor_policy' -> 'evidence_codes') AS donor_codes,
           coalesce(cand.meta -> 'donor_policy' ->> 'donor_set_id',
                    ps.meta -> 'donor_policy' ->> 'donor_set_id') AS donor_set_id,
           donor_set.name AS donor_set_name,
           coalesce(cand.meta -> 'donor_policy' -> 'evidence_channels',
                    ps.meta -> 'donor_policy' -> 'evidence_channels') AS donor_channels,
           coalesce(cand.meta -> 'embedding_transform',
                    ps.meta -> 'embedding_transform') AS search_space,
           j.payload ->> 'score_reading' AS job_reading
    FROM evaluation_result r
    JOIN prediction_set ps ON ps.id = r.prediction_set_id
    LEFT JOIN prediction_set cand ON cand.id::text = ps.meta ->> 'scored_from'
    LEFT JOIN query_set donor_set
           ON donor_set.id::text = coalesce(cand.meta -> 'donor_policy' ->> 'donor_set_id',
                                            ps.meta -> 'donor_policy' ->> 'donor_set_id')
    LEFT JOIN embedding_config ec ON ec.id = ps.embedding_config_id
    LEFT JOIN annotation_set trained ON trained.id = ec.trained_on_annotation_set_id
    LEFT JOIN scoring_config sc ON sc.id::text = ps.meta ->> 'scoring_config_id'
    LEFT JOIN method m ON m.id = ps.method_id
    LEFT JOIN job j ON j.id = r.job_id
    WHERE r.evaluation_set_id = :window
    ORDER BY r.created_at, r.id
    """
)


#: The window's two ends, as the annotation sets it spans name their releases.
_FRAME = text(
    """
    SELECT o.source_version AS t0, n.source_version AS t1
    FROM evaluation_set e
    JOIN annotation_set o ON o.id = e.old_annotation_set_id
    JOIN annotation_set n ON n.id = e.new_annotation_set_id
    WHERE e.id = :window
    """
)


def read_verdict(row: dict[str, Any], frame: Frame | None) -> tuple[str | None, int | None]:
    """``(verdict, training release)`` of an arm on the window, or ``(None, None)``.

    None when the window's ends are not release ordinals or the arm names
    neither a configuration nor a method: a verdict nobody can derive is not a
    clean one, and the page has to be able to tell.
    """
    if frame is None:
        return None, None
    if row.get("method_release") is not None:
        cut = int(row["method_release"])
        return training_cut_verdict(fitted=True, training_release=cut, frame=frame), cut
    if row.get("backend") is None:
        return None, None
    try:
        encoding = encoding_training_cut(
            row["backend"], str(row.get("model")), release_ordinal(row.get("config_release"))
        )
    except LeakageRefusal:
        # The guard refuses an encoding it cannot certify; the page shows no verdict for it.
        return None, None
    verdict = training_cut_verdict(
        fitted=encoding.fitted, training_release=encoding.training_release, frame=frame
    )
    return verdict, encoding.training_release


def _cells(results: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """``"NK:MFO"`` -> its f_micro_w, the threshold it peaks at, the edge flag and the targets."""
    out: dict[str, dict[str, Any]] = {}
    for setting in SETTINGS:
        for aspect, cell in (results.get(setting) or {}).items():
            if not isinstance(cell, dict):
                continue
            best = (cell.get("maxima") or {}).get("f_micro_w") or {}
            out[f"{setting}:{aspect}"] = {
                "f": cell.get("f_micro_w"),
                "tau": best.get("tau"),
                "edge": best.get("edge"),
                "targets": cell.get("n_targets"),
            }
    return out


def _outside(results: dict[str, Any]) -> dict[str, list[str]]:
    """The cells the result records outside its set's declared coverage, when it records some.

    Listed beside the cells so a cell missing for that reason reads as left out by
    declaration (:mod:`protea.core.declared_coverage`), not as one the run lost.
    """
    found = {OUTSIDE_THE_DECLARED_COVERAGE: results.get("outside")}
    cells = cells_outside_the_declared_coverage(found)
    return {LABEL_OUTSIDE_THE_DECLARED_COVERAGE: list(cells)} if cells else {}


def _donors(codes: list[str] | None) -> str | None:
    """``experimental`` when the donor policy kept experimental codes only, ``all`` when it
    kept any other, ``None`` without a recorded policy (a method's set, or an older one)."""
    if not codes:
        return None
    return "experimental" if set(codes) <= set(STRICT_EXPERIMENTAL_EVIDENCE) else "all"


def _donor_set(row: dict[str, Any]) -> dict[str, Any] | None:
    """The declared set of photo members the donors were restricted to, by id and name.

    ``None`` when the arm named none: every member of the photo, or every protein
    of an annotation set no photo loaded, could donate.
    """
    if not row.get("donor_set_id"):
        return None
    return {"id": row["donor_set_id"], "name": row.get("donor_set_name")}


def summary_row(row: dict[str, Any], frame: Frame | None = None) -> dict[str, Any]:
    """One result as the panel shows it, on the window ``frame`` spans.

    ``depth`` is how many neighbours the arm read: the scored set's cut when it
    has one, else what its candidate set retrieved. A method's set has no
    neighbours, so its depth is ``None`` whatever its limit per entry says; an
    ingested set is a method too, named by its producer's record.
    ``reading`` falls back on the job's payload for results stored before the
    result recorded it, and on ``raw`` before readings existed.
    """
    results = row["results"] or {}
    neighbours = row["method"] is None and row["model"] is not None
    if not neighbours:
        depth = None
    elif row["depth_cut"] is not None:
        depth = int(row["depth_cut"])
    else:
        depth = row["depth_retrieved"]
    strata = results.get("strata")
    leak, training_release = read_verdict(row, frame)
    return {
        "id": row["id"],
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "prediction_set_id": row["prediction_set_id"],
        "job_id": row["job_id"],
        "arm": {
            "model": row["model"],
            "embedding_config_id": row["embedding_config_id"],
            "scoring": row["scoring"],
            "method": row["method"],
            "depth": depth,
            "exclude_self": None if row["exclude_self"] is None else row["exclude_self"] == "true",
            # Who left with the query: its twins too ("sequence"), nobody
            # ("accession"), or nobody and after retrieval
            # ("accession_after_retrieval"). None when the run left it to the flag.
            "self_exclusion": row["self_exclusion"],
            # Which annotations it transferred: two donor policies of one model are two arms.
            "donors": _donors(row.get("donor_codes")),
            # Which members could donate, and through which channels: a breadth
            # level and a channel set of one model are arms of their own too.
            "donor_set": _donor_set(row),
            "evidence_channels": row.get("donor_channels"),
            # The receipt's block of the space its search ran in; None for its own.
            "search_space": row.get("search_space"),
            "reading": (results.get("reading") or {}).get("score_reading")
            or row["job_reading"]
            or "raw",
            "leak": leak,
            "training_release": training_release,
        },
        "cells": _cells(results),
        **_outside(results),
        "strata": None
        if not strata
        else {
            "job_id": strata.get("job_id"),
            "variant": strata.get("variant"),
            "profiles": strata.get("profiles") or {},
        },
    }


def _rows_and_frame(
    session: Session, eval_id: uuid.UUID
) -> tuple[list[dict[str, Any]], Frame | None]:
    """The window's result rows and the frame its two ends declare."""
    params = {"window": eval_id, "outside": OUTSIDE_THE_DECLARED_COVERAGE}
    rows = session.execute(_SUMMARY, params).mappings().all()
    ends = session.execute(_FRAME, {"window": eval_id}).mappings().first()
    t0, t1 = (release_ordinal(ends["t0"]), release_ordinal(ends["t1"])) if ends else (None, None)
    frame = Frame(t0, t1) if t0 is not None and t1 is not None else None
    return [dict(r) for r in rows], frame


def window_arms(session: Session, eval_id: uuid.UUID) -> dict[str, dict[str, Any]]:
    """Result id -> its arm, named by every field :func:`summary_row` names it by.

    WHY THIS EXISTS, AND WHY IT IS NOT A SECOND QUERY. Two surfaces list a
    window's results: this module's summary and
    ``/v1/annotations/evaluation-sets/{id}/results``, which the evaluation page
    reads. Each built its own arm, and the second built it from three fields --
    model, scoring and method -- for a window holding 341 results. Measured on
    the public instance, those three gave 26 distinct names, eleven of which
    named more than one arm and the worst of them 58; the fields the summary
    reads gave 339 for the same rows. A reader of that page was therefore left
    with the row's hex id as the only thing telling two results apart.

    ``_arm_identity`` already states the rule for the graph panels, the strata
    list and the per-protein view: the fields an arm is told apart by are
    written once, because a copy is how a field comes to be in three surfaces
    and not the fourth. This is that fourth surface, reading the same fields
    from the same query instead of a poorer one of its own.
    """
    rows, frame = _rows_and_frame(session, eval_id)
    return {row["id"]: summary_row(row, frame)["arm"] for row in rows}


def window_summary_data(session: Session, eval_id: uuid.UUID) -> dict[str, Any]:
    """Every result of the window, oldest first, as :func:`summary_row` shows it.

    Raises :class:`EntityNotFoundError` when the window does not exist.
    """
    from protea.services._annotations_evaluation_helpers import assert_evaluation_set_exists

    assert_evaluation_set_exists(session, eval_id)
    rows, frame = _rows_and_frame(session, eval_id)
    return {
        "evaluation_set_id": str(eval_id),
        "window_releases": [frame.start, frame.end] if frame else None,
        "results": [summary_row(row, frame) for row in rows],
    }
