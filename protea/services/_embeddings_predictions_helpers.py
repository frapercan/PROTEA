"""Per-PredictionSet query + TSV-formatting helpers extracted from
``embeddings_service``.

These pure functions own the GOPrediction/GOTerm join queries and the
output formatting (TSV columns, optional / float coercions). The
service layer keeps existence checks and re-exports the public API so
external callers continue importing
``protea.services.embeddings_service`` unchanged.
"""

from __future__ import annotations

import csv
import io
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import explainers
from protea.core.explainers.shared import ExplainedRow, not_available
from protea.core.operations._method_score_predictions import BOTH_FORMS, COMPACT_FORM, stored_form
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.embedding.go_prediction import GOPrediction
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.session import session_scope
from protea.services._prediction_set_summary import still_being_written

PREDICTIONS_TSV_COLUMNS: tuple[str, ...] = (
    "protein_accession",
    "go_id",
    "go_name",
    "go_aspect",
    "distance",
    "ref_protein_accession",
    "qualifier",
    "evidence_code",
    "identity_nw",
    "similarity_nw",
    "alignment_score_nw",
    "gaps_pct_nw",
    "alignment_length_nw",
    "identity_sw",
    "similarity_sw",
    "alignment_score_sw",
    "gaps_pct_sw",
    "alignment_length_sw",
    "length_query",
    "length_ref",
    "query_taxonomy_id",
    "ref_taxonomy_id",
    "taxonomic_lca",
    "taxonomic_distance",
    "taxonomic_common_ancestors",
    "taxonomic_relation",
    "vote_count",
    "k_position",
    "go_term_frequency",
    "ref_annotation_density",
    "neighbor_distance_std",
)


def _format_float(v: float | None) -> str:
    """Format a nullable float for TSV output (``""`` for ``None``)."""
    if v is None:
        return ""
    return f"{v:.6g}"


def _format_optional(v: Any) -> Any:
    """Render ``None`` as the empty string; otherwise pass through."""
    return "" if v is None else v


def _predictions_tsv_query(
    session: Session,
    *,
    prediction_set_id: uuid.UUID,
    accession: str | None,
    aspect: str | None,
    max_distance: float | None,
) -> Any:
    """Build the (GOPrediction, GOTerm) join query with optional filters."""
    q = (
        session.query(GOPrediction, GOTerm)
        .join(GOTerm, GOPrediction.go_term_id == GOTerm.id)
        .filter(GOPrediction.prediction_set_id == prediction_set_id)
    )
    if accession:
        q = q.filter(GOPrediction.protein_accession == accession)
    if aspect:
        q = q.filter(GOTerm.aspect == aspect.upper())
    if max_distance is not None:
        q = q.filter(GOPrediction.distance <= max_distance)
    return q.order_by(GOPrediction.protein_accession, GOPrediction.distance)


def _format_prediction_row(pred: GOPrediction, gt: GOTerm) -> list[Any]:
    """Flatten one ``(GOPrediction, GOTerm)`` pair into the TSV row order."""
    return [
        pred.protein_accession,
        gt.go_id,
        gt.name,
        gt.aspect,
        pred.distance,
        pred.ref_protein_accession,
        pred.qualifier or "",
        pred.evidence_code or "",
        _format_float(pred.identity_nw),
        _format_float(pred.similarity_nw),
        _format_float(pred.alignment_score_nw),
        _format_float(pred.gaps_pct_nw),
        _format_float(pred.alignment_length_nw),
        _format_float(pred.identity_sw),
        _format_float(pred.similarity_sw),
        _format_float(pred.alignment_score_sw),
        _format_float(pred.gaps_pct_sw),
        _format_float(pred.alignment_length_sw),
        _format_optional(pred.length_query),
        _format_optional(pred.length_ref),
        _format_optional(pred.query_taxonomy_id),
        _format_optional(pred.ref_taxonomy_id),
        _format_optional(pred.taxonomic_lca),
        _format_optional(pred.taxonomic_distance),
        _format_optional(pred.taxonomic_common_ancestors),
        pred.taxonomic_relation or "",
        _format_optional(pred.vote_count),
        _format_optional(pred.k_position),
        _format_optional(pred.go_term_frequency),
        _format_optional(pred.ref_annotation_density),
        _format_float(pred.neighbor_distance_std),
    ]


def wide_export_refusal(
    session: Session, prediction_set_id: uuid.UUID, three_columns: str
) -> str | None:
    """Why the wide export writes no file for a set, or None when it writes the set's rows.

    The export writes neighbour-transfer rows (``go_prediction``). A set still being
    written (its counts read as provisional) may hold none of its rows yet, or some; a
    compact set holds none, and its scores are the three-column export's
    (``three_columns``); a set holding both forms holds rows this export would leave out.
    """
    if still_being_written(session, prediction_set_id):
        return (
            f"prediction set {prediction_set_id} is still being written by its job, and its "
            "rows are not all stored yet; it is exported once the job has finished"
        )
    form = stored_form(session, prediction_set_id)
    if form == COMPACT_FORM:
        return (
            f"prediction set {prediction_set_id} is stored in the {COMPACT_FORM} form: one "
            "prediction_score row per protein with its terms and their scores, and no "
            "neighbour-transfer rows (go_prediction), the only rows this export writes. "
            f"Its scores are exported in three columns: GET {three_columns}"
        )
    if form == BOTH_FORMS:
        return (
            f"prediction set {prediction_set_id} stores rows in {BOTH_FORMS} forms, "
            "neighbour-transfer rows (go_prediction) and compact rows (prediction_score), "
            "and one set stores one form: this export writes the first and would leave the "
            "second out"
        )
    return None


def iter_predictions_tsv(
    factory: Any,
    *,
    prediction_set_id: uuid.UUID,
    accession: str | None = None,
    aspect: str | None = None,
    max_distance: float | None = None,
) -> Iterator[str]:
    """Yield TSV rows (as ``str``) of every GOPrediction in a set.

    Opens its own session inside the generator so the caller's
    existence-check session can close cleanly. The first yielded
    chunk is the header line; one row per ``(GOPrediction, GOTerm)``
    pair follows, ordered by ``(protein_accession, distance)``.

    Optional filters: ``accession`` (single query protein),
    ``aspect`` (``F`` / ``P`` / ``C``), ``max_distance``.
    """
    with session_scope(factory) as session:
        buf = io.StringIO()
        writer = csv.writer(buf, delimiter="\t", lineterminator="\n")
        writer.writerow(PREDICTIONS_TSV_COLUMNS)
        yield buf.getvalue()
        q = _predictions_tsv_query(
            session,
            prediction_set_id=prediction_set_id,
            accession=accession,
            aspect=aspect,
            max_distance=max_distance,
        )
        for pred, gt in q.yield_per(1000):
            buf = io.StringIO()
            writer = csv.writer(buf, delimiter="\t", lineterminator="\n")
            writer.writerow(_format_prediction_row(pred, gt))
            yield buf.getvalue()


def _prediction_row_to_dict(
    pred: GOPrediction,
    gt: GOTerm,
    explanation: dict[str, Any] | None = None,
    score: float | None = None,
) -> dict[str, Any]:
    """Shape one ``(GOPrediction, GOTerm)`` join row for the API response.

    Owns the column list so any future GOPrediction column reaches every
    consumer (currently just ``GET /v1/embeddings/prediction-sets/.../proteins/{accession}``,
    but the per-protein view is the authoritative wire shape).
    """
    return {
        "go_id": gt.go_id,
        "name": gt.name,
        "aspect": gt.aspect,
        # None, not 0.0: a method that scores its own candidates has no
        # neighbour to be a distance from, and a zero here would read on the
        # wire as the query being its own closest match.
        "distance": None if pred.distance is None else round(pred.distance, 4),
        "ref_protein_accession": pred.ref_protein_accession,
        "qualifier": pred.qualifier,
        "evidence_code": pred.evidence_code,
        "identity_nw": pred.identity_nw,
        "similarity_nw": pred.similarity_nw,
        "alignment_score_nw": pred.alignment_score_nw,
        "gaps_pct_nw": pred.gaps_pct_nw,
        "alignment_length_nw": pred.alignment_length_nw,
        "identity_sw": pred.identity_sw,
        "similarity_sw": pred.similarity_sw,
        "alignment_score_sw": pred.alignment_score_sw,
        "gaps_pct_sw": pred.gaps_pct_sw,
        "alignment_length_sw": pred.alignment_length_sw,
        "length_query": pred.length_query,
        "length_ref": pred.length_ref,
        "query_taxonomy_id": pred.query_taxonomy_id,
        "ref_taxonomy_id": pred.ref_taxonomy_id,
        "taxonomic_lca": pred.taxonomic_lca,
        "taxonomic_distance": pred.taxonomic_distance,
        "taxonomic_common_ancestors": pred.taxonomic_common_ancestors,
        "taxonomic_relation": pred.taxonomic_relation,
        "vote_count": pred.vote_count,
        "k_position": pred.k_position,
        "go_term_frequency": pred.go_term_frequency,
        "ref_annotation_density": pred.ref_annotation_density,
        "neighbor_distance_std": pred.neighbor_distance_std,
        # A method that scores its own candidates (ADR-D60): its score, and
        # the explanation it wrote for the row when its spec says it explains.
        "method_score": pred.method_score,
        "explanation": explanation,
        # The score a scored set stored for this candidate (score_prediction_set);
        # None on a candidate set, which holds candidates and no scores.
        "score": score,
    }


#: The fields of a wide row that a compact row has no value for: the neighbour, the
#: alignments and the taxonomy belong to a candidate a neighbour gave.
_WIDE_ONLY_FIELDS: tuple[str, ...] = (
    "distance",
    "ref_protein_accession",
    "qualifier",
    "evidence_code",
    "identity_nw",
    "similarity_nw",
    "alignment_score_nw",
    "gaps_pct_nw",
    "alignment_length_nw",
    "identity_sw",
    "similarity_sw",
    "alignment_score_sw",
    "gaps_pct_sw",
    "alignment_length_sw",
    "length_query",
    "length_ref",
    "query_taxonomy_id",
    "ref_taxonomy_id",
    "taxonomic_lca",
    "taxonomic_distance",
    "taxonomic_common_ancestors",
    "taxonomic_relation",
    "vote_count",
    "k_position",
    "go_term_frequency",
    "ref_annotation_density",
    "neighbor_distance_std",
)


#: How many of a protein's best rows by score the route explains when not told.
EXPLAINED_ROWS_DEFAULT = 50


def build_predictions_for_protein(
    session: Session,
    *,
    prediction_set_id: uuid.UUID,
    accession: str,
    go_id: str | None = None,
    top: int = EXPLAINED_ROWS_DEFAULT,
    store: Any = None,
) -> list[dict[str, Any]]:
    """Return the predicted GO terms of one protein, from either form, each with its explanation.

    The rows come from whichever form the set holds:

    * a candidate set's own wide rows (``go_prediction``), sorted by distance, then by
      the method's score;
    * a scored set's (``meta.scored_from``): its candidate set's wide rows, each with the
      score it stored, highest first; a candidate the scoring removed is left out;
    * a compact set's (``prediction_score``, a native method's scores): one row per
      term, highest score first, the stored score as both ``method_score`` and
      ``score`` and every neighbour field None. Before this, such a set answered no
      rows at all.

    ``go_id`` keeps that term's rows only. Each row gains ``explanation``,
    ``explained_by`` and ``explanation_status`` (``stored``, ``computed`` or
    ``not available: <reason>``) from the registry (:mod:`protea.core.explainers`);
    only the ``top`` best rows by score are explained, and the rest carry their scores
    with the status that says so. An explanation is served only for a row whose score
    the explainer gives back equal to the stored one. ``store`` is the artifact store
    the explainers read; the checkout's when None.

    The PredictionSet existence check stays in the service layer (so
    the domain exception type lives next to the rest of the validation
    logic); this helper assumes the caller has already verified the id.
    """
    pset = session.get(PredictionSet, prediction_set_id)
    scored_from = (pset.meta or {}).get("scored_from") if pset is not None else None
    rows_of = uuid.UUID(str(scored_from)) if scored_from else prediction_set_id
    rows = _wide_rows(session, rows_of, accession, go_id)
    compact: list[ExplainedRow] | None = None
    if scored_from:
        stored = _stored_scores(session, prediction_set_id, accession)
        kept = [(pred, gt) for pred, gt in rows if pred.go_term_id in stored]
        kept.sort(key=lambda row: (-stored[row[0].go_term_id], row[1].go_id))
        found = [
            _prediction_row_to_dict(pred, gt, score=stored[pred.go_term_id]) for pred, gt in kept
        ]
    elif rows:
        found = [_prediction_row_to_dict(pred, gt) for pred, gt in rows]
    else:
        every = _compact_rows(session, prediction_set_id, accession)
        compact = [ExplainedRow(r["go_id"], r["aspect"], r["score"], None) for r in every]
        found = [r for r in every if go_id is None or r["go_id"] == go_id]
    if pset is None:
        return found
    asked = _Asked(go_id, top, explainers.Asked(store, compact))
    return _with_explanations(session, pset, accession, found, asked)


@dataclass(frozen=True)
class _Asked:
    """What a request asked of the explanations: one term, how many rows, what to hand over."""

    go_id: str | None
    top: int
    handed: explainers.Asked


def _wide_rows(
    session: Session, rows_of: uuid.UUID, accession: str, go_id: str | None
) -> list[Any]:
    """One protein's wide rows (``go_prediction``) of a set, by distance, then method score."""
    query = (
        session.query(GOPrediction, GOTerm)
        .join(GOTerm, GOPrediction.go_term_id == GOTerm.id)
        .filter(
            GOPrediction.prediction_set_id == rows_of,
            GOPrediction.protein_accession == accession,
        )
    )
    if go_id is not None:
        query = query.filter(GOTerm.go_id == go_id)
    return query.order_by(GOPrediction.distance, GOPrediction.method_score.desc()).all()


def _compact_row_to_dict(gt: GOTerm, score: float) -> dict[str, Any]:
    """A compact row in the wire shape of :func:`_prediction_row_to_dict`: no neighbour fields."""
    row: dict[str, Any] = dict.fromkeys(_WIDE_ONLY_FIELDS)
    row.update(
        {
            "go_id": gt.go_id,
            "name": gt.name,
            "aspect": gt.aspect,
            "method_score": score,
            "explanation": None,
            "score": score,
        }
    )
    return row


def _compact_rows(
    session: Session, prediction_set_id: uuid.UUID, accession: str
) -> list[dict[str, Any]]:
    """One protein's rows of a compact set (``prediction_score``), highest score first."""
    stored = _stored_scores(session, prediction_set_id, accession)
    if not stored:
        return []
    terms = session.execute(select(GOTerm).where(GOTerm.id.in_(list(stored)))).scalars().all()
    found = [_compact_row_to_dict(gt, stored[int(gt.id)]) for gt in terms]
    found.sort(key=lambda row: (-row["score"], row["go_id"]))
    return found


def _score_of(row: dict[str, Any]) -> float | None:
    """The row's stored score: a scored set's ``score``, else the method's own."""
    return row["score"] if row["score"] is not None else row["method_score"]


def _with_explanations(
    session: Session,
    pset: PredictionSet,
    accession: str,
    rows: list[dict[str, Any]],
    asked: _Asked,
) -> list[dict[str, Any]]:
    """The rows, each with ``explanation``, ``explained_by`` and ``explanation_status``.

    Every scored row is asked of the registry. ``top`` bounds only what an explainer
    recomputes (``computed``): the best ``top`` rows by stored score, ties by term, keep
    their explanations and the rest carry their scores with the status that says so.
    Explanations a set stored are served in full, as they cost nothing to serve, and
    with ``go_id`` the term's rows are explained whatever their rank.
    """
    scored = sorted(
        (i for i, row in enumerate(rows) if _score_of(row) is not None),
        key=lambda i: (-float(_score_of(rows[i])), rows[i]["go_id"]),  # type: ignore[arg-type]
    )
    answer = _answer(session, pset, accession, [rows[i] for i in scored], asked)
    bounded = asked.go_id is None and answer is not None and answer.status == explainers.COMPUTED
    kept = set(scored[: max(asked.top, 0)]) if bounded else set(scored)
    beyond = not_available(f"beyond the top {asked.top} rows by score; ask for its term with go_id")
    for i, row in enumerate(rows):
        if i in kept:
            row.update(_explained(answer, row))
            continue
        status = beyond if _score_of(row) is not None else explainers.NO_EXPLAINER
        row.update(explanation=None, explained_by=None, explanation_status=status)
    return rows


def _answer(
    session: Session,
    pset: PredictionSet,
    accession: str,
    wanted: list[dict[str, Any]],
    asked: _Asked,
) -> explainers.ExplainedTarget | None:
    """The registry's answer for the target's ``wanted`` rows; None when there are none."""
    if not wanted:
        return None
    named = [(row["go_id"], row["aspect"], float(_score_of(row))) for row in wanted]  # type: ignore[arg-type]
    try:
        return explainers.explain(session, pset, accession, named, asked.go_id, asked.handed)
    except ValueError as exc:  # the set names a family's pin it does not carry as pinned
        status = not_available(f"the set's explainer refused it ({exc})")
        return explainers.ExplainedTarget(str(pset.id), accession, status, None)


def _explained(answer: explainers.ExplainedTarget | None, row: dict[str, Any]) -> dict[str, Any]:
    """One wanted row's three explanation fields, from the registry's answer for its target."""
    if answer is None:
        return {"explanation": None, "explained_by": None, "explanation_status": None}
    if answer.status not in (explainers.COMPUTED, explainers.STORED):
        return {
            "explanation": None,
            "explained_by": answer.explained_by,
            "explanation_status": answer.status,
        }
    found = next((r for r in answer.rows if r.go_id == row["go_id"]), None)
    if found is None:
        status = not_available("the explainer gave back no row of this term")
    elif found.score != _score_of(row):
        status = not_available("the explained score differs from the stored one")
    elif found.explanation is None:
        status = explainers.NO_STORED_EXPLANATION
    else:
        return {
            "explanation": found.explanation,
            "explained_by": answer.explained_by,
            "explanation_status": answer.status,
        }
    return {"explanation": None, "explained_by": answer.explained_by, "explanation_status": status}


def _stored_scores(
    session: Session, prediction_set_id: uuid.UUID, accession: str
) -> dict[int, float]:
    """go_term_id -> the score a set stored in ``prediction_score`` for one protein; empty when none."""
    found = session.execute(
        select(PredictionScore.go_term_ids, PredictionScore.scores).where(
            PredictionScore.prediction_set_id == prediction_set_id,
            PredictionScore.protein_accession == accession,
        )
    ).all()
    return {
        int(t): float(s)
        for go_term_ids, scores in found
        for t, s in zip(go_term_ids, scores, strict=True)
    }
