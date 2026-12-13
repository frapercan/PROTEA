"""A method's stored scores into cafaeval's prediction file, straight from Postgres (ADR-D60).

The evaluator scores what a method stored and nothing else (the closure's
question 6, 2026-11-20). A set stores its scores in one of two forms, and one
query reads both:

- a method's own rows, one ``go_prediction`` row per (protein, term) whose
  ``method_score`` is the method's score: a method run elsewhere and ingested,
  the own-annotations baseline, or the nearest-neighbour method when a reranker
  scored its candidates as it predicted;
- a scored set, one ``prediction_score`` row per protein with its terms and
  their scores, written by ``score_prediction_set`` from a candidate set.

Which forms a set holds is read by one probe, :func:`forms_held`. The check the
evaluator and the three-column export run, :func:`refuse_unless_scored`, reads it,
and so does :func:`stored_form`, which names the form for the API's wide export and
the set's detail.

Nothing here scores, cuts, reranks or filters, and the bank's denials are the
method's to honour. The rows are streamed with COPY into a temporary file and
read in one pass, ordered by protein and term, and written as the four-decimal
file cafaeval reads (``'%.4f' % score``).
"""

from __future__ import annotations

import logging
import os
import tempfile
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.csv as pcsv
from sqlalchemy import text

from protea.core.operating_point.grid import render_scores, write_prediction_file
from protea.core.scoring import MethodScoreMissing

if TYPE_CHECKING:
    import uuid

    from sqlalchemy.orm import Session

    from protea.core.operations._evaluate_prediction_set_artifacts import WritePredictionsContext

_LOG = logging.getLogger(__name__)

#: The stored scores of the window's targets, in whichever form the set holds
#: them. A set holds one form only (``refuse_unless_scored``), so the union
#: never counts a pair twice.
_ROWS = (
    "COPY ("
    "SELECT p.protein_accession, t.go_id, p.method_score "
    "FROM go_prediction p JOIN go_term t ON t.id = p.go_term_id "
    "WHERE p.prediction_set_id = %s AND p.protein_accession = ANY(%s) "
    "UNION ALL "
    "SELECT s.protein_accession, t.go_id, u.score "
    "FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "WHERE s.prediction_set_id = %s AND s.protein_accession = ANY(%s)"
    ") TO STDOUT"
)
_COLUMNS = ("protein_accession", "go_id", "method_score")
_TYPES = {"protein_accession": pa.string(), "go_id": pa.string(), "method_score": pa.float64()}


#: Where a set of candidates is sent to become one the evaluator can read.
_SCORE_IT = (
    "score its candidates with score_prediction_set, or apply a reranker when "
    "predicting, and evaluate the set that stores the scores "
    "(docs: architecture/scoring)"
)

#: The form of a set that stores one ``go_prediction`` row per (protein, term), with
#: the neighbour or the method that gave it.
WIDE_FORM = "wide"
#: The form of a set that stores one ``prediction_score`` row per protein, its terms
#: and their scores, and nothing else.
COMPACT_FORM = "compact"
#: A set holding rows of both forms, which one set never should: the evaluator and
#: both exports refuse it.
BOTH_FORMS = "both"


#: Each table's unique key after the set: its rows are found by the index on
#: ``(prediction_set_id, ...)`` and taken in this order.
KEY_AFTER_THE_SET = {
    "go_prediction": ("protein_accession", "go_term_id"),
    "prediction_score": ("protein_accession",),
}


def _holds_a_row(table: str, condition: str = "") -> str:
    """Whether a set holds a row of ``table`` (meeting ``condition``): one index probe.

    The set's rows are taken in the order of the rest of the table's unique key
    (:data:`KEY_AFTER_THE_SET`) and cut at the first, so the planner reads the start
    of the set's range in that key's index. Two shorter forms read whole tables on
    the development store. A bare ``EXISTS`` is costed to its first row, and for a
    set of millions of rows the planner picks a sequential scan of the table: tens of
    GB. An order by ``protein_accession`` alone is served by the index on that column
    too, which the planner may then walk across every set's rows. ``EXISTS`` around an
    ``ORDER BY ... LIMIT 1`` does not help either: the planner drops both clauses.
    """
    order = ", ".join(KEY_AFTER_THE_SET[table])
    return (
        f"(SELECT 1 FROM {table} WHERE prediction_set_id = :s{condition} "
        f"ORDER BY {order} LIMIT 1) IS NOT NULL"
    )


#: Whether a set holds rows of each form, the wide one first: two index probes.
_FORMS_HELD = text(f"SELECT {_holds_a_row('go_prediction')}, {_holds_a_row('prediction_score')}")
#: Whether any of a set's wide rows carries no score: the same probe, its rows filtered.
_UNSCORED = text(f"SELECT {_holds_a_row('go_prediction', ' AND method_score IS NULL')}")


def forms_held(session: Session, pred_set_id: uuid.UUID) -> tuple[bool, bool]:
    """Whether a set holds wide rows (``go_prediction``) and compact rows (``prediction_score``)."""
    wide, compact = session.execute(_FORMS_HELD, {"s": pred_set_id}).one()
    return bool(wide), bool(compact)


def stored_form(session: Session, pred_set_id: uuid.UUID) -> str | None:
    """The form a set's rows are stored in, from the probes :func:`refuse_unless_scored` reads.

    :data:`WIDE_FORM` when the set holds ``go_prediction`` rows alone,
    :data:`COMPACT_FORM` when it holds ``prediction_score`` rows alone,
    :data:`BOTH_FORMS` when it holds both, which the evaluator refuses, and None
    when it holds neither (a set not written yet, or written empty).
    """
    wide, compact = forms_held(session, pred_set_id)
    if wide and compact:
        return BOTH_FORMS
    if wide:
        return WIDE_FORM
    return COMPACT_FORM if compact else None


def refuse_unless_scored(session: Session, pred_set_id: uuid.UUID) -> None:
    """Refuse, before anything is staged, a set that does not store a score per pair.

    Three existence probes: which forms the set holds (:func:`forms_held`), and,
    for a set of wide rows alone, whether any of them lacks a score. A set of
    candidates is the common case, and the refusal names the step that scores
    it. A set holding both forms is refused too: the union would count its
    pairs twice.
    """
    has_rows, scored = forms_held(session, pred_set_id)
    if scored and has_rows:
        raise MethodScoreMissing(
            f"prediction set {pred_set_id} stores scores in both forms, as rows and as a "
            "scored set's arrays; one set stores one form"
        )
    if scored:
        return
    if not has_rows:
        raise MethodScoreMissing(f"prediction set {pred_set_id} holds no predictions to score")
    if session.execute(_UNSCORED, {"s": pred_set_id}).scalar_one():
        raise MethodScoreMissing(
            f"prediction set {pred_set_id} stores candidates without scores (rows with no "
            f"method_score), and the evaluator scores what a method stored: {_SCORE_IT}"
        )


def method_rows(session: Session, ctx: WritePredictionsContext) -> pa.Table:
    """(protein, term, score) of the delta proteins, streamed out of Postgres."""
    raw = session.connection().connection.driver_connection
    with tempfile.NamedTemporaryFile("wb", suffix=".tsv", delete=False) as handle:
        path = handle.name
        with raw.cursor() as cur:
            proteins = sorted(ctx.delta_proteins)
            with cur.copy(_ROWS, (ctx.pred_set_id, proteins, ctx.pred_set_id, proteins)) as copy:
                for block in copy:
                    handle.write(block)
    try:
        if os.path.getsize(path) == 0:
            return pa.table({c: pa.array([], type=_TYPES[c]) for c in _COLUMNS})
        return pcsv.read_csv(
            path,
            read_options=pcsv.ReadOptions(column_names=list(_COLUMNS)),
            parse_options=pcsv.ParseOptions(delimiter="\t", quote_char=False),
            convert_options=pcsv.ConvertOptions(column_types=_TYPES, null_values=["\\N"]),
        )
    finally:
        os.unlink(path)


def scored_table(session: Session, ctx: WritePredictionsContext) -> pa.Table:
    """The stored scores of ``ctx``'s proteins, ordered by protein and term, four decimals.

    Columns ``protein_accession``, ``go_id`` and ``score`` (text), rendered by
    :func:`protea.core.operating_point.grid.render_scores`: the evaluator's
    prediction file, the CAFA export of the API and a fit's out-of-fold scores
    are all written by that one function.
    """
    rows = method_rows(session, ctx)
    missing = rows["method_score"].null_count
    if missing:
        raise MethodScoreMissing(
            f"{missing} of {rows.num_rows} rows of prediction set {ctx.pred_set_id} carry no "
            f"method_score: {_SCORE_IT}"
        )
    return render_scores(rows.rename_columns(["protein_accession", "go_id", "score"]))


def write_method_predictions(session: Session, ctx: WritePredictionsContext) -> int:
    """Write ``protein\\tgo_id\\tscore`` for a method's set; how many rows went out.

    Written by :func:`protea.core.operating_point.grid.write_prediction_file`,
    the writer a fit's out-of-fold scores go through to the same file.
    """
    return write_prediction_file(scored_table(session, ctx), ctx.path)


def proteins_of(session: Session, pred_set_id: uuid.UUID) -> set[str]:
    """Every protein a set stores a score for, in either form."""
    rows = session.execute(
        text(
            "SELECT protein_accession FROM go_prediction WHERE prediction_set_id = :s "
            "UNION SELECT protein_accession FROM prediction_score WHERE prediction_set_id = :s"
        ),
        {"s": pred_set_id},
    )
    return {row[0] for row in rows}


__all__ = [
    "BOTH_FORMS",
    "COMPACT_FORM",
    "KEY_AFTER_THE_SET",
    "WIDE_FORM",
    "forms_held",
    "method_rows",
    "proteins_of",
    "refuse_unless_scored",
    "scored_table",
    "stored_form",
    "write_method_predictions",
]
