"""The evaluator's half of a prediction set's declared coverage (:mod:`protea.core.declared_coverage`).

A set that declares it covers some knowledge categories only is scored on those. Each
setting outside the declaration is checked to hold no row of the set on its targets,
handed to no evaluator, given no file and recorded in the result under
``knowledge_categories_outside_the_declared_coverage``: its knowledge category, how many
targets it has (the population's count) and where the declaration was read. A set that
declares nothing covers all three settings and is scored as every set always was, so its
result carries no such key.

Why the check. A method keys its rows by the t0 category (:mod:`protea.core.t0_category`)
and the evaluator buckets a target by its own category, which can differ from it
(``read_operating_point`` records the disagreement table): a protein whose t0 terms do not
all survive to t1 can be the evaluator's no knowledge and the method's limited knowledge.
A row on such a target would be scored if the setting ran, so a setting is left out only
when the set holds no row there; otherwise the job fails, naming the count.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._evaluation_graph import _load_pivot_term_universe
from protea.core.contracts.operation import EmitFn
from protea.core.declared_coverage import (
    COVERED_KNOWLEDGE_CATEGORIES,
    OUTSIDE_THE_DECLARED_COVERAGE,
    covered_settings,
)
from protea.core.domain.cell import KNOWLEDGE_CATEGORY_OF_SETTING, SETTINGS
from protea.core.evaluation import EvaluationData
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet


class RowsOutsideTheDeclaredCoverage(ValueError):
    """A set holds rows on the targets of a setting it declares outside its coverage."""


#: Every (protein, term) a set stores on the proteins given, in either stored form
#: (``_method_score_predictions``): a method's rows or a scored set's arrays.
_ROWS_ON = text(
    "SELECT p.protein_accession, t.go_id FROM go_prediction p "
    "JOIN go_term t ON t.id = p.go_term_id "
    "WHERE p.prediction_set_id = :s AND p.protein_accession = ANY(:proteins) "
    "UNION "
    "SELECT s.protein_accession, t.go_id FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids) AS u(go_term_id) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "WHERE s.prediction_set_id = :s AND s.protein_accession = ANY(:proteins)"
)


def settings_outside(pred_set: PredictionSet) -> tuple[str, ...]:
    """The settings ``pred_set`` declares outside its coverage; refuses a malformed declaration."""
    covered = covered_settings(pred_set.meta, owner=f"prediction set {pred_set.id}")
    return tuple(setting for setting in SETTINGS if setting not in covered)


def _truth(data: EvaluationData, setting: str) -> dict[str, set[str]]:
    """The setting's truth: each of its proteins with the terms it gains there."""
    return {"NK": data.nk, "LK": data.lk, "PK": data.pk}[setting]


def refuse_rows_outside(
    session: Session,
    pred_set: PredictionSet,
    data: EvaluationData,
    pivot_snapshot_id: Any,
    outside: tuple[str, ...],
    emit: EmitFn,
) -> None:
    """Refuse a set holding a row on a target of a setting it declares outside its coverage.

    A target is a (protein, aspect) the setting scores: a protein of its truth and the
    aspect of a term it gains there. A row is on it when its protein and its term's
    aspect are those. Both aspects are the pivot snapshot's, the ones the evaluator
    buckets by, and a term the pivot does not hold is scored by no setting. A set that
    passes is named in an event, before any evaluator runs, with what the result will
    record (:func:`outside_record`).
    """
    if not outside:
        return
    _, aspect_of = _load_pivot_term_universe(session, pivot_snapshot_id)
    targets = {
        (protein, aspect_of[term])
        for setting in outside
        for protein, terms in _truth(data, setting).items()
        for term in terms
        if term in aspect_of
    }
    proteins = sorted({protein for protein, _ in targets})
    rows = session.execute(_ROWS_ON, {"s": pred_set.id, "proteins": proteins}) if proteins else []
    reached = {(p, aspect_of[t]) for p, t in rows if t in aspect_of} & targets
    if reached:
        declared = (pred_set.meta or {}).get(COVERED_KNOWLEDGE_CATEGORIES)
        example = ", ".join(f"{protein} in {aspect}" for protein, aspect in sorted(reached)[:5])
        raise RowsOutsideTheDeclaredCoverage(
            f"prediction set {pred_set.id} declares {COVERED_KNOWLEDGE_CATEGORIES} = {declared}, "
            f"so {list(outside)} lie outside its coverage, and it holds rows on {len(reached)} "
            f"of their {len(targets)} targets (protein, aspect), such as {example}. The "
            "evaluator would score those rows, so it does not leave the settings out: the "
            "declaration is wrong, or the t0 category the method keys by disagrees with the "
            "evaluator's on these targets"
        )
    _emit_outside(emit, pred_set.id, outside_record(pred_set.id, data, outside))


def outside_record(
    pred_set_id: Any, data: EvaluationData, outside: tuple[str, ...]
) -> dict[str, Any]:
    """What a result records about each setting outside the set's declared coverage."""
    covered = [KNOWLEDGE_CATEGORY_OF_SETTING[s] for s in SETTINGS if s not in outside]
    return {
        setting: {
            "knowledge_category": KNOWLEDGE_CATEGORY_OF_SETTING[setting],
            "targets": len(_truth(data, setting)),
            "declared_by": {
                "prediction_set_id": str(pred_set_id),
                "meta_key": COVERED_KNOWLEDGE_CATEGORIES,
                COVERED_KNOWLEDGE_CATEGORIES: covered,
            },
        }
        for setting in outside
    }


def _emit_outside(emit: EmitFn, pred_set_id: Any, record: dict[str, Any]) -> None:
    """Say, before any evaluator runs, which settings are left out and why."""
    emit(
        "evaluate_prediction_set.outside_the_declared_coverage",
        f"settings {sorted(record)} are outside the declared coverage of prediction set "
        f"{pred_set_id}: no row on their targets, so they are recorded and not scored",
        {"prediction_set_id": str(pred_set_id), OUTSIDE_THE_DECLARED_COVERAGE: record},
        "info",
    )


__all__ = [
    "RowsOutsideTheDeclaredCoverage",
    "outside_record",
    "refuse_rows_outside",
    "settings_outside",
]
