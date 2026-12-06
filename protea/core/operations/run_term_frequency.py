"""Score every target of a window by how often each term is held at t0: term frequency.

Rung 0 of the literature ladder (the CAFA Naive), a native method of the
explainable-units family. For the window named by ``evaluation_set_id`` (t0 -> t1),
which must be a window of LAFA's frame:

1. The photo whose annotation set starts the window, and the population counted:
   the photo's members with an experimental row at the cut (``experimental``), or
   those of them in its Swiss-Prot superset (``reviewed_experimental``, LAFA's).
2. The variant (:mod:`protea.core.term_frequency`): ``direct``, LAFA's literal,
   on the population's direct rows under t0's own ontology, with democafa's
   denominator and its cap at the 500th largest score of an aspect; or
   ``propagated``, the recipe's Naive, on every protein's closed state at t0 as
   LAFA's frame states it, at the evaluator grid's floor.
3. The same vector for every target: the window's declared target set when it has
   one, otherwise the proteins its truth scores. The rows are compact
   (``prediction_score``, one per target) and every term id is checked against the
   window's t0 snapshot before one is written. They are the rows of
   :func:`protea.core.method_runtime.term_frequency.vector_rows`, the one apply the
   runtime image's ``predict`` also calls on the count table a bundle holds (ADR-D70).
4. The count table behind the vector (every counted term, its proteins, its
   aspect's denominator and its score) goes to the store as the set's
   ``evidence_artifact``; what was counted and written is its ``written_counts``.

It reads labels at t0 and nothing later and fits nothing, so it names no training
window; the same method over the same window again hands back the set the running
code wrote (the same ``code_revision`` and ``dependency_revisions``, ``same_revision``
in the result), and under other code writes a new set, its result naming the set it did
not reuse (``sets_not_reused``).

Scores every target of a window of LAFA's frame by how often each term is held at t0:
term frequency, the CAFA Naive, rung 0 of the literature ladder and a native method of
the explainable-units family. A job on ``protea.training``.

The population counted is the photo's members with an experimental row at the cut
(``experimental``), or those of them in its Swiss-Prot superset
(``reviewed_experimental``, LAFA's). Two variants (:mod:`protea.core.term_frequency`):

- ``direct``, LAFA's literal, as CAFA_forever runs democafa's ``naive.py
  --n_terms 1500`` on the unpropagated ``train_terms.tsv`` of ``retrieve_terms -sgc
  'Experimental,IC,TAS'``: the population's direct rows, NOT rows dropped without
  negating, each id named under t0's own ontology (an alternative id as its primary,
  an obsolete term as its replacement, a term not alive dropped), one row per protein,
  term and aspect; ``N_t / D_aspect``, the proteins with a row on the term over the
  proteins with any row in its aspect (the roots' own counts when all three roots
  carry rows, a refusal naming the aspects when only some do, where democafa stops);
  in an aspect with more than 500 terms, every score at or below the 500th largest is
  zero. Over the roots' counts a term held by more proteins than its root scores above
  1 in democafa, and the literal writes it as 1: a departure the set's ``branch``
  (``root_counts``) implies, and one no raw reading sees, since a score at or above 1 is
  above every threshold of the evaluator's grid (a reading calibrated per cell sees those
  terms tied at 1). It counts LAFA's population only;
- ``propagated``, the recipe's variant: every protein's closed state at t0 as LAFA's
  frame states it (each NOT term of t0 and everything under it out of the direct
  terms first), ``N_t / N_root`` with ``N_root`` the proteins holding a term in the
  aspect, roots out, and every term whose four-decimal rendering is at or above the
  evaluator grid's first element (0.01).

The same vector goes to every target: the window's declared target set when it has
one (a toy window's sample, or a full window's ``evaluation_targets`` set), which the
set names as its ``query_set_id``, and otherwise the proteins its truth scores, named
by their digest. The rows are compact (``prediction_score``, one row per target) and
every term id is checked against the window's t0 snapshot before one is written
(``protea.core.method_write.copy_scores``). The count table (every counted term, its
proteins, its aspect's denominator and its score) goes to the store as the set's
``evidence_artifact``; the branch taken, the denominators, the cap and the naming
counts are its ``written_counts``. The same method over the same window again hands
back the set the running code wrote, and writes again under other code
(``sets_not_reused``).

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window read, of LAFA's frame, opening on a loaded full photo.
   * - ``population``
     - ``reviewed_experimental`` or ``experimental``.
   * - ``variant``
     - ``direct`` (with ``reviewed_experimental`` only) or ``propagated``.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from typing import Any, Literal

import pyarrow as pa
from pydantic import field_validator, model_validator
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core import earlier_names, own_graph_frame
from protea.core._cut_state import own_graph_cut_state
from protea.core._own_graph_frame_data import load_end_ontology
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.evaluation import _EXP_CODES
from protea.core.method_runtime.term_frequency import vector_rows
from protea.core.method_write import (
    SetContext,
    artifact_store,
    copy_scores,
    decide_reuse_on_window,
    ensure_method,
    new_prediction_set,
    population_spelling,
    store_evidence,
    window_targets,
)
from protea.core.operations.run_count_map import term_ids
from protea.core.query_population import population_of
from protea.core.source_guards import SourceGuardError
from protea.core.term_frequency import (
    CAPPED_TERMS_PER_ASPECT,
    GRID_FLOOR,
    DirectRow,
    TermScores,
    direct,
    propagated,
)
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

Population = Literal["reviewed_experimental", "experimental"]
Variant = Literal["direct", "propagated"]

#: Each population in words, as the recipe and the description say it.
POPULATIONS: dict[str, str] = {
    "reviewed_experimental": (
        "the photo's Swiss-Prot members (its superset) with an experimental row at the cut, "
        "LAFA's Naive and BLAST training set"
    ),
    "experimental": "the photo's members with an experimental row at the cut",
}
OWN_GRAPH_STATE = (
    "named and closed under t0's own ontology as LAFA's frame states an end, each NOT term "
    "of t0 and everything under it taken out first"
)


class TermFrequencyRefused(SourceGuardError):
    """A term frequency the operation will not write, with the reason."""


class RunTermFrequencyPayload(ProteaPayload, frozen=True):
    """The window to read, the population counted and the variant.

    ``direct`` is LAFA's literal, which is defined on LAFA's population
    (``reviewed_experimental``); ``propagated`` reads either population. The
    earlier name of ``direct``, ``lafa_direct``, is accepted and read as it
    (:data:`protea.core.earlier_names.TERM_FREQUENCY_VARIANTS`).
    """

    evaluation_set_id: str
    population: Population
    variant: Variant

    @field_validator("evaluation_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @field_validator("variant", mode="before")
    @classmethod
    def under_its_current_name(cls, v: Any) -> Any:
        return (
            earlier_names.current(earlier_names.TERM_FREQUENCY_VARIANTS, v)
            if isinstance(v, str)
            else v
        )

    @model_validator(mode="after")
    def the_literal_counts_the_reviewed_experimental_population(self) -> RunTermFrequencyPayload:
        if self.variant == "direct" and self.population != "reviewed_experimental":
            raise ValueError(
                "direct is LAFA's Naive, which counts the reviewed_experimental "
                "population; the propagated variant reads the experimental one"
            )
        return self


def resolve_own_graph_window(
    session: Session, evaluation_set_id: str, refused: type[Exception]
) -> tuple[EvaluationSet, CutPhoto]:
    """The window, which must be of LAFA's frame, and the full photo that starts it."""
    eset = session.get(EvaluationSet, uuid.UUID(evaluation_set_id))
    if eset is None:
        raise refused(f"evaluation set {evaluation_set_id} not found")
    if eset.truth_profile != own_graph_frame.PROFILE:
        raise refused(
            f"window {eset.id} is of the {eset.truth_profile!r} frame; this method states t0 "
            "as LAFA's frame states an end and reads only a window of that frame"
        )
    photo = session.execute(
        select(CutPhoto).where(
            CutPhoto.annotation_set_id == eset.old_annotation_set_id, CutPhoto.kind == "full"
        )
    ).scalar_one_or_none()
    if photo is None:
        raise refused("the window does not start at a loaded full photo")
    return eset, photo


def population_accessions(session: Session, photo: CutPhoto, population: str) -> set[str]:
    """The photo's members of the population: truth members, in the superset when reviewed."""
    rows = session.execute(
        text(
            "SELECT accession FROM cut_photo_member WHERE photo_id = :p AND truth "
            "AND (superset OR NOT :reviewed)"
        ),
        {"p": photo.id, "reviewed": population == "reviewed_experimental"},
    )
    return {str(accession) for (accession,) in rows}


def direct_rows(session: Session, photo: CutPhoto, population: str) -> list[DirectRow]:
    """The population's direct experimental rows at the cut, NOT rows dropped, as stored.

    Experimental is the thirteen codes and the ECO ids that stand for them, as the
    evaluator reads it and as LAFA's ``retrieve_terms -sgc 'Experimental,IC,TAS'`` does.
    """
    rows = session.execute(
        text(
            """
            SELECT pga.protein_accession, gt.go_id, gt.aspect
            FROM protein_go_annotation pga
            JOIN go_term gt ON gt.id = pga.go_term_id
            JOIN cut_photo_member m
              ON m.photo_id = :p AND m.accession = pga.protein_accession
            WHERE pga.annotation_set_id = :s
              AND pga.evidence_code = ANY(:codes)
              AND (pga.qualifier IS NULL OR pga.qualifier NOT LIKE '%NOT%')
              AND m.truth AND (m.superset OR NOT :reviewed)
            """
        ),
        {
            "p": photo.id,
            "s": photo.annotation_set_id,
            "codes": _EXP_CODES,
            "reviewed": population == "reviewed_experimental",
        },
    )
    return [DirectRow(str(p), str(g), str(a)) for p, g, a in rows]


def count_terms(
    session: Session, eset: EvaluationSet, photo: CutPhoto, p: RunTermFrequencyPayload
) -> TermScores:
    """The variant's vector over the population, read at t0."""
    if p.variant == "direct":
        ontology = load_end_ontology(session, eset.old_native_snapshot_id)
        return direct(direct_rows(session, photo, p.population), ontology)
    members = population_accessions(session, photo, p.population)
    state = own_graph_cut_state(session, eset)
    return propagated({a: s for a, s in state.positives.items() if a in members})


def method_code(p: RunTermFrequencyPayload) -> str:
    """The method's code: one per variant and population, so each has its own short name.

    ``term-frequency-direct-reviewed-experimental`` was ``term-frequency-lafa-direct``
    until 2026-11-30; a code names a method, so the rows under the earlier code stay as
    history (:func:`protea.core.earlier_names.method_code_successor`).
    """
    return f"term-frequency-{p.variant}-{p.population.replace('_', '-')}"


def method_spec(photo: CutPhoto, p: RunTermFrequencyPayload) -> MethodSpec:
    """The method a run is: the variant over its population, at the photo's cut."""
    recipe: dict[str, Any] = {
        "source": "term frequency at t0, the same vector for every target",
        "variant": p.variant,
        "population": f"{p.population}: {POPULATIONS[p.population]}",
    }
    if p.variant == "direct":
        recipe |= {
            "literal": "LAFA's Naive: democafa naive.py --n_terms 1500 on the unpropagated "
            "train_terms.tsv of retrieve_terms -sgc 'Experimental,IC,TAS'",
            "rows": "direct rows of the thirteen codes, NOT rows dropped without negating, named "
            "under t0's own ontology (alternative id to primary, obsolete term to its "
            "replacement, a term not alive dropped), one per protein, term and aspect",
            "score": "N_t / D_aspect: the proteins with a row on the term over the proteins with "
            "any row in its aspect; the roots' direct counts when all three roots carry rows, "
            "where a ratio above 1 (a term held by more proteins than its root) is written as 1, "
            "above every threshold of the evaluator's grid as democafa's ratio is",
            "cap": f"in an aspect with more than {CAPPED_TERMS_PER_ASPECT} terms, every score at "
            f"or below the {CAPPED_TERMS_PER_ASPECT}th largest is zero",
        }
    else:
        recipe |= {
            "state": OWN_GRAPH_STATE,
            "score": "N_t / N_root: the proteins whose state holds the term over the proteins "
            "holding a term in its aspect, roots out",
            "floor": f"every term whose four-decimal rendering is at or above {GRID_FLOOR}, the "
            "first element of the evaluator's grid",
        }
    return MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=method_code(p),
        instance=InstanceCut(photo.cut_release, photo.ontology_snapshot_id),
        recipe=recipe,
        pins=(Pin("photo", photo.manifest_sha256, (f"cut_photo:{photo.id}",)),),
        runtime="native",
        explains=False,
    )


def pivot_ids(
    session: Session, eset: EvaluationSet, go_ids: Iterable[str], refused: type[Exception]
) -> dict[str, int]:
    """Every GO id of the window's pivot to its ``go_term`` id, refusing a ``go_ids`` it lacks.

    A native writer reads its terms under t0's ontology and writes its set on the pivot.
    """
    ids = term_ids(session, eset.pivot_snapshot_id)
    missing = sorted(t for t in set(go_ids) if t not in ids)
    if missing:
        raise refused(
            f"{len(missing)} terms of t0's ontology are not terms of the window's pivot "
            f"(first {missing[:10]}); the set is written on the pivot"
        )
    return ids


def evidence_table(counted: TermScores, p: RunTermFrequencyPayload) -> pa.Table:
    """The count table: every counted term, its proteins, its aspect's denominator, its score."""
    terms = sorted(counted.proteins)
    table = pa.table(
        {
            "go_id": pa.array(terms, pa.string()),
            "aspect": pa.array([counted.aspect_of[t] for t in terms], pa.string()),
            "proteins": pa.array([counted.proteins[t] for t in terms], pa.int64()),
            "denominator": pa.array(
                [counted.denominators[counted.aspect_of[t]] for t in terms], pa.int64()
            ),
            "score": pa.array([counted.scores.get(t) for t in terms], pa.float64()),
        }
    )
    digest = population_of(counted.counted)["sha256"]
    return table.replace_schema_metadata(
        {"variant": p.variant, "population": p.population, "population_sha256": digest}
    )


class RunTermFrequencyOperation:
    """Score every target of a window by the frequency of each term at t0 (rung 0)."""

    name = "run_term_frequency"
    description = (
        "Score every target of a window of LAFA's frame by how often each term is held at t0 "
        "(term frequency, the CAFA Naive): LAFA's unpropagated literal or the propagated recipe "
        "variant, the same vector for every target, as a native method's compact prediction set "
        "with its count table (explainable-units family)."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        window = str(payload.get("evaluation_set_id", ""))[:8]
        return f"term frequency {payload.get('variant', '')} for window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = RunTermFrequencyPayload.model_validate(contract_payload(payload))
        eset, photo = resolve_own_graph_window(session, p.evaluation_set_id, TermFrequencyRefused)
        method = ensure_method(session, method_spec(photo, p))
        targets, declared = window_targets(session, eset)
        reuse = decide_reuse_on_window(session, method.id, eset.id, declared)
        if reuse.reused is not None:
            emit("run_term_frequency.already_read", None, reuse.reuse_record(), "info")
            return OperationResult(result=reuse.reuse_result())
        counted = count_terms(session, eset, photo, p)
        emit(
            "run_term_frequency.inputs",
            None,
            {"targets": len(targets), "terms": len(counted.scores), **counted.record},
            "info",
        )
        return self._write(
            session, (eset, photo, method, counted, targets, declared, reuse), p, payload, emit
        )

    @staticmethod
    def _write(
        session: Session,
        run: tuple[Any, ...],
        p: RunTermFrequencyPayload,
        payload: dict[str, Any],
        emit: EmitFn,
    ) -> OperationResult:
        eset, photo, method, counted, targets, declared, reuse = run
        ids = pivot_ids(session, eset, counted.scores, TermFrequencyRefused)
        terms = len(counted.scores)
        evidence = store_evidence(
            artifact_store(),
            evidence_table(counted, p),
            method_name=method.short_name,
            evaluation_set_id=eset.id,
        )
        written_counts = {
            "targets": len(targets),
            "terms": terms,
            "rows": len(targets) * terms,
            "denominators": counted.denominators,
            **counted.record,
        }
        pset = new_prediction_set(
            session,
            method,
            SetContext(
                annotation_set_id=photo.annotation_set_id,
                ontology_snapshot_id=eset.pivot_snapshot_id,
                limit_per_entry=max(terms, 1),
                description=(
                    f"Term frequency ({p.variant}) over the {p.population} population at cut "
                    f"{photo.cut_release}: {terms:,} terms, the same vector for each of the "
                    f"{len(targets):,} targets of window {eset.id}."
                ),
                meta={
                    "evaluation_set_id": str(eset.id),
                    "evidence_artifact": evidence,
                    "written_counts": written_counts,
                },
                job_id=job_id_from_payload(payload),
                **population_spelling(targets, declared),
            ),
        )
        rows = vector_rows(counted.scores, counted.aspect_of, targets)
        written = copy_scores(session, pset, ((t, ids[go_id], s) for t, go_id, _, s in rows))
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            "method": method.short_name,
            "rows": written,
            "terms": terms,
            "targets": len(targets),
            "evidence_artifact": evidence,
            **reuse.rerun_record(),
        }
        emit("run_term_frequency.done", reuse.rerun_message(f"{written} rows"), result, "info")
        return OperationResult(result=result)


__all__ = [
    "RunTermFrequencyOperation",
    "RunTermFrequencyPayload",
    "TermFrequencyRefused",
    "pivot_ids",
    "resolve_own_graph_window",
]
