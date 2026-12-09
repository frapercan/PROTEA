"""Score a window's targets from the terms they already hold at t0: co-annotation from known terms.

A source for partial knowledge (King, Foulger, Dwight, White and Roth, 2003), a native
method of the explainable-units family beside the term frequency. For the window named
by ``evaluation_set_id`` (t0 -> t1), which must be a window of LAFA's frame:

1. The population counted is the term frequency's: the photo's members with an
   experimental row at the cut (``experimental``), or those of them in its Swiss-Prot
   superset (``reviewed_experimental``), each with its closed state at t0 as LAFA's
   frame states it (:func:`protea.core._cut_state.own_graph_cut_state`).
2. Each target's known terms are its own closed state at t0, by the same frame, whether
   or not it is a member of the population; its known leaves are the known terms no
   other known term lies under in t0's ontology, and its denied terms are its NOT terms
   at the cut and everything under them (:mod:`protea.core.co_annotation_counts`).
3. The counts: every term a member holds, the members holding it, and, for each known
   leaf the targets read, the members holding the leaf and a term of the aspect it is
   read in, and those holding both the leaf and each term of that aspect: its own aspect
   for partial knowledge, the other aspects for limited knowledge
   (:func:`protea.core.co_annotation_counts.count_population`).
4. The scores: each candidate term t of an aspect Y, from each known leaf k the target
   reads there, P(t | k) = (n(k, t) + m prior(t)) / (n(k, Y) + m), with n(k, Y) the
   members holding k and a term of Y, prior(t) the term frequency's propagated prior and
   m the ``shrinkage``; a target that is a member of the population is left out of its
   own evidence, so in an aspect it holds terms of, n(k, Y) and the prior's denominator
   count one member less. The leaves are joined by the maximum or by noisy-OR with the
   prior as its leak (``join``); a target with no knowledge gets no row, and the set
   declares it: its ``covered_knowledge_categories`` are limited and partial knowledge
   (:mod:`protea.core.declared_coverage`), so the evaluator records no knowledge as
   outside the set's coverage instead of failing on it. They are the rows of
   :func:`protea.core.method_runtime.co_annotation.scored`, the one apply the runtime
   image's ``predict`` also calls on the counts a bundle holds (ADR-D70).
5. The rows are compact (``prediction_score``, one per target), every score whose
   four-decimal rendering is at or above the first threshold of the evaluator's grid,
   and every term id is checked against the window's t0 snapshot before one is
   written. The counts go to the store as the set's ``evidence_artifact`` before the
   scores are computed, so a window's rows never sit in memory beside the table being
   written; what was counted and written is its ``written_counts``.

It reads labels at t0 and nothing later and fits nothing, so it names no training
window; the stage driver picks the join and the shrinkage on the fitting windows. The
same method over the same window again hands back the set the running code wrote (the
same ``code_revision`` and ``dependency_revisions``, ``same_revision`` in the result),
and under other code writes a new set, its result naming the set it did not reuse
(``sets_not_reused``).

Scores every target of a window of LAFA's frame from the terms it already holds at t0:
co-annotation from known terms, a source for partial and limited knowledge and a
native method of the explainable-units family. A job on ``protea.training``.

Each candidate term t of an aspect Y is scored from each known leaf k of the target as
P(t | k) = (n(k, t) + m prior(t)) / (n(k, Y) + m) over the population's closed states at
t0, n(k, Y) being the members holding k and a term of Y, prior(t) the term frequency's
propagated prior and m the shrinkage, a target that is a member of the population left
out of its own counts; the leaves are joined by the maximum or by noisy-OR with the
prior as its leak. Partial knowledge in an aspect reads the leaves of that aspect,
limited knowledge the leaves of the other aspects; no knowledge gets no row, and the set
declares its coverage as limited and partial knowledge (``covered_knowledge_categories``),
which the evaluator reads. The candidates are the terms some member holds, without the
target's known terms, the roots and the terms it is denied at the cut. The rows are
compact, every score whose four-decimal rendering is at or above 0.01, and every term id
is checked against the window's t0 snapshot (``protea.core.method_write.copy_scores``).
The counts (every counted term with its members, and each pair a target's leaf reads) go
to the store as the set's ``evidence_artifact``; what was counted and written is its
``written_counts``. The same method over the same window again hands back the set the
running code wrote, and writes again under other code (``sets_not_reused``).

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window read, of LAFA's frame, opening on a loaded full photo.
   * - ``population``
     - ``reviewed_experimental`` or ``experimental``, the term frequency's populations.
   * - ``join``
     - ``noisy_or`` (noisy-OR with the prior as its leak) or ``max``: how the evidence of
       several known leaves is joined.
   * - ``shrinkage``
     - m, a number at or above 0 that the method's code spells in at most nine
       characters (positional decimals, ``p`` for the point): the weight of the prior in
       each leaf's estimate (0 reads the counts alone).
"""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Iterator, Sequence
from decimal import Decimal
from typing import Annotated, Any, Literal

import numpy as np
from pydantic import Field, field_validator
from sqlalchemy.orm import Session

from protea.core._cut_state import own_graph_cut_state_with_ontology
from protea.core.co_annotation_counts import Counted, count_population, target_knowledge
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.declared_coverage import declaration
from protea.core.domain.category import Category
from protea.core.method_runtime.co_annotation import (
    ASPECTS,
    Knowledge,
    Reading,
    counts_table,
    knowledge_category,
    scored,
)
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
from protea.core.operations.run_term_frequency import (
    OWN_GRAPH_STATE,
    POPULATIONS,
    Population,
    pivot_ids,
    population_accessions,
    resolve_own_graph_window,
)
from protea.core.query_population import population_of
from protea.core.source_guards import SourceGuardError
from protea.core.term_frequency import GRID_FLOOR
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

Join = Literal["noisy_or", "max"]

#: The most characters a method's code spends on the shrinkage, so the widest code,
#: ``co-annotation-noisy-or-shrinkage-123456789-reviewed-experimental``, holds the 64
#: characters a compartment's key gives a code.
SHRINKAGE_CHARACTERS = 9
#: The targets whose rows go to the store at once: one ``copy_scores`` call each.
TARGETS_PER_WRITE = 1000
#: The settings co-annotation writes rows for, declared in its set's record: a target
#: with no knowledge holds no known term to read evidence from, so it gets no row
#: (:func:`protea.core.method_runtime.co_annotation.scored`), and the evaluator records no
#: knowledge as outside the set's coverage (:mod:`protea.core.declared_coverage`).
COVERED_SETTINGS: tuple[str, ...] = (
    Category.LIMITED_KNOWLEDGE.code,
    Category.PARTIAL_KNOWLEDGE.code,
)

#: Each join in words, as the recipe says it.
JOINS_IN_WORDS: dict[str, str] = {
    "noisy_or": "noisy-OR with the prior as its leak, 1 - (1 - prior(t)) prod_k (1 - q_k) with "
    "q_k = max(0, (P(t | k) - prior(t)) / (1 - prior(t))), so a term every member of the "
    "aspect holds scores 1",
    "max": "the maximum, max_k P(t | k)",
}


class CoAnnotationRefused(SourceGuardError):
    """A co-annotation the operation will not write, with the reason."""


class RunCoAnnotationPayload(ProteaPayload, frozen=True):
    """The window to read, the population counted, the join and the shrinkage.

    ``shrinkage`` is m, at or above 0, which the method's code spells exactly in at most
    :data:`SHRINKAGE_CHARACTERS` characters (:func:`shrinkage_word`); a negative zero
    reads as 0.
    """

    evaluation_set_id: str
    population: Population
    join: Join
    shrinkage: Annotated[float, Field(ge=0.0, allow_inf_nan=False)]

    @field_validator("evaluation_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @field_validator("shrinkage")
    @classmethod
    def fits_the_code(cls, v: float) -> float:
        v = v + 0.0
        word = shrinkage_word(v)
        if len(word) > SHRINKAGE_CHARACTERS:
            raise ValueError(
                f"the method's code spells a shrinkage in at most {SHRINKAGE_CHARACTERS} "
                f"characters, and {v!r} takes {len(word)} ({word})"
            )
        return v


def _positional(shrinkage: float) -> str:
    """The shrinkage in positional decimals: its shortest exact digits, no exponent."""
    return format(Decimal(repr(float(shrinkage))).normalize(), "f")


def shrinkage_word(shrinkage: float) -> str:
    """The shrinkage as the method's code spells it: positional decimals, the point as ``p``.

    ``0`` is ``0``, ``10`` is ``10``, ``2.5`` is ``2p5`` and ``0.00001`` is ``0p00001``: the
    shortest digits that give the number back, so two shrinkages never share a spelling,
    and no hyphen or sign inside a code.
    """
    return _positional(shrinkage).replace(".", "p")


def method_code(p: RunCoAnnotationPayload) -> str:
    """The method's code: one per join, shrinkage and population, so each has its own short name."""
    join = p.join.replace("_", "-")
    population = p.population.replace("_", "-")
    return f"co-annotation-{join}-shrinkage-{shrinkage_word(p.shrinkage)}-{population}"


def method_spec(photo: CutPhoto, p: RunCoAnnotationPayload) -> MethodSpec:
    """The method a run is: the join and the shrinkage over its population, at the photo's cut."""
    recipe: dict[str, Any] = {
        "source": "co-annotation from known terms at t0 (King, Foulger, Dwight, White and "
        "Roth, 2003, Genome Research 13: 896-904)",
        "population": f"{p.population}: {POPULATIONS[p.population]}",
        "state": OWN_GRAPH_STATE,
        "known_terms": "each target's own closed state at t0 by the same frame; partial "
        "knowledge in an aspect reads its known leaves in that aspect, limited knowledge its "
        "known leaves in the other aspects, no knowledge gets no row; a known leaf is a known "
        "term no other known term lies under in t0's ontology, a cycle read as one term",
        "candidates": "the terms of the aspect some member holds, without the target's known "
        "terms, the three roots and its NOT terms at the cut with everything under them",
        "score": "P(t | k) = (n(k, t) + m prior(t)) / (n(k, Y) + m) for a term t of the aspect "
        "Y: n(k, Y) the members holding the leaf k and a term of Y (n(k) when k is of Y), "
        "n(k, t) those holding k and t, prior(t) the term frequency's propagated prior (the "
        "members holding t over those holding a term of Y); a target that is a member of the "
        "population is left out of its own evidence, so in an aspect it holds terms of, "
        "n(k, Y) and the prior's denominator count one member less",
        "join": JOINS_IN_WORDS[p.join],
        "shrinkage": p.shrinkage,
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


def _read_t0(
    session: Session, window: tuple[EvaluationSet, CutPhoto], population: str, targets: list[str]
) -> tuple[dict[str, Knowledge], Counted]:
    """The targets' knowledge and the population's counts, both read at t0 and nothing later.

    The states of the proteins outside the population are dropped before the pairs grow.
    """
    eset, photo = window
    members = population_accessions(session, photo, population)
    state, t0 = own_graph_cut_state_with_ontology(session, eset)
    knowledge = target_knowledge(targets, state.positives, state.negatives, t0.parents, members)
    states = {a: s for a, s in state.positives.items() if a in members}
    del state, t0
    return knowledge, count_population(states, knowledge)


def _categories(targets: Sequence[str], knowledge: dict[str, Knowledge]) -> dict[str, Any]:
    """How many targets are of each t0 category, by aspect."""
    found: dict[str, Any] = {}
    for aspect in ASPECTS:
        found[aspect] = Counter(
            knowledge_category(knowledge.get(t, Knowledge()), aspect) for t in targets
        )
    return {aspect: dict(sorted(counts.items())) for aspect, counts in found.items()}


class _Scored:
    """Each target's rows as 32-bit term indices beside the scores, and what they come to."""

    def __init__(
        self,
        counted: Counted,
        knowledge: dict[str, Knowledge],
        targets: list[str],
        reading: Reading,
    ) -> None:
        self.rows = [
            (target, terms.astype(np.int32), scores)
            for target, terms, scores in scored(counted.counts, knowledge, targets, reading)
            if len(terms)
        ]
        self.total = sum(len(terms) for _, terms, _ in self.rows)
        self.most = max((len(terms) for _, terms, _ in self.rows), default=0)
        every = [terms for _, terms, _ in self.rows]
        self.terms = np.unique(np.concatenate(every)) if every else np.zeros(0, np.int32)


def _store_counts(
    counted: Counted, population: str, method_name: str, window: uuid.UUID
) -> dict[str, Any]:
    """The pair counts in the artifact store, as the set's evidence; the record its meta keeps."""
    metadata = {
        "population": population,
        "population_sha256": population_of(counted.members)["sha256"],
    }
    table = counts_table(counted.counts, metadata)
    return store_evidence(
        artifact_store(), table, method_name=method_name, evaluation_set_id=window
    )


def _written_counts(
    targets: Sequence[str], found: dict[str, Any], rows: _Scored, counted: Counted
) -> dict[str, Any]:
    """What a run read and wrote: the set's ``written_counts``."""
    return {
        "targets": len(targets),
        "categories": found,
        "targets_with_rows": len(rows.rows),
        "rows": rows.total,
        "most_rows_per_target": rows.most,
        "terms_written": len(rows.terms),
        **counted.record,
    }


def _blocks(
    rows: list[tuple[str, np.ndarray, np.ndarray]], ids: np.ndarray
) -> Iterator[list[tuple[str, int, float]]]:
    """The rows as (accession, term id, score), :data:`TARGETS_PER_WRITE` targets at a time."""
    for start in range(0, len(rows), TARGETS_PER_WRITE):
        yield [
            (target, term_id, score)
            for target, terms, scores in rows[start : start + TARGETS_PER_WRITE]
            for term_id, score in zip(ids[terms].tolist(), scores.tolist(), strict=True)
        ]


class RunCoAnnotationOperation:
    """Score every target of a window from the terms it already holds at t0 (co-annotation)."""

    name = "run_co_annotation"
    description = (
        "Score every target of a window of LAFA's frame from the terms it already holds at t0 "
        "(co-annotation from known terms): each candidate term from each known leaf over the "
        "population's closed states, the target left out of its own counts, shrunk toward the "
        "term frequency's prior and joined by the maximum or by noisy-OR with the prior as its "
        "leak, as a native method's compact prediction set with its counts (explainable-units "
        "family)."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        window = str(payload.get("evaluation_set_id", ""))[:8]
        return (
            f"co-annotation {payload.get('join', '')} shrinkage {payload.get('shrinkage', '')} "
            f"for window {window}"
        )

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = RunCoAnnotationPayload.model_validate(contract_payload(payload))
        eset, photo = resolve_own_graph_window(session, p.evaluation_set_id, CoAnnotationRefused)
        method = ensure_method(session, method_spec(photo, p))
        targets, declared = window_targets(session, eset)
        reuse = decide_reuse_on_window(session, method.id, eset.id, declared)
        if reuse.reused is not None:
            emit("run_co_annotation.already_read", None, reuse.reuse_record(), "info")
            return OperationResult(result=reuse.reuse_result())
        knowledge, counted = _read_t0(session, (eset, photo), p.population, targets)
        found = _categories(targets, knowledge)
        emit(
            "run_co_annotation.inputs",
            None,
            {"targets": len(targets), "categories": found, **counted.record},
            "info",
        )
        # The counts go to the store first: a window's scored rows are never held beside
        # the table being written.
        evidence = _store_counts(counted, p.population, method.short_name, eset.id)
        rows = _Scored(counted, knowledge, targets, Reading(p.join, p.shrinkage))
        run = (eset, photo, method, counted, targets, declared, reuse)
        return self._write(session, run, (rows, found, evidence), p, payload, emit)

    @staticmethod
    def _write(
        session: Session,
        run: tuple[Any, ...],
        written: tuple[_Scored, dict[str, Any], dict[str, Any]],
        p: RunCoAnnotationPayload,
        payload: dict[str, Any],
        emit: EmitFn,
    ) -> OperationResult:
        eset, photo, method, counted, targets, declared, reuse = run
        rows, found, evidence = written
        terms = counted.counts.terms
        written_terms = [terms[i] for i in rows.terms.tolist()]
        known = pivot_ids(session, eset, written_terms, CoAnnotationRefused)
        ids = np.asarray([known.get(term, -1) for term in terms], dtype=np.int64)
        pset = new_prediction_set(
            session,
            method,
            SetContext(
                annotation_set_id=photo.annotation_set_id,
                ontology_snapshot_id=eset.pivot_snapshot_id,
                limit_per_entry=max(rows.most, 1),
                description=(
                    f"Co-annotation from known terms ({p.join}, shrinkage "
                    f"{_positional(p.shrinkage)}) over "
                    f"the {p.population} population at cut {photo.cut_release}: "
                    f"{rows.total:,} rows for {len(rows.rows):,} of the {len(targets):,} "
                    f"targets of window {eset.id}."
                ),
                meta={
                    "evaluation_set_id": str(eset.id),
                    "evidence_artifact": evidence,
                    "written_counts": _written_counts(targets, found, rows, counted),
                    **declaration(COVERED_SETTINGS),
                },
                job_id=job_id_from_payload(payload),
                **population_spelling(targets, declared),
            ),
        )
        total = sum(copy_scores(session, pset, block) for block in _blocks(rows.rows, ids))
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            "method": method.short_name,
            "rows": total,
            "targets": len(targets),
            "evidence_artifact": evidence,
            **reuse.rerun_record(),
        }
        emit("run_co_annotation.done", reuse.rerun_message(f"{total} rows"), result, "info")
        return OperationResult(result=result)


__all__ = [
    "CoAnnotationRefused",
    "RunCoAnnotationOperation",
    "RunCoAnnotationPayload",
    "method_code",
    "method_spec",
    "shrinkage_word",
]
