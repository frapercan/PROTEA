"""Apply a supervised head to a window's targets by the cross-fitting rule (rung 10).

A head fitted at a cut (``load_head_weights``) scores the targets of a window that opens
at that cut, from the vectors of their sequences at the cut, and writes them as a native
method's compact prediction set. The cross-fitting rule
(:meth:`protea.core.heads.apply.Head.model_of`): a target that is one of the head's
training members is scored by the fold model that excluded its fold, so no member is
scored by a model that read its labels at the cut, where its future gains are
negatives; every other target by the full model. Before a row is written:

1. the weights are a ``supervised_head`` row whose bytes the store holds as its sha256
   names, and the head was fitted at the cut the window opens on, on that photo's
   annotation set;
2. the window is of the own-graph frame and opens on a loaded full photo;
3. the payload's configuration and transform are the ones the head was fitted on (the
   raw vectors, in this revision);
4. the window declares its targets (a toy window's sample, a full window's one
   ``evaluation_targets`` set): an apply reads them and never the window's truth, its
   buckets or its closing annotation set, so a window that declares none is refused;
5. the instance's shared fold assignment is the one the head records, and every member
   the head holds sits in the fold the assignment gives it: the fold record the rule
   reads is checked, not assumed;
6. a head grouped by evidence (fitted under ``own_graph_cut_state_by_evidence_group``,
   one output block per evidence group) is applied one group's block at a time:
   ``evidence_group`` names the block, required for such a head and refused for any other,
   and the block is a head of its own, each model's output layer cut to its columns
   (:func:`protea.core.heads.apply.block_of`), which scores what the whole head scores in
   them.

Each target is read at the photo the window opens on (its sequence there, by md5) and
its vector is the configuration's stored vector of that sequence. A target without a
sequence in the photo or without a vector gets no rows and is counted. Its rows are the
terms whose score renders at or above the evaluator grid's first threshold
(:data:`protea.core.count_map.reading.GRID_FLOOR`), every term of the vocabulary that
reaches it, with no top-N cap, written on the window's pivot. The method's code is the
head's kind (``per-term-logistic`` or ``multilayer-perceptron``), then the evidence group
of the block applied, then the head's training population where it is not its label
rule's canonical one (every experimental member, or every annotated member for a head by
evidence group), named by the rule that declared its set, then the embedding base the
head was fitted on where it is not the canonical one (Ankh base at full length), by the
name its configuration is declared with
(:func:`protea.core.heads.definitions.method_code`); its short name adds the cut
(``multilayer-perceptron-211``, ``multilayer-perceptron-signature-electronic-211``,
``multilayer-perceptron-sample-20000-<8 hex>-211``,
``per-term-logistic-ankh-base-1022-tokens-211``). Its instance is the cut and no
training window, and it pins the head's weights (``supervised-head``) and the bank its
vectors come from (``embedding-bank``); its recipe adds the block's ``evidence_group`` and
a population other than the canonical one (``training_population``). The set's evidence
artifact names the model that scored each target. The same head on the same window again
hands back the set the running code wrote (the same ``code_revision`` and
``dependency_revisions``, ``same_revision`` in the result); under other code it scores the
targets again, and the result names the set it did not reuse (``sets_not_reused``).

It refuses, before a row is written, besides the checks above: a head whose members' set
no longer exists; a head whose set names no declaring job, unless it is an experimental
head whose members are every experimental member of the photo; a label rule without a
method code; a head fitted on a configuration that has no accepted base name; and a method
name another head's apply already holds (one head per kind, training population, label
rule, evidence group and embedding base is applied at a cut).

Applies a supervised head (rung 10) to the targets a window declares, the window opening
at the cut the head was fitted at, by the cross-fitting rule: a training member by the
fold model that excluded it, every other target by the full model; a head grouped by
evidence one group's block at a time, each block a method of its own. Writes a native
method's compact prediction set (every term at or above the grid's first threshold, no
top-N cap) with the model of each target as evidence. A job on ``protea.training``, on
the processor. Events: ``apply_supervised_head.already_applied`` and
``apply_supervised_head.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``model_weights_id``
     - The head: weights of kind ``supervised_head``.
   * - ``evaluation_set_id``
     - A window of the own-graph frame that opens at the head's cut and declares its
       targets.
   * - ``embedding_config_id``
     - The configuration whose vectors the head reads; the one it was fitted on.
   * - ``embedding_transform``
     - Optional: the space the vectors are read in; the head's own (none, the raw vectors,
       in this revision).
   * - ``evidence_group``
     - For a head grouped by evidence, and only for it: the group whose block this apply
       writes, one of ``truth``, ``curated``, ``phylogenetic``, ``orthology_electronic``,
       ``reviewed_field_electronic`` and ``signature_electronic`` that the head holds a
       block of.

.. rubric:: Result fields

``prediction_set_id``, ``method_id``, ``method`` (its short name), ``rows``, ``targets``,
``targets_without_a_vector``, ``models`` (the targets each model scored) and
``evidence_artifact``.
"""

from __future__ import annotations

import uuid
from collections import Counter
from typing import Any

import numpy as np
import pyarrow as pa
from protea_contracts.payloads import EmbeddingTransform
from pydantic import field_validator
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.count_map.inputs import member_md5s
from protea.core.count_map.reading import GRID_FLOOR
from protea.core.heads import definitions
from protea.core.heads.apply import Head, block_of, floor_rows
from protea.core.heads.files import HeadArrays, HeadInputsRefused
from protea.core.method_write import (
    DeclaredTargets,
    ReuseDecision,
    SetContext,
    artifact_store,
    copy_scores,
    decide_reuse_on_window,
    ensure_method,
    new_prediction_set,
    population_spelling,
    store_evidence,
)
from protea.core.operations._supervised_head_records import (
    SupervisedHeadRefused,
    declared_window_targets,
    recorded_assignment,
    refuse_other_member_folds,
    registered_head,
    stored_vectors,
)
from protea.core.operations.run_term_frequency import pivot_ids, resolve_own_graph_window
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job
from protea.infrastructure.orm.models.method.method import Method, method_short_name
from protea.infrastructure.orm.models.query.query_set import QuerySet

#: The pin of the head's weights: the role its weights kind spells.
HEAD_ROLE = definitions.HEAD_PIN_ROLE
#: The pin of the bank the head's vectors come from.
BANK_ROLE = "embedding-bank"
#: The rule that names the model scoring a target, as the method's recipe states it.
CROSS_FITTING = (
    "a target that is one of the head's training members is scored by the fold model that "
    "excluded its fold in the instance's shared assignment; every other target by the full "
    "model"
)


class ApplySupervisedHeadPayload(ProteaPayload, frozen=True):
    """The head, the window, and the space its vectors are read in."""

    model_weights_id: str
    evaluation_set_id: str
    embedding_config_id: str
    embedding_transform: EmbeddingTransform | None = None
    #: The block of a head grouped by evidence this apply writes, one method per group
    #: (the author's decision E4); required for such a head, refused for any other.
    evidence_group: str | None = None

    @field_validator("model_weights_id", "evaluation_set_id", "embedding_config_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


def refuse_another_instance(row: ModelWeights, photo: CutPhoto) -> None:
    """A head scores the windows that open at the cut it was fitted at, and no other."""
    meta = row.meta or {}
    if (
        int(meta.get("cut_release", -1)) != int(photo.cut_release)
        or row.trained_on_annotation_set_id != photo.annotation_set_id
    ):
        raise SupervisedHeadRefused(
            f"the head {row.name} was fitted at cut {meta.get('cut_release')}, and the window "
            f"opens at cut {photo.cut_release}: a head scores the windows that open where it "
            "was fitted"
        )


def refuse_another_space(row: ModelWeights, p: ApplySupervisedHeadPayload) -> None:
    """The payload reads the vectors the head was fitted on: its configuration and transform."""
    embedding = (row.meta or {}).get("embedding") or {}
    fitted = (str(embedding.get("embedding_config_id")), embedding.get("embedding_transform"))
    asked = (p.embedding_config_id, p.embedding_transform)
    if fitted != asked:
        raise SupervisedHeadRefused(
            f"the head {row.name} was fitted on configuration {fitted[0]} with transform "
            f"{fitted[1]}; the payload reads configuration {asked[0]} with transform {asked[1]}"
        )


def training_population(session: Session, row: ModelWeights) -> dict[str, Any]:
    """The head's training population: its name and its members' count.

    The count is the head's sealed record's (``meta['members']['count']``, checked against
    the training set at the load). The experimental export holds only truth members of the
    photo with a sequence (it refuses any other), so a count equal to all of them is every
    experimental member, the canonical population; any other is named by the rule that
    declared its set (the declaring job's flag rule and sample,
    :func:`protea.core.heads.definitions.population_name`), the same at every cut, so the
    heads of one rule at the cuts of a recipe's windows are one arm.
    """
    meta = row.meta or {}
    members = int(meta["members"]["count"])
    if meta["training_set"].get("members_query_set_id") is None:
        # Without a declared set the export trained on every annotated member of the photo,
        # the evidence rule's canonical population; no other rule exports without one.
        return {"name": definitions.EVERY_ANNOTATED_MEMBER, "members": members}
    photo_id = uuid.UUID(str(meta["cut_photo_id"]))
    experimental = session.execute(
        select(func.count(func.distinct(CutPhotoMember.accession))).where(
            CutPhotoMember.photo_id == photo_id,
            CutPhotoMember.truth.is_(True),
            CutPhotoMember.sequence_md5.is_not(None),
        )
    ).scalar_one()
    members_set = session.get(
        QuerySet, uuid.UUID(str(meta["training_set"]["members_query_set_id"]))
    )
    if members_set is None:
        raise SupervisedHeadRefused(
            f"the head {row.name} names a members' set that no longer exists, so its training "
            "population cannot be named"
        )
    job = session.get(Job, members_set.job_id) if members_set.job_id is not None else None
    # A declaration is its job's payload, which names its photo; a job without one (a row made
    # by hand) declares nothing readable.
    declaration = (
        job.payload
        if job is not None
        and job.operation == "declare_photo_member_set"
        and (job.payload or {}).get("cut_photo_id")
        else None
    )
    evidence = meta["training_set"].get("label_rule") == definitions.EVIDENCE_LABEL_RULE
    try:
        name = definitions.population_name(
            members, int(experimental), declaration, canonical_possible=not evidence
        )
    except ValueError as refused:
        raise SupervisedHeadRefused(
            f"the head {row.name}'s members' set {members_set.id} names no declaring job, so the "
            f"rule its population is named by cannot be read: {refused}"
        ) from refused
    return {"name": name, "members": members}


def method_spec(
    session: Session, row: ModelWeights, photo: CutPhoto, group: str | None = None
) -> MethodSpec:
    """The method a head's apply is: its code at the cut, pinning the head and its bank.

    The code names the evidence group of the block applied, the head's training population
    and label rule where they are not the rule's canonical ones, and the embedding base its
    training set names where that is not the canonical one
    (:func:`protea.core.heads.definitions.method_code`), so a head fitted on a sample and one
    fitted on every experimental member are two methods at one cut, as are two heads fitted
    on two bases, and each block of a head by evidence is a method of its own.
    """
    meta = row.meta or {}
    kind = str(meta["head"])
    embedding = meta["embedding"]
    bank = embedding["bank"]
    population = training_population(session, row)
    label_rule = str(meta["training_set"]["label_rule"])
    try:
        code = definitions.method_code(
            kind,
            population["name"],
            label_rule,
            group,
            embedding_config_id=str(embedding["embedding_config_id"]),
        )
    except ValueError as refused:
        raise SupervisedHeadRefused(f"the head {row.name}: {refused}") from refused
    recipe: dict[str, Any] = {
        "head": kind,
        "ladder_position": definitions.LADDER_POSITIONS[kind],
        "label_rule": label_rule,
        "embedding_config_id": str(embedding["embedding_config_id"]),
        "embedding_transform": embedding.get("embedding_transform"),
        "cross_fitting": CROSS_FITTING,
        "floor": f"every term whose four-decimal rendering is at or above {GRID_FLOOR}, the "
        "first element of the evaluator's grid; no top-N cap",
    }
    if group is not None:
        recipe["evidence_group"] = group
    if population["name"] != definitions.CANONICAL_POPULATION_OF[label_rule]:
        # Only a population other than the canonical one joins the recipe, so a canonical
        # head keeps the identity it had before populations were named.
        recipe["training_population"] = population
    return MethodSpec(
        family=Family.EMBEDDING_RERANKER,
        code=code,
        instance=InstanceCut(photo.cut_release, photo.ontology_snapshot_id),
        recipe=recipe,
        pins=(
            Pin(HEAD_ROLE, row.sha256, (f"model_weights:{row.id}",)),
            Pin(BANK_ROLE, str(bank["manifest_sha256"]), (f"embedding_bank:{bank['id']}",)),
        ),
        runtime="native",
        explains=False,
    )


def evidence_block(arrays: HeadArrays, group: str | None, name: str) -> HeadArrays:
    """The head this apply scores with: a grouped head's block of ``group``, or the head
    itself. Refused when a grouped head is asked for no group or a group it lacks, or a head
    that is not grouped is asked for one."""
    if not arrays.groups:
        if group is not None:
            raise SupervisedHeadRefused(
                f"the head {name} is not grouped by evidence; it has no block {group!r}"
            )
        return arrays
    if group is None:
        raise SupervisedHeadRefused(
            f"the head {name} is grouped by evidence: an apply writes one group's block, "
            f"named by evidence_group (one of {sorted(set(arrays.groups))})"
        )
    try:
        return block_of(arrays, group)
    except HeadInputsRefused as refused:
        raise SupervisedHeadRefused(f"the head {name}: {refused}") from refused


def head_method(session: Session, spec: MethodSpec) -> Method:
    """The method row of ``spec``, refusing a short name another head's apply already holds."""
    clash = session.execute(
        select(Method).where(Method.short_name == method_short_name(spec))
    ).scalar_one_or_none()
    if clash is not None and clash.id != spec.method_id:
        raise SupervisedHeadRefused(
            f"the method name {clash.short_name} is already another head's ({clash.id}): one "
            "head per kind, training population, label rule, evidence group and embedding base "
            "is applied at a cut"
        )
    return ensure_method(session, spec)


def evidence_table(models: dict[str, str]) -> pa.Table:
    """The model that scored each scored target, by accession."""
    targets = sorted(models)
    return pa.table(
        {
            "accession": pa.array(targets, pa.string()),
            "model": pa.array([models[t] for t in targets], pa.string()),
        }
    )


def applied_set(
    session: Session, method: Method, eset: Any, declared: DeclaredTargets
) -> ReuseDecision:
    """What this head's method already wrote on the window's declared targets, as a reuse: a
    stored set is handed back only when the running code wrote it
    (:func:`decide_reuse_on_window`)."""
    return decide_reuse_on_window(session, method.id, eset.id, declared)


def set_context(
    row: ModelWeights,
    head: Head,
    photo: CutPhoto,
    eset: Any,
    population: dict[str, Any],
    job_id: Any,
) -> SetContext:
    """The set the apply writes: at the photo's corpus, on the window's pivot, every term;
    ``population`` names the targets as :func:`population_spelling` spells them."""
    return SetContext(
        annotation_set_id=photo.annotation_set_id,
        ontology_snapshot_id=eset.pivot_snapshot_id,
        limit_per_entry=max(len(head.terms), 1),
        description=(
            f"The supervised head {head.kind} (rung {definitions.LADDER_POSITIONS[head.kind]}) "
            f"fitted at cut {photo.cut_release}, applied to the targets of window {eset.id} by "
            f"the cross-fitting rule: {len(head.terms):,} terms"
            + (
                f" of the block of the evidence group {head.arrays.groups[0]}"
                if head.arrays.groups
                else ""
            )
            + f", every one at or above {GRID_FLOOR}."
        ),
        meta={"evaluation_set_id": str(eset.id), "model_weights_id": str(row.id)},
        job_id=job_id,
        **population,
    )


def scored_rows(
    session: Session,
    pset: PredictionSet,
    head: Head,
    readable: list[str],
    vectors: np.ndarray,
    ids: dict[str, int],
) -> tuple[dict[str, str], int]:
    """Write each readable target's rows by the rule's model, a block at a time; the model
    of each target and the pairs written."""
    models: dict[str, str] = {}
    written = 0
    for start in range(0, len(readable), definitions.EVALUATION_ROWS):
        block = readable[start : start + definitions.EVALUATION_ROWS]
        rows = list(floor_rows(head, block, vectors[start : start + len(block)]))
        models.update({t: head.model_of(t) for t in block})
        written += copy_scores(session, pset, ((a, ids[g], s) for a, g, _, s, _ in rows))
    return models, written


def written_counts(
    targets: list[str], readable: list[str], written: int, models: dict[str, str]
) -> dict[str, Any]:
    """What the set holds: the targets asked, scored and without a vector, the pairs, the
    targets each model scored."""
    return {
        "targets": len(set(targets)),
        "targets_scored": len(readable),
        "targets_without_a_vector": len(set(targets)) - len(readable),
        "rows": written,
        "models": dict(sorted(Counter(models.values()).items())),
    }


class ApplySupervisedHeadOperation:
    """Score the targets a window declares with a supervised head by the cross-fitting rule
    (rung 10)."""

    name = "apply_supervised_head"
    description = (
        "Score the targets a window declares, the window opening at a supervised head's cut, "
        "by the cross-fitting rule (a training member by the fold model that excluded it, "
        "every other target by the full model), from their stored vectors, as a native "
        "method's compact prediction set with the model of each target as evidence (rung 10); "
        "a head grouped by evidence one group's block at a time, each block a method of its "
        "own."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        window = str(payload.get("evaluation_set_id", ""))[:8]
        weights = str(payload.get("model_weights_id", ""))[:8]
        return f"supervised head {weights} on window {window}" if window else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplySupervisedHeadPayload.model_validate(contract_payload(payload))
        store = artifact_store()
        row, arrays = registered_head(session, store, p.model_weights_id)
        eset, photo = resolve_own_graph_window(session, p.evaluation_set_id, SupervisedHeadRefused)
        refuse_another_instance(row, photo)
        refuse_another_space(row, p)
        arrays = evidence_block(arrays, p.evidence_group, row.name)
        declared = declared_window_targets(session, eset, SupervisedHeadRefused)
        method = head_method(session, method_spec(session, row, photo, p.evidence_group))
        reuse = applied_set(session, method, eset, declared)
        if reuse.reused is not None:
            emit("apply_supervised_head.already_applied", None, reuse.reuse_record(), "info")
            return OperationResult(result=reuse.reuse_result())
        assignment = recorded_assignment(session, store, row.meta["folds"], what="the head")
        checked = refuse_other_member_folds(arrays, assignment)
        head = Head.of(arrays)
        ids = pivot_ids(session, eset, head.terms, SupervisedHeadRefused)
        targets = list(declared.accessions)
        md5_of = member_md5s(session, photo.id, targets)
        vectors = stored_vectors(session, p.embedding_config_id, md5_of.values())
        readable = sorted(t for t in set(targets) if md5_of.get(t) in vectors)
        population = population_spelling(targets, declared)
        context = set_context(row, head, photo, eset, population, job_id_from_payload(payload))
        pset = new_prediction_set(session, method, context)
        matrix = np.zeros((len(readable), head.dimension), dtype=np.float16)
        for i, target in enumerate(readable):
            matrix[i] = vectors[md5_of[target]]
        models, written = scored_rows(session, pset, head, readable, matrix, ids)
        evidence = store_evidence(
            store, evidence_table(models), method_name=method.short_name, evaluation_set_id=eset.id
        )
        counts = written_counts(targets, readable, written, models)
        pset.meta = {
            **(pset.meta or {}),
            # The configuration is the method's recipe (recipe.embedding_config_id) and not a meta
            # key: the method seal reads columns and meta keys as one namespace, and
            # embedding_config_id is the column that names a configuration's own set.
            "embedding_transform": p.embedding_transform,
            "fold_assignment_digest": assignment.digest,
            "members_checked_against_the_folds": checked,
            "members_per_model": head.members_per_model(),
            "evidence_artifact": evidence,
            "written_counts": counts,
        }
        session.flush()
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            "method": method.short_name,
            **{k: counts[k] for k in ("rows", "targets", "targets_without_a_vector", "models")},
            "evidence_artifact": evidence,
            **reuse.rerun_record(),
        }
        emit("apply_supervised_head.done", reuse.rerun_message(f"{written} rows"), result, "info")
        return OperationResult(result=result)


__all__ = [
    "BANK_ROLE",
    "CROSS_FITTING",
    "HEAD_ROLE",
    "ApplySupervisedHeadOperation",
    "ApplySupervisedHeadPayload",
    "applied_set",
    "evidence_table",
    "head_method",
    "method_spec",
    "refuse_another_instance",
    "refuse_another_space",
    "scored_rows",
    "set_context",
    "written_counts",
]
