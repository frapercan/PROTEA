"""Write a cut's training set of the supervised heads, for the cluster stage that fits them.

Rung 10's heads are fitted on a cluster's card from files (ADR-D64): this job writes those
files on the platform, and ``deploy/cluster/supervised_head.sh`` reads them. For the photo
named by ``cut_photo_id``, under the label rule ``label_rule`` names:

1. **The members**. Under the experimental rule (``own_graph_cut_state``, the default),
   the entries of ``members_query_set_id``, a ``photo_members`` set of that photo declared
   by ``declare_photo_member_set`` (every experimental member, or a sample or another flag
   rule's subset of them), each a truth member of the photo with a sequence at the cut, by
   that sequence's md5. Under the rule by evidence group
   (``own_graph_cut_state_by_evidence_group``), the candidates are the photo's members
   whose sequence at the cut has the configuration's stored vector: every one of them
   without ``members_query_set_id`` (the rule's canonical population, every annotated
   member), or the entries of that set, of any admission route, those without a stored
   vector left out and counted. The candidates that hold a label in some evidence group are
   trained on; the others are counted.
2. **The labels**. Under the experimental rule, each member's closed experimental state at
   the cut, read from the photo's own annotation set and ontology alone
   (:mod:`protea.core.heads.labels`), and the vocabulary, every live term of the photo's
   ontology but the roots (the rule ``cut_ontology_live_terms``), read from that ontology
   alone, never from a label, whether or not a member holds it. Under the rule by evidence
   group, each member's state in each evidence group, every annotation kept and each group
   closed with its own mask (:mod:`protea.core.heads.evidence_labels`), read and written
   :data:`LABEL_PART_MEMBERS` members at a time with the ontology read once; and the
   vocabulary, one block per group in the groups' order of the terms its members hold
   there (the rule ``evidence_group_held_terms``).
3. **The folds**: each member's fold in the instance's shared assignment, drawn over the
   full photos at or before ``instance_release`` (the cut's photo among them) and checked
   against the assignment the store keeps (:func:`protea.core.calibration.folds.fold_assignment`).
   Under the rule by evidence group, a member that no photo of the instance holds as truth
   or superset takes its own group's fold, and the manifest counts it.
4. **The vectors' source**: the loaded embedding bank of ``embedding_config_id`` that
   covers the photo (``embedding_bank_id`` names it when several do), which the cluster
   holds already: the training set names it by its manifest's sha256, and the cluster
   stage reads each member's vector from it by md5. The heads of this revision read the
   raw vectors, with no transform.

It writes ``labels.parquet``, ``terms.parquet`` and ``folds.parquet``
(:mod:`protea.core.heads.files`; under the rule by evidence group the labels and the
terms name each row's ``evidence_group``) and the manifest ``head-training.json``: each
table's sha256 and rows, the photo by id and manifest, the ontology's archive sha256, the
members' set and their digest (and, under the rule by evidence group, how they were
drawn: ``members.drawn``), the label rule with its counts, the vocabulary's rule, size and
digest, the fold assignment's record with the members per fold, the bank and the
configuration. The four files go to the store under
``head-training/<cut>/<manifest sha256>/``. Nothing is fitted, and the same inputs write
the same bytes.

Writes a cut's training set of the supervised heads (rung 10) for the cluster stage that
fits them, under one of two label rules: the closed experimental state of a declared set
of the photo's experimental members over every live term of the photo's ontology but the
roots; or every annotation of every annotated member (or of a declared set), closed once
per evidence group, over one block of terms per group. With it, each member's fold in the
instance's shared assignment and the embedding bank the cluster reads their vectors from.
A job on ``protea.training``.

It refuses, before anything is written, a photo that is not a loaded full photo, the
experimental rule without a members' set, a members' set that is not a ``photo_members``
set of that photo or names a member that is not one of its members with a sequence (one
of its truth members, under the experimental rule), an ontology snapshot without its
archive, an instance before the cut or whose full photos do not include the photo's, a
configuration without one loaded bank covering the photo (or a bank named that does not),
and a label rule this revision does not read. Under the experimental rule it refuses a
member outside the instance's assignment. The labels refuse a photo whose rows without
``NOT`` carry no evidence channel (rule by evidence group), no member holding a term, and
a term the cut's ontology does not close to its aspect's root.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``cut_photo_id``
     - The photo of the cut whose labels the heads are fitted on.
   * - ``members_query_set_id``
     - A ``photo_members`` set of that photo: the members the heads are trained on.
       Required under the experimental rule, whose set holds truth members only. Optional
       under the rule by evidence group, whose population without a set is every member of
       the photo whose sequence has the configuration's stored vector and that holds a
       label in some evidence group; its set may name members of any admission route.
   * - ``embedding_config_id``
     - The configuration whose vectors the heads read.
   * - ``embedding_bank_id``
     - Optional: the loaded bank of that configuration that covers the photo, when more
       than one does.
   * - ``label_rule``
     - ``own_graph_cut_state`` (the default: the closed experimental state) or
       ``own_graph_cut_state_by_evidence_group`` (every annotation, one state per evidence
       group, :mod:`protea.core.heads.evidence_labels`; the labels are read and written in
       parts of :data:`LABEL_PART_MEMBERS` members, one block of terms per group).
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``instance_release``
     - The instance whose shared assignment gives the folds (211 for the ladder's toy).

.. rubric:: Result fields

``manifest_sha256``, ``prefix`` (the store folder), ``files`` (each file's URI and
sha256), ``cut_release``, ``label_rule``, ``members`` (the members trained on), ``terms``
(the vocabulary per aspect; under the rule by evidence group, each group's block size),
``terms_held`` (per aspect, or per group and aspect, the terms a member holds), ``pairs``
(the label rows), ``members_per_fold`` and ``fold_assignment_digest``.
"""

from __future__ import annotations

import tempfile
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import PositiveInt, field_validator, model_validator
from sqlalchemy import func, select, true
from sqlalchemy.orm import Session

from protea.core._own_graph_frame_data import load_end_ontology
from protea.core.calibration.folds import FoldAssignment, fold_assignment, instance_photos
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.embedding_identity import recipe_of
from protea.core.file_stage import file_sha256, write_record
from protea.core.heads import definitions
from protea.core.heads.evidence_labels import (
    EVIDENCE_LABEL_RULE,
    EVIDENCE_LABEL_RULE_TEXT,
    GroupedLabelsTally,
    photo_labels_by_group_in_parts,
)
from protea.core.heads.files import (
    LABELS_FILE,
    TRAINING_FILES,
    TRAINING_MANIFEST,
    vocabulary_record,
    write_grouped_labels,
    write_grouped_tables,
    write_training_set,
)
from protea.core.heads.labels import photo_labels
from protea.core.method_write import artifact_store
from protea.core.operations._calibration_payload import Folds
from protea.core.operations._method_node import scratch_root
from protea.core.query_population import population_of
from protea.core.source_guards import SourceGuardError
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence as SequenceRow

#: Where a training set lives in the store: its cut and its manifest's sha256.
PREFIX = "head-training"
#: How many candidates the evidence rule reads and writes at once: a part's triples, about
#: 92 per member at cut 211, held as Python tuples.
LABEL_PART_MEMBERS = 25_000
#: The evidence rule's population without a declared set, in words.
EVERY_ANNOTATED_MEMBER_TEXT = (
    "every member of the photo whose sequence at the cut has the configuration's stored vector "
    "and that holds a label in some evidence group (the author's decision E1 of 2026-12-10)"
)


class HeadTrainingRefused(SourceGuardError):
    """A training set the export will not write, with the reason."""


class ExportHeadTrainingSetPayload(ProteaPayload, frozen=True):
    """The photo, its members' set, the configuration, the label rule, the folds, the instance."""

    cut_photo_id: str
    members_query_set_id: str | None = None
    embedding_config_id: str
    embedding_bank_id: str | None = None
    label_rule: Literal["own_graph_cut_state", "own_graph_cut_state_by_evidence_group"] = (
        "own_graph_cut_state"
    )
    folds: Folds
    instance_release: PositiveInt

    @model_validator(mode="after")
    def a_set_unless_every_annotated_member(self) -> ExportHeadTrainingSetPayload:
        """The experimental rule trains on a declared set; the evidence rule, without one, on
        every annotated member of the photo."""
        if self.members_query_set_id is None and self.label_rule == definitions.LABEL_RULE:
            raise ValueError(
                "the experimental label rule trains on a declared members' set "
                "(members_query_set_id); only the evidence rule reads every annotated member"
            )
        return self

    @field_validator(
        "cut_photo_id",
        "members_query_set_id",
        "embedding_config_id",
        "embedding_bank_id",
        mode="before",
    )
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str | None:
        return None if v is None else str(uuid.UUID(str(v)))


@dataclass(frozen=True)
class Sources:
    """What one export reads, resolved and checked before a label is read."""

    photo: CutPhoto
    snapshot: OntologySnapshot
    #: The declared set, or none when the members are every member of the photo with a
    #: sequence (the evidence rule's population, :data:`EVERY_ANNOTATED_MEMBER`).
    members_set: QuerySet | None
    #: accession -> sequence md5, every member of the set (of the photo, without a set).
    members: dict[str, str]
    config: EmbeddingConfig
    bank: EmbeddingBank
    #: Without a set: the photo's members with a sequence but no stored vector, left out.
    without_a_vector: int = 0


def full_photo(session: Session, photo_id: str) -> CutPhoto:
    """The loaded full photo, refused otherwise."""
    photo = session.get(CutPhoto, uuid.UUID(photo_id))
    if photo is None or photo.kind != "full":
        raise HeadTrainingRefused(f"{photo_id} is not a loaded full photo")
    return photo


def every_member(
    session: Session, photo: CutPhoto, config: EmbeddingConfig
) -> tuple[dict[str, str], int]:
    """Every member of the photo whose sequence at the cut has the configuration's stored
    vector (the bank the platform loaded, which the cluster reads), by its sequence md5: the
    evidence rule's candidates, of which those labelled in some group are trained on; and how
    many members with a sequence have no vector, left out (a head reads no protein it has no
    vector of).

    The stored vectors are the configuration's loaded bank, the one :func:`covering_bank`
    resolves (each configuration of the store loads one bank over every photo, all its rows
    inserted); were they ever to differ, the cluster's read of the bank refuses a member it
    finds no vector of, by name, so a difference never trains silently.
    """
    vector = (
        select(SequenceRow.id)
        .join(SequenceEmbedding, SequenceEmbedding.sequence_id == SequenceRow.id)
        .where(
            SequenceRow.sequence_hash == CutPhotoMember.sequence_md5,
            SequenceEmbedding.embedding_config_id == config.id,
            SequenceEmbedding.chunk_index_s == 0,
        )
        .exists()
    )
    with_sequence = (
        CutPhotoMember.photo_id == photo.id,
        CutPhotoMember.sequence_md5.is_not(None),
    )
    rows = session.execute(
        select(CutPhotoMember.accession, CutPhotoMember.sequence_md5).where(*with_sequence, vector)
    ).all()
    without = session.execute(
        select(func.count()).select_from(CutPhotoMember).where(*with_sequence, ~vector)
    ).scalar_one()
    return {str(a): str(m) for a, m in rows}, int(without)


#: How many sequence md5s one statement asks for a stored vector of.
_VECTOR_ASK = 5_000


def with_stored_vectors(session: Session, config: EmbeddingConfig, md5s: Iterable[str]) -> set[str]:
    """The md5s of ``md5s`` whose sequence has the configuration's stored vector."""
    wanted = sorted(set(md5s))
    found: set[str] = set()
    for start in range(0, len(wanted), _VECTOR_ASK):
        found.update(
            str(m)
            for m in session.execute(
                select(SequenceRow.sequence_hash)
                .join(SequenceEmbedding, SequenceEmbedding.sequence_id == SequenceRow.id)
                .where(
                    SequenceEmbedding.embedding_config_id == config.id,
                    SequenceEmbedding.chunk_index_s == 0,
                    SequenceRow.sequence_hash.in_(wanted[start : start + _VECTOR_ASK]),
                )
            ).scalars()
        )
    return found


def members_of(
    session: Session, members_set_id: str, photo: CutPhoto, truth_only: bool = True
) -> tuple[QuerySet, dict[str, str]]:
    """The set and its members' sequence md5s, refused unless every entry is a member of the
    photo with a sequence at the cut, and a truth member under the experimental rule
    (``truth_only``). The members are read by joining the set's entries, never through a
    list of their accessions, so a set of any size is read in one statement of a few
    parameters."""
    found = session.get(QuerySet, uuid.UUID(members_set_id))
    if found is None or found.source_kind != "photo_members" or found.cut_photo_id != photo.id:
        raise HeadTrainingRefused(
            f"{members_set_id} is not a photo_members set of the photo of cut "
            f"{photo.cut_release}: the heads are trained on a declared set of its members"
        )
    entries = sorted(
        session.execute(
            select(QuerySetEntry.accession).where(QuerySetEntry.query_set_id == found.id)
        ).scalars()
    )
    rows = dict(
        session.execute(
            select(CutPhotoMember.accession, CutPhotoMember.sequence_md5)
            .join(
                QuerySetEntry,
                (QuerySetEntry.accession == CutPhotoMember.accession)
                & (QuerySetEntry.query_set_id == found.id),
            )
            .where(
                CutPhotoMember.photo_id == photo.id,
                CutPhotoMember.truth.is_(True) if truth_only else true(),
                CutPhotoMember.sequence_md5.is_not(None),
            )
        ).all()
    )
    strangers = [accession for accession in entries if accession not in rows]
    if not entries or strangers:
        raise HeadTrainingRefused(
            f"the set {found.id} holds {len(entries)} entries, {len(strangers)} of them no "
            f"{'truth ' if truth_only else ''}member of the photo with a sequence (first "
            f"{strangers[:5]}): a head is trained on the photo's "
            f"{'experimental ' if truth_only else ''}members"
        )
    return found, {str(a): str(m) for a, m in rows.items()}


def covering_bank(
    session: Session, config: EmbeddingConfig, photo: CutPhoto, named: str | None
) -> EmbeddingBank:
    """The loaded bank of the configuration that covers the photo, refused unless one is found."""
    banks = [
        bank
        for bank in session.execute(
            select(EmbeddingBank)
            .where(
                EmbeddingBank.embedding_config_id == config.id,
                EmbeddingBank.status == "loaded",
            )
            .order_by(EmbeddingBank.loaded_at, EmbeddingBank.id)
        ).scalars()
        if photo.manifest_sha256 in {p.get("manifest_sha256") for p in bank.photos}
    ]
    if named is not None:
        banks = [bank for bank in banks if str(bank.id) == named]
    if len(banks) != 1:
        raise HeadTrainingRefused(
            f"{len(banks)} loaded banks of configuration {config.id} cover the photo of cut "
            f"{photo.cut_release} ({sorted(b.short_name for b in banks)})"
            + (" as named" if named is not None else "")
            + ": the cluster reads the members' vectors from one bank"
        )
    return banks[0]


def resolve(session: Session, p: ExportHeadTrainingSetPayload) -> Sources:
    """Every row the export reads, or a refusal, before a label is read."""
    photo = full_photo(session, p.cut_photo_id)
    if p.instance_release < photo.cut_release:
        raise HeadTrainingRefused(
            f"instance {p.instance_release} ends before the cut {photo.cut_release}: the cut's "
            "photo is one of the photos the instance's assignment is drawn over"
        )
    snapshot = session.get(OntologySnapshot, photo.ontology_snapshot_id)
    if snapshot is None or not snapshot.obo_sha256:
        raise HeadTrainingRefused(
            f"the ontology snapshot of cut {photo.cut_release} is not archived "
            "(archive_ontology_snapshot): the training set names the graph its labels are "
            "closed under by its archive"
        )
    config = session.get(EmbeddingConfig, uuid.UUID(p.embedding_config_id))
    if config is None:
        raise HeadTrainingRefused(f"no embedding configuration {p.embedding_config_id}")
    bank = covering_bank(session, config, photo, p.embedding_bank_id)
    without_a_vector = 0
    if p.members_query_set_id is None:
        members, without_a_vector = every_member(session, photo, config)
        return Sources(photo, snapshot, None, members, config, bank, without_a_vector)
    experimental = p.label_rule == definitions.LABEL_RULE
    members_set, members = members_of(session, p.members_query_set_id, photo, experimental)
    if experimental:
        return Sources(photo, snapshot, members_set, members, config, bank)
    # A declared set under the evidence rule may name members of any route, some without a
    # vector: they are left out and counted, as without a set.
    held = with_stored_vectors(session, config, members.values())
    kept = {a: m for a, m in members.items() if m in held}
    return Sources(photo, snapshot, members_set, kept, config, bank, len(members) - len(kept))


def instance_assignment(
    session: Session, p: ExportHeadTrainingSetPayload, photo: CutPhoto, store: Any
) -> FoldAssignment:
    """The instance's shared assignment, kept in the store and checked against it."""
    photos = instance_photos(session, p.instance_release)
    if str(photo.id) not in {photo_id for photo_id, _ in photos}:
        raise HeadTrainingRefused(
            f"the photo of cut {photo.cut_release} is not a full photo of instance "
            f"{p.instance_release}"
        )
    return fold_assignment(session, photos, p.folds.seed, p.folds.count, store)


def training_key_for(cut: int, manifest_sha256: str, name: str) -> str:
    """Where one file of a training set lives in the store: the one spelling."""
    return f"{PREFIX}/{cut}/{manifest_sha256}/{name}"


@dataclass(frozen=True)
class WrittenLabels:
    """What a training set's labels were: the rule, its record, its vocabulary's record, the
    members trained on and, without a declared set, how they were drawn."""

    rule: str
    rule_text: str
    record: dict[str, Any]
    vocabulary: dict[str, Any]
    members: dict[str, str]
    drawn: dict[str, Any] | None = None


def manifest_of(
    src: Sources,
    labels: WrittenLabels,
    assignment: FoldAssignment,
    instance_release: int,
    folds: dict[str, int],
    files: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """``head-training.json``: what the training set is and where each part came from."""
    photo = src.photo
    per_fold = [0] * assignment.count
    for fold in folds.values():
        per_fold[fold] += 1
    members: dict[str, Any] = {
        "query_set_id": None if src.members_set is None else str(src.members_set.id),
        "content_sha256": None if src.members_set is None else src.members_set.content_sha256,
        "population": population_of(labels.members),
    }
    if labels.drawn is not None:
        members["drawn"] = labels.drawn
    return {
        "status": "complete",
        "label_rule": labels.rule,
        "label_rule_text": labels.rule_text,
        "labels": labels.record,
        "vocabulary": labels.vocabulary,
        "photo": {
            "id": str(photo.id),
            "cut_release": int(photo.cut_release),
            "kind": photo.kind,
            "manifest_sha256": photo.manifest_sha256,
            "annotation_set_id": str(photo.annotation_set_id),
            "ontology_snapshot_id": str(photo.ontology_snapshot_id),
        },
        "ontology": {
            "snapshot_id": str(src.snapshot.id),
            "obo_sha256": src.snapshot.obo_sha256,
        },
        "members": members,
        "folds": {
            **assignment.record(),
            "instance_release": int(instance_release),
            "members_per_fold": per_fold,
        },
        "embedding": {
            "embedding_config_id": str(src.config.id),
            "model_backend": src.config.model_backend,
            "model_name": src.config.model_name,
            "recipe": recipe_of(src.config),
            "embedding_transform": None,
            "bank": {
                "id": str(src.bank.id),
                "short_name": src.bank.short_name,
                "manifest_sha256": src.bank.manifest_sha256,
                "dim": int(src.bank.dim),
            },
        },
        "files": files,
        "code_revision": code_revision(),
    }


class ExportHeadTrainingSetOperation:
    """Write a cut's training set of the supervised heads for the cluster stage."""

    name = "export_head_training_set"
    description = (
        "Write a cut's training set of the supervised heads (rung 10) under one of two label "
        "rules: a declared set of the photo's experimental members with their closed "
        "experimental state over every live term of the photo's ontology but the roots, or "
        "every annotated member (or a declared set) with every annotation closed once per "
        "evidence group, one block of terms per group; with their folds in the instance's "
        "shared assignment and the embedding bank the cluster reads their vectors from, and a "
        "manifest, for deploy/cluster/supervised_head.sh."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        members = str(payload.get("members_query_set_id", ""))[:8]
        return f"head training set of members {members}" if members else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ExportHeadTrainingSetPayload.model_validate(contract_payload(payload))
        src = resolve(session, p)
        store = artifact_store()
        assignment = instance_assignment(session, p, src.photo, store)
        cut = int(src.photo.cut_release)
        with tempfile.TemporaryDirectory(prefix="protea-heads-", dir=scratch_root()) as scratch:
            work = Path(scratch)
            if p.label_rule == EVIDENCE_LABEL_RULE:
                labels, files = write_by_evidence(session, src, assignment, work, emit)
            else:
                labels, files = write_experimental(session, src, assignment, work, emit)
            folds = {accession: assignment.fold_of(accession) for accession in labels.members}
            manifest = manifest_of(src, labels, assignment, p.instance_release, folds, files)
            write_record(work / TRAINING_MANIFEST, manifest)
            sha = file_sha256(work / TRAINING_MANIFEST)
            uris = {
                name: {
                    "uri": str(store.put(training_key_for(cut, sha, name), work / name)),
                    "sha256": file_sha256(work / name),
                }
                for name in (*TRAINING_FILES, TRAINING_MANIFEST)
            }
        result = {
            "manifest_sha256": sha,
            "prefix": f"{PREFIX}/{cut}/{sha}",
            "files": uris,
            "cut_release": cut,
            "label_rule": labels.rule,
            "members": len(labels.members),
            "terms": _terms(labels.record),
            "terms_held": _terms_held(labels.record),
            "pairs": labels.record.get("pairs", labels.record.get("triples")),
            "members_per_fold": manifest["folds"]["members_per_fold"],
            "fold_assignment_digest": assignment.digest,
        }
        emit("export_head_training_set.done", None, result, "info")
        return OperationResult(result=result)


def _terms(record: dict[str, Any]) -> dict[str, Any]:
    """The vocabulary per aspect; by evidence, each group's block size (the terms it holds)."""
    if "groups" in record:
        return {g: sum(e["terms_held"].values()) for g, e in record["groups"].items()}
    return dict(record["terms"])


def _terms_held(record: dict[str, Any]) -> dict[str, Any]:
    """Per aspect (per group and aspect, by evidence), the terms a member holds."""
    if "groups" in record:
        return {group: entry["terms_held"] for group, entry in record["groups"].items()}
    return dict(record["terms_held"])


def write_experimental(
    session: Session, src: Sources, assignment: FoldAssignment, work: Path, emit: EmitFn
) -> tuple[WrittenLabels, dict[str, dict[str, Any]]]:
    """The experimental rule's tables: every member of the declared set, each one's closed
    experimental state, the vocabulary of the cut's ontology."""
    if assignment.outside(src.members):
        raise HeadTrainingRefused(
            f"{assignment.outside(src.members)} members are outside the instance's "
            "assignment: every member of a full photo of the instance has its fold"
        )
    labels = photo_labels(session, src.photo, src.members)
    emit(
        "export_head_training_set.labels",
        None,
        {k: v for k, v in labels.record.items() if k != "build"},
        "info",
    )
    files = write_training_set(
        work,
        ((a, m, assignment.fold_of(a)) for a, m in src.members.items()),
        labels.pairs,
        labels.terms,
    )
    written = WrittenLabels(
        rule=definitions.LABEL_RULE,
        rule_text=definitions.LABEL_RULE_TEXT,
        record=labels.record,
        vocabulary=vocabulary_record(
            [go_id for go_id, _, _ in labels.terms], [aspect for _, aspect, _ in labels.terms]
        ),
        members=src.members,
    )
    return written, files


def write_by_evidence(
    session: Session, src: Sources, assignment: FoldAssignment, work: Path, emit: EmitFn
) -> tuple[WrittenLabels, dict[str, dict[str, Any]]]:
    """The evidence rule's tables, the labels read and written :data:`LABEL_PART_MEMBERS`
    members at a time: every candidate labelled in some group, its state in each group, one
    block of terms per group.

    A member outside the instance's assignment (neither truth nor superset in any of its
    photos) takes its own group's fold (:meth:`FoldAssignment.fold_of`), the fold every
    other level gives it; none of them is a target of a fitting window, whose targets are
    truth members of a photo of the instance, so the shared folds of the fits are kept.
    """
    ontology = load_end_ontology(session, src.photo.ontology_snapshot_id)
    tally = GroupedLabelsTally.of(ontology)

    def parts() -> Iterator[tuple[tuple[str, str, str], ...]]:
        for part in photo_labels_by_group_in_parts(
            session, src.photo, src.members, LABEL_PART_MEMBERS, ontology=ontology
        ):
            tally.add(part)
            emit(
                "export_head_training_set.part",
                None,
                {"part": tally.record["parts"], "members": tally.record["members"]},
                "info",
            )
            yield part.triples

    files = {LABELS_FILE: write_grouped_labels(work, parts())}
    record = tally.closed()
    kept = {accession: src.members[accession] for accession in sorted(tally.labelled)}
    terms = tally.block_vocabulary()
    files.update(
        write_grouped_tables(work, ((a, m, assignment.fold_of(a)) for a, m in kept.items()), terms)
    )
    emit(
        "export_head_training_set.labels",
        None,
        {k: v for k, v in record.items() if k != "groups"},
        "info",
    )
    written = WrittenLabels(
        rule=EVIDENCE_LABEL_RULE,
        rule_text=EVIDENCE_LABEL_RULE_TEXT,
        record=record,
        vocabulary=vocabulary_record(
            [t[1] for t in terms], [t[2] for t in terms], [t[0] for t in terms]
        ),
        members=kept,
        drawn={
            "rule": EVERY_ANNOTATED_MEMBER_TEXT if src.members_set is None else None,
            "candidates": len(src.members),
            "without_a_vector": src.without_a_vector,
            "labelled_in_no_group": int(record["labelled_in_no_group"]),
            "outside_fold_assignment": assignment.outside(kept),
        },
    )
    return written, {name: files[name] for name in TRAINING_FILES}


__all__ = [
    "EVERY_ANNOTATED_MEMBER_TEXT",
    "LABEL_PART_MEMBERS",
    "PREFIX",
    "ExportHeadTrainingSetOperation",
    "ExportHeadTrainingSetPayload",
    "HeadTrainingRefused",
    "Sources",
    "WrittenLabels",
    "covering_bank",
    "every_member",
    "with_stored_vectors",
    "full_photo",
    "instance_assignment",
    "manifest_of",
    "members_of",
    "resolve",
    "training_key_for",
    "write_by_evidence",
    "write_experimental",
]
