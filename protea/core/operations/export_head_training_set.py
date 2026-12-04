"""Write a cut's training set of the supervised heads, for the cluster stage that fits them.

Rung 10's heads are fitted on a cluster's card from files (ADR-D64): this job writes those
files on the platform, and ``deploy/cluster/supervised_head.sh`` reads them. For the photo
named by ``cut_photo_id``:

1. **The members**: the entries of ``members_query_set_id``, a ``photo_members`` set of
   that photo (the sample of experimental members the heads are trained on, declared by
   ``declare_photo_member_set``), each a truth member of the photo with a sequence at the
   cut, by that sequence's md5.
2. **The labels**: each member's closed experimental state at the cut, read from the
   photo's own annotation set and ontology alone (the label rule
   ``own_graph_cut_state``, :mod:`protea.core.heads.labels`), and the vocabulary, every
   live term of the photo's ontology but the roots (the rule ``cut_ontology_live_terms``),
   read from that ontology alone, never from a label, whether or not a member holds it.
3. **The folds**: each member's fold in the instance's shared assignment, drawn over the
   full photos at or before ``instance_release`` (the cut's photo among them) and checked
   against the assignment the store keeps (:func:`protea.core.calibration.folds.fold_assignment`).
4. **The vectors' source**: the loaded embedding bank of ``embedding_config_id`` that
   covers the photo (``embedding_bank_id`` names it when several do), which the cluster
   holds already: the training set names it by its manifest's sha256, and the cluster
   stage reads each member's vector from it by md5. The heads of this revision read the
   raw vectors, with no transform.

It writes ``labels.parquet``, ``terms.parquet`` and ``folds.parquet``
(:mod:`protea.core.heads.files`) and the manifest ``head-training.json``: each table's
sha256 and rows, the photo by id and manifest, the ontology's archive sha256, the members'
set and their digest, the label rule with its counts, the vocabulary's rule, size and
digest, the fold assignment's record with the members per fold, the bank and the
configuration. The four files go to the store under
``head-training/<cut>/<manifest sha256>/``. Nothing is fitted, and the same inputs write
the same bytes.

Writes a cut's training set of the supervised heads (rung 10) for the cluster stage that
fits them: the labels of a declared sample of the photo's experimental members at the cut
(their closed experimental state, read from the photo's own annotation set and ontology
alone), the vocabulary (every live term of the photo's ontology but the roots), each
member's fold in the instance's shared assignment and the embedding bank the cluster reads
their vectors from. A job on ``protea.training``.

It refuses, before anything is written, a photo that is not a loaded full photo, a members'
set that is not a ``photo_members`` set of that photo or names a member that is not one of
its truth members with a sequence, an ontology snapshot without its archive, an instance
before the cut, a configuration without one loaded bank covering the photo (or a bank named
that does not), and a label rule this revision does not read.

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
   * - ``embedding_config_id``
     - The configuration whose vectors the heads read.
   * - ``embedding_bank_id``
     - Optional: the loaded bank of that configuration that covers the photo, when more
       than one does.
   * - ``label_rule``
     - ``own_graph_cut_state``, the one rule of this revision.
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``instance_release``
     - The instance whose shared assignment gives the folds (211 for the ladder's toy).

.. rubric:: Result fields

``manifest_sha256``, ``prefix`` (the store folder), ``files`` (each file's URI and
sha256), ``cut_release``, ``members``, ``terms`` (the vocabulary per aspect),
``terms_held`` (per aspect, the terms a member holds), ``pairs``, ``members_per_fold`` and
``fold_assignment_digest``.
"""

from __future__ import annotations

import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import PositiveInt, field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import FoldAssignment, fold_assignment, instance_photos
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.embedding_identity import recipe_of
from protea.core.file_stage import file_sha256, write_record
from protea.core.heads import definitions
from protea.core.heads.files import (
    TRAINING_FILES,
    TRAINING_MANIFEST,
    vocabulary_record,
    write_training_set,
)
from protea.core.heads.labels import HeadLabels, photo_labels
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
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry

#: Where a training set lives in the store: its cut and its manifest's sha256.
PREFIX = "head-training"


class HeadTrainingRefused(SourceGuardError):
    """A training set the export will not write, with the reason."""


class ExportHeadTrainingSetPayload(ProteaPayload, frozen=True):
    """The photo, its members' set, the configuration, the label rule, the folds, the instance."""

    cut_photo_id: str
    members_query_set_id: str
    embedding_config_id: str
    embedding_bank_id: str | None = None
    label_rule: Literal["own_graph_cut_state"] = "own_graph_cut_state"
    folds: Folds
    instance_release: PositiveInt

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
    members_set: QuerySet
    #: accession -> sequence md5, every member of the set.
    members: dict[str, str]
    config: EmbeddingConfig
    bank: EmbeddingBank


def full_photo(session: Session, photo_id: str) -> CutPhoto:
    """The loaded full photo, refused otherwise."""
    photo = session.get(CutPhoto, uuid.UUID(photo_id))
    if photo is None or photo.kind != "full":
        raise HeadTrainingRefused(f"{photo_id} is not a loaded full photo")
    return photo


def members_of(
    session: Session, members_set_id: str, photo: CutPhoto
) -> tuple[QuerySet, dict[str, str]]:
    """The set and its members' sequence md5s, refused unless every entry is a truth member
    of the photo with a sequence at the cut. The members are read by joining the set's
    entries, never through a list of their accessions, so a set of any size is read in
    one statement of a few parameters."""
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
                CutPhotoMember.truth.is_(True),
                CutPhotoMember.sequence_md5.is_not(None),
            )
        ).all()
    )
    strangers = [accession for accession in entries if accession not in rows]
    if not entries or strangers:
        raise HeadTrainingRefused(
            f"the set {found.id} holds {len(entries)} entries, {len(strangers)} of them no truth "
            f"member of the photo with a sequence (first {strangers[:5]}): a head is trained on "
            "the photo's experimental members"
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
    members_set, members = members_of(session, p.members_query_set_id, photo)
    config = session.get(EmbeddingConfig, uuid.UUID(p.embedding_config_id))
    if config is None:
        raise HeadTrainingRefused(f"no embedding configuration {p.embedding_config_id}")
    bank = covering_bank(session, config, photo, p.embedding_bank_id)
    return Sources(photo, snapshot, members_set, members, config, bank)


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


def manifest_of(
    src: Sources,
    labels: HeadLabels,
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
    return {
        "status": "complete",
        "label_rule": definitions.LABEL_RULE,
        "label_rule_text": definitions.LABEL_RULE_TEXT,
        "labels": labels.record,
        "vocabulary": vocabulary_record(
            [go_id for go_id, _, _ in labels.terms], [aspect for _, aspect, _ in labels.terms]
        ),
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
        "members": {
            "query_set_id": str(src.members_set.id),
            "content_sha256": src.members_set.content_sha256,
            "population": population_of(src.members),
        },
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
        "Write a cut's training set of the supervised heads (rung 10): a declared sample of the "
        "photo's experimental members, their labels at the cut, the vocabulary (every live term "
        "of the photo's ontology but the roots), their folds in the instance's shared "
        "assignment and the embedding bank the cluster reads their vectors from, with a "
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
        if assignment.outside(src.members):
            raise HeadTrainingRefused(
                f"{assignment.outside(src.members)} members are outside the instance's "
                "assignment: every member of a full photo of the instance has its fold"
            )
        labels = photo_labels(session, src.photo, src.members)
        folds = {accession: assignment.fold_of(accession) for accession in src.members}
        emit(
            "export_head_training_set.labels",
            None,
            {k: v for k, v in labels.record.items() if k != "build"},
            "info",
        )
        cut = int(src.photo.cut_release)
        with tempfile.TemporaryDirectory(prefix="protea-heads-", dir=scratch_root()) as scratch:
            work = Path(scratch)
            files = write_training_set(
                work,
                ((a, m, folds[a]) for a, m in src.members.items()),
                labels.pairs,
                labels.terms,
            )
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
            "members": len(src.members),
            "terms": labels.record["terms"],
            "terms_held": labels.record["terms_held"],
            "pairs": labels.record["pairs"],
            "members_per_fold": manifest["folds"]["members_per_fold"],
            "fold_assignment_digest": assignment.digest,
        }
        emit("export_head_training_set.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "PREFIX",
    "ExportHeadTrainingSetOperation",
    "ExportHeadTrainingSetPayload",
    "HeadTrainingRefused",
    "Sources",
    "covering_bank",
    "full_photo",
    "instance_assignment",
    "manifest_of",
    "members_of",
    "resolve",
    "training_key_for",
]
