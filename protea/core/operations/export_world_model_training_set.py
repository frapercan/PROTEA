"""Write a cut's training set of the annotation world model, for the cluster stage that fits it.

Rung 12c's world model is fitted on a cluster's card from files (ADR-D69): this job writes
those files on the platform. For the photo named by ``cut_photo_id``:

1. **The members**: the entries of ``members_query_set_id``, a ``photo_members`` set of
   that photo, each a truth member with a sequence at the cut, with its fold in the
   instance's shared assignment (:func:`protea.core.calibration.folds.fold_assignment`).
2. **The targets**: the targets the window ``evaluation_set_id`` declares (a window that
   opens on the photo's annotation set), each with its sequence at the cut; a target
   without one is counted and left out.
3. **The states**: every member's and target's experimental rows at the cut, named under
   the photo's ontology, the ``NOT`` terms applied, closed inside each aspect, and the
   platform truth's binding rule applied to the closed function side
   (:func:`protea.core.world_model.cut_states.cut_states`), and the ``NOT`` terms.
4. **The terms**: every live term of the photo's ontology in ascending GO id order (the
   axis of the term codes), with its aspect, its parents in its aspect and its information
   accretion from ``information_accretion_set_id`` (a table of the photo's own ontology and
   corpus).
5. **The calibration**: the members' rebuilt past under ``mask_calibration`` (the rows
   dated at or before the cut's date minus ``span_days``) and the counts of its
   pseudo-gains by kind.

It writes ``members.parquet``, ``targets.parquet``, ``states.parquet``,
``denials.parquet``, ``dated_rows.parquet``, ``terms.parquet`` and ``calibration.json``
(:mod:`protea.core.world_model.files`) and ``manifest.json``: each file's sha256, the photo,
the ontology archive, the information accretion set, the window and its targets' digest, the
members' set and population, the fold assignment's record, the bank and the configuration.
The files go to the store under ``world-model-training/<cut>/<manifest sha256>/``. Nothing is
fitted, and the same inputs write the same bytes.

Writes a cut's training set of the annotation world model (rung 12c): the declared members
with their folds, the window's targets, their experimental states at the cut, the cut's
terms with their information accretion, and the members' rebuilt past with its pseudo-gain
counts, for the cluster stage. A job on ``protea.training``.

It refuses, before anything is written, a photo that is not a loaded full photo, an
ontology snapshot without its archive, a members' set that is not a ``photo_members`` set of
the photo or names one that is not its truth member with a sequence, a window that does not
open on the photo or declares no targets, an information accretion set of another ontology
or corpus, an instance before the cut, and a configuration without one loaded bank covering
the photo.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``cut_photo_id``
     - The photo of the cut the world model is fitted at.
   * - ``members_query_set_id``
     - A ``photo_members`` set of that photo: the members the world model is trained on.
   * - ``evaluation_set_id``
     - The window opening at the cut whose declared targets the apply scores.
   * - ``embedding_config_id``
     - The configuration whose vectors the world model reads.
   * - ``embedding_bank_id``
     - Optional: the loaded bank of that configuration that covers the photo, when more
       than one does.
   * - ``information_accretion_set_id``
     - The information accretion of the photo's ontology and corpus.
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``instance_release``
     - The instance whose shared assignment gives the folds.
   * - ``mask_calibration``
     - ``rule`` (``annotation_dates``) and ``span_days`` (1,096).

.. rubric:: Result fields

``manifest_sha256``, ``prefix`` (the store folder), ``files`` (each file's URI and sha256),
``cut_release``, ``members``, ``targets``, ``targets_without_a_sequence``, ``terms``,
``state_pairs``, ``pseudo_gains`` and ``members_per_fold``.
"""

from __future__ import annotations

import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, PositiveInt, field_validator
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core._own_graph_frame_data import load_end_ontology
from protea.core.calibration.folds import FoldAssignment, fold_assignment, instance_photos
from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.embedding_identity import recipe_of
from protea.core.evidence_codes import ECO_TO_CODE, EXPERIMENTAL
from protea.core.file_stage import file_sha256, write_record
from protea.core.method_write import artifact_store
from protea.core.operations._calibration_payload import Folds
from protea.core.operations._method_node import scratch_root
from protea.core.operations._supervised_head_records import declared_window_targets
from protea.core.operations._world_model_training_files import (
    TrainingInputs,
    information_accretion_table,
    write_training_files,
)
from protea.core.operations.export_head_training_set import covering_bank, full_photo
from protea.core.query_population import population_of
from protea.core.source_guards import SourceGuardError
from protea.core.utils import contract_payload
from protea.core.world_model import files
from protea.core.world_model.cut_states import CALIBRATION_RULE, SPAN_DAYS
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry


class WorldModelTrainingRefused(SourceGuardError):
    """A training set the export will not write, with the reason."""


#: The experimental evidence codes and the ECO codes that map to them.
_EXPERIMENTAL_CODES = sorted(
    EXPERIMENTAL | {eco for eco, code in ECO_TO_CODE.items() if code in EXPERIMENTAL}
)


class MaskCalibration(BaseModel):
    """The rebuilt past's rule and span: the rows' annotation dates over one span in days."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    rule: Literal["annotation_dates"] = CALIBRATION_RULE
    span_days: PositiveInt = SPAN_DAYS


class ExportWorldModelTrainingSetPayload(ProteaPayload, frozen=True):
    """The photo, its members, the window, the configuration, the accretion, the folds."""

    cut_photo_id: str
    members_query_set_id: str
    evaluation_set_id: str
    embedding_config_id: str
    embedding_bank_id: str | None = None
    information_accretion_set_id: str
    folds: Folds
    instance_release: PositiveInt
    mask_calibration: MaskCalibration = MaskCalibration()

    @field_validator(
        "cut_photo_id",
        "members_query_set_id",
        "evaluation_set_id",
        "embedding_config_id",
        "embedding_bank_id",
        "information_accretion_set_id",
        mode="before",
    )
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str | None:
        return None if v is None else str(uuid.UUID(str(v)))


@dataclass(frozen=True)
class Sources:
    """What one export reads, resolved and checked before a row is read."""

    photo: CutPhoto
    snapshot: OntologySnapshot
    members_set: QuerySet
    #: accession -> sequence md5, every member of the set.
    members: dict[str, str]
    window: EvaluationSet
    targets_set: str
    #: accession -> sequence md5, every declared target with a sequence at the cut.
    targets: dict[str, str]
    targets_without_a_sequence: int
    accretion: InformationAccretionSet
    config: EmbeddingConfig
    bank: EmbeddingBank


def _sequences(
    session: Session, photo: CutPhoto, query_set_id: uuid.UUID, truth_only: bool = False
) -> dict[str, str]:
    """The photo's sequence md5 of every entry of a set that has one (a truth member only, when
    asked), read by joining the set's entries, never through a list of their accessions."""
    found = (
        select(CutPhotoMember.accession, CutPhotoMember.sequence_md5)
        .join(
            QuerySetEntry,
            (QuerySetEntry.accession == CutPhotoMember.accession)
            & (QuerySetEntry.query_set_id == query_set_id),
        )
        .where(CutPhotoMember.photo_id == photo.id, CutPhotoMember.sequence_md5.is_not(None))
    )
    if truth_only:
        found = found.where(CutPhotoMember.truth.is_(True))
    return {str(a): str(m) for a, m in session.execute(found).all()}


def training_members(
    session: Session, members_set_id: str, photo: CutPhoto
) -> tuple[QuerySet, dict[str, str]]:
    """The set and its members' sequence md5s, refused unless every entry is a truth member
    of the photo with a sequence at the cut."""
    found = session.get(QuerySet, uuid.UUID(members_set_id))
    if found is None or found.source_kind != "photo_members" or found.cut_photo_id != photo.id:
        raise WorldModelTrainingRefused(
            f"{members_set_id} is not a photo_members set of the photo of cut "
            f"{photo.cut_release}: the world model is trained on a declared set of its members"
        )
    entries = set(
        session.execute(
            select(QuerySetEntry.accession).where(QuerySetEntry.query_set_id == found.id)
        ).scalars()
    )
    members = _sequences(session, photo, found.id, truth_only=True)
    strangers = sorted(entries - set(members))
    if not entries or strangers:
        raise WorldModelTrainingRefused(
            f"the set {found.id} holds {len(entries)} entries, {len(strangers)} of them no truth "
            f"member of the photo with a sequence (first {strangers[:5]}): the world model is "
            "trained on the photo's experimental members"
        )
    return found, members


def _window(session: Session, window_id: str, photo: CutPhoto) -> EvaluationSet:
    window = session.get(EvaluationSet, uuid.UUID(window_id))
    if window is None or window.old_annotation_set_id != photo.annotation_set_id:
        raise WorldModelTrainingRefused(
            f"{window_id} is not a window opening on the photo of cut {photo.cut_release}: the "
            "world model of a cut scores the targets of the windows that open at it"
        )
    return window


def _accretion(session: Session, accretion_id: str, photo: CutPhoto) -> InformationAccretionSet:
    row = session.get(InformationAccretionSet, uuid.UUID(accretion_id))
    if (
        row is None
        or row.ontology_snapshot_id != photo.ontology_snapshot_id
        or row.annotation_set_id != photo.annotation_set_id
    ):
        raise WorldModelTrainingRefused(
            f"{accretion_id} is no information accretion set of the photo of cut "
            f"{photo.cut_release}'s ontology and corpus: the terms are weighted by the cut's own"
        )
    return row


def resolve(session: Session, p: ExportWorldModelTrainingSetPayload) -> Sources:
    """Every row the export reads, or a refusal, before a row is read."""
    photo = full_photo(session, p.cut_photo_id)
    if p.instance_release < photo.cut_release:
        raise WorldModelTrainingRefused(
            f"instance {p.instance_release} ends before the cut {photo.cut_release}"
        )
    snapshot = session.get(OntologySnapshot, photo.ontology_snapshot_id)
    if snapshot is None or not snapshot.obo_sha256:
        raise WorldModelTrainingRefused(
            f"the ontology snapshot of cut {photo.cut_release} is not archived "
            "(archive_ontology_snapshot): the training set names its graph by its archive"
        )
    members_set, members = training_members(session, p.members_query_set_id, photo)
    window = _window(session, p.evaluation_set_id, photo)
    declared = declared_window_targets(session, window, WorldModelTrainingRefused)
    sequences = _sequences(session, photo, declared.query_set_id)
    targets = {a: sequences[a] for a in declared.accessions if a in sequences}
    accretion = _accretion(session, p.information_accretion_set_id, photo)
    config = session.get(EmbeddingConfig, uuid.UUID(p.embedding_config_id))
    if config is None:
        raise WorldModelTrainingRefused(f"no embedding configuration {p.embedding_config_id}")
    bank = covering_bank(session, config, photo, p.embedding_bank_id)
    missing = len(declared.accessions) - len(targets)
    return Sources(
        photo,
        snapshot,
        members_set,
        members,
        window,
        str(declared.query_set_id),
        targets,
        missing,
        accretion,
        config,
        bank,
    )


#: The experimental rows of the members and the targets, by joining the two sets' entries.
_ROWS = text(
    """
    SELECT pga.protein_accession, gt.go_id, pga.evidence_code, pga.annotation_date,
           (pga.qualifier IS NOT NULL AND pga.qualifier LIKE '%NOT%') AS denied
    FROM protein_go_annotation pga
    JOIN go_term gt ON gt.id = pga.go_term_id
    WHERE pga.annotation_set_id = :set_id
      AND pga.evidence_code = ANY(:codes)
      AND pga.protein_accession IN (
          SELECT accession FROM query_set_entry WHERE query_set_id IN (:members, :targets)
      )
    """
)


def experimental_rows(session: Session, src: Sources) -> list[tuple[str, str, str, Any, bool]]:
    """(accession, GO id, code, annotation date, denied) of every experimental row read."""
    bound = {
        "set_id": src.photo.annotation_set_id,
        "codes": _EXPERIMENTAL_CODES,
        "members": src.members_set.id,
        "targets": uuid.UUID(src.targets_set),
    }
    return [tuple(r) for r in session.execute(_ROWS, bound)]  # type: ignore[misc]


def instance_assignment(
    session: Session, p: ExportWorldModelTrainingSetPayload, photo: CutPhoto, store: Any
) -> FoldAssignment:
    """The instance's shared assignment, kept in the store and checked against it."""
    photos = instance_photos(session, p.instance_release)
    if str(photo.id) not in {photo_id for photo_id, _ in photos}:
        raise WorldModelTrainingRefused(
            f"the photo of cut {photo.cut_release} is not a full photo of instance "
            f"{p.instance_release}"
        )
    return fold_assignment(session, photos, p.folds.seed, p.folds.count, store)


def manifest_of(
    src: Sources, p: ExportWorldModelTrainingSetPayload, assignment: FoldAssignment, built: dict
) -> dict[str, Any]:
    """``manifest.json``: what the training set is and where each part came from."""
    photo = src.photo
    return {
        "status": "complete",
        "photo": {
            "id": str(photo.id),
            "cut_release": int(photo.cut_release),
            "cut_date": photo.cut_date.isoformat(),
            "manifest_sha256": photo.manifest_sha256,
            "annotation_set_id": str(photo.annotation_set_id),
            "ontology_snapshot_id": str(photo.ontology_snapshot_id),
        },
        "ontology": {"snapshot_id": str(src.snapshot.id), "obo_sha256": src.snapshot.obo_sha256},
        "information_accretion": {
            "id": str(src.accretion.id),
            "content_sha256": src.accretion.content_sha256,
        },
        "members": {
            "query_set_id": str(src.members_set.id),
            "content_sha256": src.members_set.content_sha256,
            "population": population_of(src.members),
        },
        "targets": {
            "evaluation_set_id": str(src.window.id),
            "query_set_id": src.targets_set,
            "population": population_of(src.targets),
            "without_a_sequence": src.targets_without_a_sequence,
        },
        "folds": {**assignment.record(), "instance_release": int(p.instance_release)},
        "mask_calibration": p.mask_calibration.model_dump(),
        "embedding": {
            "embedding_config_id": str(src.config.id),
            "model_name": src.config.model_name,
            "recipe": recipe_of(src.config),
            "bank": {
                "id": str(src.bank.id),
                "short_name": src.bank.short_name,
                "manifest_sha256": src.bank.manifest_sha256,
                "dim": int(src.bank.dim),
            },
        },
        **built,
        "code_revision": code_revision(),
    }


def training_key_for(cut: int, manifest_sha256: str, name: str) -> str:
    """Where one file of a training set lives in the store: the one spelling."""
    return f"{files.PREFIX}/{cut}/{manifest_sha256}/{name}"


class ExportWorldModelTrainingSetOperation:
    """Write a cut's training set of the annotation world model for the cluster stage."""

    name = "export_world_model_training_set"
    description = (
        "Write a cut's training set of the annotation world model (rung 12c): the declared "
        "members with their folds in the instance's shared assignment, the window's targets, "
        "their experimental states at the cut, the cut's live terms with their information "
        "accretion, and the members' rebuilt past with its pseudo-gain counts, with a manifest, "
        "for the cluster stage."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        members = str(payload.get("members_query_set_id", ""))[:8]
        return f"world model training set of members {members}" if members else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ExportWorldModelTrainingSetPayload.model_validate(contract_payload(payload))
        src = resolve(session, p)
        store = artifact_store()
        assignment = instance_assignment(session, p, src.photo, store)
        if assignment.outside(src.members):
            raise WorldModelTrainingRefused(
                f"{assignment.outside(src.members)} members are outside the instance's "
                "assignment: every member of a full photo of the instance has its fold"
            )
        inputs = TrainingInputs(
            ontology=load_end_ontology(session, src.photo.ontology_snapshot_id),
            accretion=information_accretion_table(src.accretion),
            rows=experimental_rows(session, src),
            members={a: (m, assignment.fold_of(a)) for a, m in src.members.items()},
            targets=src.targets,
            cut_date=src.photo.cut_date,
            span_days=int(p.mask_calibration.span_days),
        )
        cut = int(src.photo.cut_release)
        with tempfile.TemporaryDirectory(prefix="protea-world-", dir=scratch_root()) as scratch:
            work = Path(scratch)
            built = write_training_files(work, inputs)
            manifest = manifest_of(src, p, assignment, built)
            write_record(work / files.MANIFEST, manifest)
            sha = file_sha256(work / files.MANIFEST)
            uris = {
                name: {
                    "uri": str(store.put(training_key_for(cut, sha, name), work / name)),
                    "sha256": file_sha256(work / name),
                }
                for name in files.FILES
            }
        result = {
            "manifest_sha256": sha,
            "prefix": f"{files.PREFIX}/{cut}/{sha}",
            "files": uris,
            "cut_release": cut,
            "members": len(src.members),
            "targets": len(src.targets),
            "targets_without_a_sequence": src.targets_without_a_sequence,
            "terms": built["counts"]["terms"],
            "state_pairs": built["counts"]["state_pairs"],
            "pseudo_gains": built["calibration"]["pseudo_gains"],
            "members_per_fold": built["counts"]["members_per_fold"],
        }
        emit("export_world_model_training_set.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "ExportWorldModelTrainingSetOperation",
    "ExportWorldModelTrainingSetPayload",
    "MaskCalibration",
    "Sources",
    "WorldModelTrainingRefused",
    "experimental_rows",
    "instance_assignment",
    "manifest_of",
    "resolve",
    "training_key_for",
    "training_members",
]
