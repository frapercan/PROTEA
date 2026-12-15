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
   dated at or before the cut's date minus ``span_days``), its closed states and the counts
   of its pseudo-gains by kind. Under the rule ``earliest_annotation_dates``, the default, a
   dated row takes the same row's earliest date in the store's photos before the cut when it
   is earlier, and the rows of a source that re-dates its rows on every export are undated
   (:mod:`protea.core.world_model.earliest_dates`; the record names the photos read);
   ``annotation_dates`` reads each row's own date.
6. **The donors and the neighbour lists**: the members of ``donor_set_id`` (the cut's
   level-1 breadth set, a ``photo_members`` set of the photo) with their states, and per
   member or target and aspect the ``neighbour_depth`` donors the platform's search ranks
   nearest by the configuration's stored vectors, the query's own accession left out and
   twins flagged (:mod:`protea.core.world_model.neighbours`).
7. **The term codes**: the weights rows ``term_codes_weights_ids`` names (``load_term_codes``),
   each of the cut and on its live terms, recorded with their files' sha256, which the
   cluster stage checks before it reads them.
8. **The parity targets**: :data:`~protea.core.world_model.files.PARITY_TARGETS` of the
   targets, declared by a salted hash (:func:`~protea.core.world_model.files.parity_targets`),
   whose scores the cluster stage writes for the apply to reproduce.

It writes ``members.parquet``, ``targets.parquet``, ``donors.parquet``, ``states.parquet``,
``denials.parquet``, ``dated_rows.parquet``, ``earlier_states.parquet``, ``terms.parquet``,
``neighbours.parquet`` and ``calibration.json`` (:mod:`protea.core.world_model.files`) and
``manifest.json``: each file's sha256, the photo, the ontology archive, the information
accretion set, the window and its targets' digest, the members' and the donors' sets and
populations, the fold assignment's record, the bank and the configuration, the term codes,
the search and depth of the lists, the parity targets and the fronts' coverage. The files go
to the store under ``world-model-training/<cut>/<manifest sha256>/``. Nothing is fitted, and
the same inputs write the same bytes.

**The form ``presence``** (section 9.2 of the knowledge-state data model) reads the past from
the declared knowledge presence store (``load_knowledge_presence``) instead of from
annotation dates (:mod:`._world_model_presence_form`): no row's date is read, the store's
snapshot of the cut must be this photo, and the folder adds ``states_by_group.parquet``
(every evidence group's state at the cut, every code kept), ``history.parquet`` and
``transitions.parquet``, writes ``direct_rows.parquet`` in place of ``dated_rows.parquet``,
and ``earlier_states.parquet`` is the members' real experimental state at the cut's farthest
lattice snapshot, not intersected, with ``held_at_cut``. ``states.parquet`` stays the
experimental projection of the form ``dates``, the like-for-like arm (decision 20). The
calibration record counts the real gains by kind for the past as exported and its arm
``held_at_cut``, the removals apart, and names the five declared differences. The form
``dates`` writes the bytes it always wrote.

Writes a cut's training set of the annotation world model (rung 12c): the declared members
with their folds, the window's targets, their experimental states at the cut, the cut's
terms with their information accretion, and the members' rebuilt past with its pseudo-gain
counts, for the cluster stage. A job on ``protea.training``.

It refuses, before anything is written, a photo that is not a loaded full photo, an
ontology snapshot without its archive, a members' or donors' set that is not a
``photo_members`` set of the photo or names one that is not its truth member with a sequence,
a window that does not open on the photo or declares no targets, an information accretion set
of another ontology or corpus, an instance before the cut, a configuration without one loaded
bank covering the photo, and a term-codes row of another cut or on another axis than the
cut's live terms. A member, target or donor whose sequence has no stored vector of the
configuration is left out of its side and counted: the sequence front and the search read
that vector.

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
     - ``rule`` (``earliest_annotation_dates``, the default, or ``annotation_dates``) and
       ``span_days`` (1,096).
   * - ``donor_set_id``
     - A ``photo_members`` set of the photo: the cut's level-1 breadth set, the donors of
       the neighbours front.
   * - ``neighbour_depth``
     - The declared retrieval depth: the donors kept per query and aspect (30 on the toy).
   * - ``term_codes_weights_ids``
     - The term-codes weights rows of the cut (``load_term_codes``), one per source.
   * - ``form``
     - ``dates`` (the default: the past rebuilt from annotation dates) or ``presence`` (the
       past read from a knowledge presence store); ``mask_calibration`` is the form
       ``dates``'s alone.
   * - ``presence``
     - The form ``presence``'s store: ``knowledge_presence_set_id`` and
       ``transition_panel_share`` (the share of the store's proteins whose transitions are
       written, chosen by a salted hash of the accession; 1, the default, keeps every protein
       at risk).

.. rubric:: Result fields

``manifest_sha256``, ``prefix`` (the store folder), ``files`` (each file's URI and sha256),
``cut_release``, ``members``, ``targets``, ``targets_without_a_sequence``, ``donors``,
``without_a_vector`` (per side, those left out because their sequence has no stored vector of
the configuration), ``terms``, ``state_pairs``, ``pseudo_gains``, ``members_per_fold``,
``neighbour_rows``, ``parity_targets`` and ``form``.
"""

from __future__ import annotations

import tempfile
import uuid
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, field_validator, model_validator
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
from protea.core.operations._world_model_presence_form import (
    PresenceForm,
    PresenceParts,
    open_presence,
    presence_parts,
)
from protea.core.operations._world_model_training_files import (
    TrainingInputs,
    aspects_held,
    information_accretion_table,
    silent_donors,
    states_of,
    write_training_files,
)
from protea.core.operations._world_model_training_sides import (
    Sources,
    front_coverage,
    neighbour_lists_of,
    side_records,
    with_vectors,
)
from protea.core.operations.export_head_training_set import covering_bank, full_photo
from protea.core.operations.load_term_codes import registered_term_codes
from protea.core.query_population import population_of
from protea.core.source_guards import SourceGuardError
from protea.core.term_codes.codes import TermCodesRefused
from protea.core.term_codes.manifest import file_name
from protea.core.utils import contract_payload
from protea.core.world_model import files
from protea.core.world_model.cut_states import CALIBRATION_RULE, SPAN_DAYS
from protea.core.world_model.earliest_dates import (
    EARLIEST_ANNOTATION_DATES,
    REFRESH_DATED_ASSIGNERS,
    DatedCutRow,
    dated_rows,
    earliest_dates,
)
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto, CutPhotoMember
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry


class WorldModelTrainingRefused(SourceGuardError):
    """A training set the export will not write, with the reason."""


#: The experimental evidence codes and the ECO codes that map to them.
_EXPERIMENTAL_CODES = sorted(
    EXPERIMENTAL | {eco for eco, code in ECO_TO_CODE.items() if code in EXPERIMENTAL}
)


class MaskCalibration(BaseModel):
    """The rebuilt past's rule and span: the rows' dates over one span in days, each row's
    earliest across the photos up to the cut (``earliest_annotation_dates``) or its own
    (``annotation_dates``)."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    rule: Literal["annotation_dates", "earliest_annotation_dates"] = EARLIEST_ANNOTATION_DATES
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
    donor_set_id: str
    neighbour_depth: PositiveInt
    term_codes_weights_ids: list[str] = Field(min_length=1)
    form: Literal["dates", "presence"] = files.DATES_FORM
    presence: PresenceForm | None = None

    @model_validator(mode="after")
    def the_form_names_its_past(self) -> ExportWorldModelTrainingSetPayload:
        if self.form == files.PRESENCE_FORM:
            if self.presence is None:
                raise ValueError("the form presence names its store (presence)")
            if "mask_calibration" in self.model_fields_set:
                raise ValueError("the form presence reads its past from the store, not dates")
        elif self.presence is not None:
            raise ValueError("a store (presence) is read by the form presence only")
        return self

    @field_validator(
        "cut_photo_id",
        "members_query_set_id",
        "evaluation_set_id",
        "embedding_config_id",
        "embedding_bank_id",
        "information_accretion_set_id",
        "donor_set_id",
        mode="before",
    )
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str | None:
        return None if v is None else str(uuid.UUID(str(v)))

    @field_validator("term_codes_weights_ids", mode="before")
    @classmethod
    def must_be_distinct_uuids(cls, v: Any) -> list[str]:
        ids = [str(uuid.UUID(str(x))) for x in v]
        if len(set(ids)) != len(ids):
            raise ValueError("a term-codes row is named once")
        return ids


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
    donors_set, donors = training_members(session, p.donor_set_id, photo)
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
        donors_set,
        donors,
        declared_targets=population_of(declared.accessions),
    )


#: The experimental rows of the members, the targets and the donors, by joining the three
#: sets' entries.
_ROWS = text(
    """
    SELECT pga.protein_accession, gt.go_id, pga.evidence_code, pga.annotation_date,
           (pga.qualifier IS NOT NULL AND pga.qualifier LIKE '%NOT%') AS denied,
           pga.assigned_by
    FROM protein_go_annotation pga
    JOIN go_term gt ON gt.id = pga.go_term_id
    WHERE pga.annotation_set_id = :set_id
      AND pga.evidence_code = ANY(:codes)
      AND pga.protein_accession IN (
          SELECT accession FROM query_set_entry
          WHERE query_set_id IN (:members, :targets, :donors)
      )
    """
)

#: The same rows for the form ``presence``, whose past is the store's: no date is selected, so
#: none can be read (invariant 3).
_PRESENCE_ROWS = text(
    """
    SELECT pga.protein_accession, gt.go_id, pga.evidence_code,
           (pga.qualifier IS NOT NULL AND pga.qualifier LIKE '%NOT%') AS denied
    FROM protein_go_annotation pga
    JOIN go_term gt ON gt.id = pga.go_term_id
    WHERE pga.annotation_set_id = :set_id
      AND pga.evidence_code = ANY(:codes)
      AND pga.protein_accession IN (
          SELECT accession FROM query_set_entry
          WHERE query_set_id IN (:members, :targets, :donors)
      )
    """
)

#: Per row (protein, GO id, code, assigner) of the same proteins, its earliest date in one photo
#: before the cut; ``NOT`` rows and a refresh-dated source's rows (undated at the cut) left out.
_EARLIER_ROWS = text(
    """
    SELECT pga.protein_accession, gt.go_id, pga.evidence_code, pga.assigned_by,
           MIN(pga.annotation_date)
    FROM protein_go_annotation pga
    JOIN go_term gt ON gt.id = pga.go_term_id
    WHERE pga.annotation_set_id = :set_id
      AND pga.evidence_code = ANY(:codes)
      AND (pga.qualifier IS NULL OR pga.qualifier NOT LIKE '%NOT%')
      AND COALESCE(pga.annotation_date, '') <> ''
      AND COALESCE(pga.assigned_by, '') <> ALL(:refresh_dated)
      AND pga.protein_accession IN (
          SELECT accession FROM query_set_entry
          WHERE query_set_id IN (:members, :targets, :donors)
      )
    GROUP BY pga.protein_accession, gt.go_id, pga.evidence_code, pga.assigned_by
    """
)


def _bound(src: Sources, annotation_set_id: Any, **more: Any) -> dict[str, Any]:
    return {
        "set_id": annotation_set_id,
        "codes": _EXPERIMENTAL_CODES,
        "members": src.members_set.id,
        "targets": uuid.UUID(src.targets_set),
        "donors": src.donors_set.id,
        **more,
    }


def experimental_rows(session: Session, src: Sources) -> list[tuple[str, str, str, Any, bool, Any]]:
    """(accession, GO id, code, annotation date, denied, assigner) of every experimental row
    read."""
    bound = _bound(src, src.photo.annotation_set_id)
    return [tuple(r) for r in session.execute(_ROWS, bound)]  # type: ignore[misc]


def presence_rows(session: Session, src: Sources) -> list[tuple[str, str, str, bool]]:
    """(accession, GO id, code, denied) of every experimental row read, with no date: the
    rows of the form ``presence``."""
    bound = _bound(src, src.photo.annotation_set_id)
    return [tuple(r) for r in session.execute(_PRESENCE_ROWS, bound)]  # type: ignore[misc]


def earlier_photos(session: Session, photo: CutPhoto) -> list[CutPhoto]:
    """Every photo of the store before the cut, by date: the photos the rule
    ``earliest_annotation_dates`` dates the rows by (a truth-only photo holds every
    experimental row of its members, as a full photo does)."""
    found = select(CutPhoto).where(CutPhoto.cut_date < photo.cut_date)
    return list(session.execute(found.order_by(CutPhoto.cut_date, CutPhoto.cut_release)).scalars())


def rows_for_the_states(
    session: Session, src: Sources, ontology: Any, rule: str
) -> tuple[list[DatedCutRow], dict[str, Any]]:
    """The rows the states read, each with the date its rule gives it, and what the dating
    did: under ``earliest_annotation_dates``, the calibration record's ``dating`` (the sources
    undated, the photos read and how many rows each step changed); nothing under
    ``annotation_dates``, which reads each row's own date."""
    rows = experimental_rows(session, src)
    if rule == CALIBRATION_RULE:
        return [(a, g, c, None if w in (None, "") else str(w), d) for a, g, c, w, d, _ in rows], {}
    photos = earlier_photos(session, src.photo)
    refresh_dated = sorted(REFRESH_DATED_ASSIGNERS)
    binds = (_bound(src, p.annotation_set_id, refresh_dated=refresh_dated) for p in photos)
    earlier = (tuple(row) for bound in binds for row in session.execute(_EARLIER_ROWS, bound))
    earliest, read = earliest_dates(ontology, earlier)
    dated, counts = dated_rows(ontology, rows, earliest)
    return dated, {
        "refresh_dated_assigners": refresh_dated,
        "earlier_photos": [
            {
                "cut_release": int(p.cut_release),
                "kind": p.kind,
                "photo_id": str(p.id),
                "manifest_sha256": p.manifest_sha256,
            }
            for p in photos
        ],
        "earlier_rows": read,
        "refresh_dated_rows": int(counts.get("refresh_dated_rows", 0)),
        "rows_dated_earlier": int(counts.get("rows_dated_earlier", 0)),
    }


def training_inputs(
    session: Session,
    src: Sources,
    p: ExportWorldModelTrainingSetPayload,
    assignment: FoldAssignment,
    ontology: Any,
) -> TrainingInputs:
    """What the training files are written from, the rows dated by the payload's rule; in the
    form ``presence``, whose past is the store's, no row carries a date."""
    if p.form == files.PRESENCE_FORM:
        read = presence_rows(session, src)
        rows, dating = [(a, g, c, None, d) for a, g, c, d in read], {}
    else:
        rows, dating = rows_for_the_states(session, src, ontology, p.mask_calibration.rule)
    return TrainingInputs(
        ontology=ontology,
        accretion=information_accretion_table(src.accretion),
        rows=rows,
        members={a: (m, assignment.fold_of(a)) for a, m in src.members.items()},
        targets=src.targets,
        cut_date=src.photo.cut_date,
        span_days=int(p.mask_calibration.span_days),
        donors=src.donors,
        rule=p.mask_calibration.rule if p.form == files.DATES_FORM else files.PRESENCE_FORM,
        dating=dating,
    )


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
            "declared_population": src.declared_targets,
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


def term_codes_records(
    session: Session,
    store: Any,
    p: ExportWorldModelTrainingSetPayload,
    photo: CutPhoto,
    go_ids: tuple[str, ...],
) -> list[dict[str, Any]]:
    """The named term-codes rows, each checked: of the cut, on its live terms, one per source."""
    records: list[dict[str, Any]] = []
    for weights_id in p.term_codes_weights_ids:
        try:
            row, codes = registered_term_codes(session, store, weights_id)
        except TermCodesRefused as exc:
            raise WorldModelTrainingRefused(str(exc)) from exc
        if int(codes.cut_release) != int(photo.cut_release):
            raise WorldModelTrainingRefused(
                f"the term codes {row.name} are of cut {codes.cut_release}, not of the photo's "
                f"{photo.cut_release}: the world model of a cut reads the cut's own codes"
            )
        if tuple(codes.go_ids) != go_ids:
            raise WorldModelTrainingRefused(
                f"the term codes {row.name} are not on the cut's {len(go_ids)} live terms"
            )
        if any(r["term_code_source"] == codes.source for r in records):
            raise WorldModelTrainingRefused(f"two term-codes rows of the source {codes.source}")
        records.append(
            {
                "weights_id": str(row.id),
                "name": row.name,
                "term_code_source": codes.source,
                "cut_release": int(codes.cut_release),
                "file": file_name(codes.source, codes.cut_release),
                "sha256": row.sha256,
            }
        )
    return records


def _written(
    store: Any,
    named: tuple[Sources, ExportWorldModelTrainingSetPayload, FoldAssignment],
    read: tuple[TrainingInputs, Any, PresenceParts | None],
    neighbours: Any,
    extra: dict[str, Any],
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    """Every file written in scratch and put in the store: the manifest's sha256, the files'
    URIs and digests, and what the training files' writer returned."""
    src, p, assignment = named
    inputs, states, presence = read
    cut = int(src.photo.cut_release)
    with tempfile.TemporaryDirectory(prefix="protea-world-", dir=scratch_root()) as scratch:
        work = Path(scratch)
        built = write_training_files(work, inputs, states, presence)
        pq.write_table(neighbours, work / files.NEIGHBOURS, compression="zstd")
        built["files"][files.NEIGHBOURS] = file_sha256(work / files.NEIGHBOURS)
        write_record(work / files.MANIFEST, manifest_of(src, p, assignment, built) | extra)
        sha = file_sha256(work / files.MANIFEST)
        uris = {
            name: {
                "uri": str(store.put(training_key_for(cut, sha, name), work / name)),
                "sha256": file_sha256(work / name),
            }
            for name in files.files_of(p.form)
        }
    return sha, uris, built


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
        found = open_presence(session, p.presence, src.photo) if p.presence else None
        store = artifact_store()
        assignment = instance_assignment(session, p, src.photo, store)
        if assignment.outside(src.members):
            raise WorldModelTrainingRefused(
                f"{assignment.outside(src.members)} members are outside the instance's "
                "assignment: every member of a full photo of the instance has its fold"
            )
        ontology = load_end_ontology(session, src.photo.ontology_snapshot_id)
        codes = term_codes_records(session, store, p, src.photo, tuple(sorted(ontology.live)))
        src, vectors, without_a_vector = with_vectors(session, src)
        inputs = training_inputs(session, src, p, assignment, ontology)
        states = states_of(inputs)
        held = aspects_held(states, ontology, {*src.members, *src.targets, *src.donors})
        neighbours, searched = neighbour_lists_of(src, held, int(p.neighbour_depth), vectors)
        del vectors
        parity = files.parity_targets(src.targets)
        extra = {
            "term_codes": codes,
            "neighbours": searched
            | {"silent_donors": silent_donors(inputs.rows, ontology, held, src.donors)},
            "without_a_vector": without_a_vector,
            **side_records(src, states, held, neighbours, parity),
        }
        cut = int(src.photo.cut_release)
        with tempfile.TemporaryDirectory(
            prefix="protea-presence-", dir=scratch_root()
        ) as parts_dir:
            parts = None
            if found is not None:
                sides = (sorted(src.members), sorted({*src.members, *src.targets, *src.donors}))
                parts = presence_parts(found, ontology, sides, states, Path(parts_dir))
                extra |= {"form": files.PRESENCE_FORM, **parts.record}
            read = (inputs, states, parts)
            sha, uris, built = _written(store, (src, p, assignment), read, neighbours, extra)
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
            "donors": len(src.donors),
            "without_a_vector": without_a_vector,
            "neighbour_rows": searched["rows"],
            "parity_targets": len(parity),
            "form": p.form,
        }
        emit("export_world_model_training_set.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "ExportWorldModelTrainingSetOperation",
    "ExportWorldModelTrainingSetPayload",
    "MaskCalibration",
    "Sources",
    "WorldModelTrainingRefused",
    "earlier_photos",
    "experimental_rows",
    "front_coverage",
    "instance_assignment",
    "manifest_of",
    "neighbour_lists_of",
    "presence_rows",
    "resolve",
    "rows_for_the_states",
    "side_records",
    "term_codes_records",
    "training_inputs",
    "training_key_for",
    "training_members",
    "with_vectors",
]
