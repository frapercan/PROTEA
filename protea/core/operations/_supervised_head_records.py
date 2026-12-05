"""The platform's reading of a fitted supervised head: its weights, its folds, its vectors.

Shared by ``load_head_weights``, ``apply_supervised_head`` and the bundle inputs of the
heads' image-run methods (:mod:`protea.core.operations._supervised_head_inputs`), so the
three read a head one way: the weights row of kind ``supervised_head`` and the bytes the
store holds under its key, checked against its sha256; the instance's shared fold
assignment its training set was drawn from, checked against the record; the vectors the
platform holds for a configuration, by sequence md5; and the targets a window declares,
which an apply reads instead of the window's truth.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import (
    FoldAssignment,
    fold_assignment,
    instance_photos,
    refuse_other_assignment,
)
from protea.core.heads import definitions
from protea.core.heads.files import HeadArrays, read_models
from protea.core.method_write import DeclaredTargets, declared_targets
from protea.core.source_guards import SourceGuardError
from protea.core.vector_storage import refuse_sparse_configuration
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.sequence.sequence import Sequence as SequenceRow

#: Sequences read per query when the platform's vectors are gathered.
_VECTOR_CHUNK = 5000


class SupervisedHeadRefused(SourceGuardError):
    """A head the platform will not register or apply, with the reason."""


def stored_vectors(
    session: Session, config_id: uuid.UUID | str, md5s: Iterable[str]
) -> dict[str, np.ndarray]:
    """The configuration's stored vector of each sequence that has one, by md5, in half
    precision, as ``sequence_embedding`` holds it (the bank the platform loaded)."""
    wanted, found = sorted(set(md5s)), {}
    config = uuid.UUID(str(config_id))
    refuse_sparse_configuration(
        session,
        config,
        "a supervised head's vectors (export_head_training_set, apply_supervised_head)",
        SupervisedHeadRefused,
    )
    for start in range(0, len(wanted), _VECTOR_CHUNK):
        rows = session.execute(
            select(SequenceRow.sequence_hash, SequenceEmbedding.embedding)
            .join(SequenceEmbedding, SequenceEmbedding.sequence_id == SequenceRow.id)
            .where(
                SequenceEmbedding.embedding_config_id == config,
                SequenceEmbedding.chunk_index_s == 0,
                SequenceRow.sequence_hash.in_(wanted[start : start + _VECTOR_CHUNK]),
            )
        )
        for md5, vector in rows:
            found[str(md5)] = np.asarray(vector.to_list(), dtype=np.float16)
    return found


def weights_row(session: Session, weights_id: str) -> ModelWeights:
    """The ``supervised_head`` weights row, refused for any other row."""
    row = session.get(ModelWeights, uuid.UUID(str(weights_id)))
    if row is None or row.kind != definitions.WEIGHTS_KIND:
        raise SupervisedHeadRefused(
            f"{weights_id} is not a weights row of kind {definitions.WEIGHTS_KIND}"
        )
    return row


def registered_head(
    session: Session, store: Any, weights_id: str
) -> tuple[ModelWeights, HeadArrays]:
    """The weights row and its six models, refused unless the store holds the bytes it names."""
    row = weights_row(session, weights_id)
    blob = store.get(row.uri)
    if hashlib.sha256(blob).hexdigest() != row.sha256:
        raise SupervisedHeadRefused(f"{row.uri} does not hash to the sha256 its row records")
    return row, read_models(blob)


def head_photo(session: Session, row: ModelWeights) -> CutPhoto:
    """The full photo whose cut the head was fitted at, as its weights record it."""
    named = (row.meta or {}).get("cut_photo_id")
    photo = session.get(CutPhoto, uuid.UUID(str(named))) if named else None
    if photo is None or photo.annotation_set_id != row.trained_on_annotation_set_id:
        raise SupervisedHeadRefused(
            f"the head {row.name} names no loaded photo of the corpus it was fitted on"
        )
    return photo


def recorded_assignment(
    session: Session, store: Any, folds: Mapping[str, Any], *, what: str
) -> FoldAssignment:
    """The instance's shared assignment a training set records, refused unless it is the one
    the store keeps for that instance's photos (:func:`refuse_other_assignment`)."""
    photos = instance_photos(session, int(folds["instance_release"]))
    assignment = fold_assignment(session, photos, str(folds["seed"]), int(folds["count"]), store)
    refuse_other_assignment(folds, assignment, what=what)
    return assignment


def declared_window_targets(
    session: Session, eset: EvaluationSet, refused: type[Exception]
) -> DeclaredTargets:
    """The targets the window declares (:func:`protea.core.method_write.declared_targets`),
    refused by ``refused`` when it declares none: an apply reads the targets a window
    declares and never its truth."""
    declared = declared_targets(session, eset)
    if declared is None:
        raise refused(
            f"window {eset.id} declares no target set (a sample's target_query_set_id, or one "
            "evaluation_targets set); an apply reads the targets a window declares and never "
            "its truth, so declare them first (export_evaluation_targets)"
        )
    return declared


def refuse_other_member_folds(head: HeadArrays, assignment: FoldAssignment) -> int:
    """Refuse a head whose members' folds are not the assignment's; how many it checked."""
    recorded = np.asarray(head.member_folds, dtype=np.int64)
    expected = assignment.folds_of(list(head.members))
    differ = np.flatnonzero(recorded != expected)
    if differ.size:
        first = [head.members[int(i)] for i in differ[:5]]
        raise SupervisedHeadRefused(
            f"{differ.size} members of the head sit in another fold than the instance's "
            f"assignment gives them (first {first}): a fold model could have read a target's "
            "labels"
        )
    return len(head.members)


__all__ = [
    "SupervisedHeadRefused",
    "declared_window_targets",
    "head_photo",
    "recorded_assignment",
    "refuse_other_member_folds",
    "registered_head",
    "stored_vectors",
    "weights_row",
]
