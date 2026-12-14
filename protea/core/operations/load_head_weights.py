"""Register a supervised head fitted on the cluster, once the platform reproduces its scores.

The cluster stage (``deploy/cluster/supervised_head.sh``, :mod:`protea.core.heads.train`)
writes a head's folder: ``models.npz`` (the five fold models and the full model),
``check-scores.npz`` and ``head.json``. This operation refuses before writing anything
unless:

- ``head.json`` hashes to the sha256 the payload names, and its status is ``complete``
  (a sampled ``measurement`` is never loaded); each output hashes to what it records;
- the training set it names is the one ``export_head_training_set`` stored
  (``head-training/<cut>/<sha256>/head-training.json``, hashing to that sha256), and the
  photo that set names is the loaded full photo of its cut;
- the fold assignment the training set records is the instance's shared assignment the
  store keeps, the head's document names its digest, and every member the head holds sits
  in the fold that assignment gives it, so a fold model never read a member of its fold;
- the models are the head the record describes: its kind, its fold count, the
  vocabulary's digest (the one the training set's manifest records for its vocabulary:
  every live term of the cut's ontology but the roots, or, for a head grouped by evidence,
  each group's block of terms, the digest reading each column's group), the training set's
  sha256, the configuration and the members;
- the apply (:func:`protea.core.heads.apply.reproduce_check`) reproduces the cluster's
  own scores of the check's members within
  :data:`~protea.core.heads.definitions.PARITY_TOLERANCE`, both by their fold models and by
  the full model, from the vectors the platform holds for those members' sequences (the
  bank the training set names, loaded here): the cluster's forward, the platform's and
  the vectors agree. For a head grouped by evidence the check covers every column of every
  block.

Then it puts ``models.npz`` in the store as ``model_weights`` of kind ``supervised_head``
(its key content-addressed, named by the head's kind at its cut, ``<kind code>-<cut>``
such as ``multilayer-perceptron-211``, whatever its rule, population and embedding base,
which its method code names; fitted on the cut's annotation set) and ``head.json`` and
``check-scores.npz`` beside it, under ``supervised-head/<cut>/<head.json sha256>/``. The
weights' description names the labels the training set's label rule reads
(:data:`DESCRIBED_BY_RULE`): the experimental members' labels, in the words every
experimental head was registered with, or the annotated members' labels by evidence
group, over one block of terms per group. The same record again is a no-op, and weights
already registered at its key from another record are refused. The check holds the six
models in single precision and in double precision at once: about 3.3 GB for the
experimental 10b at cut 211 and 8.7 GB for a head by evidence group there, counts from
the shapes.

Registers a supervised head (rung 10) fitted on the cluster from a training set of the
platform, after verifying its record and its folds and reproducing the cluster's own
scores of the check's members within 1e-5. A job on ``protea.jobs``. Events:
``load_head_weights.reproduced``, ``load_head_weights.already_loaded`` and
``load_head_weights.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``head_dir``
     - The head's folder of the stage's output: ``<out>/<cut>/<kind>``, or
       ``<out>/<cut>/<kind>-<label rule>`` for a training set of a rule other than the
       experimental one.
   * - ``manifest_sha256``
     - The sha256 of its ``head.json``.

.. rubric:: Result fields

``model_weights_id``, ``name``, ``sha256``, ``kind`` (the head), ``cut_release``,
``check`` (the members checked, the largest difference by the fold models and by the full
model, the parity tolerance) and ``skipped`` (true when the record was already loaded).
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.calibration.folds import FoldAssignment
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.file_stage import file_sha256
from protea.core.heads import definitions
from protea.core.heads.apply import Head, members_per_model, reproduce_check
from protea.core.heads.files import (
    CHECK_FILE,
    HEAD_RECORD,
    MODELS_FILE,
    TRAINING_MANIFEST,
    HeadArrays,
    HeadInputsRefused,
    read_check,
    read_models,
    terms_digest,
)
from protea.core.method_write import artifact_store
from protea.core.operations._supervised_head_records import (
    SupervisedHeadRefused,
    recorded_assignment,
    refuse_other_member_folds,
    stored_vectors,
)
from protea.core.operations.export_head_training_set import training_key_for
from protea.core.query_population import population_of
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.services import model_weights_service as weights_service

#: Where a head's record and check live in the store: its cut and its record's sha256.
PREFIX = "supervised-head"


class LoadHeadWeightsPayload(ProteaPayload, frozen=True):
    """Where one head's folder is and what its record hashes to; the rest is read from it."""

    head_dir: str
    manifest_sha256: str

    @field_validator("manifest_sha256", mode="before")
    @classmethod
    def digest_must_be_hex64(cls, v: Any) -> str:
        text = str(v).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("manifest_sha256 must be 64 hexadecimal characters")
        return text


@dataclass(frozen=True)
class Verified:
    """A head's record, its training set and photo, its assignment and its models, checked."""

    record: dict[str, Any]
    training: dict[str, Any]
    photo: CutPhoto
    assignment: FoldAssignment
    head: HeadArrays


def read_head_record(head_dir: Path, expected_sha256: str) -> dict[str, Any]:
    """The verified ``head.json``: it hashes as named, is complete, and its outputs hash as
    it records."""
    path = head_dir / HEAD_RECORD
    if not path.is_file():
        raise SupervisedHeadRefused(f"{path} does not exist")
    found = file_sha256(path)
    if found != expected_sha256:
        raise SupervisedHeadRefused(f"{HEAD_RECORD} hashes to {found}, not to {expected_sha256}")
    record: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if record.get("status") != "complete":
        raise SupervisedHeadRefused(
            f"the head's status is {record.get('status')!r}: only a complete fit loads"
        )
    for name in (MODELS_FILE, CHECK_FILE):
        recorded = (record.get("outputs") or {}).get(name) or {}
        if not (head_dir / name).is_file() or file_sha256(head_dir / name) != recorded.get(
            "sha256"
        ):
            raise SupervisedHeadRefused(f"{name} does not hash to what {HEAD_RECORD} records")
    return record


def training_manifest(store: Any, record: dict[str, Any]) -> dict[str, Any]:
    """The training set's manifest as the export stored it, refused unless it hashes as the
    head's record names it."""
    named = record["training_set"]
    key = training_key_for(int(named["cut_release"]), named["manifest_sha256"], TRAINING_MANIFEST)
    if not store.exists(key):
        raise SupervisedHeadRefused(
            f"the store holds no training set {key}: the head was not fitted on an export of "
            "this platform"
        )
    blob = store.get(key)
    if hashlib.sha256(blob).hexdigest() != named["manifest_sha256"]:
        raise SupervisedHeadRefused(f"{key} does not hash to the sha256 the head records")
    manifest: dict[str, Any] = json.loads(blob)
    return manifest


def training_photo(session: Session, training: dict[str, Any]) -> CutPhoto:
    """The loaded full photo the training set names, by its manifest and its cut."""
    named = training["photo"]
    photo = session.execute(
        select(CutPhoto).where(CutPhoto.manifest_sha256 == named["manifest_sha256"])
    ).scalar_one_or_none()
    if (
        photo is None
        or photo.kind != "full"
        or int(photo.cut_release) != int(named["cut_release"])
        or str(photo.id) != str(named["id"])
    ):
        raise SupervisedHeadRefused(
            f"no loaded full photo of cut {named['cut_release']} has manifest "
            f"{named['manifest_sha256']}"
        )
    return photo


def refuse_another_head(
    head: HeadArrays, record: dict[str, Any], training: dict[str, Any], assignment: FoldAssignment
) -> None:
    """Refuse models that are not the head the record and the training set describe."""
    document = head.document
    expected = {
        "kind": record["kind"],
        "count": int(training["folds"]["count"]),
        "training_set_sha256": record["training_set"]["manifest_sha256"],
        "terms_sha256": record["terms"]["sha256"],
        "fold_assignment_digest": assignment.digest,
        "embedding_config_id": training["embedding"]["embedding_config_id"],
        "cut_release": int(training["photo"]["cut_release"]),
    }
    differ = {k: (document.get(k), v) for k, v in expected.items() if document.get(k) != v}
    if terms_digest(head.terms, head.aspects, head.groups) != record["terms"]["sha256"]:
        differ["terms"] = ("the models' vocabulary", "the record's digest")
    vocabulary = training.get("vocabulary") or {}
    if vocabulary.get("sha256") != record["terms"]["sha256"]:
        differ["vocabulary"] = ("the record's digest", "the training set's vocabulary")
    if population_of(head.members) != training["members"]["population"]:
        differ["members"] = ("the models' members", "the training set's members")
    if differ:
        raise SupervisedHeadRefused(f"the models are not the head their record describes: {differ}")


def verify(session: Session, store: Any, p: LoadHeadWeightsPayload) -> Verified:
    """Every check but the reproduction (the module docstring), before anything is written."""
    head_dir = Path(p.head_dir)
    record = read_head_record(head_dir, p.manifest_sha256)
    training = training_manifest(store, record)
    photo = training_photo(session, training)
    assignment = recorded_assignment(session, store, training["folds"], what="the training set")
    try:
        head = read_models(head_dir / MODELS_FILE)
    except HeadInputsRefused as refused:
        raise SupervisedHeadRefused(str(refused)) from refused
    refuse_another_head(head, record, training, assignment)
    refuse_other_member_folds(head, assignment)
    return Verified(record, training, photo, assignment, head)


def loaded_bank(session: Session, training: dict[str, Any]) -> EmbeddingBank:
    """The bank the training set names, refused unless the platform loaded it."""
    named = training["embedding"]["bank"]
    bank = session.get(EmbeddingBank, uuid.UUID(str(named["id"])))
    if bank is None or bank.status != "loaded" or bank.manifest_sha256 != named["manifest_sha256"]:
        raise SupervisedHeadRefused(
            f"the bank {named.get('short_name')} the head read its vectors from is not loaded "
            "here: load it (load_embedding_bank) before the head"
        )
    return bank


def reproduced(session: Session, head_dir: Path, verified: Verified) -> dict[str, Any]:
    """The check reproduced from the platform's vectors, refused beyond the tolerance."""
    check = read_check(head_dir / CHECK_FILE)
    loaded_bank(session, verified.training)
    config = verified.training["embedding"]["embedding_config_id"]
    held = stored_vectors(session, config, check.md5s)
    missing = [m for m in check.md5s if m not in held]
    if missing:
        raise SupervisedHeadRefused(
            f"the platform holds no vector of configuration {config} for {len(missing)} of the "
            f"check's sequences (first {missing[:3]})"
        )
    vectors = np.stack([held[m] for m in check.md5s])
    try:
        result = reproduce_check(Head.of(verified.head), check, vectors)
    except HeadInputsRefused as refused:
        raise SupervisedHeadRefused(str(refused)) from refused
    result["vectors_equal_to_the_cluster"] = bool(np.array_equal(vectors, check.vectors))
    if not result["within"]:
        raise SupervisedHeadRefused(
            f"the platform's apply does not reproduce the cluster's scores of the check: {result}"
        )
    return result


def weights_name(record: dict[str, Any]) -> str:
    """The weights' name: the head's method code at its cut."""
    kind = str(record["kind"])
    return f"{definitions.METHOD_CODE[kind]}-{int(record['training_set']['cut_release'])}"


#: What a head's weights description says it scores and was fitted on, by the label rule
#: its training set names: its columns, then the labels it read.
DESCRIBED_BY_RULE: dict[str, tuple[str, str]] = {
    definitions.LABEL_RULE: ("terms", "experimental members' labels"),
    definitions.EVIDENCE_LABEL_RULE: (
        "columns, one block of terms per evidence group",
        "annotated members' labels by evidence group",
    ),
}


def weights_description(verified: Verified) -> str:
    """The weights' description: the head, its cut, its models' columns and the labels its
    training set's label rule reads (the experimental rule's words are the ones every
    experimental head was registered with); refused for a rule without words."""
    record, rule = verified.record, verified.training.get("label_rule")
    if rule not in DESCRIBED_BY_RULE:
        raise SupervisedHeadRefused(
            f"the training set's label rule {rule!r} is not a rule this revision loads"
        )
    columns, labels = DESCRIBED_BY_RULE[rule]
    kind = str(record["kind"])
    return (
        f"The supervised head {kind} (rung {definitions.LADDER_POSITIONS[kind]}) at cut "
        f"{int(verified.photo.cut_release)}: five fold models and the full model over "
        f"{record['terms']['count']:,} {columns}, fitted on {record['members']['count']:,} "
        f"{labels} at the cut, nested in the instance's shared folds, on the cluster."
    )


def weights_meta(
    verified: Verified, check: dict[str, Any], stored: dict[str, dict[str, str]], sha: str
) -> dict[str, Any]:
    """What the weights row says about the head beside its bytes."""
    record, training = verified.record, verified.training
    nested = record.get("nested") or {}
    return {
        "head": record["kind"],
        "ladder_position": definitions.LADDER_POSITIONS[str(record["kind"])],
        "cut_release": int(verified.photo.cut_release),
        "cut_photo_id": str(verified.photo.id),
        "head_record": {"sha256": sha, **stored[HEAD_RECORD]},
        "check": {**stored[CHECK_FILE], **check},
        "training_set": {
            "manifest_sha256": record["training_set"]["manifest_sha256"],
            "label_rule": training["label_rule"],
            "members_query_set_id": training["members"]["query_set_id"],
        },
        "terms": record["terms"],
        "members": record["members"],
        "folds": {
            key: training["folds"][key]
            for key in ("seed", "count", "digest", "instance_release", "members_per_fold")
        },
        "embedding": training["embedding"],
        "models": list(definitions.model_names(verified.head.count)),
        "members_per_model": members_per_model(verified.head),
        "selection": {k: v for k, v in nested.items() if k != "inner_fits"},
        "constants": record["constants"],
        "code_revision": record.get("revision"),
    }


class LoadHeadWeightsOperation:
    """Register a supervised head fitted on the cluster, after reproducing its check."""

    name = "load_head_weights"
    description = (
        "Verify a supervised head fitted on the cluster (its record, its training set, the "
        "instance's folds, its models) and reproduce the cluster's scores of its check from "
        "the platform's vectors within 1e-5; then register its six models as weights of kind "
        "supervised_head, fitted on the cut's annotation set."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"supervised head {digest} <- {payload.get('head_dir', '')}" if digest else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = LoadHeadWeightsPayload.model_validate(contract_payload(payload))
        store = artifact_store()
        head_dir = Path(p.head_dir)
        verified = verify(session, store, p)
        record = verified.record
        description = weights_description(verified)
        name = weights_name(record)
        sha = record["outputs"][MODELS_FILE]["sha256"]
        key = weights_service.content_key(definitions.WEIGHTS_KIND, name, sha, ".npz")
        found = session.execute(
            select(ModelWeights).where(ModelWeights.uri == key)
        ).scalar_one_or_none()
        if found is not None:
            loaded_from = ((found.meta or {}).get("head_record") or {}).get("sha256")
            if loaded_from != p.manifest_sha256:
                raise SupervisedHeadRefused(
                    f"{key} is already registered from record {loaded_from}, not from this one"
                )
            emit("load_head_weights.already_loaded", None, {"name": name}, "info")
            return OperationResult(
                result={"model_weights_id": str(found.id), "name": name, "skipped": True}
            )
        check = reproduced(session, head_dir, verified)
        emit("load_head_weights.reproduced", None, check, "info")
        cut = int(verified.photo.cut_release)
        stored = {
            file: {
                "uri": str(store.put(f"{PREFIX}/{cut}/{p.manifest_sha256}/{file}", head_dir / file))
            }
            for file in (HEAD_RECORD, CHECK_FILE)
        }
        stored[CHECK_FILE]["sha256"] = record["outputs"][CHECK_FILE]["sha256"]
        store.put(key, head_dir / MODELS_FILE)
        info = weights_service.WeightsInfo(
            kind=definitions.WEIGHTS_KIND,
            name=name,
            description=description,
            meta=weights_meta(verified, check, stored, p.manifest_sha256),
            trained_on_annotation_set_id=verified.photo.annotation_set_id,
        )
        row = weights_service.register_by_reference(session, store, info, key, sha)
        result = {
            "model_weights_id": str(row.id),
            "name": name,
            "sha256": sha,
            "kind": record["kind"],
            "cut_release": cut,
            "check": check,
            "skipped": False,
        }
        emit("load_head_weights.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "PREFIX",
    "LoadHeadWeightsOperation",
    "LoadHeadWeightsPayload",
    "Verified",
    "loaded_bank",
    "read_head_record",
    "refuse_another_head",
    "reproduced",
    "training_manifest",
    "training_photo",
    "verify",
    "weights_description",
    "weights_meta",
    "weights_name",
    "DESCRIBED_BY_RULE",
]
