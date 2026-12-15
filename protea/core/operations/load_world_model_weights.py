"""Register a cut's annotation world model the cluster fitted, as one weights row (rung 12c).

The cluster stage (``deploy/cluster/world_model.sh``) writes a bundle into one folder: the
document ``world-model.json``, the six models it names and ``parity-scores.parquet``. The
server fetches the folder, and this job:

1. reads the document by the sha256 the payload names, complete, and every model file and
   the parity scores against the digests the document records;
2. reads the export the bundle was fitted on from the store, by the manifest sha256 the
   document records, and refuses an export that is not complete or not of a loaded photo;
3. puts the document, the models and the parity scores in the store under
   ``world-model/<cut>/<document sha256>/`` and registers one ``world_model`` weights row,
   trained on the cut's annotation set, whose meta names every file the apply reads: the
   bundle's, the export's under its prefix, the term codes' and the configuration whose
   stored vectors the sequence front reads (block design 3.4). Loading the same document
   again does nothing.

Nothing is fitted here and no label is read.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``world_model_dir``
     - The fetched folder on the server.
   * - ``manifest_sha256``
     - The sha256 of its ``world-model.json``, as the job logged it.

.. rubric:: Result fields

``model_weights_id``, ``name``, ``sha256`` (the document's), ``cut_release``, ``seed`` and
``skipped`` (true when the document was already loaded).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.file_stage import file_sha256, read_record
from protea.core.heads.definitions import model_names
from protea.core.method_write import artifact_store
from protea.core.operations.export_world_model_training_set import training_key_for
from protea.core.source_guards import SourceGuardError
from protea.core.utils import contract_payload
from protea.core.world_model import application, apply, definitions, files
from protea.core.world_model.build import PARITY_RECORD, PARITY_SCORES
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.services import model_weights_service as weights_service

#: The store folder of a registered bundle.
PREFIX = "world-model"


class WorldModelLoadRefused(SourceGuardError):
    """A bundle the loader will not register, with the reason."""


class LoadWorldModelWeightsPayload(ProteaPayload, frozen=True):
    world_model_dir: str
    manifest_sha256: str

    @field_validator("manifest_sha256")
    @classmethod
    def must_be_a_digest(cls, v: str) -> str:
        if len(v) != 64 or any(c not in "0123456789abcdef" for c in v):
            raise ValueError("manifest_sha256 is a lowercase sha256")
        return v


def verified_bundle(folder: Path, sha256: str) -> dict[str, Any]:
    """The document, refused unless it hashes to ``sha256``, is complete, names exactly the six
    models (the five fold models and the full model), each the file it names, and records the
    parity scores the folder holds (:func:`verified_parity`)."""
    path = folder / apply.BUNDLE_DOCUMENT
    if not path.is_file() or file_sha256(path) != sha256:
        raise WorldModelLoadRefused(f"{path} is not the document hashing to {sha256}")
    document = read_record(path)
    if document.get("status") != "complete":
        raise WorldModelLoadRefused(f"{path} records the status {document.get('status')!r}")
    six = sorted(model_names(application.FOLDS))
    if sorted(document["models"]) != six:
        raise WorldModelLoadRefused(
            f"{path} names the models {sorted(document['models'])}, not the six models {six}"
        )
    for name, entry in sorted(document["models"].items()):
        model = folder / entry["file"]
        if not model.is_file() or file_sha256(model) != entry["sha256"]:
            raise WorldModelLoadRefused(f"{model} is not the model {name} the document names")
    verified_parity(folder, document)
    return document


def verified_parity(folder: Path, document: dict[str, Any]) -> None:
    """Refused unless :data:`PARITY_SCORES` is the file the document records (``parity_scores``):
    its sha256, its row count and the models that scored it, each a model of the document."""
    record = document.get(PARITY_RECORD)
    if not isinstance(record, dict) or record.get("file") != PARITY_SCORES:
        raise WorldModelLoadRefused(f"the document records no {PARITY_SCORES}")
    path = folder / PARITY_SCORES
    if not path.is_file() or file_sha256(path) != record["sha256"]:
        raise WorldModelLoadRefused(f"{path} is not the parity file the document records")
    table = pq.read_table(path, columns=["model"])
    models = sorted(set(table.column("model").to_pylist()))
    if (table.num_rows, models) != (record["rows"], record["models"]) or not set(models) <= set(
        document["models"]
    ):
        raise WorldModelLoadRefused(
            f"{path} holds {table.num_rows} parity rows of {models}, the document records "
            f"{record['rows']} of {record['models']}"
        )


def fitted_export(store: Any, document: dict[str, Any]) -> tuple[dict[str, Any], str]:
    """The export's manifest from the store, checked by its sha256, and its store prefix."""
    inputs = document["inputs"]
    cut, sha = int(inputs["cut_release"]), str(inputs["export_manifest_sha256"])
    key = training_key_for(cut, sha, files.MANIFEST)
    try:
        blob = store.get(key)
    except (FileNotFoundError, KeyError) as missing:
        raise WorldModelLoadRefused(f"the store holds no export {key}") from missing
    if hashlib.sha256(blob).hexdigest() != sha:
        raise WorldModelLoadRefused(f"{key} does not hash to {sha}")
    manifest = json.loads(blob)
    if manifest.get("status") != "complete":
        raise WorldModelLoadRefused(f"the export {sha} is not complete")
    return manifest, f"{files.PREFIX}/{cut}/{sha}"


#: The suffix of a fit's name per (form, past): the form ``dates`` names none.
_ARM_SUFFIXES: dict[tuple[str, str], str] = {
    ("presence", "as_exported"): "-presence",
    ("presence", "held_at_cut"): "-presence-held-at-cut",
}


def past_arm(document: dict[str, Any]) -> dict[str, str]:
    """The form and the past's arm a fit's document records; empty for the form ``dates``."""
    inputs = document["inputs"]
    if "form" not in inputs:
        return {}
    return {"form": str(inputs["form"]), "past": str(inputs["past"])}


def weights_name(document: dict[str, Any]) -> str:
    """``annotation-world-model-<cut>-seed-<seed>``, and for the form ``presence`` the past's
    arm after it (``-presence`` or ``-presence-held-at-cut``), so the two arms' rows differ
    by name."""
    cut = int(document["inputs"]["cut_release"])
    arm = past_arm(document)
    suffix = _ARM_SUFFIXES[(arm["form"], arm["past"])] if arm else ""
    return f"{definitions.METHOD_CODE}-{cut}-seed-{int(document['seed'])}{suffix}"


def weights_meta(
    document: dict[str, Any], manifest: dict[str, Any], prefix: str, stored: dict[str, Any]
) -> dict[str, Any]:
    """What the apply reads, by store key and sha256, and what the fit was."""
    return {
        "cut_release": int(document["inputs"]["cut_release"]),
        "seed": int(document["seed"]),
        "arm": definitions.ARM,
        **past_arm(document),
        "bundle": stored,
        "export": {
            "manifest_sha256": document["inputs"]["export_manifest_sha256"],
            "prefix": prefix,
            "files": {name: {"sha256": d} for name, d in sorted(manifest["files"].items())},
            "targets": manifest["targets"],
            "members": manifest["members"],
            "donors": manifest["donors"],
            "folds": manifest["folds"],
            "neighbours": manifest["neighbours"],
            "coverage": manifest.get("coverage"),
            "mask_calibration": manifest["mask_calibration"],
        },
        "term_codes": manifest["term_codes"],
        "embedding": manifest["embedding"],
        "examples": document["examples"],
        "bounds": document["bounds"],
        "pooled_choice": document["pooled_choice"],
        "code_revision": document["code_revision"],
        "device": document["device"],
    }


class LoadWorldModelWeightsOperation:
    """Register a cut's annotation world model fitted on a cluster (rung 12c)."""

    name = "load_world_model_weights"
    description = (
        "Register a cut's annotation world model fitted on a cluster (rung 12c): the "
        "document, the six models and the parity scores checked against their digests and "
        "put in the store, the export they were fitted on checked in the store, one "
        "world_model weights row that names every file the apply reads."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"world model {str(payload.get('manifest_sha256', ''))[:12]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = LoadWorldModelWeightsPayload.model_validate(contract_payload(payload))
        store = artifact_store()
        folder = Path(p.world_model_dir)
        document = verified_bundle(folder, p.manifest_sha256)
        name = weights_name(document)
        cut = int(document["inputs"]["cut_release"])
        key = f"{PREFIX}/{cut}/{p.manifest_sha256}/{apply.BUNDLE_DOCUMENT}"
        found = session.execute(
            select(ModelWeights).where(ModelWeights.uri == key)
        ).scalar_one_or_none()
        if found is not None:
            emit("load_world_model_weights.already_loaded", None, {"name": name}, "info")
            return OperationResult(
                result={"model_weights_id": str(found.id), "name": name, "skipped": True}
            )
        manifest, prefix = fitted_export(store, document)
        photo = session.execute(
            select(CutPhoto).where(CutPhoto.manifest_sha256 == manifest["photo"]["manifest_sha256"])
        ).scalar_one_or_none()
        if photo is None or int(photo.cut_release) != cut:
            raise WorldModelLoadRefused(f"no loaded photo of cut {cut} is the export's")
        stored = {}
        for file in (
            apply.BUNDLE_DOCUMENT,
            PARITY_SCORES,
            *(entry["file"] for entry in document["models"].values()),
        ):
            uri = store.put(f"{PREFIX}/{cut}/{p.manifest_sha256}/{file}", folder / file)
            stored[file] = {"uri": str(uri), "sha256": file_sha256(folder / file)}
        info = weights_service.WeightsInfo(
            kind=definitions.WEIGHTS_KIND,
            name=name,
            description=(
                f"The annotation world model (rung 12c, the {definitions.ARM} arm) fitted at cut "
                f"{cut} with seed {int(document['seed'])} on the cluster, nested in the "
                "instance's folds: five fold models and the full model."
            ),
            meta=weights_meta(document, manifest, prefix, stored),
            trained_on_annotation_set_id=photo.annotation_set_id,
        )
        row = weights_service.register_by_reference(session, store, info, key, p.manifest_sha256)
        result = {
            "model_weights_id": str(row.id),
            "name": name,
            "sha256": p.manifest_sha256,
            "cut_release": cut,
            "seed": int(document["seed"]),
            "skipped": False,
        }
        emit("load_world_model_weights.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "PREFIX",
    "LoadWorldModelWeightsOperation",
    "LoadWorldModelWeightsPayload",
    "WorldModelLoadRefused",
    "fitted_export",
    "past_arm",
    "verified_bundle",
    "weights_meta",
    "weights_name",
]
