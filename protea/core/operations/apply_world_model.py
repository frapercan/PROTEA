"""Score a window's targets with a cut's annotation world model (rung 12c), as a native method.

The apply is :func:`protea.core.world_model.application.window_rows`, a pure function over
one folder of files. This job assembles that folder from what the ``world_model`` weights row
names, each file checked by its sha256: the bundle's document and six models, the export's
files the apply reads (with the targets' states at the cut and their neighbour lists), the
cut's term codes, and the stored vectors of the targets' and the donors' sequences under the
configuration the export names. No set or file of the window's later side is opened: the
folder holds nothing dated after the cut (block design 3.4).

It refuses a window that does not open at the weights' cut and a window whose declared
targets are not the export's (another target list). Each target is scored by the
cross-fitting rule (a training member by the fold model that excluded its fold, any other
target by the full model), its known and denied terms out, and every live term at or above
the grid's first threshold is written as compact rows, with no top-N cap.

The set's meta records ``input_artifacts`` (every file the apply read, by name and sha256)
and ``input_coverage`` (the targets' fronts at the cut, ``t0``).

.. rubric:: Payload fields

``model_weights_id`` (a ``world_model`` weights row) and ``evaluation_set_id`` (a window
opening at its cut). The method takes no configuration: the export names it.

.. rubric:: Result fields

``prediction_set_id``, ``method_id``, ``method``, ``rows``, ``targets``, ``models`` (the
targets each model scored), ``input_artifacts`` and ``input_coverage``.
"""

from __future__ import annotations

import tempfile
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from pydantic import field_validator
from sqlalchemy.orm import Session

from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.count_map.reading import GRID_FLOOR
from protea.core.file_stage import file_sha256, read_record
from protea.core.method_write import (
    SetContext,
    artifact_store,
    copy_scores,
    ensure_method,
    new_prediction_set,
    population_spelling,
)
from protea.core.operations._method_node import scratch_root
from protea.core.operations._supervised_head_records import (
    declared_window_targets,
    stored_vectors,
)
from protea.core.operations.load_world_model_weights import WorldModelLoadRefused
from protea.core.operations.run_term_frequency import pivot_ids, resolve_own_graph_window
from protea.core.query_population import population_of
from protea.core.utils import contract_payload, job_id_from_payload
from protea.core.world_model import application, apply, definitions, files
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights

#: The rule that names the model scoring a target, as the method's recipe states it.
CROSS_FITTING = (
    "a target that is one of the world model's training members is scored by the fold model "
    "that excluded its fold in the instance's shared assignment; every other target by the "
    "full model"
)


class WorldModelApplyRefused(WorldModelLoadRefused):
    """A window or a weights row the apply will not score, with the reason."""


class ApplyWorldModelPayload(ProteaPayload, frozen=True):
    model_weights_id: str
    evaluation_set_id: str

    @field_validator("model_weights_id", "evaluation_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


def world_model_row(session: Session, weights_id: str) -> ModelWeights:
    row = session.get(ModelWeights, uuid.UUID(weights_id))
    if row is None or row.kind != definitions.WEIGHTS_KIND:
        raise WorldModelApplyRefused(
            f"{weights_id} is not a weights row of kind {definitions.WEIGHTS_KIND}"
        )
    return row


def method_spec(row: ModelWeights, photo: CutPhoto) -> MethodSpec:
    """The method: the world model's code at the cut, pinning its weights and term codes; the
    recipe names what the fit was (block design 3.8), the seed of a second fit a method of
    its own."""
    meta = row.meta or {}
    examples = meta["examples"]
    recipe = {
        "arm": meta["arm"],
        "term_code_sources": [c["term_code_source"] for c in meta["term_codes"]],
        "latent_loss_weight": definitions.WorldConfig().latent_loss_weight,
        "mask_calibration": meta["export"]["mask_calibration"],
        "twin_tokens_in_training": examples["twin_tokens_in_training"],
        "neighbour_depth": int(meta["export"]["neighbours"]["depth"]),
        "seeds": 1,
        "first_seed": int(meta["seed"]),
        "pretrained_exceptions": [],
        "cross_fitting": CROSS_FITTING,
        "floor": f"every term whose four-decimal rendering is at or above {GRID_FLOOR}, the "
        "first element of the evaluator's grid; no top-N cap",
    }
    codes = tuple(
        Pin(definitions.TERM_CODES_PIN_ROLE, c["sha256"], (f"model_weights:{c['weights_id']}",))
        for c in meta["term_codes"]
    )
    return MethodSpec(
        family=Family.WORLD_MODEL,
        code=definitions.METHOD_CODE,
        instance=InstanceCut(photo.cut_release, photo.ontology_snapshot_id),
        recipe=recipe,
        pins=(Pin(definitions.PIN_ROLE, row.sha256, (f"model_weights:{row.id}",)), *codes),
        runtime="native",
        explains=False,
    )


def assembled(session: Session, store: Any, row: ModelWeights, folder: Path) -> list[dict]:
    """The apply's folder from the store and the stored vectors; what was read, by name."""
    meta = row.meta or {}
    read: list[dict[str, str]] = []

    def put(name: str, uri: str, sha256: str) -> None:
        (folder / name).write_bytes(store.get(uri))
        if file_sha256(folder / name) != sha256:
            raise WorldModelApplyRefused(f"{uri} does not hash to what the weights row records")
        read.append({"name": name, "sha256": sha256})

    for name, entry in sorted(meta["bundle"].items()):
        if name.endswith(".pt") or name == apply.BUNDLE_DOCUMENT:
            put(name, entry["uri"], entry["sha256"])
    export = meta["export"]
    put(
        application.EXPORT_MANIFEST_FILE,
        f"{export['prefix']}/{files.MANIFEST}",
        export["manifest_sha256"],
    )
    form = files.form_of(read_record(folder / application.EXPORT_MANIFEST_FILE))
    for name in application.export_files(form):
        if name not in export["files"]:
            raise WorldModelApplyRefused(f"the weights row records no {name} of its export")
        put(name, f"{export['prefix']}/{name}", export["files"][name]["sha256"])
    (codes,) = meta["term_codes"]
    codes_row = session.get(ModelWeights, uuid.UUID(codes["weights_id"]))
    if codes_row is None or codes_row.sha256 != codes["sha256"]:
        raise WorldModelApplyRefused(f"the term codes {codes['name']} are not registered")
    put(application.TERM_CODES_FILE, codes_row.uri, codes["sha256"])
    md5s = set()
    for name in (files.TARGETS, files.DONORS):
        md5s |= set(pq.read_table(folder / name).column("sequence_md5").to_pylist())
    config = meta["embedding"]["embedding_config_id"]
    vectors = stored_vectors(session, config, md5s)
    if set(vectors) != md5s:
        raise WorldModelApplyRefused(
            f"{len(md5s - set(vectors))} targets' or donors' sequences lost their stored vector"
        )
    application.write_vectors(folder / application.VECTORS_FILE, vectors)
    read.append(
        {"name": application.VECTORS_FILE, "sha256": file_sha256(folder / application.VECTORS_FILE)}
    )
    return read


def refuse_another_window(row: ModelWeights, photo: CutPhoto, declared: Any) -> None:
    """Refused unless the window opens at the weights' cut and declares the export's target
    list: its query set and, by sha256, its accessions (block design 3.4)."""
    meta = row.meta or {}
    if int(photo.cut_release) != int(meta["cut_release"]):
        raise WorldModelApplyRefused(
            f"the window opens at cut {photo.cut_release}, the world model {row.name} is of cut "
            f"{meta['cut_release']}"
        )
    exported = meta["export"]["targets"]
    if str(declared.query_set_id) != str(exported["query_set_id"]):
        raise WorldModelApplyRefused(
            f"the window declares the targets {declared.query_set_id}, the export scored "
            f"{exported['query_set_id']}: another target list"
        )
    listed = (exported.get("declared_population") or {}).get("sha256")
    found = population_of(declared.accessions)["sha256"]
    if listed != found:
        raise WorldModelApplyRefused(
            f"the window's declared target list hashes to {found}, the export's to {listed}: "
            "another target list"
        )


class ApplyWorldModelOperation:
    """Score a window's targets with a cut's annotation world model (rung 12c)."""

    name = "apply_world_model"
    description = (
        "Score the targets a window declares, the window opening at a world model's cut, by "
        "the cross-fitting rule, as a pure function over the bundle's files, the export's "
        "states and neighbour lists at the cut, the term codes and the stored vectors, every "
        "term at or above the grid's floor written as compact rows (rung 12c)."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        window = str(payload.get("evaluation_set_id", ""))[:8]
        return f"world model on window {window}" if window else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ApplyWorldModelPayload.model_validate(contract_payload(payload))
        store = artifact_store()
        row = world_model_row(session, p.model_weights_id)
        eset, photo = resolve_own_graph_window(session, p.evaluation_set_id, WorldModelApplyRefused)
        declared = declared_window_targets(session, eset, WorldModelApplyRefused)
        refuse_another_window(row, photo, declared)
        method = ensure_method(session, method_spec(row, photo))
        with tempfile.TemporaryDirectory(prefix="protea-world-", dir=scratch_root()) as scratch:
            folder = Path(scratch)
            artifacts = assembled(session, store, row, folder)
            table = application.window_rows(folder)
        rows = table.to_pylist()
        ids = pivot_ids(session, eset, {r["go_id"] for r in rows}, WorldModelApplyRefused)
        targets = list(declared.accessions)
        context = SetContext(
            annotation_set_id=photo.annotation_set_id,
            ontology_snapshot_id=eset.pivot_snapshot_id,
            limit_per_entry=max(len(ids), 1),
            description=(
                f"The annotation world model fitted at cut {photo.cut_release} (seed "
                f"{row.meta['seed']}), applied to the targets of window {eset.id} by the "
                f"cross-fitting rule, every term at or above {GRID_FLOOR}."
            ),
            meta={"evaluation_set_id": str(eset.id), "model_weights_id": str(row.id)},
            job_id=job_id_from_payload(payload),
            **population_spelling(targets, declared),
        )
        pset = new_prediction_set(session, method, context)
        written = copy_scores(
            session, pset, ((r["accession"], ids[r["go_id"]], r["score"]) for r in rows)
        )
        models = {r["accession"]: r["model"] for r in rows}
        coverage = {"t0": (row.meta["export"].get("coverage") or {}).get("targets")}
        pset.meta = {**(pset.meta or {}), "input_artifacts": artifacts, "input_coverage": coverage}
        session.flush()
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            "method": method.short_name,
            "rows": written,
            "targets": len(set(targets)),
            "models": dict(sorted(Counter(models.values()).items())),
            "input_artifacts": artifacts,
            "input_coverage": coverage,
        }
        emit("apply_world_model.done", f"{written} rows", result, "info")
        return OperationResult(result=result)


__all__ = [
    "ApplyWorldModelOperation",
    "ApplyWorldModelPayload",
    "WorldModelApplyRefused",
    "assembled",
    "method_spec",
    "refuse_another_window",
    "world_model_row",
]
