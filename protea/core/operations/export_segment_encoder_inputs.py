"""Read a nearest-neighbour arm's bundle inputs where its batch reads its reference.

The stage of :mod:`protea.core.operations.export_bundle_inputs` for rung 12b, the segment
encoder's neighbours. A nearest-neighbour arm's inputs are the whole reference of its search:
every donor's admitted rows (``read_admitted_rows``, the batch's own read) and every donor's
vector, besides the held targets' vectors and denials. Reading them is the work of
``protea.predictions.batch``, whose batches read that reference whole, so the stage runs on
that queue, in that queue's worker, and not in the worker of the job that asked for it.

``export_bundle_inputs`` checks the set, its window, the image-run method its configuration
and donors name, and its search and reading, then publishes this stage and waits (deferred,
one stage counted). The stage reads the inputs by the same functions
(:func:`~protea.core.operations.export_bundle_inputs.segment_encoder_inputs`), stores each file
under its sha256 and closes the export's job with the export's result: the native code, the set
and the payload ``build_method_bundle`` takes, carried by the job's ``job.succeeded`` event as
any job's result is. A failure fails the job, as the batch's failures fail its coordinator; a
cancelled job is not read for.

A message on an operation queue runs inside the broker's heartbeat window
(:mod:`protea.infrastructure.queue._operation_window`), as the batches of that queue do. Event:
``export_segment_encoder_inputs.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Field
     - Meaning
   * - ``prediction_set_id``
     - The nearest-neighbour arm's scored set.
   * - ``evaluation_set_id``
     - The window it was read on, as the job resolved it.
   * - ``parent_job_id``
     - The ``export_bundle_inputs`` job the stage closes.

.. rubric:: Result

The export's result, which also closes its job: ``native_method``, ``prediction_set_id`` and
``payload``, the payload ``build_method_bundle`` takes.
"""

from __future__ import annotations

import tempfile
import uuid
from pathlib import Path
from typing import Any

from pydantic import field_validator
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.contracts.parent_progress import update_parent_progress
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import MethodDeclaration
from protea.core.method_write import artifact_store
from protea.core.operations import run_own_annotations as own
from protea.core.operations._parent_guard import parent_cancelled
from protea.core.operations.export_bundle_inputs import (
    configuration_set,
    segment_encoder_inputs,
)
from protea.core.operations.run_method import scratch_root
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet


class ExportSegmentEncoderInputsPayload(ProteaPayload, frozen=True):
    """The scored set whose inputs are read, its window, and the export job it closes."""

    prediction_set_id: str
    evaluation_set_id: str
    parent_job_id: str

    @field_validator("prediction_set_id", "evaluation_set_id", "parent_job_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


def configuration_result(
    session: Session,
    pset: PredictionSet,
    window: EvaluationSet,
    arm: tuple[EmbeddingConfig, MethodDeclaration],
    inputs: list[dict[str, Any]],
) -> dict[str, Any]:
    """The export's result for a nearest-neighbour arm's set: the native code it is read
    under at the photo's cut, the set, and the payload ``build_method_bundle`` takes, whose
    recipe is the configuration, the donor policy and the reading the set's receipt states."""
    config, declared = arm
    meta = pset.meta or {}
    photo = own.resolve(session, str(window.id))[1]
    return {
        "native_method": f"{declared.reproduces}-{photo.cut_release}",
        "prediction_set_id": str(pset.id),
        "payload": {
            "method_code": declared.code,
            "evaluation_set_id": str(window.id),
            "recipe": {
                "configuration": config.model_name,
                "embedding_config_id": str(config.id),
                "donor_policy": dict(meta.get("donor_policy") or {}),
                "scoring": dict(meta.get("scoring") or {}),
                "limit_per_entry": pset.limit_per_entry,
            },
            "inputs": inputs,
        },
    }


class ExportSegmentEncoderInputsOperation:
    """Read a nearest-neighbour arm's bundle inputs on the batch's queue and close its export."""

    name = "export_segment_encoder_inputs"
    description = (
        "Stage of export_bundle_inputs for a nearest-neighbour arm (rung 12b): reads every "
        "donor's admitted rows and vectors and the held targets' vectors and denials where the "
        "search's batch reads its reference, stores the files by their sha256 and closes the "
        "export's job with the payload build_method_bundle takes."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"segment encoder inputs of set {str(payload.get('prediction_set_id', ''))[:8]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ExportSegmentEncoderInputsPayload.model_validate(contract_payload(payload))
        if parent_cancelled(session, p.parent_job_id, emit, self.name):
            return OperationResult(result={"skipped": True})
        pset = session.get(PredictionSet, uuid.UUID(p.prediction_set_id))
        if pset is None:
            raise BundleRefused(f"prediction set {p.prediction_set_id} not found")
        window, config, declared = configuration_set(session, pset, p.evaluation_set_id)
        store = artifact_store()
        with tempfile.TemporaryDirectory(prefix="protea-inputs-", dir=scratch_root()) as scratch:
            inputs = segment_encoder_inputs(
                session, store, pset, window, (config, declared), Path(scratch)
            )
        result = configuration_result(session, pset, window, (config, declared), inputs)
        emit("export_segment_encoder_inputs.done", declared.code, result, "info")
        update_parent_progress(
            session,
            uuid.UUID(p.parent_job_id),
            emit,
            event_name="export_segment_encoder_inputs.parent_succeeded",
            result=result,
        )
        return OperationResult(result=result)


__all__ = [
    "ExportSegmentEncoderInputsOperation",
    "ExportSegmentEncoderInputsPayload",
    "configuration_result",
]
