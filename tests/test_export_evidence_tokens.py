"""The evidence-token export's payload and routing (rung 11b, WP-28).

The payload names its window, its mode and its rows: in mode ``fit`` the trees' export by
job and sha256, in mode ``apply`` the stack's calibrated sets and, as ``sources``, the
trees' export whose stack declares them. Extras are the declared ones, each once; the
expansion reads the known state; the world source's set is named exactly with its extra;
the cluster stage's pair alignments only with theirs. The operation runs on
``protea.training``, in the world model's family.
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from protea.core import queues
from protea.core.operation_catalog import build_operation_registry
from protea.core.operations.export_evidence_tokens import (
    ExportEvidenceTokensOperation,
    ExportEvidenceTokensPayload,
)

WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"
JOB = "6ab4cbfd-711d-432f-be6c-2ad1738cd438"
SET = "dce2138a-f5ec-4fc9-b51b-541f0c7c8068"
SHA = "a" * 64
TREES = {"job_id": JOB, "manifest_sha256": SHA}


def _fit(**changes: Any) -> dict[str, Any]:
    return {"evaluation_set_id": WINDOW, "mode": "fit", "rows": TREES, **changes}


def _apply(**changes: Any) -> dict[str, Any]:
    return {
        "evaluation_set_id": WINDOW,
        "mode": "apply",
        "rows": {"homology-truth": SET},
        "sources": TREES,
        **changes,
    }


def test_a_fit_and_an_apply_name_the_trees_export() -> None:
    fit = ExportEvidenceTokensPayload.model_validate(_fit())
    assert fit.trees().job_id == JOB and fit.extras == []
    apply = ExportEvidenceTokensPayload.model_validate(
        _apply(extras=["world_source", "known_state"], world_source_set_id=SET)
    )
    assert apply.trees().manifest_sha256 == SHA
    assert apply.extras == ["known_state", "world_source"]


@pytest.mark.parametrize(
    ("payload", "complaint"),
    [
        (_fit(mode="read"), "mode"),
        (_fit(rows={"job_id": JOB}), "manifest_sha256"),
        (_fit(rows={"job_id": "nope", "manifest_sha256": SHA}), "not a uuid"),
        (_fit(rows={"job_id": JOB, "manifest_sha256": "ABC"}), "not a sha256"),
        (_fit(sources=TREES), "reads the stack from the export"),
        (_apply(sources=None), "names the trees' export"),
        (_apply(rows={"homology-truth": "nope"}), "not a uuid"),
        (_apply(rows={}), "rows"),
        (_fit(evaluation_set_id="nope"), "not a uuid"),
        (_fit(extras=["term_codes"]), "unknown extras"),
        (_fit(extras=["known_state", "known_state"]), "listed twice"),
        (_fit(extras=["candidate_expansion"]), "add known_state"),
        (_fit(extras=["world_source"]), "world_source_set_id"),
        (_fit(world_source_set_id=SET), "world_source_set_id"),
        (_fit(pair_alignments_file={"uri": "s3://x/y", "sha256": SHA}), "pair_alignments"),
        (
            _fit(extras=["pair_alignments"], pair_alignments_file={"uri": "", "sha256": SHA}),
            "uri",
        ),
    ],
)
def test_a_payload_that_does_not_hold_is_refused(payload: dict[str, Any], complaint: str) -> None:
    with pytest.raises(ValidationError, match=complaint):
        ExportEvidenceTokensPayload.model_validate(payload)


def test_the_export_runs_on_the_training_queue_in_the_world_models_family() -> None:
    spec = build_operation_registry().spec(ExportEvidenceTokensOperation.name)
    assert spec.queue == queues.TRAINING and spec.family == "world-model"
    assert spec.implements == ("evidence_tokens",) and spec.kind == "job"


def test_the_summary_names_the_mode_the_window_and_the_extras() -> None:
    summary = ExportEvidenceTokensOperation().summarize_payload(_fit(extras=["known_state"]))
    assert summary == f"fit tokens on window {WINDOW} with known_state"
