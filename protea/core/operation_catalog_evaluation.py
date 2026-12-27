"""The evaluation domain's rows of the catalog: one evaluator, read by every family.

ADR-D60, decision 5: one evaluator reads every family, so the operations that score a
prediction set, place a window's targets, stratify a reading, compare two panels at a fixed
point, declare and read an operating point, and seal or audit a frame are the same operations
whichever family wrote the set. They are rows of :data:`protea.core.operation_catalog.CATALOG`
like every other operation, and they are kept here because that list grows with every rung of
the ladder while this domain does not: a domain read as a whole, beside the one spec its rows
share, reads better as a whole than interleaved with the methods.

Every row carries :data:`EVALUATED`, with the concepts it implements, except the pick on the
fitting windows, which reads weights documents and so runs on the general queue.
"""

from __future__ import annotations

from dataclasses import replace

from protea.core import queues
from protea.core.contracts.registry import OperationRow
from protea.core.operation_spec import OperationSpec
from protea.core.operations.audit_evaluation_frames import AuditEvaluationFramesOperation
from protea.core.operations.audit_per_protein_artifacts import AuditPerProteinArtifactsOperation
from protea.core.operations.compare_paired_panels import ComparePairedPanelsOperation
from protea.core.operations.declare_operating_threshold import (
    DeclareOperatingThresholdOperation,
)
from protea.core.operations.evaluate_prediction_set import EvaluatePredictionSetOperation
from protea.core.operations.pick_on_fitting_windows import PickOnFittingWindowsOperation
from protea.core.operations.place_window_targets import PlaceWindowTargetsOperation
from protea.core.operations.read_operating_point import ReadOperatingPointOperation
from protea.core.operations.seal_evaluation_frames import (
    SealEvaluationFramesOperation,
)
from protea.core.operations.stratify_evaluation import StratifyEvaluationOperation
from protea.core.operations.verify_window_against_reference import (
    VerifyWindowAgainstReferenceOperation,
)

#: An evaluation job, kept off the general queue so a long one blocks nothing.
EVALUATED = OperationSpec(
    domain="evaluation",
    kind="job",
    queue=queues.EVALUATIONS,
    purity="database",
    resource="cpu",
)

#: Evaluation: one evaluator for every family (ADR-D60, decision 5).
EVALUATION: tuple[OperationRow, ...] = (
    (
        EvaluatePredictionSetOperation,
        replace(EVALUATED, implements=("weighted_micro_f_measure", "weighted_maximum_f_measure")),
    ),
    (PlaceWindowTargetsOperation, replace(EVALUATED, implements=("closest_identity",))),
    (StratifyEvaluationOperation, replace(EVALUATED, implements=("stratum",))),
    (
        ComparePairedPanelsOperation,
        replace(EVALUATED, implements=("simultaneous_intervals", "adoption_rule")),
    ),
    (
        DeclareOperatingThresholdOperation,
        replace(EVALUATED, implements=("declared_threshold", "transport_diagnostic")),
    ),
    (ReadOperatingPointOperation, replace(EVALUATED, implements=("operating_point_reading",))),
    # A choice's pick on the fitting windows: it reads weights documents, so the general queue.
    (
        PickOnFittingWindowsOperation,
        replace(
            EVALUATED, queue=queues.JOBS, implements=("fitting_window_image_of_the_adoption_rule",)
        ),
    ),
    (SealEvaluationFramesOperation, replace(EVALUATED, implements=("frame_digest",))),
    (AuditEvaluationFramesOperation, replace(EVALUATED, status="review", implements=("frame",))),
    (
        AuditPerProteinArtifactsOperation,
        replace(EVALUATED, status="review", implements=("weighted_micro_f_measure",)),
    ),
    (VerifyWindowAgainstReferenceOperation, replace(EVALUATED, implements=("window_truth",))),
)

__all__ = ["EVALUATED", "EVALUATION"]
