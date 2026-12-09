from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, String, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from protea.infrastructure.orm.base import Base

if TYPE_CHECKING:
    from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
    from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
    from protea.infrastructure.orm.models.embedding.reranker_model import RerankerModel
    from protea.infrastructure.orm.models.embedding.scoring_config import ScoringConfig
    from protea.infrastructure.orm.models.job import Job


#: The harness labels of ``frame``: those of
#: :data:`protea.core.operations._evaluate_prediction_set_payload.RESULT_FRAMES` and
#: the earlier spelling a stored row may hold, spelled out so the model imports
#: nothing from core; the migration that installs it carries the same text.
RESULT_FRAME_CHECK = "frame IS NULL OR frame IN ('parity', 'internal', 'lafa')"


class EvaluationResult(Base):
    """Fmax / PR / RC results from running the CAFA evaluator on a prediction set.

    Stores per-setting (NK/LK/PK) and per-namespace (BPO/MFO/CCO) metrics
    in a JSONB column so they can be displayed in the UI without additional
    queries.

    ``results`` structure::

        {
          "NK": {
            "BPO": {"fmax": 0.45, "precision": 0.51, "recall": 0.40,
                    "tau": 0.32, "coverage": 0.95, "n_proteins": 100,
                    "f_micro": 0.43, "fmax_w": 0.30,
                    "f_micro_w": 0.26, "precision_w": 0.33,
                    "recall_w": 0.22, "coverage_w": 0.95,
                    "coverage_w_at_tau": 0.93, "n_targets": 107,
                    "n_targets_w": 105},
            "MFO": {...},
            "CCO": {...}
          },
          "LK": {...},
          "PK": {...}
        }

    ``f_micro_w`` is the IA-weighted micro-averaged F-measure, the headline
    metric shared with the LAFA / CAFA scorer, with its companion weighted
    micro precision / recall / coverage (``precision_w`` / ``recall_w`` /
    ``coverage_w_at_tau``, the coverage at the reported threshold, which is
    LAFA's ``cov_w``; ``coverage_w`` is the largest coverage over every
    threshold, cafaeval's ``cov_max``). ``n_targets`` / ``n_targets_w`` are the
    cell's size in each variant, the denominators of its coverage, while
    ``n_proteins`` is cafaeval's ``n``, the proteins with a prediction at the
    reported threshold. The plain ``fmax`` / ``precision`` / ``recall`` are the
    unweighted equivalents kept for history; they are not LAFA-comparable
    (see docs/EVAL_LAFA_PARITY.md). The ``_w`` keys are populated only when a
    real IA file was supplied to cafaeval; with the uniform IC=1 fallback
    they collapse onto the unweighted values.

    **Method-surface provenance** (slice F-METHOD-EVAL-SURFACE). Four
    optional markers make every benchmark number on ``/benchmark`` and
    ``/evaluation`` self-describing without joining back to the run that
    produced it. All four are nullable with no server default, so legacy
    rows and existing flows are untouched (they read back as ``None`` and
    the UI shows an "unknown" empty state):

    - ``frame``: the scoring frame the metrics live in. ``"parity"`` marks
      the harness held at parity with the reference pipeline (LAFA's, whose
      board number it is comparable with); ``"internal"`` marks the lab /
      full-GT frame. ``None`` for rows scored before the frame was recorded.
      A row stamped before 2026-11-30 may hold ``"lafa"``, the earlier spelling
      of ``"parity"`` (:data:`protea.core.earlier_names.RESULT_FRAMES`).
    - ``temporal_window``: the rolling-origin window label, e.g.
      ``"SELECT_220_227"`` (selection window) or ``"FINAL_227_230"`` (the
      report-once test window). Free text so new windows do not need a
      schema change; ``"other"`` / ``None`` cover ad-hoc episodes.
    - ``arms_enabled``: which method arms contributed, as a flag dict
      (``{"knn": true, "reranker": true, "mlp_tower": false,
      "interpro": false}``). A dict (not a bitmask) so the set of arms can
      grow without a migration; ``None`` means the composition was not
      recorded.
    - ``leakage_role``: the leakage-hygiene role of this evaluation under
      ADR D40. ``"select"`` = a result used for model / threshold
      selection (must be on the SELECT window), ``"test"`` = the
      report-once measurement on the held-out window, ``"probe"`` = an
      exploratory read that must not feed selection. ``None`` for rows
      that predate the protocol marker.

    Stores the output of running ``cafaeval`` against a prediction set for
    a given evaluation set. The ``results`` JSONB column contains per-category
    (NK/LK/PK) per-namespace (BPO/MFO/CCO) Fmax, precision, recall, τ, and
    coverage. The evaluator scores the prediction set's stored scores as they
    are; when the set was scored by ``score_prediction_set``, the result row
    copies the ``ScoringConfig`` and the depth cut from the set's record, so a
    result names how its scores were made. Rows written before 2026-11-20 keep
    the ``ScoringConfig``, ``RerankerModel`` and cut the evaluator applied
    itself. Beside the categories, ``results`` holds ``artifacts`` (the keys of
    the files the run stored) and, since 2026-11-20, ``terms_of_interest``: the
    rule the window named, the number of terms and the sha256 of the file
    cafaeval read. Since 2026-11-21 it also holds ``population``: the rule
    (``all_targets``) and how many targets each category held. The frame seal
    reads both rules. A result whose prediction set declares the knowledge
    categories it covers (:mod:`protea.core.declared_coverage`) holds no key for
    a setting outside them, and records each such setting under
    ``knowledge_categories_outside_the_declared_coverage``: its knowledge
    category, its targets and the set and meta key that declared it.
    """

    __tablename__ = "evaluation_result"
    implements_concepts: ClassVar[tuple[str, ...]] = (
        "weighted_micro_f_measure",
        "weighted_maximum_f_measure",
    )
    __table_args__ = (
        # T3.5: ``list_evaluation_results`` filters by
        # ``evaluation_set_id`` and orders by ``created_at DESC``;
        # the composite turns that into a single index scan.
        Index(
            "ix_evaluation_result_eval_set_created_at",
            "evaluation_set_id",
            "created_at",
        ),
        # F-METHOD-EVAL-SURFACE: keep the frame + leakage-role vocabularies
        # closed at the DB level without a native enum type (cheaper to
        # extend later, mirrors ``ck_evaluation_set_window_role``).
        CheckConstraint(RESULT_FRAME_CHECK, name="ck_evaluation_result_frame"),
        CheckConstraint(
            "leakage_role IS NULL OR leakage_role IN ('select', 'test', 'probe')",
            name="ck_evaluation_result_leakage_role",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    evaluation_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("evaluation_set.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    prediction_set_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("prediction_set.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    scoring_config_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("scoring_config.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    reranker_model_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("reranker_model.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    reranker_config: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("job.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    results: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    # F-METHOD-EVAL-SURFACE provenance (all nullable, no server default so
    # legacy rows and existing flows are unaffected). See the class
    # docstring for the vocabulary of each field.
    frame: Mapped[str | None] = mapped_column(String(8), nullable=True)
    #: The content address of the six fields two results must share to be
    #: measuring the same thing, written by ``seal_evaluation_frames``.
    #:
    #: It is NOT ``frame``. That column is a harness label under a check
    #: constraint admitting exactly its labels, and a 24-character
    #: digest would violate it. The two were confused for a day because the
    #: seal's own description named the wrong one.
    #:
    #: Declared here because it was not, and the absence had costs. Migrated by
    #: c4e88a1b6d30 and reachable only through raw SQL in
    #: ``seal_evaluation_frames`` and ``_graph_reads``, it was invisible to
    #: ``Base.metadata``: any schema built from the models rather than from the
    #: migrations simply did not have it, so a query that read it passed
    #: against the live store and failed against a test database. A column two
    #: operations disagree about, that no model declares, is a column nothing
    #: can be checked against.
    frame_digest: Mapped[str | None] = mapped_column(String(32), nullable=True)
    temporal_window: Mapped[str | None] = mapped_column(String(32), nullable=True)
    arms_enabled: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    leakage_role: Mapped[str | None] = mapped_column(String(8), nullable=True)

    #: The depth this result actually scored, in whichever unit it was asked
    #: for. Both null means the whole stored neighbourhood.
    #:
    #: WHY THESE ARE COLUMNS. Until 2026-08-30 a depth cut left no trace here.
    #: The three reading surfaces rendered depth from
    #: ``prediction_set.limit_per_entry``, which is the RETRIEVAL depth and is
    #: 30 for every cut of a k=30 set, so a five point depth series appeared as
    #: five results at depth 30 with different numbers and no visible reason.
    #: The only witness was ``job.payload``, reached through a foreign key
    #: declared ON DELETE SET NULL, so deleting a job erased the one field that
    #: said what its result measured.
    #:
    #: The frame seal cannot substitute for this and should not try. Depth is a
    #: LEVEL, not a frame: two depths of one retrieval belong under one digest
    #: and differ in their level, which is why the five good results and five
    #: results that had scored no cut at all shared a digest and could not be
    #: told apart by it.
    max_sequence_rank: Mapped[int | None] = mapped_column(Integer, nullable=True)
    max_k_position: Mapped[int | None] = mapped_column(Integer, nullable=True)

    evaluation_set: Mapped[EvaluationSet] = relationship("EvaluationSet")
    prediction_set: Mapped[PredictionSet] = relationship("PredictionSet")
    scoring_config: Mapped[ScoringConfig | None] = relationship("ScoringConfig")
    reranker_model: Mapped[RerankerModel | None] = relationship("RerankerModel")
    job: Mapped[Job | None] = relationship("Job")
