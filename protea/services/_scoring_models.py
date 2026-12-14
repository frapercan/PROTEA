"""Pydantic response models, ORM ↔ response serialisers, and preset
``ScoringConfig`` definitions extracted from ``scoring_service``.

The service module re-exports every public symbol so existing
router/CLI imports keep working unchanged.
"""

from __future__ import annotations

import uuid
from typing import Any

from pydantic import BaseModel, Field, field_validator

from protea.infrastructure.orm.models.embedding.dataset import Dataset
from protea.infrastructure.orm.models.embedding.reranker_model import RerankerModel
from protea.infrastructure.orm.models.embedding.scoring_config import (
    DEFAULT_EVIDENCE_WEIGHTS,
    DEFAULT_WEIGHTS,
    VALID_FORMULAS,
    VALID_IA_PRIOR_SOURCES,
    VALID_PARAM_KEYS,
    ScoringConfig,
)


class RerankerResponse(BaseModel):
    """Serialised representation of a stored :class:`RerankerModel`."""

    id: uuid.UUID = Field(..., description="UUID primary key of the ``RerankerModel`` row.")
    name: str = Field(
        ..., description="Unique human-readable name (also used as artifact key suffix)."
    )
    prediction_set_id: uuid.UUID | None = Field(
        ...,
        description=(
            "UUID of the ``PredictionSet`` this booster was trained "
            "against; ``None`` when the booster is not bound to one."
        ),
    )
    evaluation_set_id: uuid.UUID | None = Field(
        ...,
        description=(
            "UUID of the ``EvaluationSet`` this booster was tuned against; ``None`` when not bound."
        ),
    )
    category: str = Field(
        ...,
        description="CAFA category (``NK`` / ``LK`` / ``PK``) the booster targets.",
    )
    aspect: str | None = Field(
        ...,
        description=(
            "GO aspect (``BPO`` / ``MFO`` / ``CCO``) when the booster "
            "is aspect-specific; ``None`` for cross-aspect models."
        ),
    )
    metrics: dict[str, Any] = Field(
        ...,
        description="Cached training/eval metrics (Fmax, AUPRC, etc.) keyed by metric name.",
    )
    feature_importance: dict[str, Any] = Field(
        ...,
        description="LightGBM feature-importance map keyed by feature name.",
    )
    feature_schema_sha: str | None = Field(
        default=None,
        description=(
            "Feature-family-aware schema fingerprint of the booster; "
            "must match the live pipeline's schema at inference. "
            "Reproducibility-critical."
        ),
    )
    feature_selection: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Which feature families fed the booster: "
            "``families_enabled`` (``None`` = all available), "
            "``families_available``, ``drop_features``, "
            "``feature_count``. Recorded from the lab run.json."
        ),
    )
    producer_version: str | None = Field(
        default=None,
        description="Version tag of the producer that trained the booster.",
    )
    producer_git_sha: str | None = Field(
        default=None,
        description="Git SHA of the producer at training time.",
    )
    external_source: str | None = Field(
        default=None,
        description="Provenance tag for boosters trained outside PROTEA (e.g. ``protea-reranker-lab@<sha>``).",
    )
    dataset_id: uuid.UUID | None = Field(
        default=None,
        description="UUID of the source ``Dataset`` row this booster was trained on.",
    )
    dataset_name: str | None = Field(
        default=None,
        description="Human-readable name of the linked ``Dataset`` (when resolvable).",
    )
    dataset_schema_sha: str | None = Field(
        default=None,
        description="Feature-set fingerprint of the linked dataset; matches the booster's schema when consistent.",
    )
    dataset_manifest_sha: str | None = Field(
        default=None,
        description="sha256 of the linked dataset's serialised manifest bytes; collision detects dump drift.",
    )
    spec_yaml: str | None = Field(
        default=None,
        description="Full ExperimentSpec YAML the booster was trained from.",
    )
    created_at: Any = Field(
        ...,
        description="ISO 8601 timestamp of when the row was inserted.",
    )


def to_reranker_response(m: RerankerModel, dataset: Dataset | None = None) -> RerankerResponse:
    """Convert an ORM :class:`RerankerModel` to its API response model.

    ``dataset`` is the resolved linked :class:`Dataset` row (when the
    caller has joined it). When provided, its content fingerprints and
    name are surfaced for provenance; ``None`` leaves those fields unset.
    """
    metrics = m.metrics or {}
    feature_selection = metrics.get("__feature_selection__")
    return RerankerResponse(
        id=m.id,
        name=m.name,
        prediction_set_id=m.prediction_set_id,
        evaluation_set_id=m.evaluation_set_id,
        category=m.category,
        aspect=m.aspect,
        metrics=m.metrics,
        feature_importance=m.feature_importance,
        feature_schema_sha=m.feature_schema_sha,
        feature_selection=feature_selection,
        producer_version=m.producer_version,
        producer_git_sha=m.producer_git_sha,
        external_source=m.external_source,
        dataset_id=m.dataset_id,
        dataset_name=dataset.name if dataset is not None else None,
        dataset_schema_sha=dataset.schema_sha if dataset is not None else None,
        dataset_manifest_sha=dataset.manifest_sha if dataset is not None else None,
        spec_yaml=m.spec_yaml,
        created_at=m.created_at,
    )


class ScoringConfigCreate(BaseModel):
    """Request body for ``POST /scoring/configs``.

    Lives in the service module so non-router callers (CLI tools,
    batch scripts) can reuse the validation rules without pulling
    FastAPI in.
    """

    name: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Unique human-readable name; doubles as the row's lookup key.",
    )
    formula: str = Field(
        "linear",
        description=(
            "Aggregation formula across signals: ``linear`` (weighted "
            "sum) or ``evidence_weighted`` (final multiply by evidence "
            "weight). Unknown values are rejected with 422."
        ),
    )
    weights: dict[str, float] = Field(
        default_factory=lambda: dict(DEFAULT_WEIGHTS),
        description=(
            "Per-signal weight map (``embedding_similarity``, "
            "``identity_nw``, ``identity_sw``, ``evidence_weight``, "
            "``taxonomic_proximity``, ``neighbor_vote_fraction``). "
            "Defaults to ``DEFAULT_WEIGHTS``; unknown keys are rejected "
            "with 422."
        ),
    )
    evidence_weights: dict[str, float] | None = Field(
        default=None,
        description=(
            "Per-GO-evidence-code quality overrides in [0, 1]. "
            "NULL means use system defaults. Partial dicts are valid."
        ),
    )
    params: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Optional advanced scoring knobs. ``None`` reproduces the "
            "legacy behaviour exactly. Recognised blocks: ``ia_prior`` "
            "(term-specificity prior, axis E: ``enabled``/``gamma``/"
            "``source`` in {frequency, ia}), ``soft_vote`` (axis T "
            "temperature; stored here but applied at predict time), "
            "``calibration`` (post-score hook; no-op stub), and "
            "``kernel_fraction`` (``bandwidth``, a positive number the "
            "laboratory fitted on the fitting windows; ``fitted_on``, those "
            "windows as the laboratory states them, spelt "
            "``<start cut>-<end cut>`` and closing at or before cut 211; and "
            "``max_k_position`` or ``max_sequence_rank``, the depth it was "
            "fitted at, the only depth a scoring reads it at; without it "
            "``neighbor_kernel_fraction`` weighs with goPredSim's 0.5)."
        ),
    )
    description: str | None = Field(
        default=None,
        description="Optional human-readable explanation shown in the scoring config picker.",
    )

    model_config = {"extra": "forbid"}

    @field_validator("formula")
    @classmethod
    def validate_formula(cls, v: str) -> str:
        if v not in VALID_FORMULAS:
            raise ValueError(f"Unknown formula {v!r}. Valid formulas: {sorted(VALID_FORMULAS)}")
        return v

    @field_validator("weights")
    @classmethod
    def validate_weights(cls, v: dict[str, float]) -> dict[str, float]:
        unknown = set(v.keys()) - set(DEFAULT_WEIGHTS.keys())
        if unknown:
            raise ValueError(
                f"Unknown signal keys: {sorted(unknown)}. "
                f"Valid signals: {sorted(DEFAULT_WEIGHTS.keys())}"
            )
        return v

    @field_validator("evidence_weights")
    @classmethod
    def validate_evidence_weights(cls, v: dict[str, float] | None) -> dict[str, float] | None:
        """Ensure all keys are known GO codes and all values are in [0, 1]."""
        if v is None:
            return None
        known_codes = set(DEFAULT_EVIDENCE_WEIGHTS.keys())
        unknown = set(v.keys()) - known_codes
        if unknown:
            raise ValueError(
                f"Unknown evidence codes: {sorted(unknown)}. Valid codes: {sorted(known_codes)}"
            )
        out_of_range = {k: val for k, val in v.items() if not (0.0 <= val <= 1.0)}
        if out_of_range:
            raise ValueError(f"Evidence weights must be in [0, 1]. Out-of-range: {out_of_range}")
        return v

    @field_validator("params")
    @classmethod
    def validate_params(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        """Reject unknown top-level blocks and validate the knobs that change scores.

        Kept deliberately light: each block is otherwise free-form so
        A-SCORE.2 can grow it (e.g. calibration tables) without a schema
        migration, but the ``ia_prior`` lever and the ``kernel_fraction``
        block (a fitted bandwidth, its fitting windows and its depth) are checked because
        they change scores. ``None`` (legacy behaviour) is always valid.
        """
        if v is None:
            return None
        unknown = set(v.keys()) - set(VALID_PARAM_KEYS)
        if unknown:
            raise ValueError(
                f"Unknown params blocks: {sorted(unknown)}. Valid: {sorted(VALID_PARAM_KEYS)}"
            )
        ia = v.get("ia_prior")
        if ia is not None:
            if not isinstance(ia, dict):
                raise ValueError("params.ia_prior must be an object.")
            gamma = ia.get("gamma", 1.0)
            if not isinstance(gamma, (int, float)) or isinstance(gamma, bool) or gamma < 0:
                raise ValueError("params.ia_prior.gamma must be a number >= 0.")
            source = ia.get("source")
            if source is not None and source not in VALID_IA_PRIOR_SOURCES:
                raise ValueError(
                    f"params.ia_prior.source must be one of {sorted(VALID_IA_PRIOR_SOURCES)}."
                )
        if "kernel_fraction" in v:
            from protea.core.operations._kernel_bandwidth import check_kernel_fraction_params

            check_kernel_fraction_params(v["kernel_fraction"])
        return v


class ScoringConfigResponse(BaseModel):
    """Serialised representation of a stored :class:`ScoringConfig`."""

    id: uuid.UUID = Field(..., description="UUID primary key of the ``ScoringConfig`` row.")
    name: str = Field(..., description="Unique human-readable name.")
    formula: str = Field(
        ...,
        description="Aggregation formula (``linear`` or ``evidence_weighted``).",
    )
    weights: dict[str, Any] = Field(
        ...,
        description="Resolved per-signal weight map as stored on the row.",
    )
    evidence_weights: dict[str, Any] | None = Field(
        ...,
        description=(
            "Per-evidence-code quality overrides; ``None`` means the row uses the system defaults."
        ),
    )
    params: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Advanced scoring knobs (IA prior, soft-vote temperature, "
            "calibration, the kernel fraction's fitted bandwidth); ``None`` means "
            "none configured."
        ),
    )
    description: str | None = Field(
        ...,
        description="Optional human-readable explanation; ``None`` if not set.",
    )
    created_at: Any = Field(
        ...,
        description="ISO 8601 timestamp of when the row was inserted.",
    )


def to_response(c: ScoringConfig) -> ScoringConfigResponse:
    """Convert an ORM :class:`ScoringConfig` to its API response model."""
    return ScoringConfigResponse(
        id=c.id,
        name=c.name,
        formula=c.formula,
        weights=c.weights,
        evidence_weights=c.evidence_weights,
        params=c.params,
        description=c.description,
        created_at=c.created_at,
    )


#: Built-in preset ScoringConfigs seeded by the ``POST /configs/presets``
#: endpoint. Documents what the system defaults produce; none of them
#: override evidence weights.
PRESET_CONFIGS: list[dict[str, Any]] = [
    {
        "name": "embedding_only",
        "formula": "linear",
        "weights": {
            "embedding_similarity": 1.0,
            "identity_nw": 0.0,
            "identity_sw": 0.0,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.0,
            "neighbor_vote_fraction": 0.0,
        },
        "description": (
            "Pure cosine similarity of the winning neighbour, converted to [0, 1]. "
            "Baseline; tests the hypothesis that the nearest-neighbour distance "
            "alone is enough signal."
        ),
    },
    {
        "name": "vote_fraction",
        "formula": "linear",
        "weights": {
            "embedding_similarity": 0.0,
            "identity_nw": 0.0,
            "identity_sw": 0.0,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.0,
            "neighbor_vote_fraction": 1.0,
        },
        "description": (
            "Canonical KNN score: fraction of the K neighbours that vote for each "
            "GO term. Tests the hypothesis that consensus across neighbours beats "
            "the raw cosine distance of the top-1 neighbour."
        ),
    },
    {
        "name": "alignment_only",
        "formula": "linear",
        "weights": {
            "embedding_similarity": 0.0,
            "identity_nw": 0.6,
            "identity_sw": 0.4,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.0,
            "neighbor_vote_fraction": 0.0,
        },
        "description": (
            "Pure sequence-identity score (NW global 60 % + SW local 40 %), no embedding. "
            "Tests whether classical sequence alignment alone can match PLM-based KNN. "
            "Requires compute_alignments=True."
        ),
    },
    {
        "name": "embedding_plus_alignment",
        "formula": "linear",
        "weights": {
            "embedding_similarity": 0.5,
            "identity_nw": 0.3,
            "identity_sw": 0.2,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.0,
            "neighbor_vote_fraction": 0.0,
        },
        "description": (
            "Embedding (50 %) refined with global NW identity (30 %) and local SW "
            "identity (20 %). Tests whether alignment adds a usable signal on top "
            "of the embedding. Requires compute_alignments=True."
        ),
    },
    {
        "name": "embedding_plus_vote",
        "formula": "linear",
        "weights": {
            "embedding_similarity": 0.5,
            "identity_nw": 0.0,
            "identity_sw": 0.0,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.0,
            "neighbor_vote_fraction": 0.5,
        },
        "description": (
            "Nearest-neighbour distance (50 %) combined with K-neighbour consensus "
            "(50 %). Tests whether adding voting on top of cosine distance improves "
            "the ranking vs either signal alone."
        ),
    },
    {
        "name": "evidence_veto",
        "formula": "evidence_weighted",
        "weights": {
            "embedding_similarity": 1.0,
            "identity_nw": 0.0,
            "identity_sw": 0.0,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.0,
            "neighbor_vote_fraction": 0.0,
        },
        "description": (
            "Embedding similarity, multiplied by the resolved evidence weight as a "
            "final veto (evidence_weighted formula with evidence_weight=0 in the "
            "linear sum to avoid double-counting). Tests whether down-ranking IEA/ND "
            "predictions via a clean multiplier beats feeding evidence into the sum."
        ),
    },
    {
        "name": "composite",
        "formula": "linear",
        "weights": {
            "embedding_similarity": 0.4,
            "identity_nw": 0.2,
            "identity_sw": 0.1,
            "evidence_weight": 0.0,
            "taxonomic_proximity": 0.1,
            "neighbor_vote_fraction": 0.2,
        },
        "description": (
            "Kitchen-sink linear mix: embedding + alignment + taxonomy + voting. "
            "evidence_weight excluded from the linear sum (use evidence_veto when "
            "you want the multiplier). Requires compute_alignments=True and "
            "compute_taxonomy=True; tests whether more signals beat fewer."
        ),
    },
]


#: The votes weighted by distance, one preset per signal. Each entry is a valid
#: ``ScoringConfigCreate`` body, created one at a time through the ordinary
#: create endpoint, ``POST /scoring/configs``. They are kept out of
#: :data:`PRESET_CONFIGS` on purpose: the seed-all endpoint
#: ``POST /scoring/configs/presets`` creates every preset an instance lacks,
#: so it would also bring back the ones an instance deleted. Both signals are
#: read at a declared depth (``max_k_position``), from the donor ledger.
NEIGHBOURHOOD_VOTE_PRESETS: tuple[dict[str, Any], ...] = (
    {
        "name": "similarity_vote",
        "formula": "linear",
        "weights": {"neighbor_similarity_vote": 1.0},
        "description": (
            "Similarity-weighted vote over the neighbourhood: for each term, the summed "
            "similarity 1 - d/2 of the neighbours within the depth that carry it, over "
            "the summed similarity of every neighbour within the depth (the form of "
            "DiamondScore, with similarities for bit scores). Read at a declared depth. "
            "Tests whether weighing each vote by its neighbour's similarity beats "
            "counting the votes (vote_fraction)."
        ),
    },
    {
        "name": "kernel_fraction",
        "formula": "linear",
        "weights": {"neighbor_kernel_fraction": 1.0},
        "description": (
            "goPredSim's reliability index over k neighbours: for each term, the sum of "
            "h / (h + d) over the neighbours within the depth that carry it, divided by "
            "the depth, with goPredSim's bandwidth h = 0.5. Read at a declared depth. "
            "Tests whether a vote that decays with the distance beats an unweighted one "
            "(vote_fraction)."
        ),
    },
)
