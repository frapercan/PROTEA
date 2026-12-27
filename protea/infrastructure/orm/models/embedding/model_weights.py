from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, ClassVar

from sqlalchemy import BigInteger, DateTime, ForeignKey, String, Text, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from protea.infrastructure.orm.base import Base

#: The kinds of weight the registry holds (ADR-D54). The re-ranker's boosters keep
#: their own registry, ``reranker_model``.
WEIGHT_KINDS = (
    "residue_vocabulary",
    "learned_encoder",
    "world_model",
    "reader",
    "generator",
    "method_bundle",
    #: One vector per GO term of an ontology axis, from a text embedding of the
    #: term's name and definition. ADR-D56's ``terms`` table carries them by
    #: reference (``vector_uri`` plus ``vector_sha256``) rather than inline,
    #: because 2560 floats over 43.558 terms is a file and not a column, so the
    #: file has to be registered somewhere with its digest and this is the
    #: registry that does that.
    #:
    #: A NEW KIND RATHER THAN ONE OF THE SIX, and that is the decision this
    #: line records. None of the others describes it: it is not a vocabulary of
    #: residues, not an encoder, not a world model, not a reader, not a
    #: generator and not a method's bundle. Registering it under a name that
    #: does not fit would make the ``kind`` column stop answering "what is
    #: this", which is the one question it exists for, and would break the
    #: project's rule that every set is DESCRIBED.
    "term_text_vectors",
    #: One vector per live GO term of an ontology snapshot, learned from the relations of
    #: the snapshot's GO release alone: the GO term codes of the sources ``ontology`` and
    #: ``typed_relation_profile`` (``load_term_codes``, ADR-D69 decision 3). The text
    #: source registers under ``term_text_vectors``. They read no label, so no annotation
    #: set is named.
    "term_ontology_vectors",
    #: The segmental lexicon of the explainable-units family (ADR-D63): a background
    #: and thousands of profile themes, trained without labels on UniRef sequences.
    #: Not a residue vocabulary (that one is a dictionary over a language model's
    #: states) and not an encoder: it cuts a sequence into hits of its themes.
    "lexicon",
    #: A count map of the explainable-units family (ADR-D65): per aspect, how many
    #: donors of a cut carry each unit and hold each term, the base rates and the
    #: fitted strength. Fitted on GO labels at one cut, so it is registered with
    #: the annotation set it counted.
    "count_map",
    #: A declared threshold per evaluator cell (``declare_operating_threshold``):
    #: the grid argmax of the pooled ``f_micro_w`` over an arm's fitting windows,
    #: with each window's own threshold and the pooled curve. A JSON document read
    #: by ``read_operating_point`` and ``compare_paired_panels``; fitted on the
    #: windows' labels, so registered with the latest window's t1 corpus.
    "operating_threshold",
    #: A regime calibration (``fit_regime_calibration``): per source, an isotonic map
    #: per calibration stratum chosen by nested merges, the declared threshold per
    #: cell and the out-of-fold artifact the levels above read. A reading (rung 5) is
    #: one of one source with the cell as its only key. Registered with the latest
    #: fitting window's t1 corpus.
    "regime_calibration",
    #: A calibrated maximum or one of its comparators (``fit_calibrated_maximum``):
    #: the rule, its per-cell recalibration, the declared threshold per cell and the
    #: out-of-fold artifact. Registered with the latest fitting window's t1 corpus.
    "calibrated_maximum",
    #: The own-annotation ranker, rung 9 (``fit_own_annotation_ranker``): a JSON document
    #: naming the full model and the five fold models (LightGBM text files stored by
    #: sha256), the model's inputs, the nested record, the declared threshold per cell
    #: and the out-of-fold artifact. Registered with the latest fitting window's t1 corpus.
    "own_annotation_ranker",
    #: A supervised head, rung 10 (``load_head_weights``): the five fold models and the full
    #: model of one head at one cut in one ``models.npz``, with the vocabulary and the
    #: training members' folds, fitted on the cluster on the cut's own experimental labels
    #: and nested in the instance's shared folds. Registered with the cut's annotation set.
    "supervised_head",
    #: The trees over the sources, rung 11a (``fit_reranker_over_sources``): a JSON document
    #: naming the full model and the five fold models (LightGBM text files stored by
    #: sha256), the export of a stack's candidates they were fitted on, the nested record,
    #: the cell maps, the declared threshold per cell, the run record the reranker registry
    #: imports and the out-of-fold artifact. Registered with the latest fitting window's t1
    #: corpus.
    "reranker_over_sources",
    #: The stratum mixture (``fit_stratum_mixture``): the table of weights per stratum over
    #: the members' calibrated probabilities, the nested record, the declared threshold per
    #: cell and the out-of-fold artifact. Registered with the latest fitting window's t1
    #: corpus.
    "stratum_mixture_weights",
    #: The router over those same members (``fit_stratum_router``): a booster per fold for the
    #: out-of-fold image and one over every fitting row for an apply, each stored as LightGBM
    #: model text under its own sha256, the declared threshold per cell and the out-of-fold
    #: artifact. Registered with the latest fitting window's t1 corpus.
    "stratum_router_weights",
)


class ModelWeights(Base):
    """One file of fitted weights in the artifact store, registered with its hash (ADR-D54).

    The lab's weights enter the platform as files, and an operation finds one through
    an address in its payload (``vocabulary_artifact_uri``, ``encoder_artifact_uri``).
    Before this table nothing listed them: to launch an operation an operator had to
    know a key and trust the bytes behind it. A row says which file a key holds, by its
    sha256 and size, what it is, what it was fitted on and when it arrived, so the
    instrument can list weights and launch from them.

    ``uri`` is the artifact store key the operations take. An uploaded file gets a
    content-addressed key, ``model-weights/<kind>/<name>-<sha256[:16]><extension>``, which
    the operations' resolver verifies against the bytes it fetches. A file registered by
    reference keeps the key it already had, and its hash was checked against the store
    when it was registered.
    """

    __tablename__ = "model_weights"
    implements_concepts: ClassVar[tuple[str, ...]] = ("model_weights",)
    __table_args__ = (UniqueConstraint("uri", name="uq_model_weights_uri"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    kind: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    format: Mapped[str] = mapped_column(String(32), nullable=False)
    uri: Mapped[str] = mapped_column(String(512), nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    meta: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    trained_on_annotation_set_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("annotation_set.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    created_by: Mapped[str | None] = mapped_column(String(200), nullable=True)
