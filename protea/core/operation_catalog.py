"""Single source of truth for the registered operation set, and the spec each one declares.

Both ``scripts/worker.py`` and ``protea/api/app.py`` build their
``OperationRegistry`` through ``build_operation_registry()`` so that the API
and the workers stay in sync about which operations exist and what their
metadata looks like.

Every operation is registered together with its :class:`OperationSpec`
(ADR-D60, decision 6), one row per operation in the tables below, so neither
can be added without the other. A spec states what the code does today. Where
no code path routes an operation to a queue, its queue is the one the phase 1
plan's section C table gives it, and
``tests/test_every_operation_declares_its_spec.py`` names those operations.

Each spec also declares the concepts of the semantic model its operation
implements (``implements``, WP-S2), by their identifiers in the model. An
operation without one is the job system's probe ``ping``, which stays outside
the model (:data:`protea.core.semantic_model.declarations.OPERATIONS_OUTSIDE_THE_MODEL`),
an operation whose concept is still a proposal to the author, listed with that
proposal in :data:`protea.core.semantic_model.declarations.AWAITING_A_CONCEPT`,
or a missing declaration, which ``tests/test_every_piece_declares_its_concept.py``
and the documentation's build refuse.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

from protea.core import earlier_names, queues
from protea.core.contracts.operation import Operation
from protea.core.contracts.registry import OperationRegistry
from protea.core.operation_spec import OperationSpec
from protea.core.operations import apply_world_model as world_model_apply
from protea.core.operations import attribute_knowledge_transitions as presence_attribution
from protea.core.operations import check_presence_against_window_truth as presence_check
from protea.core.operations import export_world_model_training_set as world_model_export
from protea.core.operations import load_world_model_weights as world_model_load
from protea.core.operations import measure_knowledge_transitions as presence_counts
from protea.core.operations.analyze_annotation_evolution import AnalyzeAnnotationEvolutionOperation
from protea.core.operations.apply_calibrated_maximum import ApplyCalibratedMaximumOperation
from protea.core.operations.apply_coverage_guarantee import ApplyCoverageGuaranteeOperation
from protea.core.operations.apply_learned_encoder import ApplyLearnedEncoderOperation
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.apply_reranker_over_sources import ApplyRerankerOverSourcesOperation
from protea.core.operations.apply_stratum_mixture import ApplyStratumMixtureOperation
from protea.core.operations.apply_supervised_head import ApplySupervisedHeadOperation
from protea.core.operations.archive_ontology_snapshot import ArchiveOntologySnapshotOperation
from protea.core.operations.audit_evaluation_frames import AuditEvaluationFramesOperation
from protea.core.operations.audit_per_protein_artifacts import AuditPerProteinArtifactsOperation
from protea.core.operations.build_go_cooccurrence import BuildGoCooccurrenceOperation
from protea.core.operations.build_method_bundle import BuildMethodBundleOperation
from protea.core.operations.compare_paired_panels import ComparePairedPanelsOperation
from protea.core.operations.compute_embedding_space_statistics import (
    ComputeEmbeddingSpaceStatisticsOperation,
)
from protea.core.operations.compute_embeddings import (
    ComputeEmbeddingsBatchOperation,
    ComputeEmbeddingsOperation,
    StoreEmbeddingsOperation,
)
from protea.core.operations.compute_information_accretion import (
    ComputeInformationAccretionOperation,
)
from protea.core.operations.compute_residue_word_statistics import (
    ComputeResidueWordStatisticsOperation,
)
from protea.core.operations.count_backend_parameters import (
    CountBackendParametersOperation,
)
from protea.core.operations.declare_corpus_population import (
    DeclareCorpusPopulationOperation,
)
from protea.core.operations.declare_exam_population import (
    DeclareExamPopulationOperation,
)
from protea.core.operations.declare_member_taxa import DeclareMemberTaxaOperation
from protea.core.operations.declare_operating_threshold import (
    DeclareOperatingThresholdOperation,
)
from protea.core.operations.declare_photo_member_set import (
    DeclarePhotoMemberSetOperation,
)
from protea.core.operations.declare_query_set_provenance import (
    DeclareQuerySetProvenanceOperation,
)
from protea.core.operations.declare_window_sample import DeclareWindowSampleOperation
from protea.core.operations.encode_residue_sparse import (
    EncodeResidueSparseBatchOperation,
    EncodeResidueSparseOperation,
)
from protea.core.operations.encode_residue_vocabulary import (
    EncodeResidueVocabularyBatchOperation,
    EncodeResidueVocabularyOperation,
)
from protea.core.operations.evaluate_prediction_set import EvaluatePredictionSetOperation
from protea.core.operations.export_bundle_inputs import ExportBundleInputsOperation
from protea.core.operations.export_evaluation_targets import ExportEvaluationTargetsOperation
from protea.core.operations.export_evidence_tokens import ExportEvidenceTokensOperation
from protea.core.operations.export_gate_bundle import ExportGateBundleOperation
from protea.core.operations.export_head_training_set import ExportHeadTrainingSetOperation
from protea.core.operations.export_minijobs import (
    ExportCoordinatorOperation,
    ExportFeaturesBatchOperation,
    ExportKnnBatchOperation,
    ExportWriteOperation,
)
from protea.core.operations.export_reranker_dataset_from_sources import (
    ExportRerankerDatasetFromSourcesOperation,
)
from protea.core.operations.export_research_dataset import ExportResearchDatasetOperation
from protea.core.operations.export_segment_encoder_inputs import (
    ExportSegmentEncoderInputsOperation,
)
from protea.core.operations.export_transitions_dataset import (
    ExportTransitionsDatasetOperation,
)
from protea.core.operations.extract_goa_universe import ExtractGoaUniverseOperation
from protea.core.operations.fetch_uniprot_metadata import FetchUniProtMetadataOperation
from protea.core.operations.fit_calibrated_maximum import FitCalibratedMaximumOperation
from protea.core.operations.fit_own_annotation_ranker import (
    FitOwnAnnotationRankerOperation,
)
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.operations.fit_reranker_over_sources import FitRerankerOverSourcesOperation
from protea.core.operations.fit_stratum_mixture import FitStratumMixtureOperation
from protea.core.operations.fit_stratum_router import FitStratumRouterOperation
from protea.core.operations.generate_evaluation_set import GenerateEvaluationSetOperation
from protea.core.operations.ingest_method_predictions import (
    IngestMethodPredictionsOperation,
)
from protea.core.operations.insert_proteins import InsertProteinsOperation
from protea.core.operations.link_protein_sequences import (
    LinkProteinSequencesOperation,
)
from protea.core.operations.load_cut_photo import LoadCutPhotoOperation
from protea.core.operations.load_embedding_bank import LoadEmbeddingBankOperation
from protea.core.operations.load_goa_annotations import LoadGOAAnnotationsOperation
from protea.core.operations.load_head_weights import LoadHeadWeightsOperation
from protea.core.operations.load_homology_self_scores import LoadHomologySelfScoresOperation
from protea.core.operations.load_homology_table import LoadHomologyTableOperation
from protea.core.operations.load_interpro_go_mapping import LoadInterProGoMappingOperation
from protea.core.operations.load_knowledge_presence import LoadKnowledgePresenceOperation
from protea.core.operations.load_lexicon_bank import LoadLexiconBankOperation
from protea.core.operations.load_observation_store import LoadObservationStoreOperation
from protea.core.operations.load_ontology_aliases import LoadOntologyAliasesOperation
from protea.core.operations.load_ontology_history import LoadOntologyHistoryOperation
from protea.core.operations.load_ontology_snapshot import LoadOntologySnapshotOperation
from protea.core.operations.load_protein_facts import LoadProteinFactsOperation
from protea.core.operations.load_quickgo_annotations import LoadQuickGOAnnotationsOperation
from protea.core.operations.load_segment_families import LoadSegmentFamiliesOperation
from protea.core.operations.load_swissprot_release import LoadSwissProtReleaseOperation
from protea.core.operations.load_term_codes import LoadTermCodesOperation
from protea.core.operations.measure_embedding_magnitude import (
    MeasureEmbeddingMagnitudeOperation,
)
from protea.core.operations.pick_on_fitting_windows import PickOnFittingWindowsOperation
from protea.core.operations.ping import PingOperation
from protea.core.operations.place_window_targets import PlaceWindowTargetsOperation
from protea.core.operations.predict_go_terms import (
    PredictGOTermsBatchOperation,
    PredictGOTermsOperation,
    StorePredictionsOperation,
)
from protea.core.operations.predict_go_terms_from_interpro import (
    PredictGOTermsFromInterProOperation,
)
from protea.core.operations.read_operating_point import ReadOperatingPointOperation
from protea.core.operations.refresh_goa_release_dates import (
    RefreshGoaReleaseDatesOperation,
)
from protea.core.operations.register_ingested_method import (
    RegisterIngestedMethodOperation,
)
from protea.core.operations.resolve_protein_metadata import (
    ResolveProteinMetadataOperation,
)
from protea.core.operations.resolve_protein_sequences import (
    ResolveProteinSequencesOperation,
)
from protea.core.operations.retire_evaluation_sets import (
    RetireEvaluationSetsOperation,
)
from protea.core.operations.run_co_annotation import RunCoAnnotationOperation
from protea.core.operations.run_count_map import RunCountMapOperation
from protea.core.operations.run_homology_transfer import RunHomologyTransferOperation
from protea.core.operations.run_interproscan_batch import RunInterProScanBatchOperation
from protea.core.operations.run_method import ALIASES as RUN_METHOD_ALIASES
from protea.core.operations.run_method import RunMethodOperation
from protea.core.operations.run_own_annotations import RunOwnAnnotationsOperation
from protea.core.operations.run_term_frequency import RunTermFrequencyOperation
from protea.core.operations.score_prediction_set import ScorePredictionSetOperation
from protea.core.operations.seal_evaluation_frames import (
    SealEvaluationFramesOperation,
)
from protea.core.operations.seal_evaluation_groundtruth import (
    SealEvaluationGroundtruthOperation,
)
from protea.core.operations.store_evidence_channels import StoreEvidenceChannelsOperation
from protea.core.operations.store_residue_codes import StoreResidueCodesOperation
from protea.core.operations.stratify_evaluation import StratifyEvaluationOperation
from protea.core.operations.summarize_prediction_sets import SummarizePredictionSetsOperation
from protea.core.operations.supersede_evaluation_sets import (
    SupersedeEvaluationSetsOperation,
)
from protea.core.operations.upload_residue_shard import UploadResidueShardOperation
from protea.core.operations.verify_window_against_reference import (
    VerifyWindowAgainstReferenceOperation,
)

#: One row of the catalog: how to build the operation, and the spec it declares.
_Row = tuple[Callable[[], Operation], OperationSpec]

#: A universe loader that reads a public source over the network.
_FETCHED = OperationSpec(
    domain="universe",
    kind="job",
    queue=queues.JOBS,
    purity="database",
    resource="network",
)
#: A universe job that works from what the database and the store already hold.
_DERIVED = OperationSpec(
    domain="universe",
    kind="job",
    queue=queues.JOBS,
    purity="database",
    resource="cpu",
)
#: An evaluation job, kept off the general queue so a long one blocks nothing.
_EVALUATED = OperationSpec(
    domain="evaluation",
    kind="job",
    queue=queues.EVALUATIONS,
    purity="database",
    resource="cpu",
)

#: The universe: what one cut is built from, read by every family (ADR-D60, decision 1).
_UNIVERSE: tuple[_Row, ...] = (
    (InsertProteinsOperation, replace(_FETCHED, implements=("universe_of_a_cut",))),
    (FetchUniProtMetadataOperation, replace(_FETCHED, implements=("current_uniprot_entry",))),
    (LoadOntologySnapshotOperation, replace(_FETCHED, implements=("ontology_snapshot",))),
    (ArchiveOntologySnapshotOperation, replace(_FETCHED, implements=("ontology_snapshot",))),
    (LoadOntologyAliasesOperation, replace(_DERIVED, implements=("ontology_snapshot",))),
    (
        LoadQuickGOAnnotationsOperation,
        replace(_FETCHED, status="review", implements=("annotation_set",)),
    ),
    (ExtractGoaUniverseOperation, replace(_FETCHED, implements=("universe_of_a_cut",))),
    (ResolveProteinSequencesOperation, replace(_FETCHED, implements=("universe_of_a_cut",))),
    # Today's entries, for display only: nothing on a cut reads what it writes.
    (ResolveProteinMetadataOperation, replace(_FETCHED, implements=("current_uniprot_entry",))),
    # The photos' sequences, linked without asking UniProt (the author, 2026-11-24).
    (LinkProteinSequencesOperation, replace(_DERIVED, implements=("universe_of_a_cut",))),
    # Its auto-frame child is a generate_evaluation_set job on protea.jobs.
    (
        LoadGOAAnnotationsOperation,
        replace(_FETCHED, publishes_to=(queues.JOBS,), implements=("annotation_set",)),
    ),
    (LoadSwissProtReleaseOperation, replace(_FETCHED, implements=("target_population",))),
    (LoadCutPhotoOperation, replace(_DERIVED, implements=("cut_photo",))),
    (LoadHomologyTableOperation, replace(_DERIVED, implements=("homology_table",))),
    # The self scores of a table's queries, computed on the cluster: a twin's bit score.
    (LoadHomologySelfScoresOperation, replace(_DERIVED, implements=("homology_vote",))),
    (DeclareMemberTaxaOperation, replace(_DERIVED, implements=("cut_photo",))),
    # The channels of the rows of the photos loaded before the column, in committed
    # batches, then the check validated and the index built concurrently. On the general
    # queue, whose one consumer runs it apart from every load that writes the same table.
    (StoreEvidenceChannelsOperation, replace(_DERIVED, implements=("evidence_channel",))),
    (RefreshGoaReleaseDatesOperation, replace(_FETCHED, implements=("knowledge_cut",))),
    (
        LoadInterProGoMappingOperation,
        replace(_FETCHED, status="mirror", implements=("mirror_channel",)),
    ),
    (
        RunInterProScanBatchOperation,
        replace(_DERIVED, status="mirror", implements=("mirror_channel",)),
    ),
    (AnalyzeAnnotationEvolutionOperation, replace(_DERIVED, implements=("knowledge_transition",))),
    (DeclareCorpusPopulationOperation, replace(_DERIVED, implements=("universe_of_a_cut",))),
    # A photo's members by admission flag (a donor pool's breadth, a head's members), and
    # a stratified sample of a window's targets: declared query sets the ladder reads.
    (DeclarePhotoMemberSetOperation, replace(_DERIVED, implements=("donor_pool_breadth",))),
    (DeclareWindowSampleOperation, replace(_DERIVED, implements=("window_sample",))),
    (
        ComputeInformationAccretionOperation,
        replace(_DERIVED, implements=("information_accretion_table",)),
    ),
    (
        GenerateEvaluationSetOperation,
        replace(_DERIVED, implements=("evaluation_window", "window_truth")),
    ),
    (ExportEvaluationTargetsOperation, replace(_DERIVED, implements=("target_population",))),
    # Marks the windows a frame left behind, deleting nothing (closure, step 3).
    (SupersedeEvaluationSetsOperation, replace(_DERIVED, implements=("frame",))),
    # The three repairs of production rows, kept for review (plan section C).
    (
        DeclareQuerySetProvenanceOperation,
        replace(_DERIVED, status="review", implements=("target_population",)),
    ),
    (RetireEvaluationSetsOperation, replace(_DERIVED, status="review", implements=("frame",))),
    (
        SealEvaluationGroundtruthOperation,
        replace(_DERIVED, status="review", implements=("window_truth",)),
    ),
)

#: The embeddings coordinator's spec; the residue coordinators differ only in family.
_EMBEDDINGS_COORDINATOR = OperationSpec(
    domain="representation",
    kind="coordinator",
    queue=queues.EMBEDDINGS,
    purity="database",
    resource="cpu",
    publishes_to=(queues.EMBEDDINGS_BATCH,),
)
#: A batch on the card that reads the database (phase 4 makes the embeddings one pure).
_CARD_BATCH = OperationSpec(
    domain="representation",
    kind="message_stage",
    queue=queues.EMBEDDINGS_BATCH,
    purity="database",
    resource="gpu",
)
#: The write on the host that owns the database.
_EMBEDDINGS_WRITE = OperationSpec(
    domain="representation",
    kind="write",
    queue=queues.EMBEDDINGS_WRITE,
    purity="database",
    resource="cpu",
)
#: A representation job on the general queue.
_REPRESENTATION_JOB = OperationSpec(
    domain="representation",
    kind="job",
    queue=queues.JOBS,
    purity="database",
    resource="cpu",
)
#: A world model's job; the presence store's loader (ADR-D74) and its readings (section 8.5).
_WORLD_MODEL_JOB = replace(_REPRESENTATION_JOB, family="world-model")
_KNOWLEDGE_PRESENCE = replace(_WORLD_MODEL_JOB, implements=("knowledge_presence_store",))
_PRESENCE_READING = replace(_KNOWLEDGE_PRESENCE, queue=queues.TRAINING)
_COUNTS_READING = replace(
    _PRESENCE_READING, implements=("knowledge_presence_store", "knowledge_transition")
)

#: Representations: pooled embeddings every family reads, and the world model's
#: per-residue codes (ADR-D51) with what measures and exports them.
_REPRESENTATION: tuple[_Row, ...] = (
    (
        ComputeEmbeddingsOperation,
        replace(_EMBEDDINGS_COORDINATOR, implements=("embedding_configuration",)),
    ),
    (
        ComputeEmbeddingsBatchOperation,
        replace(
            _CARD_BATCH,
            publishes_to=(queues.EMBEDDINGS_WRITE,),
            implements=("embedding_configuration",),
        ),
    ),
    (StoreEmbeddingsOperation, replace(_EMBEDDINGS_WRITE, implements=("embedding_configuration",))),
    (
        EncodeResidueVocabularyOperation,
        replace(_EMBEDDINGS_COORDINATOR, family="world-model", implements=("residue_vocabulary",)),
    ),
    (
        EncodeResidueVocabularyBatchOperation,
        replace(
            _CARD_BATCH,
            family="world-model",
            publishes_to=(queues.EMBEDDINGS_WRITE, queues.EMBEDDINGS_UPLOAD),
            implements=("residue_vocabulary",),
        ),
    ),
    (
        UploadResidueShardOperation,
        OperationSpec(
            domain="representation",
            kind="message_stage",
            queue=queues.EMBEDDINGS_UPLOAD,
            purity="files",
            resource="network",
            family="world-model",
            publishes_to=(queues.EMBEDDINGS_WRITE,),
            implements=("residue_vocabulary",),
        ),
    ),
    (
        StoreResidueCodesOperation,
        replace(_EMBEDDINGS_WRITE, family="world-model", implements=("residue_vocabulary",)),
    ),
    (
        EncodeResidueSparseOperation,
        replace(
            _EMBEDDINGS_COORDINATOR,
            family="world-model",
            status="review",
            implements=("residue_vocabulary",),
        ),
    ),
    # Writes its codes from the batch itself, so it publishes nothing.
    (
        EncodeResidueSparseBatchOperation,
        replace(
            _CARD_BATCH, family="world-model", status="review", implements=("residue_vocabulary",)
        ),
    ),
    # Runs a model on the card, so it goes where a job consumer holds one.
    (
        MeasureEmbeddingMagnitudeOperation,
        replace(
            _REPRESENTATION_JOB,
            queue=queues.METHODS,
            resource="gpu",
            implements=("embedding_configuration",),
        ),
    ),
    (
        ApplyLearnedEncoderOperation,
        replace(_REPRESENTATION_JOB, status="review", implements=("embedding_configuration",)),
    ),
    (
        CountBackendParametersOperation,
        replace(_REPRESENTATION_JOB, implements=("embedding_configuration",)),
    ),
    # The bank computed on the cluster (ADR-D62), loaded where the database is.
    (LoadEmbeddingBankOperation, replace(_REPRESENTATION_JOB, implements=("embedding_bank",))),
    # The word statistics of a photo's member sequences, streamed from the store in
    # bounded memory, and the declaration of the standardised residue words over them
    # (ADR-D71): artifacts in the store, no table.
    (
        ComputeResidueWordStatisticsOperation,
        replace(_REPRESENTATION_JOB, implements=("standardised_residue_words",)),
    ),
    # The label-free statistics of a bank's space at a cut, read from its shards on the
    # node that holds them; one at a time, like the other long reads of protea.training.
    (
        ComputeEmbeddingSpaceStatisticsOperation,
        replace(_REPRESENTATION_JOB, queue=queues.TRAINING, implements=("space_statistics",)),
    ),
    # The lexicon bank decoded on the cluster (ADR-D63), for the explainable-units family.
    (
        LoadLexiconBankOperation,
        replace(_REPRESENTATION_JOB, family="explainable-units", implements=("lexicon_bank",)),
    ),
    # The segment families built on the cluster (ADR-D65), units of the count map.
    (
        LoadSegmentFamiliesOperation,
        replace(_REPRESENTATION_JOB, family="explainable-units", implements=("segment_family",)),
    ),
    (
        ExportGateBundleOperation,
        replace(_WORLD_MODEL_JOB, status="review", implements=("world_model",)),
    ),
    (DeclareExamPopulationOperation, replace(_WORLD_MODEL_JOB, implements=("residue_vocabulary",))),
    # The GO term codes per cut (ADR-D69, decision 3), built on the cluster and registered.
    (LoadTermCodesOperation, replace(_WORLD_MODEL_JOB, implements=("term_codes",))),
    (LoadKnowledgePresenceOperation, _KNOWLEDGE_PRESENCE),
    # The stores beside the presence store (ADR-D75); their concepts wait (AWAITING_A_CONCEPT).
    (LoadOntologyHistoryOperation, _WORLD_MODEL_JOB),
    (LoadProteinFactsOperation, _WORLD_MODEL_JOB),
    (LoadObservationStoreOperation, _WORLD_MODEL_JOB),
    (presence_check.CheckPresenceAgainstWindowTruthOperation, _PRESENCE_READING),
    (presence_counts.MeasureKnowledgeTransitionsOperation, _COUNTS_READING),
    # The observation model's attribution of the same transitions (addendum section 6).
    (presence_attribution.AttributeKnowledgeTransitionsOperation, _COUNTS_READING),
)

#: The nearest-neighbour predictions' coordinator, batch and write.
_KNN_COORDINATOR = OperationSpec(
    domain="method",
    kind="coordinator",
    queue=queues.PREDICTIONS,
    purity="database",
    resource="cpu",
    family="embedding-reranker",
    publishes_to=(queues.PREDICTIONS_BATCH,),
)
#: A method job on the general queue, shared by every family.
_METHOD_JOB = OperationSpec(
    domain="method",
    kind="job",
    queue=queues.JOBS,
    purity="database",
    resource="cpu",
)
#: A calibration of the embedding-reranker family, one at a time on the training queue.
_CALIBRATION = replace(_METHOD_JOB, queue=queues.TRAINING, family="embedding-reranker")
#: A dataset export, one at a time on the training queue.
_EXPORT = replace(_METHOD_JOB, queue=queues.TRAINING, family="embedding-reranker")
_EVIDENCE_TOKENS = replace(_EXPORT, family="world-model", implements=("evidence_tokens",))
_REGIME_CALIBRATION = replace(_CALIBRATION, implements=("regime_calibration", "reading_of_an_arm"))
_TREES_OVER_SOURCES = replace(_CALIBRATION, implements=("reranker_over_sources",))  # rung 11a
#: The world model's training set, an export of its own family (rung 12c), its load and apply.
_WORLD_MODEL_EXPORT = replace(_EXPORT, family="world-model", implements=("annotation_world_model",))
_WORLD_MODEL_LOAD = replace(_WORLD_MODEL_EXPORT, queue=queues.JOBS)
#: Rung 10's two heads: the load on the jobs' queue, the export and the apply on training's.
_HEADS = replace(_METHOD_JOB, family="embedding-reranker", implements=("supervised_head",))
#: A stage of the export minijobs (``PROTEA_EXPORT_MINIJOBS=1``), kept for review.
_EXPORT_STAGE = replace(
    _EXPORT, kind="message_stage", queue=queues.TRAINING_KNN_BATCH, status="review"
)

#: Methods: the nearest-neighbour arm of the embedding-reranker family with its
#: features and exports, the world model's dataset, and the doors any family's
#: method enters through (ADR-D53).
_METHOD: tuple[_Row, ...] = (
    (PredictGOTermsOperation, replace(_KNN_COORDINATOR, implements=("nearest_neighbour",))),
    (
        PredictGOTermsBatchOperation,
        replace(
            _KNN_COORDINATOR,
            kind="message_stage",
            queue=queues.PREDICTIONS_BATCH,
            publishes_to=(queues.PREDICTIONS_WRITE,),
            implements=("nearest_neighbour",),
        ),
    ),
    (
        StorePredictionsOperation,
        replace(
            _KNN_COORDINATOR,
            kind="write",
            queue=queues.PREDICTIONS_WRITE,
            publishes_to=(),
            implements=("nearest_neighbour",),
        ),
    ),
    (
        PredictGOTermsFromInterProOperation,
        replace(_METHOD_JOB, status="mirror", implements=("mirror_channel",)),
    ),
    # A transfer method's candidates become predictions here, with a record: the
    # evaluator scores what a method stored and nothing else (closure, step 4).
    (ScorePredictionSetOperation, replace(_METHOD_JOB, implements=("neighbourhood_vote",))),
    (SummarizePredictionSetsOperation, replace(_METHOD_JOB, implements=("prediction_set",))),
    # The offline half of the association feature the prediction path reads.
    (
        BuildGoCooccurrenceOperation,
        replace(_METHOD_JOB, family="embedding-reranker", implements=("reranker_over_sources",)),
    ),
    # TrainRerankerOperation / TrainRerankerAutoOperation are no longer publicly
    # registered: all re-ranker training moves to protea-reranker-lab. They remain
    # importable as internal helpers: ExportResearchDatasetOperation still uses
    # TrainRerankerAutoOperation in-process to run the dump-only pipeline.
    (ExportResearchDatasetOperation, replace(_EXPORT, implements=("reranker_over_sources",))),
    (
        ExportTransitionsDatasetOperation,
        replace(_EXPORT, family="world-model", implements=("knowledge_transition",)),
    ),
    # The explainable-units family's count map, fitted at a window's start and read on its
    # targets inside the platform (ADR-D64, ADR-D65).
    (
        RunCountMapOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            family="explainable-units",
            implements=("count_map",),
        ),
    ),
    # democafa's goa_nonexp baseline: a target's own non-experimental annotations at t0.
    (
        RunOwnAnnotationsOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            family="explainable-units",
            implements=("own_annotations",),
        ),
    ),
    # The literature ladder's native rungs: term frequency (rung 0) and homology transfer
    # (rungs 2a and 2b), each at a window's start.
    (
        RunTermFrequencyOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            family="explainable-units",
            implements=("term_frequency",),
        ),
    ),
    (
        RunHomologyTransferOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            family="explainable-units",
            implements=("top_hit_identity", "homology_vote"),
        ),
    ),
    # A source for partial knowledge beside the term frequency: a target's known GO terms
    # at t0 read as evidence for its new ones (co-annotation from known GO terms).
    (
        RunCoAnnotationOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            family="explainable-units",
            implements=("co_annotation_from_known_terms",),
        ),
    ),
    # The literature ladder's calibrations (rungs 5, 7 and 8) and trees over the sources (11a),
    # fitted out of fold, applied to a window's declared targets; and the recipe's last step.
    (FitRegimeCalibrationOperation, _REGIME_CALIBRATION),
    (ApplyRegimeCalibrationOperation, _REGIME_CALIBRATION),
    (FitCalibratedMaximumOperation, replace(_CALIBRATION, implements=("calibrated_maximum",))),
    (ApplyCalibratedMaximumOperation, replace(_CALIBRATION, implements=("calibrated_maximum",))),
    (ExportRerankerDatasetFromSourcesOperation, _TREES_OVER_SOURCES),
    (FitRerankerOverSourcesOperation, _TREES_OVER_SOURCES),
    (ApplyRerankerOverSourcesOperation, _TREES_OVER_SOURCES),
    (ExportEvidenceTokensOperation, _EVIDENCE_TOKENS),  # rung 11b, on the trees' rows
    # The stratum mixture (rung 13, routing by stratum), before the recipe's last step.
    (FitStratumMixtureOperation, replace(_CALIBRATION, implements=("stratum_mixture",))),
    (ApplyStratumMixtureOperation, replace(_CALIBRATION, implements=("stratum_mixture",))),
    (FitStratumRouterOperation, _CALIBRATION),  # its concept waits (AWAITING_A_CONCEPT)
    (ApplyCoverageGuaranteeOperation, replace(_CALIBRATION, implements=("coverage_guarantee",))),
    # Rung 9, the own-annotation ranker: fitted here on the fitting windows, nested in the
    # shared folds; applied by the method runtime image from its bundle (ADR-D70).
    (
        FitOwnAnnotationRankerOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            family="explainable-units",
            implements=("own_annotation_ranker",),
        ),
    ),
    # Rung 10, the two supervised heads: the training set exported here, the nested fit on
    # the cluster (deploy/cluster/supervised_head.sh), the weights registered once the
    # platform reproduces the cluster's scores, and the cross-fitted apply on the processor.
    (ExportHeadTrainingSetOperation, replace(_EXPORT, implements=("supervised_head",))),
    (LoadHeadWeightsOperation, _HEADS),
    (ApplySupervisedHeadOperation, replace(_HEADS, queue=queues.TRAINING)),
    # Rung 12c, the world model: its training set for its cluster stage (ADR-D69), the
    # bundle the cluster fitted registered, and the cross-fitted apply on the processor.
    (world_model_export.ExportWorldModelTrainingSetOperation, _WORLD_MODEL_EXPORT),
    (world_model_load.LoadWorldModelWeightsOperation, _WORLD_MODEL_LOAD),
    (world_model_apply.ApplyWorldModelOperation, _WORLD_MODEL_EXPORT),
    (RegisterIngestedMethodOperation, replace(_METHOD_JOB, implements=("arm",))),
    # A method's bundle for the runtime image, packaged from registered inputs and stored
    # in its compartment (ADR-D70); one at a time, like the other long reads of the queue.
    (
        BuildMethodBundleOperation,
        replace(_METHOD_JOB, queue=queues.TRAINING, implements=("method",)),
    ),
    # A native set's inputs for its image-run method's bundle, read at the window's t0 by
    # the native operation's own functions (rungs 0, 1, 2a and 2b). A nearest-neighbour
    # arm's (rung 12b) are the whole reference of its search, so its stage reads them on
    # the batch's queue, in that queue's worker, and closes the export's job.
    (
        ExportBundleInputsOperation,
        replace(
            _METHOD_JOB,
            queue=queues.TRAINING,
            publishes_to=(queues.PREDICTIONS_BATCH,),
            implements=("method",),
        ),
    ),
    (
        ExportSegmentEncoderInputsOperation,
        replace(
            _METHOD_JOB,
            kind="message_stage",
            queue=queues.PREDICTIONS_BATCH,
            family="world-model",
            implements=("method", "segment_encoder"),
        ),
    ),
    (
        RunMethodOperation,
        replace(
            _METHOD_JOB,
            queue=queues.METHODS,
            resource="gpu",
            publishes_to=(queues.METHODS_WRITE,),
            implements=("method",),
        ),
    ),
    (
        IngestMethodPredictionsOperation,
        replace(_METHOD_JOB, queue=queues.METHODS_WRITE, implements=("method",)),
    ),
    # Export minijob pipeline (env-gated: PROTEA_EXPORT_MINIJOBS=1). export_coordinator
    # runs on protea.training, like the monolithic export_research_dataset (only one of
    # the two is dispatched per job); the three stages run on their own sub-queues.
    (
        ExportCoordinatorOperation,
        replace(
            _EXPORT,
            kind="coordinator",
            publishes_to=(queues.TRAINING_KNN_BATCH,),
            status="review",
            implements=("reranker_over_sources",),
        ),
    ),
    (
        ExportKnnBatchOperation,
        replace(
            _EXPORT_STAGE,
            publishes_to=(queues.TRAINING_FEATURES,),
            implements=("reranker_over_sources",),
        ),
    ),
    (
        ExportFeaturesBatchOperation,
        replace(
            _EXPORT_STAGE,
            queue=queues.TRAINING_FEATURES,
            publishes_to=(queues.TRAINING_WRITE,),
            implements=("reranker_over_sources",),
        ),
    ),
    (
        ExportWriteOperation,
        replace(
            _EXPORT_STAGE,
            kind="write",
            queue=queues.TRAINING_WRITE,
            implements=("reranker_over_sources",),
        ),
    ),
)

#: Evaluation: one evaluator for every family (ADR-D60, decision 5).
_EVALUATION: tuple[_Row, ...] = (
    (
        EvaluatePredictionSetOperation,
        replace(_EVALUATED, implements=("weighted_micro_f_measure", "weighted_maximum_f_measure")),
    ),
    (PlaceWindowTargetsOperation, replace(_EVALUATED, implements=("closest_identity",))),
    (StratifyEvaluationOperation, replace(_EVALUATED, implements=("stratum",))),
    (
        ComparePairedPanelsOperation,
        replace(_EVALUATED, implements=("simultaneous_intervals", "adoption_rule")),
    ),
    (
        DeclareOperatingThresholdOperation,
        replace(_EVALUATED, implements=("declared_threshold", "transport_diagnostic")),
    ),
    (ReadOperatingPointOperation, replace(_EVALUATED, implements=("operating_point_reading",))),
    # A choice's pick on the fitting windows: it reads weights documents, so the general queue.
    (
        PickOnFittingWindowsOperation,
        replace(
            _EVALUATED, queue=queues.JOBS, implements=("fitting_window_image_of_the_adoption_rule",)
        ),
    ),
    (SealEvaluationFramesOperation, replace(_EVALUATED, implements=("frame_digest",))),
    (AuditEvaluationFramesOperation, replace(_EVALUATED, status="review", implements=("frame",))),
    (
        AuditPerProteinArtifactsOperation,
        replace(_EVALUATED, status="review", implements=("weighted_micro_f_measure",)),
    ),
    (VerifyWindowAgainstReferenceOperation, replace(_EVALUATED, implements=("window_truth",))),
)

#: Infrastructure: the smoke test.
_INFRASTRUCTURE: tuple[_Row, ...] = (
    (
        PingOperation,
        OperationSpec(
            domain="infrastructure",
            kind="job",
            queue=queues.PING,
            purity="database",
            resource="cpu",
        ),
    ),
)

#: Every registered operation with its spec, by domain.
CATALOG: tuple[_Row, ...] = (
    *_UNIVERSE,
    *_REPRESENTATION,
    *_METHOD,
    *_EVALUATION,
    *_INFRASTRUCTURE,
)


#: The old names of renamed operations, each with the operation it is now, so a job
#: stored under an old name still resolves: ``run_lab_method`` (ADR-D70), and
#: ``run_cafa_evaluation``, renamed by its content on 2026-11-30
#: (:mod:`protea.core.earlier_names`).
ALIASES: dict[str, str] = {**RUN_METHOD_ALIASES, **earlier_names.OPERATIONS}


def build_operation_registry() -> OperationRegistry:
    """A registry holding every operation of :data:`CATALOG` with its spec, and the aliases."""
    registry = OperationRegistry()
    for build, spec in CATALOG:
        registry.register(build(), spec)
    for alias, name in ALIASES.items():
        registry.alias(alias, name)
    return registry
